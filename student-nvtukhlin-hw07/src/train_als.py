"""Задание 2: сетка ALS на train, оценка на valid, выбор конфигурации по P@10. Test здесь не читается."""
import time
import traceback

from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from common import (RESULTS, append_csv, dir_bytes, load_config, load_split, materialize, path, read_csv, spark_session, timed,
                    write_json)
from evaluate import evaluate_lists, rating_metrics
from recommend import als_top_k

RAW = RESULTS / "raw_measurements.csv"


def run_id(c):
    return f"rank{c['rank']}_reg{c['regParam']}_iter{c['maxIter']}"


def stage_a(cfg):
    g = cfg["als"]["stage_a"]
    return [{"stage": "A", "rank": r, "regParam": reg, "maxIter": it}
            for r in g["rank"] for reg in g["regParam"] for it in g["maxIter"]]


def stage_b(cfg, rows):
    a = sorted((r for r in rows if r["stage"] == "A" and r["status"] == "ok"), key=lambda r: -float(r["p_at_10"]))
    top = a[:cfg["als"]["stage_b"]["top_combinations"]]
    return [{"stage": "B", "rank": int(r["rank"]), "regParam": float(r["regParam"]), "maxIter": it}
            for r in top for it in cfg["als"]["stage_b"]["maxIter"]]


def run(spark, cfg, c, train, valid, valid_users, seen, n_catalog):
    a, k = cfg["als"], cfg["k"]
    row = {"run_id": run_id(c), "stage": c["stage"], "rank": c["rank"], "regParam": c["regParam"], "maxIter": c["maxIter"],
           "seed": a["seed"], "implicitPrefs": a["implicitPrefs"], "coldStartStrategy": a["coldStartStrategy"],
           "candidates_n": a["candidates_n"]}
    try:
        als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", rank=c["rank"], regParam=c["regParam"],
                  maxIter=c["maxIter"], seed=a["seed"], implicitPrefs=a["implicitPrefs"], nonnegative=a["nonnegative"],
                  coldStartStrategy=a["coldStartStrategy"], checkpointInterval=a["checkpointInterval"])
        model, row["fit_seconds"] = timed(lambda: als.fit(train))
        # transform_seconds: transform(valid) + один проход агрегации RMSE/MAE (transform ленивый).
        rm, row["transform_seconds"] = timed(lambda: rating_metrics(model, valid))
        recs, row["recommend_seconds"] = timed(lambda: materialize(als_top_k(model, valid_users, seen, k, a["candidates_n"])))
        lm = evaluate_lists(recs, valid, k, cfg["relevance"]["min_rating"], n_catalog)
        model_dir = path(cfg["data"]["models_path"]) + "/" + row["run_id"]
        model.write().overwrite().save(model_dir)
        u_rows, i_rows = model.userFactors.count(), model.itemFactors.count()
        row.update({
            "valid_rows": rm["rows"], "valid_rows_with_prediction": rm["rows_with_prediction"],
            "valid_dropped_share": rm["dropped_share"], "rmse": rm["rmse"], "mae": rm["mae"],
            "p_at_10": lm["p_at_10"], "r_at_10": lm["r_at_10"], "map_at_10": lm["map_at_10"],
            "eval_users": lm["eval_users"], "users_with_relevant": lm["users_with_relevant"],
            "users_without_relevant": lm["users_without_relevant"],
            "user_coverage": lm["user_coverage"], "list_coverage": lm["list_coverage"],
            "users_with_less_than_k": lm["eval_users"] - lm["users_with_full_list"],
            "catalog_coverage": lm["catalog_coverage"],
            "user_factors_rows": u_rows, "item_factors_rows": i_rows,
            # Размер факторов: строки * rank * 4 байта (float32 в памяти) и фактический размер parquet модели.
            "user_factors_bytes": u_rows * c["rank"] * 4, "item_factors_bytes": i_rows * c["rank"] * 4,
            "user_factors_disk_bytes": dir_bytes(model_dir + "/userFactors"),
            "item_factors_disk_bytes": dir_bytes(model_dir + "/itemFactors"),
            "status": "ok", "error": "",
        })
    except Exception as e:  # падение конфигурации тоже фиксируется в журнале
        traceback.print_exc()
        row.update({"status": "failed", "error": f"{type(e).__name__}: {e}"[:300]})
    row["recorded_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    append_csv(RAW, row)
    spark.catalog.clearCache()
    for rdd in spark.sparkContext._jsc.getPersistentRDDs().values():
        rdd.unpersist()
    print(f"{row['run_id']}: {row['status']} p@10={row.get('p_at_10')} rmse={row.get('rmse')} fit={row.get('fit_seconds')}s",
          flush=True)


def select(cfg, rows):
    ok = [r for r in rows if r["status"] == "ok"]
    best = max(float(r["p_at_10"]) for r in ok)
    tol = cfg["als"]["selection"]["tie_tolerance"]
    near = [r for r in ok if float(r["p_at_10"]) >= best - tol]
    chosen = sorted(near, key=lambda r: (-float(r["list_coverage"]), float(r["fit_seconds"])))[0]
    return {
        "run_id": chosen["run_id"],
        "params": {"rank": int(chosen["rank"]), "regParam": float(chosen["regParam"]), "maxIter": int(chosen["maxIter"]),
                   "seed": int(chosen["seed"]), "implicitPrefs": False},
        "rule": cfg["als"]["selection"],
        "best_valid_p_at_10": best,
        "candidates_within_tolerance": [{key: r[key] for key in ("run_id", "p_at_10", "list_coverage", "fit_seconds", "rmse")}
                                        for r in near],
        "chosen_valid": {key: chosen[key] for key in ("p_at_10", "r_at_10", "map_at_10", "rmse", "user_coverage",
                                                       "list_coverage", "fit_seconds", "transform_seconds")},
        "selected_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }


def main():
    cfg = load_config()
    spark = spark_session("hw07-train-als")
    spark.sparkContext.setCheckpointDir(path(cfg["data"]["checkpoint_dir"]))
    train = load_split(spark, cfg, "train")
    valid = load_split(spark, cfg, "valid")
    seen = train.select("userId", "movieId")
    n_catalog = train.select("movieId").distinct().count()

    plan = {"als_fixed": {key: cfg["als"][key] for key in ("implicitPrefs", "nonnegative", "seed", "coldStartStrategy",
                                                             "checkpointInterval", "candidates_n")},
            "stage_a": [dict(c, run_id=run_id(c)) for c in stage_a(cfg)],
            "stage_b_rule": cfg["als"]["stage_b"], "selection": cfg["als"]["selection"],
            "eval": "valid; seen = train; U = users with >= 1 valid row", "planned_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    write_json(RESULTS / "als_plan.json", plan)

    def run_all(configs):
        done = {r["run_id"] for r in read_csv(RAW) if r["status"] == "ok"}
        for c in configs:
            if run_id(c) in done:
                print(f"{run_id(c)}: already done, skip", flush=True)
                continue
            valid_users = valid.select("userId").distinct()
            run(spark, cfg, c, train, valid, valid_users, seen, n_catalog)

    run_all(stage_a(cfg))
    b = stage_b(cfg, read_csv(RAW))
    plan["stage_b"] = [dict(c, run_id=run_id(c)) for c in b]
    write_json(RESULTS / "als_plan.json", plan)
    run_all(b)

    selected = select(cfg, read_csv(RAW))
    write_json(RESULTS / "selected_config.json", selected)
    print("selected:", selected["run_id"], selected["chosen_valid"])


if __name__ == "__main__":
    main()
