import argparse
import itertools
import json
import time

from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql import functions as F

from common import (MODELS, RESULTS, cache_split, drop_measurements, load_config, load_split, max_stage_id,
                    record_measurement, spark_session, spark_stages, test_fingerprint, with_features, write_csv,
                    write_json)
from evaluate import choose_threshold, evaluate, with_p1

GRID_KEYS = ["numTrees", "maxDepth", "maxBins", "featureSubsetStrategy"]


def make_rf(rf_cfg, params):
    return RandomForestClassifier(
        featuresCol="features", labelCol="label", seed=rf_cfg["seed"], subsamplingRate=rf_cfg["subsampling_rate"],
        bootstrap=rf_cfg["bootstrap"], maxMemoryInMB=rf_cfg["max_memory_mb"], cacheNodeIds=True, **params,
    )


def scored(model, df):
    return with_p1(model.transform(df)).select("id", "label", "p1")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--probe", action="store_true")
    args = parser.parse_args()

    cfg = load_config()
    rf_cfg, parts = cfg["random_forest"], cfg["data"]["train_partitions"]
    spark = spark_session("hw06-random-forest" + ("-probe" if args.probe else ""))

    train_full = with_features(load_split(spark, cfg, "train"), cfg)
    tune_bucket = F.pmod(F.xxhash64("id", F.lit(rf_cfg["tune_salt"])), F.lit(100))
    tune_train, n_tune = cache_split(train_full.where(tune_bucket < int(rf_cfg["tune_fraction"] * 100)), parts)
    valid, n_valid = cache_split(with_features(load_split(spark, cfg, "valid"), cfg), parts)
    print(f"tune rows={n_tune} valid rows={n_valid}")

    grid = [dict(zip(GRID_KEYS, v)) for v in itertools.product(*(rf_cfg["grid"][k] for k in GRID_KEYS))]
    if args.probe:
        grid = [max(grid, key=lambda p: (p["numTrees"], p["maxDepth"], p["maxBins"], p["featureSubsetStrategy"] == "all"))]
    else:
        drop_measurements("rf")
    rows = []
    budget_seconds = rf_cfg["budget_minutes"] * 60
    spent = 0.0
    for params in grid:
        cid = ",".join(f"{k}={params[k]}" for k in GRID_KEYS)
        t0 = time.perf_counter()
        model = make_rf(rf_cfg, params).fit(tune_train)
        fit_s = time.perf_counter() - t0
        t0 = time.perf_counter()
        pred = scored(model, valid).cache()
        pred.count()
        predict_s = time.perf_counter() - t0
        m = evaluate(pred, 0.5)
        pred.unpersist()
        spent += fit_s + predict_s
        if not args.probe:
            record_measurement("rf", "tune", cid, 1, fit_s + predict_s, n_tune, parts, f"fit={fit_s:.2f};predict_valid={predict_s:.2f}")
        rows.append({"config_id": cid, **params, "subsamplingRate": rf_cfg["subsampling_rate"], "fit_seconds": round(fit_s, 2),
                     "predict_valid_seconds": round(predict_s, 2), "valid_pr_auc": m["pr_auc"], "valid_roc_auc": m["roc_auc"],
                     "valid_log_loss": m["log_loss"], "total_nodes": model.totalNumNodes})
        print(rows[-1])
        if spent > budget_seconds:
            raise SystemExit(f"tuning budget exceeded: {spent:.0f}s > {budget_seconds}s after {len(rows)} configs")
    if args.probe:
        return
    write_csv(RESULTS / "rf_grid.csv", rows)

    best = max(rows, key=lambda r: (round(r["valid_pr_auc"], 4), -r["valid_log_loss"], -r["fit_seconds"]))
    params = {k: best[k] for k in GRID_KEYS}
    tune_train.unpersist()
    train, n_train = cache_split(train_full, parts)
    test, n_test = cache_split(with_features(load_split(spark, cfg, "test"), cfg), parts)

    first_stage = max_stage_id(spark) + 1
    stage_window = None
    for rep in range(1, cfg["timing_repeats"] + 1):
        t0 = time.perf_counter()
        model = make_rf(rf_cfg, params).fit(train)
        record_measurement("rf", "fit", best["config_id"], rep, time.perf_counter() - t0, n_train, parts)
        if rep == 1:
            stage_window = (first_stage, max_stage_id(spark))
        t0 = time.perf_counter()
        pred = scored(model, test).cache()
        pred.count()
        record_measurement("rf", "predict", best["config_id"], rep, time.perf_counter() - t0, n_test, parts)
        if rep < cfg["timing_repeats"]:
            pred.unpersist()

    stages = [s for s in spark_stages(spark, stage_window[0]) if s["stageId"] <= stage_window[1]]
    write_json(RESULTS / "rf_stages.json", {"application_id": spark.sparkContext.applicationId,
                                             "note": "stages of the first final fit on full train",
                                             "stages": stages})

    valid_pred = scored(model, valid).cache()
    threshold, sweep = choose_threshold(valid_pred)
    valid_metrics = evaluate(valid_pred, threshold)
    test_metrics = evaluate(pred, threshold)
    write_csv(RESULTS / "threshold_sweep_rf_valid.csv", sweep)
    features = cfg["data"]["features"]
    depths = [t.depth for t in model.trees]
    write_json(MODELS / "rf.json", {
        "model": "spark_ml_random_forest",
        "params": params | {"subsamplingRate": rf_cfg["subsampling_rate"], "bootstrap": rf_cfg["bootstrap"], "seed": rf_cfg["seed"]},
        "selected_by": "max valid PR-AUC (rounded 1e-4) on models fitted on the tune sample, tie -> lower log loss, faster fit",
        "num_trees": model.getNumTrees,
        "tree_depth": {"max": max(depths), "min": min(depths)},
        "total_num_nodes": model.totalNumNodes,
        "feature_importances": dict(zip(features, model.featureImportances.toArray().tolist())),
        "valid": valid_metrics,
        "test": test_metrics,
        "test_fingerprint": test_fingerprint(pred),
    })
    print(json.dumps(test_metrics, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
