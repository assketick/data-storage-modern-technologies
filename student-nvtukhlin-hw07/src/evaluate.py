"""Задание 4 и сравнение задания 5: метрики на test для ALS, популярности и ALS с резервной стратегией.

Множество оценки U — все пользователи, у которых есть хотя бы одна строка в оцениваемой части.
rel_u — фильмы этой части с rating >= 4.0; rec_u — список пользователя (длина <= 10, может быть пустым).
  P@10   = 1/|U|     * sum_{u in U}     |rec_u ∩ rel_u| / 10       (знаменатель всегда 10; нет списка -> 0)
  R@10   = 1/|U_rel| * sum_{u in U_rel} |rec_u ∩ rel_u| / |rel_u|  (U_rel: |rel_u| >= 1)
  AP@10  = 1/min(|rel_u|, 10) * sum_{i=1..10} P@i(u) * 1[rec_u(i) in rel_u]
  MAP@10 = 1/|U_rel| * sum_{u in U_rel} AP@10(u)
  user_coverage    = |{u in U: |rec_u| >= 1}|  / |U|
  list_coverage    = |{u in U: |rec_u| = 10}|  / |U|
  catalog_coverage = |∪_{u in U} rec_u| / |фильмы train|
"""
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import RESULTS, load_config, load_split, path, read_json, spark_session, write_json


def rating_metrics(model, rows):
    """RMSE/MAE по строкам, где у ALS есть прогноз; строки без фактора отбрасывает coldStartStrategy=drop."""
    pred = model.setColdStartStrategy("drop").transform(rows)
    r = pred.agg(F.count("*").alias("n"), F.sqrt(F.avg((F.col("prediction") - F.col("rating")) ** 2)).alias("rmse"),
                 F.avg(F.abs(F.col("prediction") - F.col("rating"))).alias("mae")).first()
    total = rows.count()
    return {"rows": total, "rows_with_prediction": r["n"], "rows_dropped": total - r["n"],
            "dropped_share": (total - r["n"]) / total, "rmse": r["rmse"], "mae": r["mae"]}


def per_user_metrics(recs, eval_rows, k, min_rating):
    """Одна строка на пользователя из U: n_rel, hits, list_len, p, r, ap (r и ap = null при n_rel = 0)."""
    users = eval_rows.select("userId").distinct()
    rel = eval_rows.where(F.col("rating") >= min_rating).select("userId", "movieId").distinct()
    recs = recs.join(users, "userId")
    w = Window.partitionBy("userId").orderBy("rank")
    hits = (recs.join(rel, ["userId", "movieId"])
            .withColumn("prec_at_rank", F.count("*").over(w) / F.col("rank"))
            .groupBy("userId").agg(F.count("*").alias("hits"), F.sum("prec_at_rank").alias("sum_prec")))
    has_rel = F.col("n_rel") > 0
    return (users
            .join(rel.groupBy("userId").agg(F.count("*").alias("n_rel")), "userId", "left")
            .join(recs.groupBy("userId").agg(F.count("*").alias("list_len")), "userId", "left")
            .join(hits, "userId", "left")
            .fillna(0, ["n_rel", "list_len", "hits", "sum_prec"])
            .withColumn("p", F.col("hits") / F.lit(k))
            .withColumn("r", F.when(has_rel, F.col("hits") / F.col("n_rel")))
            .withColumn("ap", F.when(has_rel, F.col("sum_prec") / F.least(F.col("n_rel"), F.lit(k)))))


def summarize(per_user, recs, k, n_catalog):
    s = per_user.agg(
        F.count("*").alias("eval_users"),
        F.sum(F.when(F.col("n_rel") > 0, 1).otherwise(0)).alias("users_with_relevant"),
        F.avg("p").alias("p_at_10"), F.avg("r").alias("r_at_10"), F.avg("ap").alias("map_at_10"),
        F.sum(F.when(F.col("list_len") > 0, 1).otherwise(0)).alias("users_with_list"),
        F.sum(F.when(F.col("list_len") >= k, 1).otherwise(0)).alias("users_with_full_list"),
    ).first().asDict()
    n = s["eval_users"]
    s["users_without_relevant"] = n - (s["users_with_relevant"] or 0) if n else 0
    s["user_coverage"] = s["users_with_list"] / n if n else None
    s["list_coverage"] = s["users_with_full_list"] / n if n else None
    items = recs.join(per_user.select("userId"), "userId").select("movieId").distinct().count()
    s["catalog_items_recommended"] = items
    s["catalog_size"] = n_catalog
    s["catalog_coverage"] = items / n_catalog
    return s


def evaluate_lists(recs, eval_rows, k, min_rating, n_catalog):
    return summarize(per_user_metrics(recs, eval_rows, k, min_rating), recs, k, n_catalog)


def user_groups(users, train, rare_max):
    cnt = train.groupBy("userId").agg(F.count("*").alias("train_rows"))
    return (users.join(cnt, "userId", "left").fillna(0, ["train_rows"])
            .withColumn("group", F.when(F.col("train_rows") == 0, "cold")
                        .when(F.col("train_rows") <= rare_max, "rare").otherwise("sufficient")))


def main():
    cfg = load_config()
    k, min_rating = cfg["k"], cfg["relevance"]["min_rating"]
    selected = read_json(RESULTS / "selected_config.json")
    stats = read_json(RESULTS / "recommend_stats.json")
    spark = spark_session("hw07-evaluate")
    model = ALSModel.load(path(cfg["data"]["models_path"]) + "/" + selected["run_id"])
    train = load_split(spark, cfg, "train")
    test = load_split(spark, cfg, "test").cache()
    n_catalog = train.select("movieId").distinct().count()
    n_movies_csv = spark.read.option("header", True).csv(path(cfg["data"]["movies_csv"])).count()
    groups = user_groups(test.select("userId").distinct(), train, cfg["groups"]["rare_history_max_train"]).cache()

    methods = {}
    by_group = {}
    for method in ("als", "popularity", "als_fallback"):
        recs = spark.read.parquet(path(cfg["data"]["recs_path"]) + "/" + method)
        pu = per_user_metrics(recs, test, k, min_rating).join(groups, "userId").cache()
        m = summarize(pu, recs, k, n_catalog)
        m["catalog_coverage_vs_movies_csv"] = m["catalog_items_recommended"] / n_movies_csv
        m["top10_seconds"] = stats["seconds"][method]
        methods[method] = m
        by_group[method] = {}
        for g in ("sufficient", "rare", "cold"):
            gu = pu.where(F.col("group") == g)
            if gu.count() == 0:
                by_group[method][g] = {"eval_users": 0, "note": "группа пуста, метрики неприменимы"}
            else:
                by_group[method][g] = summarize(gu, recs, k, n_catalog)
        pu.unpersist()

    group_sizes = {r["group"]: r["count"] for r in groups.groupBy("group").count().collect()}
    metrics = {
        "model": selected,
        "eval_set": "U = все пользователи с >= 1 строкой в test; R@10 и MAP@10 — по U_rel (есть rating >= 4.0)",
        "seen_definition": stats["seen_definition"],
        "rating_metrics_test": rating_metrics(model, test),
        "list_metrics_test": {m: {key: v[key] for key in ("eval_users", "users_with_relevant", "users_without_relevant",
                                                          "p_at_10", "r_at_10", "map_at_10", "top10_seconds")}
                              for m, v in methods.items()},
        "by_group": {"rule": cfg["groups"]["rule"],
                     "sizes": {g: group_sizes.get(g, 0) for g in ("sufficient", "rare", "cold")},
                     "metrics": by_group},
    }
    coverage = {
        "formulas": {
            "user_coverage": "|{u in U: |rec_u| >= 1}| / |U|",
            "list_coverage": "|{u in U: |rec_u| = 10}| / |U|",
            "catalog_coverage": "|union rec_u, u in U| / |movies in train|",
        },
        "catalog_size_train": n_catalog,
        "movies_csv": n_movies_csv,
        "als_users_with_less_than_k": stats["als_users_with_less_than_k"],
        "als_users_with_empty_list": stats["als_users_with_empty_list"],
        "methods": {m: {key: v[key] for key in ("eval_users", "users_with_list", "users_with_full_list", "user_coverage",
                                                "list_coverage", "catalog_items_recommended", "catalog_coverage",
                                                "catalog_coverage_vs_movies_csv")}
                    for m, v in methods.items()},
    }
    write_json(RESULTS / "metrics.json", metrics)
    write_json(RESULTS / "coverage.json", coverage)
    (RESULTS / "comparison.md").write_text(comparison_md(methods, by_group, metrics))
    print((RESULTS / "comparison.md").read_text())


def fmt(v, d=4):
    return "—" if v is None else f"{v:.{d}f}" if isinstance(v, float) else str(v)


def comparison_md(methods, by_group, metrics):
    names = {"als": "ALS", "popularity": "Популярность", "als_fallback": "ALS с резервной стратегией"}
    lines = ["| Метод | P@10 | R@10 | MAP@10 | Покрытие пользователей | Покрытие списков | Покрытие каталога | Время первых 10, с |",
             "|---|---|---|---|---|---|---|---|"]
    for m, v in methods.items():
        lines.append(f"| {names[m]} | {fmt(v['p_at_10'])} | {fmt(v['r_at_10'])} | {fmt(v['map_at_10'])} | "
                     f"{fmt(v['user_coverage'])} | {fmt(v['list_coverage'])} | {fmt(v['catalog_coverage'])} | {fmt(v['top10_seconds'], 1)} |")
    lines += ["", "| Группа | Пользователей | Метод | P@10 | R@10 | MAP@10 | Покрытие пользователей | Покрытие списков |",
              "|---|---|---|---|---|---|---|---|"]
    for g in ("sufficient", "rare", "cold"):
        for m in methods:
            v = by_group[m][g]
            if v["eval_users"] == 0:
                lines.append(f"| {g} | 0 | {names[m]} | н/п | н/п | н/п | н/п | н/п |")
            else:
                lines.append(f"| {g} | {v['eval_users']} | {names[m]} | {fmt(v['p_at_10'])} | {fmt(v['r_at_10'])} | "
                             f"{fmt(v['map_at_10'])} | {fmt(v['user_coverage'])} | {fmt(v['list_coverage'])} |")
    r = metrics["rating_metrics_test"]
    lines += ["", f"RMSE {fmt(r['rmse'])}, MAE {fmt(r['mae'])} на {r['rows_with_prediction']} из {r['rows']} строк test; "
                  f"отброшено coldStartStrategy {r['rows_dropped']} ({fmt(100 * r['dropped_share'], 3)}%).", ""]
    return "\n".join(lines)


if __name__ == "__main__":
    main()
