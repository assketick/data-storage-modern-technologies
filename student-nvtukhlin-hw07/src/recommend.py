"""Задания 3 и 5: первые 10 ALS без просмотренного, популярность по train, ALS с резервной стратегией."""
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import RESULTS, append_csv, load_config, load_split, path, read_json, spark_session, timed, write_json

def top_k(candidates, seen, k):
    """candidates(userId, movieId, score) -> без просмотренного, ранжировано, обрезано до k."""
    # Стабильный порядок: score по убыванию, при равенстве — меньший movieId.
    w = Window.partitionBy("userId").orderBy(F.col("score").desc(), F.col("movieId").asc())
    return (candidates.join(seen.select("userId", "movieId"), ["userId", "movieId"], "left_anti")
            .withColumn("rank", F.row_number().over(w))
            .where(F.col("rank") <= k)
            .select("userId", "movieId", "rank", "score"))


def als_candidates(model, users, n):
    """Избыточный список: n лучших по прогнозу ALS. Пользователь без фактора сюда не попадает."""
    return (model.recommendForUserSubset(users.select(model.getUserCol()), n)
            .select("userId", F.explode("recommendations").alias("r"))
            .select("userId", F.col("r.movieId").alias("movieId"), F.col("r.rating").cast("double").alias("score")))


def als_top_k(model, users, seen, k, n):
    return top_k(als_candidates(model, users, n), seen, k)


def popularity_table(train, min_ratings):
    """Только по train: count desc, avg_rating desc, movieId asc; фильмы с count < min_ratings не участвуют."""
    w = Window.orderBy(F.col("count").desc(), F.col("avg_rating").desc(), F.col("movieId").asc())
    return (train.groupBy("movieId").agg(F.count("*").alias("count"), F.avg("rating").alias("avg_rating"))
            .where(F.col("count") >= min_ratings)
            .withColumn("pop_rank", F.row_number().over(w)))


def popularity_top_k(pop, users, seen, k):
    """Список популярного без просмотренного. Достаточно первых k + |seen| позиций: убрать можно не больше |seen|."""
    ordered = pop.agg(F.sort_array(F.collect_list(F.struct("pop_rank", "movieId"))).alias("p")) \
        .select(F.expr("transform(p, x -> x.movieId)").alias("pop_ids"))
    seen_arr = seen.groupBy("userId").agg(F.collect_list("movieId").alias("seen"))
    seen_col = F.coalesce(F.col("seen"), F.array().cast("array<int>"))
    # array_except сохраняет порядок первого массива (проверяется в tests/test_recommend.py).
    ids = F.slice(F.array_except(F.slice("pop_ids", 1, F.size(seen_col) + k), seen_col), 1, k)
    return (users.select("userId").distinct()
            .join(seen_arr, "userId", "left")
            .crossJoin(F.broadcast(ordered))
            .select("userId", F.posexplode(ids).alias("pos", "movieId"))
            .select("userId", "movieId", (F.col("pos") + 1).alias("rank"), F.lit(None).cast("double").alias("score")))


def with_fallback(als_top, pop_top, k):
    """ALS-список в своем порядке, затем популярное без дублей до k. Для пользователя без ALS — только популярное."""
    fill = pop_top.join(als_top.select("userId", "movieId"), ["userId", "movieId"], "left_anti")
    both = (als_top.withColumn("source", F.lit("als")).withColumn("prio", F.lit(0))
            .unionByName(fill.withColumn("source", F.lit("popularity")).withColumn("prio", F.lit(1))))
    w = Window.partitionBy("userId").orderBy("prio", "rank")
    return (both.withColumn("rank", F.row_number().over(w)).where(F.col("rank") <= k)
            .select("userId", "movieId", "rank", "score", "source"))


def main():
    """Финальные списки для пользователей test. Модель обучена только на train (выбрана на valid),
    просмотренным считается train ∪ valid: к началу test это прошлое пользователя."""
    cfg = load_config()
    k, n = cfg["k"], cfg["als"]["candidates_n"]
    selected = read_json(RESULTS / "selected_config.json")
    spark = spark_session("hw07-recommend")
    model = ALSModel.load(path(cfg["data"]["models_path"]) + "/" + selected["run_id"])
    train = load_split(spark, cfg, "train")
    seen = load_split(spark, cfg, "train", "valid").select("userId", "movieId")
    users = load_split(spark, cfg, "test").select("userId").distinct().cache()
    n_users = users.count()
    out = path(cfg["data"]["recs_path"])

    _, t_als = timed(lambda: als_top_k(model, users, seen, k, n).write.mode("overwrite").parquet(out + "/als"))
    pop = popularity_table(train, cfg["popularity"]["min_ratings"])
    _, t_pop = timed(lambda: popularity_top_k(pop, users, seen, k).write.mode("overwrite").parquet(out + "/popularity"))
    als_top, pop_top = spark.read.parquet(out + "/als"), spark.read.parquet(out + "/popularity")
    _, t_merge = timed(lambda: with_fallback(als_top, pop_top, k).write.mode("overwrite").parquet(out + "/als_fallback"))

    final = spark.read.parquet(out + "/als_fallback")
    final.coalesce(1).write.mode("overwrite").parquet(str(RESULTS / "top10.parquet"))

    lens = users.join(als_top.groupBy("userId").count(), "userId", "left").fillna(0, ["count"])
    short = lens.agg(F.sum(F.when(F.col("count") < k, 1).otherwise(0)).alias("lt_k"),
                     F.sum(F.when(F.col("count") == 0, 1).otherwise(0)).alias("empty")).first()
    pop_rows = pop.orderBy("pop_rank").limit(k).collect()

    def example(df, uid):
        return [r.asDict() for r in df.where(F.col("userId") == uid).orderBy("rank").collect()]

    train_cnt = train.groupBy("userId").count()
    short_user = train_cnt.orderBy("count", "userId").first()["userId"]
    short_als_user = lens.where(F.col("count") < k).orderBy("count", "userId").first()
    new_user = spark.createDataFrame([(-1,)], "userId INT")
    stats = {
        "model_run_id": selected["run_id"],
        "eval_users": n_users,
        "seen_definition": "train ∪ valid",
        "candidates_n": n,
        "als_users_with_less_than_k": short["lt_k"],
        "als_users_with_empty_list": short["empty"],
        "seconds": {"als": t_als, "popularity": t_pop, "merge": t_merge, "als_fallback": round(t_als + t_pop + t_merge, 3)},
        "popularity_min_ratings": cfg["popularity"]["min_ratings"],
        "popularity_catalog": pop.count(),
        "popularity_top": [r.asDict() for r in pop_rows],
        "examples": {
            "short_history_user": {"userId": short_user, "train_rows": train_cnt.where(F.col("userId") == short_user).first()["count"],
                                   "popularity": example(pop_top, short_user), "als_fallback": example(final, short_user)},
            "short_als_list_user": None if short_als_user is None else {
                "userId": short_als_user["userId"], "als_len": short_als_user["count"],
                "als": example(als_top, short_als_user["userId"]), "als_fallback": example(final, short_als_user["userId"])},
            "new_user_-1": [r.asDict() for r in with_fallback(
                als_top_k(model, new_user, seen, k, n), popularity_top_k(pop, new_user, seen, k), k).orderBy("rank").collect()],
        },
    }
    write_json(RESULTS / "recommend_stats.json", stats)
    for method in ("als", "popularity", "als_fallback"):
        append_csv(RESULTS / "raw_measurements_test.csv",
                   {"phase": "test", "method": method, "model_run_id": selected["run_id"], "users": n_users,
                    "top10_seconds": stats["seconds"][method]})
    print(stats["seconds"], short.asDict())


if __name__ == "__main__":
    main()
