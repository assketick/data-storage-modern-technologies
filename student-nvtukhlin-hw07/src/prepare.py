"""Задание 1: временное разбиение 70/15/15 внутри пользователя и автоматические проверки."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import RESULTS, environment, load_config, path, spark_session, write_json


def assign_split(ratings, train_share=0.70, valid_share=0.15):
    """pos = 1..n по (timestamp, movieId); train: pos <= max(1, floor(0.7n)), valid: pos <= floor(0.85n), иначе test."""
    w = Window.partitionBy("userId").orderBy("timestamp", "movieId")
    n_train = F.greatest(F.lit(1), F.floor(F.col("n") * train_share))
    valid_end = F.greatest(n_train, F.floor(F.col("n") * (train_share + valid_share)))
    return (ratings
            .withColumn("pos", F.row_number().over(w))
            .withColumn("n", F.count("*").over(Window.partitionBy("userId")))
            .withColumn("split", F.when(F.col("pos") <= n_train, "train")
                        .when(F.col("pos") <= valid_end, "valid").otherwise("test")))


def split_checks(split, source_rows):
    """Возвращает словарь проверок; каждая проверка — число нарушений (ожидается 0) или равенство."""
    by_part = {r["split"]: r["count"] for r in split.groupBy("split").count().collect()}
    keys = split.select("userId", "movieId", "timestamp", "split")
    overlaps = {}
    for a, b in [("train", "valid"), ("train", "test"), ("valid", "test")]:
        overlaps[f"{a}&{b}"] = (keys.where(F.col("split") == a).drop("split")
                                .join(keys.where(F.col("split") == b).drop("split"), ["userId", "movieId", "timestamp"])
                                .count())
    # Время по частям внутри пользователя. Равное время разводится вторым ключом movieId,
    # поэтому сравнение по (timestamp, movieId) строгое, а по одному timestamp — нестрогое.
    agg = split.groupBy("userId").pivot("split", ["train", "valid", "test"]).agg(
        F.max(F.struct("timestamp", "movieId")).alias("mx"), F.min(F.struct("timestamp", "movieId")).alias("mn"))
    order = agg.select(
        F.sum(F.when(F.col("train_mx.timestamp") > F.col("valid_mn.timestamp"), 1).otherwise(0)).alias("train_after_valid"),
        F.sum(F.when(F.col("valid_mx.timestamp") > F.col("test_mn.timestamp"), 1).otherwise(0)).alias("valid_after_test"),
        F.sum(F.when(F.col("train_mx.timestamp") > F.col("test_mn.timestamp"), 1).otherwise(0)).alias("train_after_test"),
        F.sum(F.when(F.col("train_mx") >= F.col("valid_mn"), 1).otherwise(0)).alias("train_key_not_before_valid"),
        F.sum(F.when(F.col("valid_mx") >= F.col("test_mn"), 1).otherwise(0)).alias("valid_key_not_before_test"),
        F.sum(F.when(F.col("train_mx").isNull(), 1).otherwise(0)).alias("users_without_train"),
    ).first().asDict()
    total = sum(by_part.values())
    checks = {
        "1_no_overlap": {"pairs_overlap_rows": overlaps, "ok": all(v == 0 for v in overlaps.values())},
        "2_train_before_valid": {"users_violating": order["train_after_valid"],
                                 "users_violating_by_(timestamp,movieId)": order["train_key_not_before_valid"],
                                 "ok": order["train_after_valid"] == 0 and order["train_key_not_before_valid"] == 0},
        "3_valid_before_test": {"users_violating": order["valid_after_test"],
                                "users_violating_by_(timestamp,movieId)": order["valid_key_not_before_test"],
                                "train_after_test_users": order["train_after_test"],
                                "ok": order["valid_after_test"] == 0 and order["valid_key_not_before_test"] == 0
                                and order["train_after_test"] == 0},
        "4_row_count": {"source_rows": source_rows, "split_rows": total, "ok": source_rows == total},
        "min_one_train_row": {"users_without_train": order["users_without_train"], "ok": order["users_without_train"] == 0},
    }
    return checks, by_part


def split_profile(split):
    users = split.groupBy("userId").agg(
        F.count("*").alias("n"), *[F.sum(F.when(F.col("split") == s, 1).otherwise(0)).alias(s) for s in ("train", "valid", "test")])
    u = users.select(
        F.count("*").alias("users"),
        F.sum(F.when(F.col("valid") == 0, 1).otherwise(0)).alias("users_without_valid"),
        F.sum(F.when(F.col("test") == 0, 1).otherwise(0)).alias("users_without_test"),
        F.sum(F.when((F.col("valid") == 0) & (F.col("test") == 0), 1).otherwise(0)).alias("users_without_valid_and_test"),
        F.min("n").alias("min_ratings_per_user"), F.expr("percentile_approx(n, 0.5)").alias("median_ratings_per_user"),
        F.max("n").alias("max_ratings_per_user"),
        F.min("train").alias("min_train_per_user"), F.expr("percentile_approx(train, 0.5)").alias("median_train_per_user"),
    ).first().asDict()

    train_users = split.where("split = 'train'").select("userId").distinct()
    train_items = split.where("split = 'train'").select("movieId").distinct()
    cold = {}
    for part in ("valid", "test"):
        p = split.where(F.col("split") == part)
        p_users, p_items = p.select("userId").distinct(), p.select("movieId").distinct()
        cold_users = p_users.join(train_users, "userId", "left_anti").count()
        cold_items = p_items.join(train_items, "movieId", "left_anti")
        cold_rows = p.join(cold_items, "movieId").count()
        n_users, n_items, n_rows = p_users.count(), p_items.count(), p.count()
        cold[part] = {
            "users": n_users, "cold_users": cold_users, "cold_user_share": cold_users / n_users,
            "items": n_items, "cold_items": cold_items.count(), "cold_item_share": cold_items.count() / n_items,
            "rows": n_rows, "rows_with_cold_item": cold_rows, "rows_with_cold_item_share": cold_rows / n_rows,
        }
    u["train_items"] = train_items.count()
    u["all_items"] = split.select("movieId").distinct().count()
    return u, cold


def main():
    cfg = load_config()
    spark = spark_session("hw07-prepare")
    ratings = (spark.read.option("header", True)
               .schema("userId INT, movieId INT, rating DOUBLE, timestamp LONG")
               .csv(path(cfg["data"]["ratings_csv"])))
    source_rows = ratings.count()
    s = cfg["split"]
    split = assign_split(ratings, s["train_share"], s["valid_share"])
    split.repartition("split").write.mode("overwrite").partitionBy("split").parquet(path(cfg["data"]["split_path"]))

    split = spark.read.parquet(path(cfg["data"]["split_path"])).cache()
    checks, by_part = split_checks(split, source_rows)
    users, cold = split_profile(split)

    # Пример частей одного пользователя: первый пользователь с минимальной историей.
    example_user = split.groupBy("userId").count().orderBy("count", "userId").first()["userId"]
    example = [r.asDict() for r in split.where(F.col("userId") == example_user)
               .orderBy("pos").select("userId", "movieId", "rating", "timestamp", "pos", "n", "split").collect()]

    profile = {
        "rounding_rule": s["rounding"],
        "rows_by_split": by_part,
        "row_share_by_split": {k: v / source_rows for k, v in by_part.items()},
        "users": users,
        "cold_start": cold,
        "checks": checks,
        "all_checks_ok": all(c["ok"] for c in checks.values()),
        "example_user": example,
    }
    write_json(RESULTS / "split_profile.json", profile)
    write_json(RESULTS / "environment.json", environment(spark))
    print({k: profile[k] for k in ("rows_by_split", "all_checks_ok")})
    assert profile["all_checks_ok"], checks


if __name__ == "__main__":
    main()
