import time

from pyspark.sql import functions as F

from common import RESULTS, cluster_resources, load_config, spark_session, write_json


def unit_hash(name):
    return F.pmod(F.xxhash64("id", F.lit(name)), F.lit(1_000_000)) / F.lit(1_000_000.0)


def generate(spark, rows, partitions, salts):
    data = spark.range(rows).repartition(partitions)
    for name in salts:
        data = data.withColumn(name, unit_hash(name))
    score = 2 * F.col("x1") - 1.3 * F.col("x2") + F.sin(6 * F.col("x3"))
    score += 0.8 * F.col("x4") * F.col("x5") + 0.4 * (F.col("noise") - 0.5)
    return data.withColumn("label", (score > 0.7).cast("double")).drop("noise")


def assign_split(df, salt, buckets):
    bucket = F.pmod(F.xxhash64("id", F.lit(salt)), F.lit(100)).cast("int")
    df = df.withColumn("split_bucket", bucket)
    split = None
    for name, (lo, hi) in buckets.items():
        cond = (F.col("split_bucket") >= lo) & (F.col("split_bucket") < hi)
        split = F.when(cond, F.lit(name)) if split is None else split.when(cond, F.lit(name))
    return df.withColumn("split", split)


def profile(df):
    per_split = (
        df.groupBy("split")
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct("id").alias("distinct_ids"),
            F.avg("label").alias("positive_share"),
            F.min("split_bucket").alias("min_bucket"),
            F.max("split_bucket").alias("max_bucket"),
        )
        .orderBy("min_bucket")
        .collect()
    )
    total = df.agg(F.count("*").alias("rows"), F.countDistinct("id").alias("ids")).first()
    return {
        "splits": [r.asDict() for r in per_split],
        "total_rows": total["rows"],
        "total_distinct_ids": total["ids"],
        "ids_in_more_than_one_split": total["rows"] - total["ids"],
        "null_splits": df.where(F.col("split").isNull()).count(),
    }


def main():
    cfg = load_config()
    d = cfg["data"]
    spark = spark_session("hw06-prepare")
    t0 = time.perf_counter()
    df = assign_split(generate(spark, d["rows"], d["generation_partitions"], d["feature_salts"]), d["split_salt"], d["split_buckets"])
    df.write.mode("overwrite").partitionBy("split").parquet(d["path"])
    write_seconds = time.perf_counter() - t0
    stored = spark.read.parquet(d["path"])
    prof = profile(stored)
    assert prof["total_rows"] == d["rows"], prof
    assert prof["ids_in_more_than_one_split"] == 0, prof
    assert prof["null_splits"] == 0, prof
    write_json(RESULTS / "data_profile.json", {
        "schema_version": cfg["schema_version"],
        "schema": stored.schema.simpleString(),
        "path": d["path"],
        "generator": {k: d[k] for k in ["rows", "hash_function", "feature_salts", "split_salt", "label_rule", "split_buckets"]},
        "features": d["features"],
        "generate_and_write_seconds": round(write_seconds, 2),
        **prof,
    })
    write_json(RESULTS / "environment.json", cluster_resources(spark))
    for s in prof["splits"]:
        print(f"{s['split']:>5}: rows={s['rows']} distinct_ids={s['distinct_ids']} positive_share={s['positive_share']:.4f}")
    spark.stop()


if __name__ == "__main__":
    main()
