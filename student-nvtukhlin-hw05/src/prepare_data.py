import hashlib
import shutil
import time
from pathlib import Path

from pyspark.sql import functions as F

from common import RESULTS, feature_names, load_configs, resources, spark_session, write_csv, write_json

U_RANGE = 2**31


def uniform(salt, seed):
    return (F.pmod(F.xxhash64("id", F.lit(salt), F.lit(seed)), F.lit(U_RANGE)) + F.lit(0.5)) / F.lit(float(U_RANGE))


def normal(salt, seed):
    radius = F.sqrt(-2 * F.log(uniform(salt + ":radius", seed)))
    return radius * F.cos(2 * F.lit(3.141592653589793) * uniform(salt + ":angle", seed))


def pick(values):
    expr = None
    for name, value in values.items():
        cond = F.col("segment") == name
        expr = F.when(cond, F.lit(value)) if expr is None else expr.when(cond, F.lit(value))
    return expr


def generate(spark, data, rows):
    seed, segments = data["seed"], data["segments"]
    df = spark.range(0, rows, 1, data["partitions"]).withColumn("u", uniform("segment", seed))
    edge, segment = 0.0, None
    for s in segments:
        edge += s["weight"]
        cond = F.col("u") < edge
        segment = F.when(cond, F.lit(s["name"])) if segment is None else segment.when(cond, F.lit(s["name"]))
    df = df.withColumn("segment", segment.otherwise(F.lit("noise"))).drop("u")
    for i, f in enumerate(data["features"]):
        center = pick({s["name"]: float(s["center"][i]) for s in segments})
        spread = pick({s["name"]: float(s["spread"][i]) for s in segments})
        z = normal(f["name"], seed)
        value = F.exp(F.log(center) + spread * z) if f["kind"] == "log" else center + spread * z
        spread_out = F.lit(float(f["lo"])) + F.lit(float(f["hi"] - f["lo"])) * uniform(f["name"] + ":noise", seed)
        value = F.when(F.col("segment") == "noise", spread_out).otherwise(value)
        value = F.least(F.greatest(value, F.lit(float(f["lo"]))), F.lit(float(f["hi"])))
        df = df.withColumn(f["name"], F.round(value, 0 if f["integer"] else 6).cast("double"))
    for c in data["corruption"]:
        name = c["feature"]
        bad = {
            "null": F.lit(None).cast("double"),
            "nan": F.lit(float("nan")),
            "inf": F.lit(float("inf")),
            "outlier": F.col(name) * float(c.get("factor", 1)),
        }[c["kind"]]
        hit = uniform(f"corruption:{name}:{c['kind']}", seed) < c["share"]
        df = df.withColumn(name, F.when(hit, bad).otherwise(F.col(name)))
    return df


def is_inf(c):
    return F.coalesce(F.abs(F.col(c)) == float("inf"), F.lit(False))


def drop_infinite(df, features):
    bad = F.lit(False)
    for c in features:
        bad = bad | is_inf(c)
    return df.where(~bad)


def nan_to_null(df, features):
    return df.select("id", *[F.when(~F.isnan(c), F.col(c)).alias(c) for c in features])


def apply_rules(df, data, params):
    cols = []
    for f in data["features"]:
        p = params[f["name"]]
        x = F.coalesce(F.col(f["name"]), F.lit(p["median"]))
        x = F.least(F.greatest(x, F.lit(p["clip_low"])), F.lit(p["clip_high"]))
        cols.append((F.log1p(x) if f["kind"] == "log" else x).alias(f["name"]))
    return df.select("id", *cols)


def scale(df, data, params):
    return df.select("id", *[
        ((F.col(c) - F.lit(params[c]["mean"])) / F.lit(params[c]["std"])).alias(c) for c in feature_names(data)
    ])


def summary(df, features):
    aggs = []
    for c in features:
        aggs += [F.min(c).alias(f"{c}|min"), F.max(c).alias(f"{c}|max"), F.avg(c).alias(f"{c}|mean"), F.stddev_pop(c).alias(f"{c}|std")]
    row = df.agg(*aggs).first()
    return {c: {s: row[f"{c}|{s}"] for s in ["min", "mean", "max", "std"]} for c in features}


def fit_params(working, data):
    lo, hi = data["clip_quantiles"]
    params = {}
    for f in data["features"]:
        q = working.agg(F.expr(f"percentile({f['name']}, array({lo}, 0.5, {hi}))")).first()[0]
        params[f["name"]] = {"clip_low": q[0], "median": q[1], "clip_high": q[2]}
    stats = summary(apply_rules(working, data, params), feature_names(data))
    for c in params:
        params[c] |= {"mean": stats[c]["mean"], "std": stats[c]["std"]}
    return params


def write_control(control, features, path):
    tmp = Path(path).parent / "_control"
    control.select("id", *[F.format_string("%.6f", F.col(c)).alias(c) for c in features]) \
        .coalesce(1).sortWithinPartitions("id").write.mode("overwrite").option("header", True).csv(str(tmp))
    shutil.copyfile(next(tmp.glob("part-*.csv")), path)
    shutil.rmtree(tmp)
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    data, exp = load_configs()
    features = feature_names(data)
    paths, ctl = data["paths"], data["control"]
    spark = spark_session("hw05-prepare")

    t0 = time.perf_counter()
    raw = generate(spark, data, data["rows"])
    raw.write.mode("overwrite").parquet(paths["raw"])
    generate_seconds = time.perf_counter() - t0

    t0 = time.perf_counter()
    raw = spark.read.parquet(paths["raw"])
    quality = raw.agg(*[
        F.sum(cond.cast("long")).alias(f"{c}|{kind}")
        for c in features
        for kind, cond in {"null": F.col(c).isNull(), "nan": F.coalesce(F.isnan(c), F.lit(False)), "inf": is_inf(c)}.items()
    ]).first().asDict()
    is_control = F.pmod(F.xxhash64("id", F.lit("control"), F.lit(data["seed"])), F.lit(ctl["buckets"])) < ctl["take_buckets"]
    clean = nan_to_null(drop_infinite(raw, features), features)
    working = clean.where(~is_control).cache()
    control = clean.where(is_control)
    n_working, n_control = working.count(), control.count()
    assert n_working >= 1_000_000 and 0 < n_control <= ctl["max_rows"], (n_working, n_control)

    params = fit_params(working, data)
    clipped = working.agg(*[
        F.sum(((F.col(c) < params[c]["clip_low"]) | (F.col(c) > params[c]["clip_high"])).cast("long")).alias(c) for c in features
    ]).first().asDict()
    scale(apply_rules(working, data, params), data, params) \
        .repartition(data["partitions"], "id").write.mode("overwrite").parquet(paths["prepared"])
    raw.select("id", "segment").write.mode("overwrite").parquet(paths["truth"])
    control_sha = write_control(scale(apply_rules(control, data, params), data, params), features, ctl["path"])
    prepare_seconds = time.perf_counter() - t0

    prepared = spark.read.parquet(paths["prepared"])
    assert prepared.count() == n_working == prepared.select("id").distinct().count()
    assert prepared.where(" OR ".join(f"{c} IS NULL OR isnan({c}) OR abs({c}) = double('infinity')" for c in features)).count() == 0

    old_sha = Path(ctl["path"]).with_suffix(".sha256")
    matches = old_sha.read_text().split()[0] == control_sha if old_sha.exists() else None
    if matches is None:
        old_sha.write_text(f"{control_sha}  control.csv\n")
    write_json(RESULTS / "data_profile.json", {
        "schema_version": data["schema_version"],
        "seed": data["seed"],
        "rows_generated": data["rows"],
        "rows_dropped_infinite": data["rows"] - n_working - n_control,
        "rows_working": n_working,
        "rows_control": n_control,
        "dimension": len(features),
        "partitions": exp["partitions"],
        "control_sha256": control_sha,
        "control_matches_committed_sha256": matches,
        "generate_seconds": round(generate_seconds, 2),
        "prepare_seconds": round(prepare_seconds, 2),
        "bad_values_in_raw": {k: v for k, v in quality.items() if v},
        "clipped_values_in_working": clipped,
        "fitted_on_working_part": params,
        "summary_working_before_rules": summary(working, features),
        "summary_working_prepared": summary(prepared, features),
        "environment": resources(spark),
    })
    write_csv(RESULTS / "prepare_measurements.csv", [
        {"phase": "generate_raw", "seconds": round(generate_seconds, 3)},
        {"phase": "clean_and_scale", "seconds": round(prepare_seconds, 3)},
    ])
    print(f"working={n_working} control={n_control} sha256={control_sha} matches_committed={matches}")
    spark.stop()


if __name__ == "__main__":
    main()
