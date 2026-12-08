import json
import math
import time

from pyspark.ml.classification import LogisticRegression

from common import (MODELS, RESULTS, cache_split, drop_measurements, load_config, load_split, read_json,
                    record_measurement, spark_session, test_fingerprint, with_features, write_csv, write_json)
from evaluate import choose_threshold, evaluate, with_p1


def main():
    cfg = load_config()
    c, features, parts = cfg["spark_lr"], cfg["data"]["features"], cfg["data"]["train_partitions"]
    sgd = read_json(MODELS / "sgd.json")
    reg = sgd["params"]["reg_param"]
    spark = spark_session("hw06-spark-logreg")

    train, n_train = cache_split(with_features(load_split(spark, cfg, "train"), cfg), parts)
    valid, _ = cache_split(with_features(load_split(spark, cfg, "valid"), cfg), parts)
    test, n_test = cache_split(with_features(load_split(spark, cfg, "test"), cfg), parts)

    lr = LogisticRegression(featuresCol="features", labelCol="label", regParam=reg, elasticNetParam=c["elastic_net"],
                            maxIter=c["max_iter"], tol=c["tol"], standardization=c["standardization"])
    drop_measurements("spark_lr")
    cid = f"regParam={reg}"
    record_measurement("spark_lr", "tune", cid, 0, 0.0, n_train, parts, "regParam taken from own SGD selection, no own grid")
    for rep in range(1, cfg["timing_repeats"] + 1):
        t0 = time.perf_counter()
        model = lr.fit(train)
        record_measurement("spark_lr", "fit", cid, rep, time.perf_counter() - t0, n_train, parts,
                           f"iterations={model.summary.totalIterations}")
        t0 = time.perf_counter()
        pred = with_p1(model.transform(test)).select("id", "label", "p1").cache()
        pred.count()
        record_measurement("spark_lr", "predict", cid, rep, time.perf_counter() - t0, n_test, parts)
        if rep < cfg["timing_repeats"]:
            pred.unpersist()

    coef = model.coefficients.toArray().tolist()
    assert all(math.isfinite(v) for v in coef + [model.intercept])
    valid_pred = with_p1(model.transform(valid)).select("id", "label", "p1").cache()
    threshold, sweep = choose_threshold(valid_pred)
    valid_metrics = evaluate(valid_pred, threshold)
    test_metrics = evaluate(pred, threshold)
    write_csv(RESULTS / "threshold_sweep_spark_lr_valid.csv", sweep)

    rows = []
    for i, f in enumerate(features):
        a, b = sgd["coefficients"][f], coef[i]
        rows.append({"feature": f, "own_sgd": a, "spark_lr": b, "same_sign": (a > 0) == (b > 0),
                     "abs_diff": abs(a - b), "rel_diff": abs(a - b) / abs(b) if b else None})
    rows.append({"feature": "intercept", "own_sgd": sgd["intercept"], "spark_lr": model.intercept,
                 "same_sign": (sgd["intercept"] > 0) == (model.intercept > 0),
                 "abs_diff": abs(sgd["intercept"] - model.intercept),
                 "rel_diff": abs(sgd["intercept"] - model.intercept) / abs(model.intercept)})
    a = [sgd["coefficients"][f] for f in features]
    cosine = sum(x * y for x, y in zip(a, coef)) / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in coef)))
    write_csv(RESULTS / "lr_coefficients_comparison.csv", rows)

    write_json(MODELS / "spark_lr.json", {
        "model": "spark_ml_logistic_regression",
        "params": {"regParam": reg, "elasticNetParam": c["elastic_net"], "maxIter": c["max_iter"], "tol": c["tol"],
                   "standardization": c["standardization"], "iterations": model.summary.totalIterations},
        "coefficients": dict(zip(features, coef)),
        "intercept": model.intercept,
        "objective_history_tail": model.summary.objectiveHistory[-5:],
        "coefficient_cosine_with_own_sgd": cosine,
        "valid": valid_metrics,
        "test": test_metrics,
        "test_fingerprint": test_fingerprint(pred),
    })
    print(json.dumps({"cosine": cosine, "coefficients": rows, "test": test_metrics}, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
