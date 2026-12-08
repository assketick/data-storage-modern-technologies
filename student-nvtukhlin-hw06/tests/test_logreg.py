import numpy as np
import pytest
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from distributed_logreg import (NonFiniteError, check_finite, eval_sums, gradient_from_sums, init_params, merge_eval,
                                merge_sums, objective, partial_sums, pr_auc_from_hist, sgd_step, stable_sigmoid)
from prepare_data import assign_split, generate

BUCKETS = {"train": [0, 70], "valid": [70, 85], "test": [85, 100]}
SALTS = ["x1", "x2", "x3", "x4", "x5", "noise"]


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("hw06-tests").config("spark.eventLog.enabled", "false").getOrCreate()
    yield s
    s.stop()


def toy(n=200, d=4, seed=0):
    rng = np.random.default_rng(seed)
    X = rng.normal(size=(n, d))
    y = (X @ np.array([1.5, -2.0, 0.5, 0.0][:d]) + 0.3 + rng.normal(scale=0.5, size=n) > 0).astype(float)
    return X, y


def test_sigmoid_large_arguments():
    z = np.array([-1000.0, -745.0, -40.0, 0.0, 40.0, 745.0, 1000.0])
    with np.errstate(over="raise", invalid="raise", divide="raise"):
        p = stable_sigmoid(z)
    assert np.all(np.isfinite(p))
    assert p[0] == 0.0 and p[-1] == 1.0
    assert p[3] == 0.5
    assert abs(p[2] - 4.248354255291589e-18) < 1e-30
    assert abs(p[4] - 1.0) < 1e-15
    assert np.all(np.diff(p) >= 0)


def test_gradient_matches_finite_differences():
    X, y = toy()
    w, b = np.array([0.3, -0.2, 0.1, 0.05]), -0.1
    reg = 0.01
    grad_w, grad_b, _, obj = gradient_from_sums(partial_sums(X, y, w, b), w, reg)
    assert abs(obj - objective(X, y, w, b, reg)) < 1e-12
    h = 1e-6
    num_w = np.array([(objective(X, y, w + h * e, b, reg) - objective(X, y, w - h * e, b, reg)) / (2 * h) for e in np.eye(4)])
    num_b = (objective(X, y, w, b + h, reg) - objective(X, y, w, b - h, reg)) / (2 * h)
    np.testing.assert_allclose(grad_w, num_w, rtol=1e-6, atol=1e-8)
    assert abs(grad_b - num_b) < 1e-8


def test_one_step_reduces_loss():
    X, y = toy()
    w, b = init_params(4, seed=1, std=0.01)
    reg = 0.01
    before = objective(X, y, w, b, reg)
    w2, b2, _, obj_before, _ = sgd_step(w, b, partial_sums(X, y, w, b), lr=0.5, reg=reg)
    assert abs(obj_before - before) < 1e-12
    assert objective(X, y, w2, b2, reg) < before - 1e-3


def test_merged_partition_sums_equal_batch(spark):
    X, y = toy(n=1000)
    w, b = np.array([0.2, -0.4, 0.3, 0.1]), 0.05
    batch = partial_sums(X, y, w, b)
    blocks = [(X[i::7], y[i::7]) for i in range(7)]
    rdd = spark.sparkContext.parallelize(blocks, 7)
    bc = spark.sparkContext.broadcast((w, b))
    merged = rdd.map(lambda blk: partial_sums(blk[0], blk[1], *bc.value)).treeReduce(merge_sums)
    np.testing.assert_allclose(merged[0], batch[0], rtol=1e-12)
    assert abs(merged[1] - batch[1]) < 1e-9
    assert abs(merged[2] - batch[2]) < 1e-9
    assert merged[3] == batch[3] == 1000


def test_split_and_init_reproducible(spark):
    a = assign_split(generate(spark, 20000, 3, SALTS), "split", BUCKETS).select("id", "x1", "label", "split")
    b = assign_split(generate(spark, 20000, 11, SALTS), "split", BUCKETS).select("id", "x1", "label", "split")
    assert a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0
    w1, b1 = init_params(5, 20261206, 0.01)
    w2, b2 = init_params(5, 20261206, 0.01)
    assert np.array_equal(w1, w2) and b1 == b2 == 0.0
    assert not np.array_equal(w1, init_params(5, 7, 0.01)[0])


def test_splits_do_not_overlap(spark):
    df = assign_split(generate(spark, 50000, 4, SALTS), "split", BUCKETS).cache()
    assert df.where(F.col("split").isNull()).count() == 0
    ids = {s: df.where(F.col("split") == s).select("id") for s in BUCKETS}
    for x, y in [("train", "valid"), ("train", "test"), ("valid", "test")]:
        assert ids[x].join(ids[y], "id").count() == 0
    counts = {r["split"]: r["count"] for r in df.groupBy("split").count().collect()}
    assert sum(counts.values()) == 50000
    assert abs(counts["train"] / 50000 - 0.70) < 0.01


def test_non_finite_parameters_stop_run():
    with pytest.raises(NonFiniteError) as e:
        check_finite(3, np.array([1.0, np.inf]), 0.0, {"train_loss": 0.5}, 1.0, 0.0)
    assert e.value.diagnostics["non_finite_w_indices"] == [1]
    with pytest.raises(NonFiniteError):
        check_finite(3, np.array([1.0, 2.0]), 0.0, {"validation_loss": float("nan")}, 1.0, 0.0)


def test_binned_pr_auc_matches_spark(spark):
    X, y = toy(n=20000, seed=3)
    w, b = np.array([1.5, -2.0, 0.5, 0.0]), 0.3
    parts = [eval_sums(X[i::4], y[i::4], w, b, 10000) for i in range(4)]
    loss_sum, n, pos, neg = parts[0]
    for p in parts[1:]:
        loss_sum, n, pos, neg = merge_eval((loss_sum, n, pos, neg), p)
    ours = pr_auc_from_hist(pos, neg)
    p1 = stable_sigmoid(X @ w + b)
    df = spark.createDataFrame([(float(a), float(c)) for a, c in zip(p1, y)], ["p1", "label"])
    ref = BinaryClassificationEvaluator(rawPredictionCol="p1", labelCol="label", metricName="areaUnderPR", numBins=0).evaluate(df)
    assert abs(ours - ref) < 2e-3
