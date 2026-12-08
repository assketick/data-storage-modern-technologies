import csv
import hashlib
import math
from pathlib import Path

import numpy as np
import pytest
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StructField, StructType

from kmeans import fit, init_centers, lloyd, merge_stats, partition_stats, predict, race_keys, to_blocks, uniform

SCHEMA = StructType([StructField("id", LongType()), StructField("features", VectorUDT())])
CONTROL = Path(__file__).parent / "data" / "control.csv"


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("hw05-tests").config("spark.ui.enabled", "false") \
        .config("spark.executor.processTreeMetrics.enabled", "false").getOrCreate()
    yield s
    s.stop()


def frame(spark, X, partitions=3):
    rows = [(i, Vectors.dense(x)) for i, x in enumerate(X)]
    return spark.createDataFrame(rows, SCHEMA).repartition(partitions, "id")


def run(spark, X, k, init="kmeans++", seed=1, partitions=3, max_iter=100, tol=1e-9):
    return fit(spark.sparkContext, frame(spark, X, partitions), k, init, seed, max_iter, tol)


def final_stats(X, centers):
    return partition_stats(np.asarray(X, dtype=float), np.asarray(centers))


def control_points():
    with CONTROL.open() as f:
        rows = list(csv.reader(f))[1:]
    return np.array([[float(v) for v in r[1:]] for r in rows])


def naive_assign(x, centers):
    best, best_d = 0, math.inf
    for j, c in enumerate(centers):
        d = sum((a - b) ** 2 for a, b in zip(x, c))
        if d < best_d:
            best, best_d = j, d
    return best, best_d


def naive_kmeans(X, centers, max_iter, tol):
    centers = [list(c) for c in centers]
    history = []
    for _ in range(max_iter):
        counts = [0] * len(centers)
        sums = [[0.0] * len(centers[0]) for _ in centers]
        wcss = 0.0
        for x in X:
            j, d = naive_assign(x, centers)
            counts[j] += 1
            wcss += d
            for i, v in enumerate(x):
                sums[j][i] += v
        new = [[s / counts[j] for s in sums[j]] for j in range(len(centers))]
        shift = max(math.dist(a, b) for a, b in zip(new, centers))
        history.append(wcss)
        centers = new
        if shift <= tol:
            break
    return centers, history


@pytest.mark.parametrize("init", ["random", "kmeans++"])
def test_1_one_obvious_cluster(spark, init):
    X = [[0, 0], [2, 0], [0, 2], [2, 2]]
    res = run(spark, X, 1, init)
    np.testing.assert_allclose(res["centers"], [[1.0, 1.0]], atol=1e-12)
    counts, _, costs = final_stats(X, res["centers"])
    assert counts.tolist() == [4]
    assert costs.sum() == pytest.approx(8.0, abs=1e-12)
    assert res["stop_reason"] == "tol"


@pytest.mark.parametrize("init", ["random", "kmeans++"])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_2_two_separated_clusters(spark, init, seed):
    square = np.array([[0, 0], [2, 0], [0, 2], [2, 2]], dtype=float)
    X = np.vstack([square, square + [100, 37]])
    res = run(spark, X, 2, init, seed)
    centers = sorted(res["centers"].tolist())
    np.testing.assert_allclose(centers, [[1.0, 1.0], [101.0, 38.0]], atol=1e-9)
    counts, _, costs = final_stats(X, res["centers"])
    assert counts.tolist() == [4, 4]
    assert costs.sum() == pytest.approx(16.0, abs=1e-9)


@pytest.mark.parametrize("init", ["random", "kmeans++"])
def test_3_identical_points(spark, init):
    X = np.tile([3.0, -1.0], (20, 1))
    res = run(spark, X, 3, init)
    np.testing.assert_allclose(res["centers"], np.tile([3.0, -1.0], (3, 1)), atol=1e-12)
    counts, _, costs = final_stats(X, res["centers"])
    assert counts.sum() == 20
    assert costs.sum() == 0.0
    assert res["stop_reason"] == "tol"


def test_4_empty_input(spark):
    with pytest.raises(ValueError, match="empty input"):
        fit(spark.sparkContext, spark.createDataFrame([], SCHEMA), 2, "random", 1, 10, 1e-4)


def test_5_cluster_without_points(spark):
    blocks, n = to_blocks(frame(spark, [[0.0], [1.0], [10.0]]))
    res = lloyd(spark.sparkContext, blocks, n, [[0.5], [1000.0]], 20, 1e-9)
    assert [h["empty_clusters"] for h in res["history"]] == [1] + [0] * (res["iterations"] - 1)
    np.testing.assert_allclose(res["centers"], [[0.5], [10.0]], atol=1e-12)
    wcss = [h["WCSS"] for h in res["history"]]
    assert all(b <= a + 1e-12 for a, b in zip(wcss, wcss[1:]))
    assert all(h["count_sum"] == 3 for h in res["history"])


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_6_non_finite_values_rejected(spark, bad):
    with pytest.raises(ValueError, match="NaN or infinite values in 1 rows"):
        run(spark, [[0.0, 0.0], [1.0, bad], [2.0, 2.0]], 2)


def test_7_local_equals_distributed_on_control_set(spark):
    X = control_points()
    assert 0 < len(X) <= 10_000 and X.shape[1] >= 8
    points = frame(spark, X, 5)
    blocks, n = to_blocks(points)
    start = init_centers(spark.sparkContext, blocks, n, 5, "kmeans++", 7)
    dist = lloyd(spark.sparkContext, blocks, n, start, 10, 1e-9)
    local_centers, local_wcss = naive_kmeans(X.tolist(), start.tolist(), 10, 1e-9)
    np.testing.assert_allclose(dist["centers"], local_centers, atol=1e-9)
    np.testing.assert_allclose([h["WCSS"] for h in dist["history"]], local_wcss, rtol=1e-10)
    got = {r["id"]: r["prediction"] for r in predict(points, dist["centers"]).collect()}
    expected = {i: naive_assign(x, local_centers)[0] for i, x in enumerate(X.tolist())}
    assert got == expected


@pytest.mark.parametrize("init", ["random", "kmeans++"])
def test_8_reproducible_for_same_seed(spark, init):
    X = control_points()[:2000]
    a = run(spark, X, 4, init, seed=42, partitions=3, tol=1e-6)
    b = run(spark, X, 4, init, seed=42, partitions=8, tol=1e-6)
    c = run(spark, X, 4, init, seed=43, partitions=3, tol=1e-6)
    assert np.array_equal(a["start_centers"], b["start_centers"])
    assert a["iterations"] == b["iterations"]
    np.testing.assert_allclose(a["centers"], b["centers"], atol=1e-9)
    assert not np.array_equal(a["start_centers"], c["start_centers"])


def test_control_set_checksum():
    expected = CONTROL.with_suffix(".sha256").read_text().split()[0]
    assert hashlib.sha256(CONTROL.read_bytes()).hexdigest() == expected


def test_partial_aggregates_by_hand():
    centers = np.array([[0.0, 0.0], [10.0, 0.0]])
    a = partition_stats(np.array([[1.0, 0.0], [9.0, 0.0]]), centers)
    b = partition_stats(np.array([[0.0, 2.0], [12.0, 1.0]]), centers)
    assert a[0].tolist() == [1, 1] and a[1].tolist() == [[1, 0], [9, 0]] and a[2].tolist() == [1, 1]
    assert b[0].tolist() == [1, 1] and b[1].tolist() == [[0, 2], [12, 1]] and b[2].tolist() == [4, 5]
    counts, sums, costs = merge_stats(a, b)
    assert counts.tolist() == [2, 2] and sums.tolist() == [[1, 2], [21, 1]] and costs.tolist() == [5, 6]
    assert (sums / counts[:, None]).tolist() == [[0.5, 1.0], [10.5, 0.5]]


def test_kmeans_pp_samples_proportionally_to_squared_distance():
    ids = np.arange(3)
    weights = np.array([0.0, 1.0, 3.0])
    wins = np.bincount([race_keys(uniform(ids, seed, 1), weights).argmin() for seed in range(4000)], minlength=3)
    assert wins[0] == 0
    assert wins[2] / 4000 == pytest.approx(0.75, abs=0.03)
