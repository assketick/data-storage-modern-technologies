import argparse
import heapq
import time

import numpy as np
from pyspark.ml.functions import vector_to_array

from common import RESULTS, feature_names, load_configs, load_points, read_json, resources, spark_session, write_csv, write_json

INIT_METHODS = ("random", "kmeans++")


class KMeansError(RuntimeError):
    def __init__(self, message, centers=None):
        super().__init__(message)
        self.centers = centers


def mix64(x):
    x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return x ^ (x >> np.uint64(31))


def uniform(ids, seed, stream):
    golden = np.uint64(0x9E3779B97F4A7C15)
    key = mix64(np.array([seed], dtype=np.uint64) * golden + np.uint64(stream + 1))
    h = mix64(mix64(ids.astype(np.uint64) + golden) ^ key)
    return ((h >> np.uint64(11)).astype(float) + 0.5) / 2.0**53


def assign(X, centers):
    d2 = np.empty((X.shape[0], len(centers)))
    for j, c in enumerate(centers):
        diff = X - c
        d2[:, j] = np.einsum("ij,ij->i", diff, diff)
    labels = d2.argmin(axis=1)
    return labels, d2[np.arange(X.shape[0]), labels]


def partition_stats(X, centers):
    k, d = centers.shape
    labels, d2 = assign(X, centers)
    counts = np.bincount(labels, minlength=k)
    sums = np.column_stack([np.bincount(labels, weights=X[:, j], minlength=k) for j in range(d)])
    costs = np.bincount(labels, weights=d2, minlength=k)
    return counts, sums, costs


def merge_stats(a, b):
    return a[0] + b[0], a[1] + b[1], a[2] + b[2]


def reduce_to_one(rdd, merge):
    out = rdd.map(lambda state: (0, state)).reduceByKey(merge, 1).collect()
    return out[0][1] if out else None


def to_blocks(points):
    def part(rows):
        ids, xs = [], []
        for r in rows:
            ids.append(r[0])
            xs.append(r[1])
        if ids:
            yield np.array(ids, dtype=np.int64), np.array(xs, dtype=float)

    blocks = points.select("id", vector_to_array("features")).rdd.mapPartitions(part).cache()
    state = reduce_to_one(
        blocks.map(lambda b: (len(b[0]), int((~np.isfinite(b[1])).any(axis=1).sum()), {b[1].shape[1]})),
        lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] | b[2]),
    )
    if state is None:
        raise ValueError("empty input: no points to cluster")
    n, bad, dims = state
    if bad:
        raise ValueError(f"features contain NaN or infinite values in {bad} rows")
    if len(dims) != 1:
        raise ValueError(f"points have different dimensions: {sorted(dims)}")
    return blocks, n


def smallest(keys, ids, X, m):
    order = np.lexsort((ids, keys))[:m]
    return [(float(keys[i]), int(ids[i]), X[i].tolist()) for i in order]


def top_points(blocks, score, m):
    best = reduce_to_one(
        blocks.map(lambda b: smallest(score(b[0], b[1]), b[0], b[1], m)),
        lambda a, b: heapq.nsmallest(m, a + b),
    )
    return best


def race_keys(u, weights):
    with np.errstate(divide="ignore"):
        return np.where(weights > 0, -np.log(u) / weights, np.inf)


def init_centers(sc, blocks, n, k, method, seed):
    if method not in INIT_METHODS:
        raise ValueError(f"unknown init {method}")
    if not 1 <= k <= n:
        raise ValueError(f"k must be in [1, {n}], got {k}")
    if method == "random":
        return np.array([x for _, _, x in top_points(blocks, lambda ids, X: uniform(ids, seed, 0), k)])
    centers = np.array([top_points(blocks, lambda ids, X: uniform(ids, seed, 0), 1)[0][2]])
    for r in range(1, k):
        bc = sc.broadcast(centers)
        key, _, x = top_points(blocks, lambda ids, X: race_keys(uniform(ids, seed, r), assign(X, bc.value)[1]), 1)[0]
        bc.unpersist()
        centers = np.vstack([centers, x])
    return centers


def stats_for(sc, blocks, centers):
    bc = sc.broadcast(centers)
    stats = reduce_to_one(blocks.map(lambda b: partition_stats(b[1], bc.value)), merge_stats)
    bc.unpersist()
    return stats


def farthest_points(sc, blocks, centers, m):
    bc = sc.broadcast(centers)
    found = top_points(blocks, lambda ids, X: -assign(X, bc.value)[1], m)
    bc.unpersist()
    return [(-key, x) for key, _, x in found]


def lloyd(sc, blocks, n, centers, max_iter, tol, wcss_rtol=1e-9):
    centers = np.array(centers, dtype=float)
    history, previous, stop_reason = [], None, "max_iter"
    t0 = time.perf_counter()
    for it in range(1, max_iter + 1):
        counts, sums, costs = stats_for(sc, blocks, centers)
        wcss = float(costs.sum())
        if counts.sum() != n:
            raise KMeansError(f"iteration {it}: {counts.sum()} points assigned, expected {n}", centers)
        if previous is not None and wcss > previous * (1 + wcss_rtol) + 1e-12:
            raise KMeansError(f"iteration {it}: WCSS grew from {previous} to {wcss}", centers)
        new = centers.copy()
        filled = counts > 0
        new[filled] = sums[filled] / counts[filled, None]
        empty = np.where(~filled)[0]
        if len(empty):
            for slot, (dist, x) in zip(empty, farthest_points(sc, blocks, centers, len(empty))):
                if dist > 0:
                    new[slot] = x
        if not np.isfinite(new).all():
            raise KMeansError(f"iteration {it}: non-finite centers", centers)
        shift = float(np.sqrt(((new - centers) ** 2).sum(axis=1)).max())
        history.append({
            "iteration": it, "WCSS": wcss, "center_shift": shift,
            "elapsed_seconds": round(time.perf_counter() - t0, 4),
            "count_sum": int(counts.sum()), "empty_clusters": int(len(empty)),
        })
        centers, previous = new, wcss
        if shift <= tol:
            stop_reason = "tol"
            break
    return {"centers": centers, "history": history, "stop_reason": stop_reason, "iterations": len(history)}


def fit(sc, points, k, init, seed, max_iter, tol, wcss_rtol=1e-9, blocks=None):
    t0 = time.perf_counter()
    own = blocks is None
    cached, n = to_blocks(points) if own else blocks
    t1 = time.perf_counter()
    start = init_centers(sc, cached, n, k, init, seed)
    t2 = time.perf_counter()
    res = lloyd(sc, cached, n, start, max_iter, tol, wcss_rtol)
    t3 = time.perf_counter()
    if own:
        cached.unpersist()
    return res | {"start_centers": start, "n": n, "convert_seconds": t1 - t0, "init_seconds": t2 - t1,
                  "loop_seconds": t3 - t2, "seconds": t3 - t0}


def predict(points, centers):
    sc = points.sparkSession.sparkContext
    bc = sc.broadcast(np.asarray(centers, dtype=float))

    def part(rows):
        rows = list(rows)
        if rows:
            labels, _ = assign(np.array([r[1] for r in rows], dtype=float), bc.value)
            for r, label in zip(rows, labels):
                yield r[0], int(label)

    rdd = points.select("id", vector_to_array("features")).rdd.mapPartitions(part)
    return points.sparkSession.createDataFrame(rdd, "id bigint, prediction int")


def to_original_units(centers, data, params):
    out = []
    for c in centers:
        row = {}
        for f, z in zip(data["features"], c):
            x = z * params[f["name"]]["std"] + params[f["name"]]["mean"]
            row[f["name"]] = float(np.expm1(x) if f["kind"] == "log" else x)
        out.append(row)
    return out


def main():
    data, exp = load_configs()
    selected = read_json(RESULTS / "selected.json")
    parser = argparse.ArgumentParser()
    parser.add_argument("--k", type=int, default=selected["k"])
    parser.add_argument("--seed", type=int, default=selected["seed"])
    parser.add_argument("--init", choices=INIT_METHODS, default="kmeans++")
    args = parser.parse_args()
    km = exp["kmeans"]
    spark = spark_session("hw05-kmeans-main")
    sc = spark.sparkContext
    points, _ = load_points(spark, data, exp)
    blocks = to_blocks(points)
    try:
        res = fit(sc, points, args.k, args.init, args.seed, km["max_iter"], km["tol"], km["wcss_rtol"], blocks)
    except KMeansError as e:
        write_json(RESULTS / "failed_run.json", {"error": str(e), "centers": np.asarray(e.centers).tolist()})
        raise
    write_csv(RESULTS / "history.csv", res["history"])
    counts, _, costs = stats_for(sc, blocks[0], res["centers"])
    predict(points, res["centers"]).write.mode("overwrite").parquet(data["paths"]["predictions"])
    labels = spark.read.parquet(data["paths"]["predictions"])
    truth = spark.read.parquet(data["paths"]["truth"])
    cross = {}
    for r in labels.join(truth, "id").groupBy("prediction", "segment").count().collect():
        cross.setdefault(str(r["prediction"]), {})[r["segment"]] = r["count"]
    params = read_json(RESULTS / "data_profile.json")["fitted_on_working_part"]
    write_json(RESULTS / "centers.json", {
        "k": args.k, "init": args.init, "seed": args.seed, "max_iter": km["max_iter"], "tol": km["tol"],
        "n": res["n"], "d": len(feature_names(data)), "partitions": exp["partitions"],
        "iterations": res["iterations"], "stop_reason": res["stop_reason"],
        "wcss_final_centers": float(costs.sum()),
        "features": feature_names(data),
        "centers_scaled": res["centers"].tolist(),
        "start_centers_scaled": res["start_centers"].tolist(),
        "centers_original_units": to_original_units(res["centers"], data, params),
        "counts": counts.tolist(),
        "cluster_wcss": costs.tolist(),
        "cluster_rms_radius": np.sqrt(costs / np.maximum(counts, 1)).tolist(),
        "clusters_by_true_segment": cross,
        "environment": resources(spark),
    })
    print(f"k={args.k} init={args.init} seed={args.seed} n={res['n']} iterations={res['iterations']} "
          f"stop={res['stop_reason']} WCSS={costs.sum():.3f} counts={counts.tolist()}")
    spark.stop()


if __name__ == "__main__":
    main()
