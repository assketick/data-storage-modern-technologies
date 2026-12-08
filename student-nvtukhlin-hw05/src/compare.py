import argparse
import statistics
import time

import numpy as np
from pyspark.ml.clustering import KMeans
from pyspark.mllib.clustering import KMeans as RDDKMeans, KMeansModel as RDDKMeansModel
from pyspark.mllib.linalg import Vectors

from common import RESULTS, load_configs, load_points, peak_memory, read_csv, read_json, resources, spark_session, write_csv, write_json
from experiments import silhouette, silhouette_sample
from kmeans import fit, init_centers, lloyd, predict, stats_for, to_blocks

TITLES = {"own": "PySpark без MLlib", "mllib": "Spark MLlib"}


def materialize(df):
    df.write.format("noop").mode("overwrite").save()


def measure(impl):
    data, exp = load_configs()
    km, cmp_cfg = exp["kmeans"], exp["compare"]
    k = read_json(RESULTS / "selected.json")["k"]
    spark = spark_session(f"hw05-compare-{impl}")
    t0 = time.perf_counter()
    points, n = load_points(spark, data, exp)
    load_seconds = time.perf_counter() - t0

    def one(seed):
        t0 = time.perf_counter()
        if impl == "own":
            res = fit(spark.sparkContext, points, k, "kmeans++", seed, km["max_iter"], km["tol"], km["wcss_rtol"])
            fit_seconds = time.perf_counter() - t0
            centers, iterations = res["centers"], res["iterations"]
            extra = {"convert_seconds": res["convert_seconds"], "init_seconds": res["init_seconds"], "loop_seconds": res["loop_seconds"]}
            t0 = time.perf_counter()
            materialize(predict(points, centers))
        else:
            model = KMeans(k=k, seed=seed, maxIter=km["max_iter"], tol=km["tol"], featuresCol="features",
                           predictionCol="prediction").fit(points)
            fit_seconds = time.perf_counter() - t0
            centers, iterations, extra = np.array(model.clusterCenters()), model.summary.numIter, {}
            t0 = time.perf_counter()
            materialize(model.transform(points).select("id", "prediction"))
        assign_seconds = time.perf_counter() - t0
        times = {"fit_seconds": fit_seconds, "assign_seconds": assign_seconds} | extra
        return {"iterations": iterations, "centers": centers.tolist(), **{a: round(b, 4) for a, b in times.items()}}

    plan = [("warmup", cmp_cfg["seeds"][0], 0)]
    plan += [("measured", s, r) for r in range(1, cmp_cfg["repeats"] + 1) for s in cmp_cfg["seeds"]]
    runs = []
    for kind, seed, repeat in plan:
        row = {"implementation": impl, "run_kind": kind, "seed": seed, "repeat": repeat, **one(seed)}
        runs.append(row)
        print({a: b for a, b in row.items() if a != "centers"}, flush=True)
    write_json(RESULTS / f"compare_{impl}.json", {
        "implementation": impl, "n": n, "d": len(data["features"]), "k": k, "partitions": points.rdd.getNumPartitions(),
        "max_iter": km["max_iter"], "tol": km["tol"], "load_seconds": round(load_seconds, 3),
        "resources": resources(spark), "peak_memory": peak_memory(spark), "runs": runs,
    })
    spark.stop()


def quality():
    data, exp = load_configs()
    km = exp["kmeans"]
    spark = spark_session("hw05-compare-quality")
    sc = spark.sparkContext
    points, _ = load_points(spark, data, exp)
    blocks, n = to_blocks(points)
    sample, n_sample = silhouette_sample(points, exp["silhouette"])
    parts = {impl: read_json(RESULTS / f"compare_{impl}.json") for impl in TITLES}
    raw, cache = [], {}
    for impl, p in parts.items():
        common = {key: p[key] for key in ["n", "d", "k", "partitions", "max_iter", "tol"]}
        raw.append({"implementation": impl, "run_kind": "prepare", **common, "load_seconds": p["load_seconds"]})
        for r in p["runs"]:
            centers = r.pop("centers")
            key = (impl, tuple(np.round(np.array(sorted(centers)), 9).ravel()))
            if key not in cache:
                cache[key] = (float(stats_for(sc, blocks, np.array(centers))[2].sum()), silhouette(sample, centers))
            raw.append({**r, **common, "wcss": cache[key][0], "silhouette": cache[key][1]})
    for phase in read_csv(RESULTS / "prepare_measurements.csv"):
        raw.append({"implementation": "both", "run_kind": phase["phase"], "load_seconds": phase["seconds"]})
    write_csv(RESULTS / "raw_measurements.csv", raw)

    vectors = blocks.flatMap(lambda b: [Vectors.dense(x) for x in b[1]]).cache()
    vectors.count()
    k, same = parts["own"]["k"], []
    for seed in exp["compare"]["seeds"]:
        start = init_centers(sc, blocks, n, k, "kmeans++", seed)
        own = lloyd(sc, blocks, n, start, km["max_iter"], km["tol"], km["wcss_rtol"])
        model = RDDKMeans.train(vectors, k, maxIterations=km["max_iter"], epsilon=km["tol"],
                                initialModel=RDDKMeansModel([Vectors.dense(c) for c in start]))
        other = np.array([c.tolist() if hasattr(c, "tolist") else list(c) for c in model.clusterCenters])
        wcss_own, wcss_other = (float(stats_for(sc, blocks, c)[2].sum()) for c in (own["centers"], other))
        same.append({"seed": seed, "own_iterations": own["iterations"], "wcss_own": wcss_own, "wcss_mllib": wcss_other,
                     "wcss_rel_diff": abs(wcss_own - wcss_other) / wcss_other,
                     "max_center_coordinate_diff": float(np.abs(own["centers"] - other).max())})
        print(same[-1], flush=True)
    write_csv(RESULTS / "same_start_centers.csv", same)
    vectors.unpersist()

    own = {int(r["seed"]): r for r in read_csv(RESULTS / "init_study.csv") if r["init"] == "kmeans++"}
    own |= {r["seed"]: r for r in raw if r["implementation"] == "own" and r["run_kind"] == "measured"}
    quality_by_seed = []
    for seed in sorted(own):
        model = KMeans(k=k, seed=seed, maxIter=km["max_iter"], tol=km["tol"]).fit(points)
        wcss = float(stats_for(sc, blocks, np.array(model.clusterCenters()))[2].sum())
        quality_by_seed.append({"seed": seed, "own_wcss": float(own[seed]["wcss"]), "own_iterations": int(own[seed]["iterations"]),
                                "mllib_wcss": wcss, "mllib_iterations": model.summary.numIter})
    write_csv(RESULTS / "quality_by_seed.csv", quality_by_seed)

    truth = spark.read.parquet(data["paths"]["truth"])
    elbow = read_csv(RESULTS / "elbow_runs.csv")
    neighbours = {}
    for near in (k - 1, k + 1):
        best = min((r for r in elbow if int(r["k"]) == near), key=lambda r: float(r["wcss"]))
        res = fit(sc, points, near, best["init"], int(best["seed"]), km["max_iter"], km["tol"], km["wcss_rtol"], (blocks, n))
        cross = [{} for _ in range(near)]
        for r in predict(points, res["centers"]).join(truth, "id").groupBy("prediction", "segment").count().collect():
            cross[r["prediction"]][r["segment"]] = r["count"]
        neighbours[f"k={near}"] = {"seed": int(best["seed"]), "wcss": float(best["wcss"]), "clusters_by_true_segment": cross}
    write_json(RESULTS / "neighbour_k.json", neighbours)
    spark.stop()
    summarize(parts, raw, n_sample)


def summarize(parts, raw, n_sample):
    out = {"silhouette_rows": n_sample, "implementations": {}}
    lines = ["| Реализация | N | d | k | Разделы | Итерации | WCSS | Силуэт | Обучение, с | Назначение, с | Пиковая память |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    for impl, p in parts.items():
        rows = [r for r in raw if r["implementation"] == impl and r["run_kind"] == "measured"]

        def med(key):
            return statistics.median(r[key] for r in rows)

        def rng(key):
            return min(r[key] for r in rows), max(r[key] for r in rows)

        mem = p["peak_memory"]
        total = [m["jvm_rss_mb"] + m["python_rss_mb"] for m in mem]
        s = {"measured_runs": len(rows), "seeds": sorted({r["seed"] for r in rows}), "load_seconds": p["load_seconds"],
             "peak_memory": mem, "peak_rss_per_executor_mb": total, "resources": p["resources"]}
        for key in ["iterations", "wcss", "silhouette", "fit_seconds", "assign_seconds"]:
            s[key] = {"median": med(key), "min": rng(key)[0], "max": rng(key)[1]}
        if impl == "own":
            s |= {key: med(key) for key in ["convert_seconds", "init_seconds", "loop_seconds"]}
        s["fit_seconds_per_iteration"] = statistics.median(r["fit_seconds"] / r["iterations"] for r in rows)
        out["implementations"][impl] = s
        lines.append(f"| {TITLES[impl]} | {p['n']} | {p['d']} | {p['k']} | {p['partitions']} | "
                     f"{s['iterations']['median']:g} ({s['iterations']['min']}–{s['iterations']['max']}) | "
                     f"{s['wcss']['median']:.0f} ({s['wcss']['min']:.0f}–{s['wcss']['max']:.0f}) | {s['silhouette']['median']:.4f} | "
                     f"{s['fit_seconds']['median']:.2f} ({s['fit_seconds']['min']:.2f}–{s['fit_seconds']['max']:.2f}) | "
                     f"{s['assign_seconds']['median']:.2f} | {max(total):.0f} МБ на исполнитель |")
    write_json(RESULTS / "comparison.json", out)
    (RESULTS / "comparison.md").write_text("Медиана (минимум–максимум) по измеряемым запускам.\n\n" + "\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=["own", "mllib", "quality"])
    step = parser.parse_args().step
    quality() if step == "quality" else measure(step)
