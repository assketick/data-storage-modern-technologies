import itertools
import statistics

import numpy as np
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import functions as F

from common import RESULTS, load_configs, load_points, spark_session, write_csv, write_json
from kmeans import assign, fit, predict, reduce_to_one, stats_for, to_blocks

BLUE, ORANGE, INK, MUTED, GRID = "#2a78d6", "#eb6834", "#191919", "#666666", "#e6e6e6"


def silhouette_sample(points, cfg):
    bucket = F.pmod(F.xxhash64("id", F.lit(cfg["salt"])), F.lit(100))
    sample = points.where(bucket < cfg["percent"]).cache()
    return sample, sample.count()


def silhouette(sample, centers):
    labelled = sample.join(predict(sample, centers), "id")
    return ClusteringEvaluator(featuresCol="features", predictionCol="prediction", metricName="silhouette",
                               distanceMeasure="squaredEuclidean").evaluate(labelled)


def adjusted_rand(table):
    table = np.asarray(table, dtype=float)

    def pairs(x):
        return float((x * (x - 1) / 2).sum())

    rows, cols, total = pairs(table.sum(axis=1)), pairs(table.sum(axis=0)), table.sum()
    expected = rows * cols / (total * (total - 1) / 2)
    top = (rows + cols) / 2
    return 1.0 if top == expected else (pairs(table) - expected) / (top - expected)


def pairwise_ari(sc, blocks, centers_list):
    k = len(centers_list[0])
    combos = list(itertools.combinations(range(len(centers_list)), 2))
    bc = sc.broadcast(centers_list)

    def tables(block):
        labels = [assign(block[1], c)[0] for c in bc.value]
        return np.array([np.bincount(labels[a] * k + labels[b], minlength=k * k).reshape(k, k) for a, b in combos])

    merged = reduce_to_one(blocks.map(tables), lambda a, b: a + b)
    bc.unpersist()
    return [adjusted_rand(t) for t in merged]


def elbow_k(ks, wcss):
    x = (np.array(ks, dtype=float) - ks[0]) / (ks[-1] - ks[0])
    y = (np.array(wcss) - wcss[-1]) / (wcss[0] - wcss[-1])
    distance = (1 - x) - y
    return ks[int(distance.argmax())], distance.tolist()


def style(ax, title, xlabel, ylabel):
    ax.set_title(title, loc="left", color=INK, fontsize=12)
    ax.set_xlabel(xlabel, color=MUTED)
    ax.set_ylabel(ylabel, color=MUTED)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(colors=MUTED, length=0)
    for side in ["top", "right", "left"]:
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)


def pyplot():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    return plt


def plot_elbow(rows, chosen, path):
    plt = pyplot()
    ks = [r["k"] for r in rows]
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for ax, key, scale, title, ylabel in [
        (axes[0], "wcss_min", 1e6, "WCSS: лучший из 10 запусков", "WCSS, млн"),
        (axes[1], "silhouette", 1, "Силуэт на фиксированной выборке", "силуэт"),
    ]:
        ys = [r[key] / scale for r in rows]
        ax.plot(ks, ys, color=BLUE, linewidth=2, marker="o", markersize=7, markeredgecolor="white")
        i = ks.index(chosen)
        ax.plot([chosen], [ys[i]], color=ORANGE, marker="o", markersize=10, markeredgecolor="white")
        ax.annotate(f"выбран k = {chosen}", (chosen, ys[i]), xytext=(8, 10), textcoords="offset points", color=INK)
        style(ax, title, "k", ylabel)
        ax.set_xticks(ks)
        ax.margins(y=0.15)
    fig.tight_layout()
    fig.savefig(path, dpi=130)


def plot_init(rows, path):
    plt = pyplot()
    seeds = sorted({r["seed"] for r in rows})
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
    for ax, key, scale, title, ylabel in [
        (axes[0], "wcss", 1e6, "Итоговый WCSS", "WCSS, млн"),
        (axes[1], "iterations", 1, "Число итераций", "итерации"),
    ]:
        for method, color, marker, shift in [("random", ORANGE, "s", -0.12), ("kmeans++", BLUE, "o", 0.12)]:
            ys = {r["seed"]: r[key] / scale for r in rows if r["init"] == method}
            ax.plot([s + shift for s in seeds], [ys[s] for s in seeds], linestyle="", color=color, marker=marker,
                    markersize=8, markeredgecolor="white", label="случайная" if method == "random" else "k-means++")
        style(ax, title, "seed", ylabel)
        ax.set_xticks(seeds)
        ax.margins(y=0.15)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=2, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, 0.93))
    fig.savefig(path, dpi=130)


def main():
    data, exp = load_configs()
    km = exp["kmeans"]
    spark = spark_session("hw05-experiments")
    sc = spark.sparkContext
    points, n = load_points(spark, data, exp)
    blocks = to_blocks(points)
    sample, n_sample = silhouette_sample(points, exp["silhouette"])

    def run(k, init, seed):
        res = fit(sc, points, k, init, seed, km["max_iter"], km["tol"], km["wcss_rtol"], blocks)
        res["wcss"] = float(stats_for(sc, blocks[0], res["centers"])[2].sum())
        row = {"k": k, "init": init, "seed": seed, "wcss": res["wcss"], "wcss_start": res["history"][0]["WCSS"],
               "iterations": res["iterations"], "stop_reason": res["stop_reason"],
               "empty_cluster_events": sum(h["empty_clusters"] for h in res["history"]),
               "init_seconds": round(res["init_seconds"], 3), "loop_seconds": round(res["loop_seconds"], 3),
               "seconds": round(res["init_seconds"] + res["loop_seconds"], 3)}
        print(row, flush=True)
        return row, res["centers"]

    e = exp["elbow"]
    run(e["ks"][0], e["init"], 0)
    runs, summary = [], []
    for k in e["ks"]:
        done = [run(k, e["init"], seed) for seed in e["seeds"]]
        runs += [row for row, _ in done]
        wcss = [row["wcss"] for row, _ in done]
        best = done[int(np.argmin(wcss))]
        ari = pairwise_ari(sc, blocks[0], [c for _, c in done])
        summary.append({
            "k": k, "wcss_min": min(wcss), "wcss_median": statistics.median(wcss), "wcss_max": max(wcss),
            "wcss_spread_percent": 100 * (max(wcss) / min(wcss) - 1), "silhouette": silhouette(sample, best[1]),
            "ari_mean": statistics.mean(ari), "ari_min": min(ari), "n": n, "silhouette_rows": n_sample,
        })
        print(summary[-1], flush=True)
    elbow, distances = elbow_k(e["ks"], [s["wcss_min"] for s in summary])
    for s, d in zip(summary, distances):
        s["distance_to_chord"] = d
    by_k = {s["k"]: s for s in summary}
    a, b = by_k[elbow], by_k[elbow + 1]
    key = "ari_mean" if abs(a["silhouette"] - b["silhouette"]) <= 0.001 else "silhouette"
    chosen = max([a, b], key=lambda s: s[key])["k"]
    write_csv(RESULTS / "elbow_runs.csv", runs)
    write_csv(RESULTS / "elbow_summary.csv", summary)
    plot_elbow(summary, chosen, RESULTS / "elbow.png")

    study = [run(chosen, m, s)[0] for s in exp["init_study"]["seeds"] for m in exp["init_study"]["methods"]]
    write_csv(RESULTS / "init_study.csv", study)
    plot_init(study, RESULTS / "init_study.png")
    pp = [r for r in study if r["init"] == "kmeans++"]
    floor = min(r["wcss"] for r in pp)
    seed = min(r["seed"] for r in pp if r["wcss"] <= floor * (1 + 1e-6))
    write_json(RESULTS / "selected.json", {
        "k": chosen, "seed": seed, "elbow_k": elbow, "candidates": [elbow, elbow + 1], "decided_by": key,
        "elbow_rule": e["rule"], "main_run_rule": exp["init_study"]["main_run"],
    })
    print(f"elbow={elbow} chosen k={chosen} main seed={seed}")
    spark.stop()


if __name__ == "__main__":
    main()
