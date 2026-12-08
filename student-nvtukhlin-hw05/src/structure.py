import csv

import numpy as np

from common import RESULTS, load_configs, read_json, write_csv, write_json
from kmeans import assign


def load_control(path):
    with open(path) as f:
        rows = list(csv.reader(f))[1:]
    return np.array([[float(v) for v in r[1:]] for r in rows])


def distances(X):
    sq = (X**2).sum(axis=1)
    D = np.empty((len(X), len(X)), dtype=np.float32)
    for i in range(0, len(X), 500):
        part = slice(i, i + 500)
        D[part] = np.sqrt(np.maximum(sq[part, None] + sq - 2 * X[part] @ X.T, 0))
    return D


def dbscan(D, eps, min_pts):
    near = D <= eps
    core = near.sum(axis=1) >= min_pts
    labels = np.full(len(D), -1)
    cluster = 0
    for start in np.where(core)[0]:
        if labels[start] != -1:
            continue
        members = np.zeros(len(D), dtype=bool)
        members[start] = True
        frontier = np.array([start])
        while len(frontier):
            reached = near[frontier].any(axis=0) & (labels == -1) & ~members
            members |= reached
            frontier = np.where(reached & core)[0]
        labels[members] = cluster
        cluster += 1
    return labels


def cf_entries(X, threshold):
    n = np.zeros(len(X))
    ls = np.zeros_like(X)
    ss = np.zeros(len(X))
    used = 0
    for x in X:
        if used:
            c = ls[:used] / n[:used, None]
            j = int(((c - x) ** 2).sum(axis=1).argmin())
            m, l, s = n[j] + 1, ls[j] + x, ss[j] + x @ x
            if np.sqrt(max(s / m - (l / m) @ (l / m), 0)) <= threshold:
                n[j], ls[j], ss[j] = m, l, s
                continue
        n[used], ls[used], ss[used] = 1, x, x @ x
        used += 1
    sizes = np.sort(n[:used])[::-1]
    return used, sizes


def main():
    data, _ = load_configs()
    main_run = read_json(RESULTS / "centers.json")
    centers = np.array(main_run["centers_scaled"])
    X = load_control(data["control"]["path"])
    labels, d2 = assign(X, centers)
    D = distances(X)
    min_pts = 2 * X.shape[1]
    kdist = np.partition(D, min_pts - 1, axis=1)[:, min_pts - 1]
    quantiles = [0.05, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]

    per_cluster = []
    for j in range(len(centers)):
        mine = labels == j
        gaps = np.sqrt(((np.delete(centers, j, axis=0) - centers[j]) ** 2).sum(axis=1))
        per_cluster.append({
            "cluster": j, "points": int(mine.sum()), "rms_radius": float(np.sqrt(d2[mine].mean())),
            "nearest_center_distance": float(gaps.min()),
            "kdist_median": float(np.median(kdist[mine])), "kdist_p90": float(np.quantile(kdist[mine], 0.9)),
        })

    db = []
    for q in [0.05, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99]:
        eps = float(np.quantile(kdist, q))
        found = dbscan(D, eps, min_pts)
        sizes = np.sort(np.bincount(found[found >= 0]))[::-1] if (found >= 0).any() else np.array([], dtype=int)
        db.append({"eps": round(eps, 4), "kdist_quantile": q, "min_pts": min_pts, "clusters": len(sizes),
                   "noise_share": float((found < 0).mean()), "largest_share": float(sizes[0] / len(X)) if len(sizes) else 0.0,
                   "largest_sizes": " ".join(map(str, sizes[:8]))})

    cf = []
    for t in [0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0]:
        used, sizes = cf_entries(X, t)
        cf.append({"threshold": t, "cf_entries": used, "points_per_entry": len(X) / used, "singletons": int((sizes == 1).sum()),
                   "entries_over_1_percent": int((sizes > 0.01 * len(X)).sum()), "largest_sizes": " ".join(str(int(s)) for s in sizes[:8])})

    corr = np.corrcoef(X.T)
    np.fill_diagonal(corr, 0)
    i, j = np.unravel_index(np.abs(corr).argmax(), corr.shape)
    eig = np.sort(np.linalg.eigvalsh(np.cov(X.T)))[::-1]
    names = main_run["features"]
    write_csv(RESULTS / "dbscan_control.csv", db)
    write_csv(RESULTS / "birch_cf_control.csv", cf)
    write_csv(RESULTS / "cluster_density_control.csv", per_cluster)
    write_json(RESULTS / "structure.json", {
        "control_rows": len(X), "dimension": X.shape[1], "min_pts": min_pts,
        "kdist_quantiles": {str(q): float(np.quantile(kdist, q)) for q in quantiles},
        "strongest_correlation": {"features": [names[i], names[j]], "value": float(corr[i, j])},
        "pca_variance_share": (eig / eig.sum()).tolist(),
        "pairwise_distance": {"median": float(np.median(D)), "p05": float(np.quantile(D, 0.05)), "p95": float(np.quantile(D, 0.95))},
    })
    for rows in (per_cluster, db, cf):
        for r in rows:
            print(r)


if __name__ == "__main__":
    main()
