import argparse
import json
import sys
import time

import numpy as np
from pyspark.sql import functions as F

from common import (MODELS, RESULTS, cache_split, drop_measurements, load_config, load_split, record_measurement,
                    spark_session, test_fingerprint, write_csv, write_json)
from evaluate import choose_threshold, evaluate


class NonFiniteError(RuntimeError):
    def __init__(self, diagnostics):
        super().__init__(json.dumps(diagnostics))
        self.diagnostics = diagnostics


def init_params(d, seed, std):
    rng = np.random.default_rng(seed)
    return rng.normal(0.0, std, size=d), 0.0


def stable_sigmoid(z):
    z = np.asarray(z, dtype=float)
    out = np.empty_like(z)
    pos = z >= 0
    out[pos] = 1.0 / (1.0 + np.exp(-z[pos]))
    e = np.exp(z[~pos])
    out[~pos] = e / (1.0 + e)
    return out


def logit(X, w, b):
    return X @ w + b


def loss_terms(z, y):
    return np.logaddexp(0.0, z) - y * z


def partial_sums(X, y, w, b):
    z = logit(X, w, b)
    r = stable_sigmoid(z) - y
    return X.T @ r, float(r.sum()), float(loss_terms(z, y).sum()), int(y.shape[0])


def merge_sums(a, b):
    return a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3]


def objective(X, y, w, b, reg):
    return float(loss_terms(logit(X, w, b), y).mean() + 0.5 * reg * w @ w)


def gradient_from_sums(sums, w, reg):
    gw, gb, loss_sum, n = sums
    return gw / n + reg * w, gb / n, loss_sum / n, loss_sum / n + 0.5 * reg * float(w @ w)


def sgd_step(w, b, sums, lr, reg):
    grad_w, grad_b, data_loss, obj = gradient_from_sums(sums, w, reg)
    grad_norm = float(np.sqrt(grad_w @ grad_w + grad_b * grad_b))
    return w - lr * grad_w, b - lr * grad_b, data_loss, obj, grad_norm


def check_finite(iteration, w, b, values, lr, reg):
    bad = {k: v for k, v in values.items() if not np.isfinite(v)}
    if not np.all(np.isfinite(w)) or not np.isfinite(b) or bad:
        raise NonFiniteError({
            "iteration": iteration, "learning_rate": lr, "reg_param": reg,
            "non_finite_values": {k: str(v) for k, v in bad.items()},
            "w": [str(v) for v in w], "b": str(b),
            "non_finite_w_indices": [int(i) for i in np.where(~np.isfinite(w))[0]],
        })


def eval_sums(X, y, w, b, bins):
    z = logit(X, w, b)
    idx = np.minimum((stable_sigmoid(z) * bins).astype(np.int64), bins - 1)
    pos = np.bincount(idx[y == 1], minlength=bins)
    neg = np.bincount(idx[y == 0], minlength=bins)
    return float(loss_terms(z, y).sum()), int(y.shape[0]), pos, neg


def merge_eval(a, b):
    return a[0] + b[0], a[1] + b[1], a[2] + b[2], a[3] + b[3]


def pr_auc_from_hist(pos, neg):
    tp = np.cumsum(pos[::-1]).astype(float)
    fp = np.cumsum(neg[::-1]).astype(float)
    keep = (pos[::-1] + neg[::-1]) > 0
    tp, fp = tp[keep], fp[keep]
    if tp.size == 0 or tp[-1] == 0:
        return float("nan")
    precision = tp / (tp + fp)
    recall = tp / tp[-1]
    precision = np.concatenate([[precision[0]], precision])
    recall = np.concatenate([[0.0], recall])
    return float(np.sum((recall[1:] - recall[:-1]) * (precision[1:] + precision[:-1]) / 2))


def to_block(rows):
    data = np.array([tuple(r) for r in rows], dtype=float)
    if data.size == 0:
        return []
    return [(data[:, :-1], data[:, -1])]


def standardization(df, features):
    row = df.agg(*[F.avg(c).alias(f"m_{c}") for c in features], *[F.stddev_pop(c).alias(f"s_{c}") for c in features]).first()
    return np.array([row[f"m_{c}"] for c in features]), np.array([row[f"s_{c}"] for c in features])


def build_blocks(sc, df, features, mu, sd):
    stats = sc.broadcast((mu, sd))

    def standardize(blocks):
        m, s = stats.value
        for X, y in blocks:
            yield (X - m) / s, y

    rdd = df.select(*features, "label").rdd.mapPartitions(to_block).mapPartitions(standardize).cache()
    rows = rdd.map(lambda blk: blk[1].shape[0]).sum()
    return rdd, rows


def train(sc, train_blocks, valid_blocks, d, lr, reg, s, max_iter=None):
    max_iter = max_iter or s["max_iter"]
    w, b = init_params(d, s["seed"], s["init_std"])
    seed, frac, bins = s["seed"], s["mini_batch_fraction"], s["pr_bins"]
    history, best, bad = [], None, 0
    stop_reason, diagnostics = "max_iter", None
    t0 = time.perf_counter()
    for it in range(max_iter + 1):
        bc = sc.broadcast((w, b))

        def train_part(pid, blocks, it=it):
            cw, cb = bc.value
            with np.errstate(over="ignore", invalid="ignore"):
                for X, y in blocks:
                    if frac < 1.0:
                        mask = np.random.default_rng([seed, it, pid]).random(y.shape[0]) < frac
                        X, y = X[mask], y[mask]
                    yield partial_sums(X, y, cw, cb)

        def valid_part(blocks):
            cw, cb = bc.value
            with np.errstate(over="ignore", invalid="ignore"):
                for X, y in blocks:
                    yield eval_sums(X, y, cw, cb, bins)

        v_loss_sum, v_n, pos, neg = valid_blocks.mapPartitions(valid_part).treeReduce(merge_eval)
        sums = train_blocks.mapPartitionsWithIndex(train_part).treeReduce(merge_sums)
        bc.unpersist()
        try:
            w_new, b_new, train_loss, train_obj, grad_norm = sgd_step(w, b, sums, lr, reg)
            val_loss = v_loss_sum / v_n
            pr_auc = pr_auc_from_hist(pos, neg)
            check_finite(it, w_new, b_new, {"train_loss": train_loss, "validation_loss": val_loss, "grad_norm": grad_norm}, lr, reg)
        except NonFiniteError as e:
            stop_reason, diagnostics = "non_finite", e.diagnostics
            break
        history.append({
            "iteration": it, "train_loss": train_loss, "validation_loss": val_loss, "pr_auc": pr_auc,
            "elapsed_seconds": round(time.perf_counter() - t0, 3), "train_objective": train_obj,
            "grad_norm": grad_norm, "mini_batch_rows": sums[3],
        })
        if best is None or val_loss < best["validation_loss"] - s["min_delta"]:
            best, bad = {"iteration": it, "validation_loss": val_loss, "pr_auc": pr_auc, "w": w.copy(), "b": b}, 0
        else:
            bad += 1
            if bad >= s["patience"]:
                stop_reason = "early_stopping"
                break
        if it < max_iter:
            w, b = w_new, b_new
    return {"history": history, "best": best, "stop_reason": stop_reason, "diagnostics": diagnostics,
            "seconds": time.perf_counter() - t0}


def to_original_scale(w, b, mu, sd):
    w_orig = w / sd
    return w_orig, float(b - w_orig @ mu)


def score(df, features, w_orig, b_orig):
    z = F.lit(b_orig)
    for c, wi in zip(features, w_orig):
        z = z + F.lit(float(wi)) * F.col(c)
    p1 = F.when(z >= 0, 1 / (1 + F.exp(-z))).otherwise(F.exp(z) / (1 + F.exp(z)))
    return df.select("id", "label", p1.alias("p1"))


def plot_curve(rows, path, title):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    it = [r["iteration"] for r in rows]
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.plot(it, [r["train_loss"] for r in rows], label="train_loss (mini-batch)")
    ax.plot(it, [r["validation_loss"] for r in rows], label="validation_loss")
    ax.set_xlabel("iteration")
    ax.set_ylabel("log loss")
    ax2 = ax.twinx()
    ax2.plot(it, [r["pr_auc"] for r in rows], color="tab:green", linestyle="--", label="validation PR-AUC")
    ax2.set_ylabel("PR-AUC")
    lines = ax.get_legend_handles_labels()[0] + ax2.get_legend_handles_labels()[0]
    ax.legend(lines, [l.get_label() for l in lines], loc="center right")
    ax.set_title(title)
    fig.tight_layout()
    fig.savefig(path, dpi=120)


def demo_nonfinite(sc, train_blocks, valid_blocks, d, s):
    res = train(sc, train_blocks, valid_blocks, d, 1e308, 0.0, s, max_iter=10)
    out = {"learning_rate": 1e308, "reg_param": 0.0, "stop_reason": res["stop_reason"],
           "diagnostics": res["diagnostics"], "history": res["history"]}
    write_json(RESULTS / "sgd_nonfinite_demo.json", out)
    print(json.dumps(out, indent=2))
    if res["stop_reason"] == "non_finite":
        print("run stopped: non-finite parameters or loss", file=sys.stderr)
        sys.exit(2)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo-nonfinite", action="store_true")
    args = parser.parse_args()

    cfg = load_config()
    s, features, parts = cfg["sgd"], cfg["data"]["features"], cfg["data"]["train_partitions"]
    d = len(features)
    spark = spark_session("hw06-distributed-logreg" + ("-nonfinite" if args.demo_nonfinite else ""))
    sc = spark.sparkContext

    train_df = load_split(spark, cfg, "train").repartition(parts, "id").sortWithinPartitions("id")
    valid_df = load_split(spark, cfg, "valid").repartition(parts, "id").sortWithinPartitions("id")
    mu, sd = standardization(train_df, features)
    train_blocks, n_train = build_blocks(sc, train_df, features, mu, sd)
    valid_blocks, n_valid = build_blocks(sc, valid_df, features, mu, sd)
    print(f"train rows={n_train} valid rows={n_valid} partitions={train_blocks.getNumPartitions()}")

    if args.demo_nonfinite:
        demo_nonfinite(sc, train_blocks, valid_blocks, d, s)
        return

    drop_measurements("sgd")
    experiments, all_history, runs = [], [], {}
    for lr in s["learning_rates"]:
        for reg in s["reg_params"]:
            cid = f"lr={lr},reg={reg}"
            res = train(sc, train_blocks, valid_blocks, d, lr, reg, s)
            record_measurement("sgd", "tune", cid, 1, res["seconds"], n_train, parts, res["stop_reason"])
            best = res["best"]
            runs[cid] = (lr, reg, res)
            experiments.append({
                "config_id": cid, "learning_rate": lr, "reg_param": reg, "mini_batch_fraction": s["mini_batch_fraction"],
                "iterations_run": len(res["history"]) - 1, "stop_reason": res["stop_reason"],
                "best_iteration": best["iteration"] if best else None,
                "best_validation_loss": best["validation_loss"] if best else None,
                "best_validation_pr_auc": best["pr_auc"] if best else None,
                "final_validation_loss": res["history"][-1]["validation_loss"] if res["history"] else None,
                "seconds": round(res["seconds"], 2),
                "diagnostics": json.dumps(res["diagnostics"]) if res["diagnostics"] else "",
            })
            all_history += [{"config_id": cid, **h} for h in res["history"]]
            print(experiments[-1])
    write_csv(RESULTS / "sgd_experiments.csv", experiments)
    write_csv(RESULTS / "sgd_history.csv", all_history)

    ok = [e for e in experiments if e["best_validation_pr_auc"] is not None]
    chosen = max(ok, key=lambda e: (round(e["best_validation_pr_auc"], 4), -e["best_validation_loss"]))
    lr, reg, chosen_run = runs[chosen["config_id"]]
    curve = chosen_run["history"]
    write_csv(RESULTS / "learning_curve.csv", curve,
              ["iteration", "train_loss", "validation_loss", "pr_auc", "elapsed_seconds", "train_objective", "grad_norm", "mini_batch_rows"])
    plot_curve(curve, RESULTS / "learning_curve.png", f"Own SGD, {chosen['config_id']}, batch={s['mini_batch_fraction']}")

    test_df, n_test = cache_split(load_split(spark, cfg, "test"), parts)
    valid_raw, _ = cache_split(load_split(spark, cfg, "valid"), parts)
    for rep in range(1, cfg["timing_repeats"] + 1):
        res = train(sc, train_blocks, valid_blocks, d, lr, reg, s)
        record_measurement("sgd", "fit", chosen["config_id"], rep, res["seconds"], n_train, parts, res["stop_reason"])
        w_orig, b_orig = to_original_scale(res["best"]["w"], res["best"]["b"], mu, sd)
        t0 = time.perf_counter()
        pred = score(test_df, features, w_orig, b_orig).cache()
        pred.count()
        record_measurement("sgd", "predict", chosen["config_id"], rep, time.perf_counter() - t0, n_test, parts)
        if rep < cfg["timing_repeats"]:
            pred.unpersist()

    valid_pred = score(valid_raw, features, w_orig, b_orig).cache()
    threshold, sweep = choose_threshold(valid_pred)
    valid_metrics = evaluate(valid_pred, threshold)
    test_metrics = evaluate(pred, threshold)
    write_csv(RESULTS / "threshold_sweep_sgd_valid.csv", sweep)
    write_json(MODELS / "sgd.json", {
        "model": "own_distributed_sgd",
        "params": {"learning_rate": lr, "reg_param": reg, "mini_batch_fraction": s["mini_batch_fraction"],
                   "best_iteration": res["best"]["iteration"], "patience": s["patience"], "max_iter": s["max_iter"]},
        "stop_reason": res["stop_reason"],
        "selected_by": "max best_validation_pr_auc (rounded 1e-4), tie -> lower validation_loss",
        "coefficients": dict(zip(features, w_orig.tolist())),
        "intercept": b_orig,
        "standardized_coefficients": dict(zip(features, res["best"]["w"].tolist())),
        "standardized_intercept": float(res["best"]["b"]),
        "feature_mean": dict(zip(features, mu.tolist())),
        "feature_std": dict(zip(features, sd.tolist())),
        "valid": valid_metrics,
        "test": test_metrics,
        "test_fingerprint": test_fingerprint(pred),
    })
    print(json.dumps(test_metrics, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
