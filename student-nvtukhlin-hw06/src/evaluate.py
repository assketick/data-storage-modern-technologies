import csv
import statistics
import sys

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from common import MODELS, RESULTS, read_json, write_json

EPS = 1e-15
THRESHOLDS = [round(0.05 * i, 2) for i in range(1, 20)]


def with_p1(pred, probability_col="probability"):
    return pred.withColumn("p1", vector_to_array(probability_col)[1])


def threshold_sweep(scored, thresholds=THRESHOLDS):
    aggs = []
    for i, t in enumerate(thresholds):
        hit = F.col("p1") >= F.lit(t)
        aggs += [
            F.sum((hit & (F.col("label") == 1)).cast("long")).alias(f"tp{i}"),
            F.sum((hit & (F.col("label") == 0)).cast("long")).alias(f"fp{i}"),
            F.sum((~hit & (F.col("label") == 1)).cast("long")).alias(f"fn{i}"),
        ]
    aggs.append(F.count("*").alias("n"))
    row = scored.agg(*aggs).first()
    out = []
    for i, t in enumerate(thresholds):
        tp, fp, fn = row[f"tp{i}"], row[f"fp{i}"], row[f"fn{i}"]
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        accuracy = (row["n"] - fp - fn) / row["n"]
        out.append({"threshold": t, "precision": precision, "recall": recall, "f1": f1, "accuracy": accuracy,
                    "tp": tp, "fp": fp, "fn": fn, "rows": row["n"]})
    return out


def choose_threshold(valid_scored):
    sweep = threshold_sweep(valid_scored)
    best = max(sweep, key=lambda r: (r["f1"], -abs(r["threshold"] - 0.5)))
    return best["threshold"], sweep


def evaluate(scored, threshold):
    pr_auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="p1", metricName="areaUnderPR").evaluate(scored)
    roc_auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="p1", metricName="areaUnderROC").evaluate(scored)
    p = F.least(F.greatest(F.col("p1"), F.lit(EPS)), F.lit(1 - EPS))
    log_loss = scored.agg(F.avg(-(F.col("label") * F.log(p) + (1 - F.col("label")) * F.log(1 - p)))).first()[0]
    at = threshold_sweep(scored, [threshold])[0]
    return {
        "pr_auc": pr_auc,
        "roc_auc": roc_auc,
        "log_loss": log_loss,
        "threshold": threshold,
        "precision": at["precision"],
        "recall": at["recall"],
        "f1": at["f1"],
        "accuracy": at["accuracy"],
        "confusion": {k: at[k] for k in ["tp", "fp", "fn"]} | {"tn": at["rows"] - at["tp"] - at["fp"] - at["fn"]},
    }


def timing_summary(model):
    with (RESULTS / "raw_measurements.csv").open() as f:
        rows = [r for r in csv.DictReader(f) if r["model"] == model]
    out = {}
    for stage in ["fit", "predict"]:
        values = [float(r["seconds"]) for r in rows if r["stage"] == stage]
        out[stage] = {"repeats": len(values), "raw_seconds": values, "median_seconds": statistics.median(values) if values else None}
    tune = [float(r["seconds"]) for r in rows if r["stage"] == "tune"]
    out["tune"] = {"runs": len(tune), "total_seconds": sum(tune)}
    return out


def fmt(v, digits=4):
    return f"{v:.{digits}f}" if isinstance(v, float) else str(v)


def report():
    names = {"sgd": "Свой SGD", "spark_lr": "Spark LogisticRegression", "rf": "RandomForestClassifier"}
    models = {k: read_json(MODELS / f"{k}.json") for k in names}
    fingerprints = {k: m["test_fingerprint"] for k, m in models.items()}
    if len({str(sorted(v.items())) for v in fingerprints.values()}) != 1:
        sys.exit(f"test parts differ: {fingerprints}")
    merged = {
        "test_fingerprint": fingerprints["sgd"],
        "data_profile": read_json(RESULTS / "data_profile.json"),
        "environment": read_json(RESULTS / "environment.json"),
        "models": {k: m | {"timing": timing_summary(k)} for k, m in models.items()},
    }
    write_json(RESULTS / "metrics.json", merged)
    cols = ["Параметры", "Порог", "PR-AUC", "ROC-AUC", "Log loss", "Точность", "Полнота", "Обучение, с (медиана)",
            "Прогноз, с (медиана)", "Полная цена подбора, с"]
    lines = ["| Модель | " + " | ".join(cols) + " |", "|---" * (len(cols) + 1) + "|"]
    for k, title in names.items():
        m = merged["models"][k]
        t, tm = m["test"], m["timing"]
        params = ", ".join(f"{a}={b}" for a, b in m["params"].items())
        lines.append("| " + " | ".join([
            title, params, fmt(t["threshold"], 2), fmt(t["pr_auc"]), fmt(t["roc_auc"]), fmt(t["log_loss"]),
            fmt(t["precision"]), fmt(t["recall"]), fmt(tm["fit"]["median_seconds"], 1),
            fmt(tm["predict"]["median_seconds"], 2), fmt(tm["tune"]["total_seconds"], 1),
        ]) + " |")
    table = "\n".join(lines)
    (RESULTS / "comparison.md").write_text(
        f"Тестовая часть: {fingerprints['sgd']}\n\n{table}\n"
    )
    print(table)


if __name__ == "__main__":
    report()
