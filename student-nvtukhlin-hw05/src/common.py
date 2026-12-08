import csv
import json
import time
import urllib.request
from pathlib import Path

import yaml
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"


def load_yaml(name):
    return yaml.safe_load((ROOT / "configs" / name).read_text())


def load_configs():
    return load_yaml("data.yaml"), load_yaml("experiment.yaml")


def spark_session(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()


def feature_names(data):
    return [f["name"] for f in data["features"]]


def write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n")


def read_json(path):
    return json.loads(Path(path).read_text())


def write_csv(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(dict.fromkeys(k for r in rows for k in r))
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, restval="")
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path):
    with Path(path).open() as f:
        return list(csv.DictReader(f))


def load_points(spark, data, exp):
    df = spark.read.parquet(data["paths"]["prepared"])
    df = VectorAssembler(inputCols=feature_names(data), outputCol="features").transform(df).select("id", "features")
    df = df.repartition(exp["partitions"], "id").sortWithinPartitions("id").cache()
    return df, df.count()


def api(spark, path):
    sc = spark.sparkContext
    with urllib.request.urlopen(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/{path}", timeout=10) as r:
        return json.load(r)


def resources(spark):
    conf = dict(spark.sparkContext.getConf().getAll())
    keys = ["spark.master", "spark.executor.memory", "spark.executor.cores", "spark.cores.max", "spark.driver.memory"]
    executors = [e for e in api(spark, "executors") if e["id"] != "driver"]
    return {
        "spark_version": spark.version,
        **{k: conf.get(k) for k in keys},
        "executors": len(executors),
        "total_cores": sum(e["totalCores"] for e in executors),
    }


def peak_memory(spark):
    time.sleep(12)
    out = []
    for e in api(spark, "executors"):
        if e["id"] == "driver":
            continue
        m = e.get("peakMemoryMetrics") or {}
        out.append({
            "executor": e["id"],
            "jvm_rss_mb": round(m.get("ProcessTreeJVMRSSMemory", 0) / 2**20, 1),
            "python_rss_mb": round(m.get("ProcessTreePythonRSSMemory", 0) / 2**20, 1),
            "jvm_heap_mb": round(m.get("JVMHeapMemory", 0) / 2**20, 1),
        })
    return out
