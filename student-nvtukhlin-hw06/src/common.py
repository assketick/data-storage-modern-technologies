import csv
import json
import os
import time
import urllib.request
from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(os.environ.get("HW06_ROOT", "/work"))
CONFIG_PATH = ROOT / "configs" / "experiment.json"
RESULTS = Path(os.environ.get("RESULTS_DIR", ROOT / "results"))
MODELS = RESULTS / "models"


def load_config():
    return json.loads(CONFIG_PATH.read_text())


def spark_session(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()


def write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n")


def read_json(path):
    return json.loads(Path(path).read_text())


def write_csv(path, rows, fieldnames=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = fieldnames or list(rows[0].keys())
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


MEASUREMENT_FIELDS = ["model", "stage", "config_id", "repeat", "seconds", "rows", "partitions", "note", "recorded_at"]


def record_measurement(model, stage, config_id, repeat, seconds, rows, partitions, note=""):
    path = RESULTS / "raw_measurements.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MEASUREMENT_FIELDS)
        if new:
            writer.writeheader()
        writer.writerow({
            "model": model, "stage": stage, "config_id": config_id, "repeat": repeat,
            "seconds": round(seconds, 4), "rows": rows, "partitions": partitions, "note": note,
            "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        })


def drop_measurements(model):
    path = RESULTS / "raw_measurements.csv"
    if not path.exists():
        return
    with path.open() as f:
        rows = [r for r in csv.DictReader(f) if r["model"] != model]
    if rows:
        write_csv(path, rows, MEASUREMENT_FIELDS)
    else:
        path.unlink()


def load_split(spark, cfg, split):
    df = spark.read.parquet(cfg["data"]["path"]).where(F.col("split") == split)
    return df.drop("split", "split_bucket")


def with_features(df, cfg):
    assembler = VectorAssembler(inputCols=cfg["data"]["features"], outputCol="features")
    return assembler.transform(df)


def cache_split(df, partitions):
    df = df.repartition(partitions, "id").sortWithinPartitions("id").cache()
    rows = df.count()
    return df, rows


def test_fingerprint(df):
    row = df.agg(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64("id").cast("decimal(38,0)")).alias("id_hash_sum"),
        F.sum("label").alias("positives"),
    ).first()
    return {"rows": row["rows"], "id_hash_sum": str(row["id_hash_sum"]), "positives": int(row["positives"])}


def cluster_resources(spark):
    sc = spark.sparkContext
    conf = dict(sc.getConf().getAll())
    info = {
        "spark_version": spark.version,
        "master": sc.master,
        "default_parallelism": sc.defaultParallelism,
        "executor_memory": conf.get("spark.executor.memory"),
        "executor_cores": conf.get("spark.executor.cores"),
        "cores_max": conf.get("spark.cores.max"),
        "driver_memory": conf.get("spark.driver.memory"),
        "shuffle_partitions": conf.get("spark.sql.shuffle.partitions"),
    }
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/executors"
    with urllib.request.urlopen(url, timeout=10) as r:
        info["executors"] = [
            {"id": e["id"], "host_port": e["hostPort"], "cores": e["totalCores"], "max_storage_memory_bytes": e["maxMemory"]}
            for e in json.load(r)
        ]
    try:
        with urllib.request.urlopen("http://spark-master:8080/json/", timeout=5) as r:
            master = json.load(r)
        info["workers"] = [
            {"host": w["host"], "cores": w["cores"], "memory_mb": w["memory"], "state": w["state"]}
            for w in master["workers"] if w["state"] == "ALIVE"
        ]
    except OSError as e:
        info["workers"] = f"unavailable: {e}"
    return info


def spark_stages(spark, min_stage_id=0):
    url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"
    with urllib.request.urlopen(url, timeout=10) as r:
        stages = json.load(r)
    keep = ["stageId", "attemptId", "name", "status", "numTasks", "executorRunTime", "inputBytes", "inputRecords",
            "shuffleReadBytes", "shuffleReadRecords", "shuffleWriteBytes", "shuffleWriteRecords",
            "memoryBytesSpilled", "diskBytesSpilled", "submissionTime", "completionTime"]
    return sorted(
        ({k: s.get(k) for k in keep} for s in stages if s["stageId"] >= min_stage_id),
        key=lambda s: s["stageId"],
    )


def max_stage_id(spark):
    ids = list(spark.sparkContext.statusTracker().getActiveStageIds())
    url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"
    with urllib.request.urlopen(url, timeout=10) as r:
        ids += [s["stageId"] for s in json.load(r)]
    return max(ids, default=-1)
