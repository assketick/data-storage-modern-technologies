import csv
import json
import os
import platform
import subprocess
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(os.environ.get("HW07_ROOT", "/work"))
RESULTS = ROOT / "results"


def load_config():
    return json.loads((ROOT / "configs" / "experiment.json").read_text())


def path(cfg_value):
    return str(ROOT / cfg_value)


def spark_session(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()


def write_json(p, payload):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n")


def read_json(p):
    return json.loads(Path(p).read_text())


def read_csv(p):
    p = Path(p)
    if not p.exists():
        return []
    with p.open() as f:
        return list(csv.DictReader(f))


def append_csv(p, row):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    new = not p.exists()
    with p.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


def timed(fn):
    t0 = time.perf_counter()
    out = fn()
    return out, round(time.perf_counter() - t0, 3)


def materialize(df):
    df = df.cache()
    df.count()
    return df


def load_split(spark, cfg, *parts):
    df = spark.read.parquet(path(cfg["data"]["split_path"]))
    return df.where(F.col("split").isin(*parts)).select("userId", "movieId", "rating", "timestamp")


def dir_bytes(p):
    return sum(f.stat().st_size for f in Path(p).rglob("*") if f.is_file() and not f.name.startswith((".", "_")))


def environment(spark):
    conf = dict(spark.sparkContext.getConf().getAll())
    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    return {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "driver_memory": conf.get("spark.driver.memory"),
        "shuffle_partitions": conf.get("spark.sql.shuffle.partitions"),
        "java": java,
        "python": platform.python_version(),
        "cpu_count_container": os.cpu_count(),
        "container_memory_limit_bytes": int(Path("/sys/fs/cgroup/memory.max").read_text().strip())
        if Path("/sys/fs/cgroup/memory.max").exists() and Path("/sys/fs/cgroup/memory.max").read_text().strip() != "max" else None,
    }
