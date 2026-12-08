#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results spark-events data

docker compose up -d
for _ in $(seq 1 30); do
  docker compose exec -T spark-master curl -fs http://spark-master:8080/json/ | grep -q '"aliveworkers" : 2' && break
  sleep 2
done

run() { printf '\n=== %s ===\n' "$*"; docker compose exec -T spark-client "$@"; }

{
  run spark-submit src/prepare_data.py
  run python3 -m pytest -v -p no:warnings tests
  run spark-submit src/distributed_logreg.py
  run spark-submit src/distributed_logreg.py --demo-nonfinite || [ $? -eq 2 ]
  run spark-submit src/spark_logreg.py
  run spark-submit src/train_random_forest.py
  run spark-submit src/evaluate.py
} 2>&1 | tee results/run_all.log
