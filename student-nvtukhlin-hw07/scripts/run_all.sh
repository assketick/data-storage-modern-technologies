#!/usr/bin/env bash
# Вся цепочка: загрузка MovieLens 20M -> разбиение -> тесты -> сетка ALS -> первые 10 -> метрики.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results

scripts/download.sh
docker compose build
docker compose up -d

run() { printf '\n=== %s ===\n' "$*"; docker compose exec -T spark "$@"; }

{
  run spark-submit src/prepare.py
  run python3 -m pytest -v -p no:warnings tests | tee results/tests.txt
  run spark-submit src/train_als.py
  run spark-submit src/recommend.py
  run spark-submit src/evaluate.py
} 2>&1 | grep -v -E ' INFO |WARN NativeCodeLoader' | tee results/run_all.log
