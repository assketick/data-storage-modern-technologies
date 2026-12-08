#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data results/logs

docker compose up -d
for _ in $(seq 1 60); do
  alive=$(docker compose exec -T spark-client python3 -c "import json,urllib.request as u; print(sum(w['state']=='ALIVE' for w in json.load(u.urlopen('http://spark-master:8080/json/'))['workers']))" 2>/dev/null || true)
  [ "$alive" = "2" ] && break
  sleep 2
done
[ "$alive" = "2" ] || { echo "Spark workers did not start" >&2; exit 1; }

run() {
  local log="results/logs/$1.log"
  shift
  printf '\n=== %s ===\n' "$*"
  docker compose exec -T spark-client "$@" 2>&1 | tee "$log"
}

run prepare_data spark-submit src/prepare_data.py
run tests python3 -m pytest -v -p no:warnings tests
run experiments spark-submit src/experiments.py
run kmeans spark-submit src/kmeans.py
run compare_own spark-submit src/compare.py own
run compare_mllib spark-submit src/compare.py mllib
run compare_quality spark-submit src/compare.py quality
run structure python3 src/structure.py
