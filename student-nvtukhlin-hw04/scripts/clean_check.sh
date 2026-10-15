#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=results/clean_run
mkdir -p "$OUT"

docker compose stop

export COMPOSE_PROJECT_NAME=hw04clean
export RESULTS_DIR="$OUT"
export SKIP_MEASURE=1

{
  echo "clean project: $COMPOSE_PROJECT_NAME, started at $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  docker compose up -d
  docker compose ps
  docker volume ls --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME"
} 2>&1 | tee "$OUT/00_clean_project_up.txt"

./scripts/run_all.sh

{
  echo "results of the clean project:"
  grep -h "RESULT:" "$OUT"/*.txt
  docker compose down -v
} 2>&1 | tee "$OUT/99_clean_project_down.txt"

unset COMPOSE_PROJECT_NAME RESULTS_DIR SKIP_MEASURE
docker compose start
