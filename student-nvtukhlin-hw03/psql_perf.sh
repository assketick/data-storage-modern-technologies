#!/usr/bin/env bash
set -a
. "$(dirname "$0")/.env"
set +a
docker compose -f docker-compose.perf.yml exec -T perf-db psql -U "$PERF_USER" -d "$PERF_DB" "$@"
