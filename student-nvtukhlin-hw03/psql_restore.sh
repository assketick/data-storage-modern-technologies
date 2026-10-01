#!/usr/bin/env bash
set -a
. "$(dirname "$0")/.env"
set +a
docker compose -f docker-compose.perf.yml exec -T restore-db psql -U "$PERF_USER" -d "$RESTORE_DB" "$@"
