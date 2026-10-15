#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

pg() { ./scripts/pg.sh "$@"; }
ch() { ./scripts/ch.sh --format PrettyCompactMonoBlock "$@"; }

echo "== docker host =="
docker version --format 'docker client={{.Client.Version}} server={{.Server.Version}}'
docker info --format 'host cpus={{.NCPU}} memory_bytes={{.MemTotal}} os={{.OperatingSystem}} arch={{.Architecture}}'
docker compose version

echo
echo "== container resources (compose project: $(docker compose config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])')) =="
for service in postgres clickhouse; do
  docker inspect --format "$service image={{.Config.Image}} cpus_nano={{.HostConfig.NanoCpus}} memory_bytes={{.HostConfig.Memory}}" "$(docker compose ps -q "$service")"
done

echo
echo "== postgres =="
pg -c "select version()"
pg -c "select name, setting, unit from pg_settings where name in ('shared_buffers', 'work_mem', 'effective_cache_size', 'max_parallel_workers_per_gather', 'max_parallel_workers', 'jit', 'jit_above_cost', 'random_page_cost', 'TimeZone', 'autovacuum') order by name"
pg -c "select indexname, indexdef from pg_indexes where schemaname = 'quakes' order by indexname"
pg -c "select relname, n_live_tup, n_dead_tup, last_vacuum, last_analyze, last_autoanalyze, pg_size_pretty(pg_relation_size(relid)) as heap, pg_size_pretty(pg_indexes_size(relid)) as indexes from pg_stat_user_tables where schemaname = 'quakes' order by relname"

echo
echo "== clickhouse =="
ch --query "select version() as version, timezone() as server_timezone, getSetting('max_threads') as max_threads"
ch --query "select name, value, changed from system.settings where name in ('max_threads', 'use_query_cache', 'use_uncompressed_cache', 'max_block_size', 'optimize_aggregation_in_order', 'max_memory_usage', 'log_queries') order by name"
ch --query "select name, value from system.server_settings where name in ('mark_cache_size', 'uncompressed_cache_size', 'max_server_memory_usage', 'background_pool_size') order by name"
ch --query "select name, value from system.merge_tree_settings where name in ('index_granularity', 'index_granularity_bytes') order by name"
ch --query "select name, engine, sorting_key, primary_key, partition_key from system.tables where database = 'quakes' order by name"
ch --query "select table, count() as active_parts, sum(rows) as rows, sum(marks) as marks, formatReadableSize(sum(data_compressed_bytes)) as compressed, formatReadableSize(sum(data_uncompressed_bytes)) as uncompressed from system.parts where database = 'quakes' and active group by table order by table"
ch --query "select count() as running_merges from system.merges"
ch --query "select count() as unfinished_mutations from system.mutations where not is_done"
