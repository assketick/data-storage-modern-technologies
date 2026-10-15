#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export RESULTS_DIR="${RESULTS_DIR:-results}"
mkdir -p "$RESULTS_DIR"

pg() { ./scripts/pg.sh "$@"; }
ch() { ./scripts/ch.sh "$@"; }
chp() { ./scripts/ch.sh --format PrettyCompactMonoBlock "$@"; }
section() { printf '\n=== %s ===\n' "$*"; }
save() { tee "$RESULTS_DIR/$1"; }
oneline() { tr -s ' \n' ' ' <<< "$1" | sed 's/^ //; s/ $//'; }
q_ch() { printf 'clickhouse> %s\n' "$(oneline "$1")"; chp --query "$1"; }
q_pg() { printf 'postgres> %s\n' "$(oneline "$1")"; pg -c "$1"; }

for f in history batch_1 batch_2; do
  [ -s "data/prepared/$f.tsv" ] || { echo "data/prepared/$f.tsv is missing, run scripts/prepare.py" >&2; exit 1; }
done

docker compose up -d
for _ in $(seq 1 90); do
  if pg -c 'select 1' >/dev/null 2>&1 && ch --query 'select 1' >/dev/null 2>&1; then break; fi
  sleep 2
done
pg -c 'select 1' >/dev/null
ch --query 'select 1' >/dev/null

if [ "$(ch --query "select count() from system.tables where database = 'quakes' and name = 'events_by_net'")" != "0" ]; then
  echo "quakes.events_by_net already exists: run_all.sh expects empty volumes (docker compose down -v, or a new project name)" >&2
  exit 1
fi

load_batch() {
  local batch="$1"
  echo "postgres> psql -v file=/data/$batch.tsv -v batch=$batch -f sql/pg/02_load_batch.sql   (copy into staging, upsert by event_id, newer updated_time wins)"
  pg -v file="/data/$batch.tsv" -v batch="$batch" -f - < sql/pg/02_load_batch.sql
  echo "clickhouse> insert into quakes.events_landing format TabSeparated < data/prepared/$batch.tsv   ($(wc -l < "data/prepared/$batch.tsv" | tr -d ' ') rows; Null engine -> MVs -> events_by_net, events_by_date, mart_daily_net)"
  ch --query "insert into quakes.events_landing format TabSeparated" < "data/prepared/$batch.tsv"
}

mart_state() {
  q_ch "
    select
      countIf(event_date < '2025-04-01') as history_rows,
      countIf(event_date >= '2025-04-01') as new_rows_physical,
      uniqExactIf((event_date, net), event_date >= '2025-04-01') as new_keys,
      sumIf(events, event_date >= '2025-04-01') as new_events_sum,
      (select count() from system.parts where database = 'quakes' and table = 'mart_daily_net' and active) as active_parts
    from quakes.mart_daily_net"
}

key_detail() {
  echo "clickhouse mart, physical rows of key (2025-04-01, us):"
  q_ch "
    select event_date, net, events, mag_sum, mag_max
    from quakes.mart_daily_net
    where event_date = '2025-04-01' and net = 'us'
    order by events"
  echo "clickhouse mart, key merged at read time (group by):"
  q_ch "
    select event_date, net, sum(events) as events_total, sum(mag_sum) as mag_sum_total,
           max(mag_max) as mag_max_total, toDecimal128(sum(mag_sum), 15) / sum(events) as mag_avg
    from quakes.mart_daily_net
    where event_date = '2025-04-01' and net = 'us'
    group by event_date, net"
  echo "postgres, direct aggregation of quakes.events for the same key:"
  q_pg "
    select event_date, net, count(*) as events_total, sum(magnitude) as mag_sum_total,
           max(magnitude) as mag_max_total, trunc(avg(magnitude), 15) as mag_avg
    from quakes.events
    where event_date = '2025-04-01' and net = 'us' and event_type = 'earthquake'
    group by event_date, net"
}

raw_state() {
  q_ch "
    select 'events_by_net' as table_name, count() as physical_rows, uniqExact(event_id) as distinct_event_id,
           (select count() from quakes.events_by_net final) as rows_with_final
    from quakes.events_by_net
    union all
    select 'events_by_date', count(), uniqExact(event_id), (select count() from quakes.events_by_date final)
    from quakes.events_by_date"
}

{
  section "schema: postgres"
  pg -f - < sql/pg/01_schema.sql
  section "schema: clickhouse (Null landing -> 2 ReplacingMergeTree via MVs)"
  ch --multiquery < sql/ch/01_schema.sql
  section "load history (event_date < 2025-04-01)"
  load_batch history
  section "postgres indexes + vacuum analyze"
  pg -f - < sql/pg/03_indexes.sql
  section "mart: create target table + incremental MV, backfill history from events_by_net"
  ch --multiquery < sql/ch/02_mart.sql
  ch --multiquery < sql/ch/03_backfill.sql
  mart_state
} 2>&1 | save 00_load_history.txt

{
  section "transfer check after history"
  python3 scripts/verify_transfer.py history
  section "mart check on history"
  python3 scripts/compare_results.py mart
} 2>&1 | save 01_check_history.txt

{
  section "mart before new data"
  mart_state
  section "new batch 1 (April 2025, even rows)"
  load_batch batch_1
  section "mart after batch_1"
  mart_state
  key_detail
  python3 scripts/compare_results.py mart --since 2025-04-01
} 2>&1 | save 02_batch_1.txt

{
  section "new batch 2 (April 2025, odd rows, same days and networks as batch 1)"
  load_batch batch_2
  section "mart after batch_2, before merge: partial aggregates of two batches per key"
  mart_state
  key_detail
  python3 scripts/compare_results.py mart --since 2025-04-01
  section "optimize mart final: partial aggregates merged"
  ch --query "optimize table quakes.mart_daily_net final"
  mart_state
  key_detail
  python3 scripts/compare_results.py mart --since 2025-04-01
  section "transfer check after all batches"
  python3 scripts/verify_transfer.py history batch_1 batch_2
} 2>&1 | save 03_batch_2.txt

{
  section "redelivery: batch_2 delivered a second time"
  load_batch batch_2
  section "raw tables right after redelivery"
  raw_state
  section "mart after redelivery"
  mart_state
  key_detail
  python3 scripts/compare_results.py mart --since 2025-04-01 || echo "EXPECTED MISMATCH: the incremental MV counted the redelivered rows again"
} 2>&1 | save 04_redelivery.txt

{
  section "repair: merge raw tables, rebuild mart days >= 2025-04-01 from deduplicated events_by_net"
  ch --multiquery < sql/ch/04_repair_mart.sql
  raw_state
  mart_state
  python3 scripts/compare_results.py mart --since 2025-04-01
  python3 scripts/verify_transfer.py history batch_1 batch_2
} 2>&1 | save 05_repair.txt

ch --query "optimize table quakes.events_by_net final"
ch --query "optimize table quakes.events_by_date final"

./scripts/environment.sh 2>&1 | save environment.txt

python3 scripts/compare_results.py queries 2>&1 | save 06_query_correctness.txt

if [ "${SKIP_MEASURE:-0}" != "1" ]; then
  python3 scripts/measure.py 2>&1 | save 07_measurements.txt
fi

ch --multiquery < sql/ch/05_mpp.sql 2>&1 | save 08_mpp_distribution.txt

echo
echo "done, results in $RESULTS_DIR"
