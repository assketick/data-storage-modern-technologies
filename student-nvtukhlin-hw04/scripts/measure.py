import csv
import json
import statistics
import time
import uuid

from common import CH, PG, RESULTS, ch_rows, read_sql, run

QUERIES = ["q1_net", "q2_week", "q3_wide"]
CH_TABLES = {
    "events_by_net": "ReplacingMergeTree ORDER BY (net, event_date, event_id)",
    "events_by_date": "ReplacingMergeTree ORDER BY (event_date, net, event_id)",
}
PG_VARIANT = "heap + btree(net, event_date) + btree(event_date)"
RUNS = 5
PG_METER = "EXPLAIN (ANALYZE, BUFFERS) Execution Time, server side"
CH_METER = "system.query_log event_time_microseconds - query_start_time_microseconds, server side"
FIELDS = [
    "system", "variant", "query", "run", "warmup", "time_ms", "meter", "planning_ms",
    "read_rows", "read_bytes", "selected_parts", "selected_marks", "shared_hit_blocks",
    "shared_read_blocks", "workers_launched", "result_rows", "memory_bytes",
]


def empty_record(**kwargs):
    record = {f: None for f in FIELDS}
    record.update(kwargs)
    return record


def settle_clickhouse():
    for table in CH_TABLES:
        run([CH, "--query", f"optimize table quakes.{table} final"])
    for _ in range(120):
        if ch_rows("select count() from system.merges where database = 'quakes'")[0][0] == "0":
            return
        time.sleep(1)
    raise SystemExit("background merges are still running")


def max_workers(node):
    launched = node.get("Workers Launched", 0)
    for child in node.get("Plans", []):
        launched = max(launched, max_workers(child))
    return launched


def measure_postgres(query, sql):
    records = []
    for i in range(RUNS + 1):
        data = json.loads(run([PG, "-A", "-t", "-c", f"explain (analyze, buffers, format json) {sql}"]))[0]
        plan = data["Plan"]
        records.append(empty_record(
            system="postgres", variant=PG_VARIANT, query=query, run=i, warmup=i == 0,
            time_ms=round(data["Execution Time"], 3), meter=PG_METER,
            planning_ms=round(data["Planning Time"], 3),
            shared_hit_blocks=plan.get("Shared Hit Blocks"),
            shared_read_blocks=plan.get("Shared Read Blocks"),
            workers_launched=max_workers(plan), result_rows=plan.get("Actual Rows"),
        ))
    text = run([PG, "-c", f"explain (analyze, buffers, settings) {sql}"])
    (RESULTS / "plans" / f"pg_{query}.txt").write_text(f"{sql}\n\n{text}")
    return records


def run_clickhouse(tag, query, table, sql):
    for i in range(RUNS + 1):
        run([CH, f"--log_comment={tag}|{query}|{table}|{i}", "--use_query_cache=0", "--format=Null", "--query", sql])
    plan = run([CH, "--format", "TSVRaw", "--query", f"explain indexes = 1 {sql}"])
    estimate = run([CH, "--format", "PrettyCompactMonoBlock", "--query", f"explain estimate {sql}"])
    (RESULTS / "plans" / f"ch_{table}_{query}.txt").write_text(
        f"{sql}\n\n== EXPLAIN indexes = 1 ==\n{plan}\n== EXPLAIN ESTIMATE ==\n{estimate}")


def collect_clickhouse(tag):
    run([CH, "--query", "system flush logs"])
    out = run([CH, "--format", "JSONEachRow", "--query", f"""
        select log_comment,
               dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds) as duration_us,
               read_rows, read_bytes, result_rows, memory_usage,
               ProfileEvents['SelectedParts'] as selected_parts,
               ProfileEvents['SelectedMarks'] as selected_marks
        from system.query_log
        where type = 'QueryFinish' and startsWith(log_comment, '{tag}|')
        order by event_time_microseconds"""])
    records = []
    for line in out.splitlines():
        r = json.loads(line)
        _, query, table, i = r["log_comment"].split("|")
        records.append(empty_record(
            system="clickhouse", variant=f"{table}: {CH_TABLES[table]}", query=query, run=int(i),
            warmup=i == "0", time_ms=int(r["duration_us"]) / 1000, meter=CH_METER,
            read_rows=int(r["read_rows"]), read_bytes=int(r["read_bytes"]),
            selected_parts=int(r["selected_parts"]), selected_marks=int(r["selected_marks"]),
            result_rows=int(r["result_rows"]), memory_bytes=int(r["memory_usage"]),
        ))
    return records


def summarize(records):
    groups = {}
    for r in records:
        groups.setdefault((r["system"], r["variant"], r["query"]), []).append(r)
    summary = []
    for (system, variant, query), rows in groups.items():
        measured = [r for r in rows if not r["warmup"]]
        times = [r["time_ms"] for r in measured]
        first = measured[0]
        summary.append({
            "system": system, "variant": variant, "query": query, "runs": len(times),
            "warmup_ms": next(r["time_ms"] for r in rows if r["warmup"]),
            "times_ms": ";".join(f"{t:.3f}" for t in times),
            "median_ms": round(statistics.median(times), 3), "min_ms": round(min(times), 3),
            "max_ms": round(max(times), 3), "read_rows": first["read_rows"], "read_bytes": first["read_bytes"],
            "selected_marks": first["selected_marks"], "shared_hit_blocks": first["shared_hit_blocks"],
            "shared_read_blocks": first["shared_read_blocks"], "workers_launched": first["workers_launched"],
            "result_rows": first["result_rows"],
        })
    return sorted(summary, key=lambda s: (s["query"], s["system"] != "postgres", s["variant"]))


def write_csv(path, rows):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main():
    (RESULTS / "plans").mkdir(parents=True, exist_ok=True)
    settle_clickhouse()
    run([PG, "-c", "analyze quakes.events"])
    tag = f"hw04-{uuid.uuid4().hex[:8]}"
    records = []
    for query in QUERIES:
        records += measure_postgres(query, read_sql(f"queries/{query}.pg.sql"))
        for table in CH_TABLES:
            run_clickhouse(tag, query, table, read_sql(f"queries/{query}.ch.sql").format(table=table))
    records += collect_clickhouse(tag)

    write_csv(RESULTS / "measurements.csv", records)
    summary = summarize(records)
    write_csv(RESULTS / "summary.csv", summary)
    (RESULTS / "measurements.json").write_text(json.dumps(
        {"tag": tag, "runs": RUNS, "meters": {"postgres": PG_METER, "clickhouse": CH_METER},
         "records": records, "summary": summary}, indent=2))

    print(f"measurement tag={tag}, warmup=1, measured runs={RUNS}")
    print(f"meters: postgres={PG_METER}; clickhouse={CH_METER}\n")
    header = f"{'query':<8} {'system / variant':<62} {'median':>8} {'min':>8} {'max':>8}  {'reads':<44} all runs, ms"
    print(header)
    print("-" * len(header))
    for s in summary:
        if s["system"] == "postgres":
            reads = f"shared hit={s['shared_hit_blocks']} read={s['shared_read_blocks']} workers={s['workers_launched']}"
        else:
            reads = f"rows={s['read_rows']} bytes={s['read_bytes']} marks={s['selected_marks']}"
        name = f"{s['system']} / {s['variant']}"
        print(f"{s['query']:<8} {name:<62} {s['median_ms']:>8.3f} {s['min_ms']:>8.3f} {s['max_ms']:>8.3f}  "
              f"{reads:<44} {s['times_ms']}")


if __name__ == "__main__":
    main()
