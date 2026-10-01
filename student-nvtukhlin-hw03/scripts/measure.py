import re
import statistics
import subprocess
import sys

NARROW = """
select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
from {table}
where net = 'nc' and event_date >= '2023-06-01' and event_date < '2023-06-08'
group by net;
"""

WIDE = """
select net, count(*) as events, round(avg(magnitude), 2) as avg_mag, max(magnitude) as max_mag
from {table}
where event_date >= '2022-05-01' and event_date < '2025-05-01'
group by net
order by events desc;
"""

EXEC_RE = re.compile(r"Execution Time:\s+([\d.]+)\s+ms")


def run_explain(query):
    cmd = ["./psql_perf.sh", "-c", f"explain (analyze, buffers) {query}"]
    out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    m = EXEC_RE.search(out)
    if not m:
        raise SystemExit(f"no Execution Time found:\n{out}")
    return float(m.group(1)), out


def measure(label, query_template, table):
    query = query_template.format(table=table)
    warmup_ms, warmup_plan = run_explain(query)
    times = []
    for _ in range(5):
        ms, _ = run_explain(query)
        times.append(ms)
    median = statistics.median(times)
    print(f"== {label} | table={table} ==")
    print(f"warmup: {warmup_ms:.3f} ms")
    print(f"5 runs (ms): {', '.join(f'{t:.3f}' for t in times)}")
    print(f"median: {median:.3f} ms")
    print(warmup_plan)
    return times, median


if __name__ == "__main__":
    variant = sys.argv[1]
    table = sys.argv[2]
    measure(f"{variant} / narrow", NARROW, table)
    measure(f"{variant} / wide", WIDE, table)
