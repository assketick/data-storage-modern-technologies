import argparse
import sys
from collections import Counter
from decimal import Decimal, getcontext

from common import ch_rows, fmt, norm_row, pg_rows, read_sql

getcontext().prec = 60

QUERIES = ["q1_net", "q2_week", "q3_wide"]
TABLES = ["events_by_net", "events_by_date"]
AVG_TOLERANCE = Decimal("1e-12")


def oneline(sql):
    return " ".join(sql.split())


def diff(rows_a, rows_b):
    ca, cb = Counter(rows_a), Counter(rows_b)
    return ca - cb, cb - ca


def compare_queries():
    ok_all = True
    for q in QUERIES:
        pg_sql = read_sql(f"queries/{q}.pg.sql")
        ch_sql = read_sql(f"queries/{q}.ch.sql")
        pg = [norm_row(r) for r in pg_rows(pg_sql)]
        print(f"\n## {q}")
        print(f"postgres>   {oneline(pg_sql)}")
        print(f"clickhouse> {oneline(ch_sql)}")
        print(f"postgres rows={len(pg)}, first rows:")
        for r in pg[:3]:
            print(f"    {fmt(r)}")
        for table in TABLES:
            ch = [norm_row(r) for r in ch_rows(ch_sql.format(table=table))]
            only_pg, only_ch = diff(pg, ch)
            same_order = pg == ch
            ok = not only_pg and not only_ch and same_order
            ok_all &= ok
            print(f"  vs clickhouse.{table}: rows={len(ch)} only_in_postgres={sum(only_pg.values())} "
                  f"only_in_clickhouse={sum(only_ch.values())} same_order={same_order} "
                  f"-> {'MATCH' if ok else 'MISMATCH'}")
            for r in list(only_pg)[:3]:
                print(f"      only postgres:   {fmt(r)}")
            for r in list(only_ch)[:3]:
                print(f"      only clickhouse: {fmt(r)}")
    print(f"\nRESULT: {'ALL QUERY RESULTS MATCH' if ok_all else 'MISMATCH'}")
    return ok_all


def compare_mart(since):
    pg_sql = read_sql("queries/mart.pg.sql")
    ch_sql = read_sql("queries/mart.ch.sql")
    print(f"postgres>   {oneline(pg_sql)}")
    print(f"clickhouse> {oneline(ch_sql)}")
    pg = [norm_row(r) for r in pg_rows(pg_sql)]
    ch = [norm_row(r) for r in ch_rows(ch_sql)]
    pg_keyed = [r[:7] for r in pg]
    only_pg, only_ch = diff(pg_keyed, ch)
    ch_by_key = {(r[0], r[1]): r for r in ch}
    max_avg_diff = Decimal(0)
    for r in pg:
        c = ch_by_key.get((r[0], r[1]))
        if c is not None:
            max_avg_diff = max(max_avg_diff, abs(Decimal(c[3]) / Decimal(c[2]) - Decimal(r[7])))
    physical = ch_rows("select count() from quakes.mart_daily_net")[0][0]
    events_pg = sum(int(r[2]) for r in pg)
    events_ch = sum(int(r[2]) for r in ch)
    ok = not only_pg and not only_ch and pg_keyed == ch and max_avg_diff <= AVG_TOLERANCE

    print("mart quakes.mart_daily_net (grain: event_date x net) vs direct aggregation of postgres quakes.events")
    print(f"  keys: postgres={len(pg)} clickhouse={len(ch)} | physical rows in mart table={physical}")
    print(f"  events: postgres={events_pg} clickhouse={events_ch}")
    print(f"  only_in_postgres={sum(only_pg.values())} only_in_clickhouse={sum(only_ch.values())}")
    print(f"  avg check: max |mag_sum/events (mart) - avg(magnitude) (postgres)| = {max_avg_diff:.3E} "
          f"(tolerance {AVG_TOLERANCE})")
    for r in list(only_pg)[:5]:
        print(f"      only postgres:   {fmt(r)}")
    for r in list(only_ch)[:5]:
        print(f"      only clickhouse: {fmt(r)}")

    if since:
        recent = [r for r in pg if r[0] >= since]
        print(f"  keys with event_date >= {since}: {len(recent)}, events={sum(int(r[2]) for r in recent)}; sample:")
        print(f"    {'event_date':<11} {'net':<4} {'pg.events':>9} {'ch.events':>9} {'pg.avg':>10} {'ch.avg':>10}")
        for r in recent[:6]:
            c = ch_by_key.get((r[0], r[1]))
            ch_events = c[2] if c else "-"
            ch_avg = f"{Decimal(c[3]) / Decimal(c[2]):.6f}" if c else "-"
            print(f"    {r[0]:<11} {r[1]:<4} {r[2]:>9} {ch_events:>9} {Decimal(r[7]):>10.6f} {ch_avg:>10}")
    print(f"RESULT: {'MART MATCHES SOURCE' if ok else 'MART MISMATCH'}")
    return ok


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["queries", "mart"])
    parser.add_argument("--since")
    args = parser.parse_args()
    ok = compare_queries() if args.mode == "queries" else compare_mart(args.since)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
