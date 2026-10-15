import sys
from collections import Counter
from decimal import Decimal

from common import ROOT, ch_rows, norm_row, pg_copy, pg_rows

COLUMNS = [
    "event_id", "event_time", "event_date", "updated_time", "net", "event_type", "status",
    "mag_type", "magnitude", "depth_km", "latitude", "longitude", "place",
]
TABLES = ["events_by_net", "events_by_date"]

PG_SQL = """select event_id,
       to_char(event_time at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS'),
       event_date::text,
       to_char(updated_time at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS'),
       net, event_type, status, mag_type,
       magnitude::text, depth_km::text, latitude::text, longitude::text, place
from quakes.events"""

CH_SQL = """select event_id, toString(event_time), toString(event_date), toString(updated_time),
       net, event_type, status, mag_type, magnitude, depth_km, latitude, longitude, place
from quakes.{table} final"""


def load_expected(batches):
    expected = {}
    for batch in batches:
        path = ROOT / "data" / "prepared" / f"{batch}.tsv"
        for line in path.read_text(encoding="utf-8").splitlines():
            row = norm_row(line.split("\t"))
            prev = expected.get(row[0])
            if prev is None or row[3] > prev[3]:
                expected[row[0]] = row
    return expected


def stats(rows):
    mag_sum = sum((Decimal(r[8]) for r in rows), Decimal(0))
    return len(rows), format(mag_sum, "f"), min(r[1] for r in rows), max(r[1] for r in rows)


def check(name, rows, expected):
    ids = Counter(r[0] for r in rows)
    duplicates = sum(c - 1 for c in ids.values() if c > 1)
    got = {r[0]: r for r in rows}
    missing = expected.keys() - got.keys()
    extra = got.keys() - expected.keys()
    mismatches = Counter()
    examples = []
    for key in expected.keys() & got.keys():
        for i, column in enumerate(COLUMNS):
            if expected[key][i] != got[key][i]:
                mismatches[column] += 1
                if len(examples) < 5:
                    examples.append(f"      {key}.{column}: expected={expected[key][i]!r} got={got[key][i]!r}")
    ok = not duplicates and not missing and not extra and not mismatches and len(rows) == len(expected)
    print(f"  {name:<32} rows={len(rows):>7} unique_ids={len(ids):>7} duplicate_ids={duplicates} "
          f"missing={len(missing)} extra={len(extra)} mismatched_values={sum(mismatches.values())} "
          f"-> {'OK' if ok else 'FAIL'}")
    for line in examples:
        print(line)
    return ok


def main():
    batches = sys.argv[1:] or ["history", "batch_1", "batch_2"]
    expected = load_expected(batches)
    dumps = {"postgres.quakes.events": [norm_row(r) for r in pg_copy(PG_SQL)]}
    for table in TABLES:
        dumps[f"clickhouse.{table} FINAL"] = [norm_row(r) for r in ch_rows(CH_SQL.format(table=table))]

    print(f"source: data/prepared/{{{','.join(batches)}}}.tsv, latest version per event_id by updated_time")
    print("full row-by-row comparison of all 13 columns (decimals compared by value, times to the millisecond):")
    ok = all(check(name, rows, expected) for name, rows in dumps.items())

    print("\naggregate fingerprint:")
    print(f"  {'dataset':<32} {'rows':>7}  {'sum(magnitude)':>24}  {'min(event_time)':<24} {'max(event_time)':<24}")
    for name, rows in [("source files", list(expected.values()))] + list(dumps.items()):
        n, mag_sum, t_min, t_max = stats(rows)
        print(f"  {name:<32} {n:>7}  {mag_sum:>24}  {t_min:<24} {t_max:<24}")

    print("\nbusiness key uniqueness in storage:")
    n, distinct = pg_rows("select count(*), count(distinct event_id) from quakes.events")[0]
    print(f"  postgres quakes.events: rows={n} distinct_event_id={distinct} (primary key event_id)")
    for table in TABLES:
        n, distinct = ch_rows(f"select count(), uniqExact(event_id) from quakes.{table}")[0]
        final_n = ch_rows(f"select count() from quakes.{table} final")[0][0]
        print(f"  clickhouse {table}: physical_rows={n} distinct_event_id={distinct} rows_with_final={final_n}")

    print(f"\nRESULT: {'TRANSFER OK' if ok else 'TRANSFER MISMATCH'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
