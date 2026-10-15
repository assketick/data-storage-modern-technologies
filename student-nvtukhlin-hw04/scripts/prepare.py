import csv
import hashlib
import json
import re
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw"
OUT = ROOT / "data" / "prepared"
MANIFEST = ROOT / "data" / "MANIFEST.json"

WINDOW_START = "2017-05-01"
CUTOFF = "2025-04-01"
WINDOW_END = "2025-05-01"
MAX_SCALE = 15
MAX_INT_DIGITS = 3

TIME_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2}\.\d{3})Z$")
NUM_RE = re.compile(r"^-?\d+(\.\d+)?$")

SOURCE_HEADER = [
    "time", "latitude", "longitude", "depth", "mag", "magType", "nst", "gap", "dmin", "rms",
    "net", "id", "updated", "place", "type", "horizontalError", "depthError", "magError",
    "magNst", "status", "locationSource", "magSource",
]
COLUMNS = [
    "event_id", "event_time", "event_date", "updated_time", "net", "event_type", "status",
    "mag_type", "magnitude", "depth_km", "latitude", "longitude", "place",
]


def fail(message):
    sys.exit(f"prepare: {message}")


def parse_time(value, field, event_id):
    m = TIME_RE.match(value)
    if not m:
        fail(f"{event_id}: unexpected {field} format {value!r}")
    return m.group(1), f"{m.group(1)} {m.group(2)}"


def parse_decimal(value, field, event_id, nullable):
    if value == "":
        if nullable:
            return None
        fail(f"{event_id}: empty {field}")
    if not NUM_RE.match(value):
        fail(f"{event_id}: {field} is not a plain decimal: {value!r}")
    int_part, _, frac = value.lstrip("-").partition(".")
    if len(frac) > MAX_SCALE:
        fail(f"{event_id}: {field} has {len(frac)} decimals > {MAX_SCALE}: {value!r}")
    if len(int_part.lstrip("0")) > MAX_INT_DIGITS:
        fail(f"{event_id}: {field} has more than {MAX_INT_DIGITS} integer digits: {value!r}")
    return value


def parse_text(value, nullable=True):
    if value == "" and nullable:
        return None
    return value


def escape(value):
    if value is None:
        return "\\N"
    return (value.replace("\\", "\\\\").replace("\t", "\\t")
            .replace("\n", "\\n").replace("\r", "\\r"))


def to_record(row):
    event_id = row["id"]
    if not event_id:
        fail("row without id")
    event_date, event_time = parse_time(row["time"], "time", event_id)
    _, updated_time = parse_time(row["updated"], "updated", event_id)
    if not row["net"] or not row["type"] or not row["status"]:
        fail(f"{event_id}: empty net/type/status")
    return {
        "event_id": event_id,
        "event_time": event_time,
        "event_date": event_date,
        "updated_time": updated_time,
        "net": row["net"],
        "event_type": row["type"],
        "status": row["status"],
        "mag_type": parse_text(row["magType"]),
        "magnitude": parse_decimal(row["mag"], "mag", event_id, nullable=False),
        "depth_km": parse_decimal(row["depth"], "depth", event_id, nullable=True),
        "latitude": parse_decimal(row["latitude"], "latitude", event_id, nullable=False),
        "longitude": parse_decimal(row["longitude"], "longitude", event_id, nullable=False),
        "place": parse_text(row["place"]),
    }


def write_tsv(path, records):
    with open(path, "w", encoding="utf-8", newline="") as f:
        for r in records:
            f.write("\t".join(escape(r[c]) for c in COLUMNS) + "\n")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    dates = [r["event_date"] for r in records]
    return {
        "file": f"data/prepared/{path.name}",
        "rows": len(records),
        "sha256": digest,
        "min_event_date": min(dates) if dates else None,
        "max_event_date": max(dates) if dates else None,
        "event_types": dict(Counter(r["event_type"] for r in records).most_common()),
    }


def main():
    files = sorted(RAW.glob("usgs_*.csv"))
    if not files:
        fail("no data/raw/usgs_*.csv, run scripts/fetch_usgs.sh first")

    by_id = {}
    raw_rows = 0
    source_duplicates = 0
    per_month = {}
    for path in files:
        with open(path, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != SOURCE_HEADER:
                fail(f"{path.name}: unexpected header")
            n = 0
            for row in reader:
                n += 1
                rec = to_record(row)
                if not (WINDOW_START <= rec["event_date"] < WINDOW_END):
                    fail(f"{rec['event_id']}: event_date {rec['event_date']} outside window")
                prev = by_id.get(rec["event_id"])
                if prev is not None:
                    source_duplicates += 1
                    if rec["updated_time"] <= prev["updated_time"]:
                        continue
                by_id[rec["event_id"]] = rec
            per_month[path.stem.removeprefix("usgs_")] = n
            raw_rows += n

    records = sorted(by_id.values(), key=lambda r: (r["event_time"], r["event_id"]))
    history = [r for r in records if r["event_date"] < CUTOFF]
    april = [r for r in records if r["event_date"] >= CUTOFF]
    batch_1 = april[0::2]
    batch_2 = april[1::2]

    OUT.mkdir(parents=True, exist_ok=True)
    manifest = {
        "source": "USGS ComCat FDSN event API, format=csv, minmagnitude=2.5, orderby=time-asc",
        "fetched_at": (RAW / "FETCHED_AT.txt").read_text().strip() if (RAW / "FETCHED_AT.txt").exists() else None,
        "window": [WINDOW_START, WINDOW_END],
        "cutoff_history_vs_new": CUTOFF,
        "raw_files": len(files),
        "raw_rows": raw_rows,
        "raw_rows_per_month": per_month,
        "duplicate_ids_in_source": source_duplicates,
        "unique_events": len(records),
        "split_rule": "history: event_date < cutoff; rows with event_date >= cutoff sorted by (event_time, event_id), even positions -> batch_1, odd -> batch_2",
        "columns": COLUMNS,
        "files": [
            write_tsv(OUT / "history.tsv", history),
            write_tsv(OUT / "batch_1.tsv", batch_1),
            write_tsv(OUT / "batch_2.tsv", batch_2),
        ],
    }
    MANIFEST.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")
    for f in manifest["files"]:
        print(f"{f['file']}: rows={f['rows']} dates={f['min_event_date']}..{f['max_event_date']}")
    print(f"raw_rows={raw_rows} unique_events={len(records)} duplicate_ids_in_source={source_duplicates}")


if __name__ == "__main__":
    main()
