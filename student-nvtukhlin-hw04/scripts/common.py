import os
import re
import subprocess
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PG = str(ROOT / "scripts" / "pg.sh")
CH = str(ROOT / "scripts" / "ch.sh")
NUM_RE = re.compile(r"^-?\d+(\.\d+)?$")

_results = Path(os.environ.get("RESULTS_DIR", "results"))
RESULTS = _results if _results.is_absolute() else ROOT / _results


def run(cmd, stdin=None):
    p = subprocess.run(cmd, input=stdin, capture_output=True, text=True)
    if p.returncode != 0:
        raise SystemExit(f"command failed: {' '.join(cmd[:2])} ...\n{p.stderr.strip()}")
    return p.stdout


def read_sql(relative):
    return (ROOT / "sql" / relative).read_text()


def parse_tsv(text):
    return [line.split("\t") for line in text.splitlines() if line != ""]


def pg_rows(sql):
    return parse_tsv(run([PG, "-A", "-t", "-F", "\t", "-P", "null=\\N", "-c", sql]))


def pg_copy(sql):
    return parse_tsv(run([PG, "-c", f"copy ({sql}) to stdout"]))


def ch_rows(sql, *settings):
    return parse_tsv(run([CH, *settings, "--format", "TabSeparated", "--query", sql]))


ESCAPES = {"\\": "\\", "t": "\t", "n": "\n", "r": "\r", "b": "\b", "f": "\f", "v": "\v", "0": "\0", "'": "'"}


def unescape(value):
    if "\\" not in value:
        return value
    out = []
    i = 0
    while i < len(value):
        if value[i] == "\\" and i + 1 < len(value):
            out.append(ESCAPES.get(value[i + 1], value[i + 1]))
            i += 2
        else:
            out.append(value[i])
            i += 1
    return "".join(out)


def norm(value):
    if value == "\\N":
        return None
    value = unescape(value)
    if NUM_RE.match(value):
        s = format(Decimal(value), "f")
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return "0" if s in ("-0", "") else s
    return value


def norm_row(row):
    return tuple(norm(v) for v in row)


def fmt(row):
    return " | ".join("NULL" if v is None else v for v in row)
