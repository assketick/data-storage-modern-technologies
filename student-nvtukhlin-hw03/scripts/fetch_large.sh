#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/.."

OUT=data/large/usgs_20220501_20250501.csv
mkdir -p data/large
date -u +%Y-%m-%dT%H:%M:%SZ > data/large/FETCHED_AT.txt

python3 - <<'EOF' > /tmp/hw03_months.txt
import datetime
start = datetime.date(2022, 5, 1)
end = datetime.date(2025, 5, 1)
d = start
while d < end:
    nd = (d.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
    if nd > end:
        nd = end
    print(d.isoformat(), nd.isoformat())
    d = nd
EOF

: > "$OUT.tmp"
first=1
total=0
while read -r a b; do
  url="https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime=${a}&endtime=${b}&minmagnitude=2.5&orderby=time-asc"
  tmp=$(mktemp)
  curl -s -m 40 -o "$tmp" "$url"
  n=$(( $(wc -l < "$tmp") - 1 ))
  if [ "$first" = "1" ]; then
    cat "$tmp" >> "$OUT.tmp"
    first=0
  else
    tail -n +2 "$tmp" >> "$OUT.tmp"
  fi
  total=$((total + n))
  echo "$a..$b: $n"
  rm -f "$tmp"
done < /tmp/hw03_months.txt

mv "$OUT.tmp" "$OUT"
echo "TOTAL=$total"
wc -l "$OUT"
