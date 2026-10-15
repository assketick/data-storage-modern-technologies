#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

START="${START:-2017-05-01}"
END="${END:-2025-05-01}"
MIN_MAG="${MIN_MAG:-2.5}"
RAW=data/raw
HEADER='time,latitude,longitude,depth,mag,magType,nst,gap,dmin,rms,net,id,updated,place,type,horizontalError,depthError,magError,magNst,status,locationSource,magSource'

mkdir -p "$RAW"

months=$(python3 - "$START" "$END" <<'EOF'
import datetime
import sys
start = datetime.date.fromisoformat(sys.argv[1])
end = datetime.date.fromisoformat(sys.argv[2])
d = start
while d < end:
    nd = (d.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
    print(d.isoformat(), min(nd, end).isoformat())
    d = nd
EOF
)

total=0
while read -r a b; do
  out="$RAW/usgs_${a:0:7}.csv"
  if [ -s "$out" ] && [ "$(head -1 "$out")" = "$HEADER" ]; then
    n=$(( $(wc -l < "$out") - 1 ))
    echo "skip $a..$b: $n (already downloaded)"
    total=$((total + n))
    continue
  fi
  url="https://earthquake.usgs.gov/fdsnws/event/1/query?format=csv&starttime=${a}&endtime=${b}&minmagnitude=${MIN_MAG}&orderby=time-asc"
  ok=0
  for attempt in 1 2 3 4 5; do
    if curl -sf -m 60 -o "$out.tmp" "$url" && [ "$(head -1 "$out.tmp")" = "$HEADER" ]; then
      mv "$out.tmp" "$out"
      ok=1
      break
    fi
    echo "retry $attempt for $a"
    sleep 3
  done
  if [ "$ok" != 1 ]; then
    rm -f "$out.tmp"
    echo "FAILED to download $a..$b" >&2
    exit 1
  fi
  n=$(( $(wc -l < "$out") - 1 ))
  if [ "$n" -ge 20000 ]; then
    echo "month $a has $n rows, FDSN limit reached, split the window" >&2
    exit 1
  fi
  total=$((total + n))
  echo "$a..$b: $n"
  sleep 1
done <<< "$months"

date -u +%Y-%m-%dT%H:%M:%SZ > "$RAW/FETCHED_AT.txt"
echo "window=[$START,$END) min_magnitude=$MIN_MAG" >> "$RAW/FETCHED_AT.txt"
echo "TOTAL=$total"
