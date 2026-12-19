#!/usr/bin/env bash
# Официальный MovieLens 20M с grouplens.org + проверка md5.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data results
cd data

URL=https://files.grouplens.org/datasets/movielens/ml-20m.zip
[ -f ml-20m.zip ] || curl -fsSL -o ml-20m.zip "$URL"
curl -fsSL -o ml-20m.zip.md5 "$URL.md5"

expected=$(awk '{print $NF}' ml-20m.zip.md5)
actual=$( (md5sum ml-20m.zip 2>/dev/null || md5 -r ml-20m.zip) | awk '{print $1}')
[ "$expected" = "$actual" ] || { echo "md5 mismatch: $expected != $actual" >&2; exit 1; }
echo "md5 ok: $actual"

unzip -oq ml-20m.zip
# README набора содержит лицензию (раздел "Usage License"), храним его рядом с результатами.
cp ml-20m/README.txt ../results/ml-20m_README.txt
ls -la ml-20m
