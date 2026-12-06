#!/usr/bin/env bash
set -euo pipefail
MONTH="${1:-2026-09}"
SENSOR="${2:-pms5003}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA_DIR="$ROOT/data"
NAME="${MONTH}_${SENSOR}"
ZIP="$DATA_DIR/$NAME.zip"
CSV="$DATA_DIR/$NAME.csv"
URL="https://archive.sensor.community/csv_per_month/$MONTH/$NAME.zip"
mkdir -p "$DATA_DIR"
if [ -f "$CSV" ]; then
  echo "Already present: $CSV"
  exit 0
fi
if [ ! -f "$ZIP" ]; then
  echo "Downloading $URL"
  curl -fL --retry 3 -o "$ZIP" "$URL"
fi
echo "Extracting $ZIP"
if command -v unzip >/dev/null 2>&1; then
  unzip -o -q "$ZIP" -d "$DATA_DIR"
else
  python -c "import sys,zipfile; zipfile.ZipFile(sys.argv[1]).extractall(sys.argv[2])" "$ZIP" "$DATA_DIR"
fi
[ -f "$CSV" ] || { echo "No $CSV after extraction" >&2; exit 1; }
echo "Ready: $CSV"
