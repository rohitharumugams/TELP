#!/usr/bin/env bash
# gen (with late events), process, print metrics
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-process"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19094
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA/broker" &
BROKER_PID=$!
cleanup() { kill "$BROKER_PID" 2>/dev/null || true; wait "$BROKER_PID" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.4
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 4 \
  --events 300 --purchase-ratio 0.85 --late-events 0.1 --late-ms 8000

telp process --host 127.0.0.1 --port "$PORT" --topic purchases --group revenue \
  --from-beginning --window tumbling --window-ms 5000 --lateness-ms 3000 \
  --late-policy UPDATE --state-dir "$DATA/state" --sqlite "$DATA/hot.db" \
  --lake-dir "$DATA/lake" --limit 300

telp metrics --sqlite "$DATA/hot.db" --limit 10
telp query --lake "$DATA/lake" --report revenue-by-region
echo "process smoke ok"
