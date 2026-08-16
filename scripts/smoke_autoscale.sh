#!/usr/bin/env bash
# autoscale one round then exit
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-autoscale"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19111
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA/broker" &
BROKER_PID=$!
cleanup() { kill "$BROKER_PID" 2>/dev/null || true; wait "$BROKER_PID" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.5
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 2 --events 80 --burstiness off
telp autoscale --host 127.0.0.1 --port "$PORT" --topic purchases --group revenue \
  --min-workers 1 --max-workers 2 --state-dir "$DATA/state" --sqlite "$DATA/hot.db" --rounds 1
echo "smoke-autoscale ok"
