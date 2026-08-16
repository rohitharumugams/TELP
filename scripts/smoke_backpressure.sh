#!/usr/bin/env bash
# max_lag holds the producer until something commits
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-backpressure"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19098
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA" --max-lag 20 &
BROKER_PID=$!
cleanup() {
  kill "$CONS_PID" 2>/dev/null || true
  kill "$BROKER_PID" 2>/dev/null || true
  wait "$CONS_PID" 2>/dev/null || true
  wait "$BROKER_PID" 2>/dev/null || true
}
CONS_PID=""
trap cleanup EXIT

sleep 0.5
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 1 --events 0
telp consume --host 127.0.0.1 --port "$PORT" --topic purchases --partition 0 \
  --from-beginning --group bp --limit 80 --commit-every 1 --max-records 10 &
CONS_PID=$!
sleep 0.3
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 1 --events 80
wait "$CONS_PID"
CONS_PID=""
echo "smoke-backpressure ok"
