#!/usr/bin/env bash
# two workers, then leave and rebalance
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-groups"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19093
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA" &
BROKER_PID=$!
cleanup() {
  kill "$W1_PID" "$W2_PID" "$BROKER_PID" 2>/dev/null || true
  wait "$W1_PID" "$W2_PID" "$BROKER_PID" 2>/dev/null || true
}
trap cleanup EXIT

sleep 0.4
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 8 --events 400

telp worker --host 127.0.0.1 --port "$PORT" --topic purchases --group analytics \
  --from-beginning --quiet --limit 200 &
W1_PID=$!
telp worker --host 127.0.0.1 --port "$PORT" --topic purchases --group analytics \
  --from-beginning --quiet --limit 200 &
W2_PID=$!

wait "$W1_PID" "$W2_PID" || true
telp group analytics --host 127.0.0.1 --port "$PORT" || true
telp meta --host 127.0.0.1 --port "$PORT"
echo "group smoke ok"
