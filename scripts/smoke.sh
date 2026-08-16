#!/usr/bin/env bash
# broker, gen, consume, meta
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-broker"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19092
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA" &
BROKER_PID=$!
cleanup() { kill "$BROKER_PID" 2>/dev/null || true; wait "$BROKER_PID" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.5
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 4 --events 200
telp consume --host 127.0.0.1 --port "$PORT" --topic purchases --partition 0 \
  --from-beginning --no-follow --limit 20 --group smoke
telp meta --host 127.0.0.1 --port "$PORT"
echo "smoke ok"
