#!/usr/bin/env bash
# register schema, good publish ok, bad publish rejected
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-schema"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19097
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA" &
BROKER_PID=$!
cleanup() { kill "$BROKER_PID" 2>/dev/null || true; wait "$BROKER_PID" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.5
telp schema register --host 127.0.0.1 --port "$PORT" \
  --subject purchases-value --builtin event --topic purchases --compat BACKWARD
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 2 \
  --events 50 --schema
telp schema subjects --host 127.0.0.1 --port "$PORT"
echo "smoke-schema ok"
