#!/usr/bin/env bash
# process some, kill, restore, finish
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-checkpoint"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19095
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA/broker" &
BROKER_PID=$!
cleanup() { kill "$BROKER_PID" 2>/dev/null || true; wait "$BROKER_PID" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.4
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 4 \
  --events 200 --purchase-ratio 1.0 --seed 7

# First pass: consume 80, leave open windows (no eos). Then kill-style stop via limit+no-eos.
telp process --host 127.0.0.1 --port "$PORT" --topic purchases --group revenue \
  --from-beginning --window tumbling --window-ms 60000 --lateness-ms 60000 \
  --late-policy UPDATE --state-dir "$DATA/state" --sqlite "$DATA/hot.db" \
  --checkpoint-every 25 --worker-id proc-1 --no-eos --limit 80

# Resume from checkpoint and drain the rest.
telp process --host 127.0.0.1 --port "$PORT" --topic purchases --group revenue \
  --window tumbling --window-ms 60000 --lateness-ms 60000 \
  --late-policy UPDATE --state-dir "$DATA/state" --sqlite "$DATA/hot.db" \
  --checkpoint-every 25 --worker-id proc-1 --idle-timeout 0.5

telp metrics --sqlite "$DATA/hot.db" --limit 8
echo "checkpoint smoke ok"
