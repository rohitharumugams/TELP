#!/usr/bin/env bash
# 3 brokers, kill leader, publish still works
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-replica"
rm -rf "$DATA"
mkdir -p "$DATA/n1" "$DATA/n2" "$DATA/n3"

telp broker --host 127.0.0.1 --port 19101 --node-id n1 --data-dir "$DATA/n1" &
N1=$!
sleep 0.3
telp broker --host 127.0.0.1 --port 19102 --node-id n2 --data-dir "$DATA/n2" --join 127.0.0.1:19101 &
N2=$!
telp broker --host 127.0.0.1 --port 19103 --node-id n3 --data-dir "$DATA/n3" --join 127.0.0.1:19101 &
N3=$!
cleanup() { kill "$N1" "$N2" "$N3" 2>/dev/null || true; wait "$N1" "$N2" "$N3" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.6
telp gen --host 127.0.0.1 --port 19101 --topic purchases --partitions 1 \
  --replication-factor 3 --events 50 --purchase-ratio 1.0 --seed 3

echo "killing leader n1…"
kill "$N1" 2>/dev/null || true
wait "$N1" 2>/dev/null || true
N1=
sleep 2.2

telp gen --host 127.0.0.1 --port 19102 --topic purchases --partitions 1 \
  --replication-factor 3 --events 20 --purchase-ratio 1.0 --seed 4
telp meta --host 127.0.0.1 --port 19102
echo "replica smoke ok"
