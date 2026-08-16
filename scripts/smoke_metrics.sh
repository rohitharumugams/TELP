#!/usr/bin/env bash
# scrape /metrics after a few publishes
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/data/smoke-metrics"
rm -rf "$DATA"
mkdir -p "$DATA"

PORT=19099
METRICS=19102
telp broker --host 127.0.0.1 --port "$PORT" --data-dir "$DATA" --metrics-port "$METRICS" &
BROKER_PID=$!
cleanup() { kill "$BROKER_PID" 2>/dev/null || true; wait "$BROKER_PID" 2>/dev/null || true; }
trap cleanup EXIT

sleep 0.5
telp gen --host 127.0.0.1 --port "$PORT" --topic purchases --partitions 1 --events 40
python - <<PY
import urllib.request
text = urllib.request.urlopen("http://127.0.0.1:19102/metrics").read().decode()
assert "telp_events_ingested_total" in text, text[:500]
assert "telp_up 1.0" in text
print(text.split("telp_events_ingested_total")[-1][:120])
print("smoke-metrics ok")
PY
