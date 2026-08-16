# TELP

TCP Event Log Processor. Broker plus a windowed worker. Purchases go in; region revenue comes out.

The broker keeps an append-only log (partitions, offsets, consumer groups). Processors join a group, window on event time, checkpoint, and write two stores: SQLite for recent windows, Parquet for the raw events. DuckDB queries the lake. There's a small HTML page and `/metrics`.

This is a single-request JSON protocol on asyncio, not Kafka. Numbers in `results/BENCHMARK.md` are from a laptop.

## Run

```bash
python -m venv .venv && source .venv/bin/activate
make install-dev
pytest -q
```

```bash
telp broker --data-dir data/broker --max-lag 5000 --metrics-port 9102
telp gen --topic purchases --partitions 4 --events 2000 --late-events 0.05 --burstiness low --schema
telp process --topic purchases --group revenue --from-beginning \
  --window tumbling --window-ms 5000 --lake-dir data/lake/events --limit 2000
telp query --lake data/lake/events --report revenue-by-region
telp dashboard --port 8080
```

Or `docker compose up --build` and open http://127.0.0.1:8080.

Other commands: `telp meta`, `telp group`, `telp autoscale`, `telp bench`, `telp schema`.

## Layout

```text
src/telp/
  broker/      TCP server, log, groups, replicas
  processor/   windows, watermarks, checkpoints
  sink/        SQLite + Parquet
  query/       DuckDB
  dashboard/   static HTML
  bench/       experiments A-H
  schema/      JSON schemas
  metrics/     Prometheus text
  consumer/ generator/ client/ cli/
```

## Notes

- Delivery is at-least-once. Duplicate `event_id`s are skipped. SQLite commits window rows and the checkpoint blob together; then we commit broker offsets. That is not Kafka transactions.
- The "operator graph" is filter/map/key-by in front of the existing window code.
- Spans are recorded in process. Nothing is shipped to a collector.
- Experiment H needs `kafka-python` and a broker on `127.0.0.1:9093`; otherwise it skips.
- Killing a leader can drop an unacked tail. Failover tests detection and redirect, not zero loss.

`make smoke` and the other `make smoke-*` targets exercise the main paths.
