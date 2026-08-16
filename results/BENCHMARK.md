# TELP benchmark results

Numbers from this machine. Publish is one JSON RPC at a time. H tries Kafka on 127.0.0.1:9093 and skips if it isn't there.

- **Events per experiment:** 1000
- **Python:** 3.14.5
- **Machine:** arm64 / macOS-26.5-arm64-arm-64bit-Mach-O
- **Suite wall time:** 6.65s

## A. Throughput scaling

Publish (single producer, RF=1):

| partitions | events | evt/s | p50 ms |
| --- | --- | --- | --- |
| 1 | 1000 | 9606.3 | 0.09 |
| 2 | 1000 | 10247.8 | 0.09 |
| 4 | 1000 | 9841.3 | 0.09 |

Process (4 partitions, checkpointing off):

| workers | records | evt/s | elapsed s |
| --- | --- | --- | --- |
| 1 | 1000 | 74035.2 | 0.014 |
| 2 | 1000 | 12143.2 | 0.082 |

One event per publish RPC; the processor batches up to 100 on poll, so consume looks faster. Two workers on one broker isn't a speedup at n=1000.

## B. Publish latency

| count | p50 ms | p95 ms | p99 ms | max ms | evt/s |
| --- | --- | --- | --- | --- | --- |
| 1000 | 0.1 | 0.2 | 0.44 | 7.28 | 7241.7 |

Encode, append, ack.

## C. Consumer lag vs producer burst

Write everything first, then one processor drains.

| produced | max lag | time to lag=0 (ms) | process evt/s |
| --- | --- | --- | --- |
| 1000 | 1000 | 23.7 | 58710.0 |

## D. Leader failover

RF=3 cluster, kill n1, publish via n2 after membership timeout.

| pre-failover events | new leader | first publish ms | ok |
| --- | --- | --- | --- |
| 80 | n2 | 364.7 | True |

Unacked records on the dead leader can disappear. This is time-to-redirect, not zero-loss.

## E. Late events

Tumbling 5s windows, 2s allowed lateness, UPDATE policy.

| late % | late events | windows updated | dropped | elapsed s | revenue |
| --- | --- | --- | --- | --- | --- |
| 0.0 | 0 | 0 | 0 | 0.02 | 10289.76 |
| 0.05 | 18 | 18 | 0 | 0.02 | 9763.45 |
| 0.25 | 139 | 139 | 0 | 0.02 | 9806.98 |

UPDATE only touches windows that are still open. At this size the extra late events barely move elapsed time.

## F. Checkpoint interval + crash restore

`checkpoint_every=0` is the no-snapshot baseline.

| every N records | checkpoints | elapsed s | evt/s |
| --- | --- | --- | --- |
| 10 | 100 | 0.16 | 6419.7 |
| 50 | 20 | 0.05 | 18650.9 |
| 200 | 5 | 0.02 | 47585.2 |
| 0 | 0 | 0.01 | 75994.8 |

Crash then restore:

| events | crash after | restore ms | purchases | duplicates skipped |
| --- | --- | --- | --- | --- |
| 1000 | 500 | 0.11 | 1000 | 0 |

Revenue after restore should match a clean run. Uncheckpointed records replay; already-seen event_ids are skipped.

## G. Backpressure on/off

Slow consumer (1 record, 8ms sleep). Off = dump the burst. On = publish blocks once unconsumed records hit max_lag.

| mode | max_lag | produce s | produce evt/s | waits | rejects |
| --- | --- | --- | --- | --- | --- |
| off | 0 | 0.016 | 5052.2 | 0 | 0 |
| on | 16 | 0.673 | 118.9 | 60 | 60 |

Each publish already waits for an ack. max_lag is on top of that: it caps unconsumed records.

## H. Kafka comparison

Same N publishes. Needs kafka-python and a broker on 127.0.0.1:9093.

| system | events | elapsed s | evt/s | note |
| --- | --- | --- | --- | --- |
| telp | 200 | 0.032 | 6221.3 |  |
| kafka | — | — | — | kafka-python not installed (pip install 'telp[kafka]') |

## How to reproduce

```bash
telp bench --events 1000 --out results
```

Also writes `latest.json`.

