# Native NASDAQ Deployment (2026-12-11)

This document records the non-container deployment on host `mowenhao`.

## Persistent Data

The large data disk is bind-mounted into the requested `/data` path:

```text
/dev/sdb2 -> /home/ubuntu/data -> /data
```

`/etc/fstab` contains:

```text
/home/ubuntu/data /data none bind 0 0
```

All application file data is stored under:

```text
/data/crypto-exchange-data/
/data/nasdaq/2025-11-28/S112825-v50.txt.gz
```

The NASDAQ file is 4,735,308,661 bytes and was verified with `gzip -t`.
SHA-256:

```text
e965ea6f9779c1b5d7b74de4549836ffe29a5f6ff64bb7894186a6f6404baaa4
```

## Components

| Component | Version | Endpoint | Data path |
| --- | --- | --- | --- |
| Go | 1.26.12 | `/usr/local/bin/go` | toolchain under `/usr/local/go1.26.12` |
| MySQL | 8.0.42 | `127.0.0.1:3306` | `/data/crypto-exchange-data/mysql` |
| ClickHouse | 24.8.14.39 | `127.0.0.1:8123`, `127.0.0.1:9000` | `/data/crypto-exchange-data/clickhouse` |
| Kafka | 4.3.2 KRaft | `127.0.0.1:9092`, `127.0.0.1:9093` | `/data/crypto-exchange-data/kafka` |
| Kafka exporter | 1.9.0 | `127.0.0.1:9308` | stateless |
| Prometheus | 3.2.1 | `127.0.0.1:9090` | `/data/crypto-exchange-data/monitoring/prometheus` |
| Grafana | 11.6.0 | `100.110.246.22:3001` | `/data/crypto-exchange-data/grafana` |
| Exchange | current branch | `127.0.0.1:3002`, metrics `127.0.0.1:39090` | `/data/crypto-exchange-data/nasdaq-multisymbol-soak/exchange` |
| NASDAQ replay | current branch | metrics `127.0.0.1:39091` | `/data/crypto-exchange-data/nasdaq-multisymbol-soak` |
| Replay controller | current branch | `39092`, loopback/Tailscale only | same as replay |

No Docker container is used for this deployment.

## Grafana Access

Grafana binds directly to the Tailscale IPv4 address so the Mac peer can open it
through MagicDNS without an ephemeral SSH tunnel:

```text
http://mowenhao.tailb3fb0f.ts.net:3001/d/crypto-exchange-soak
```

Prometheus remains loopback-only. The replay controller is directly reachable
from the tailnet:

```text
http://mowenhao.tailb3fb0f.ts.net:39092/
```

The Grafana admin password is stored only in:

```text
/etc/crypto-exchange/grafana.env
```

Tailscale Serve was not enabled for this tailnet, so the deployment uses a
persistent Tailscale-IP bind rather than `tailscale serve`.

## Install and Verify

```bash
sudo bash deploy/toolchain/install-go-1.26.sh
sudo bash deploy/monitoring/install-native.sh
sudo bash deploy/soak/install.sh
sudo bash deploy/verify-stack.sh
```

`deploy/soak/install.sh` creates the partition plan, pre-partitions the 343,399,559
ITCH messages into 16 CPU-aligned ordered files, installs systemd units, and
starts monitoring.

## Services

```bash
sudo systemctl status \
  mysql clickhouse-server crypto-exchange-kafka \
  crypto-exchange-kafka-exporter crypto-exchange-prometheus crypto-exchange-grafana \
  crypto-exchange crypto-exchange-itchreplay crypto-exchange-itch-observer \
  crypto-exchange-replayctl
```

Validation covers application logins, all Kafka topics, Prometheus targets,
Grafana datasource/dashboard, replay readiness, NASDAQ gzip integrity, and the
online Mac Tailscale peer.

## Fixed-Rate Replay

```bash
sudo /usr/local/libexec/crypto-exchange-rate-sweep
```

The script supports:

```text
RATES
WARMUP_SECONDS
STAGE_SECONDS
SAMPLE_SECONDS
BATCH_SIZE
MAX_BATCH_COMMANDS
PROFILE_SECONDS
```

Artifacts are written under:

```text
/data/crypto-exchange-data/benchmarks/nasdaq-rate-sweep/
```

Full result summary and analysis:

```text
docs/testing/2026-12-11-native-nasdaq-deploy/rate-sweep-analysis.md
```

## Result Summary

| Batch | Target cmd/s | Actual average cmd/s | Last 2m cmd/s | UDS p99 ms | CPU cores | RSS GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128/64 | 15,000 | 14,994 | 14,997 | 98.8 | 0.83 | 2.10 |
| 128/64 | 30,000 | 29,886 | 29,937 | 49.5 | 1.52 | 2.14 |
| 128/64 | 60,000 | 53,066 | 52,088 | 41.0 | 2.74 | 2.24 |
| 128/64 | 100,000 | 56,823 | 52,573 | 47.5 | 2.99 | 2.25 |
| 512/512 | 60,000 | 58,484 | 56,123 | 284.4 | 2.70 | 2.30 |
| 512/512 | 100,000 | 69,945 | 47,072 | 467.9 | 3.63 | 2.36 |
| 512/512 | 150,000 | 70,130 | 45,829 | 462.5 | 3.63 | 2.38 |

All stages finished with zero replay errors and no process restart. CPU peaked at
3.76 of 16 cores. Exchange RSS peaked at 2.38 GiB during the sweep and stabilized
around 2.8 GiB in the live 150K target run. Kafka and ClickHouse consumer lag
stayed below 400 records. The MySQL compact balance projection lag peaked at about
27K and crossed its 4,096 alert threshold, but projection errors stayed zero and
the lag drained between stages.

At the live 150K target, cgroup file cache reached about 12.3 GiB from WAL
segments. This cache is reclaimable and is not Go heap; Exchange anonymous RSS was
about 2.8 GiB. Command WAL reached 191 files / 11.85 GiB after roughly 23 minutes,
so replacing/retaining old segments must be verified during the full soak.

Replay profiles show `batchPlanner.lookup`/`planEviction` map work as the main
replay-side hotspot, while Exchange profiles show substantial
lock/futex/condition-wait time from serialized UDS batch handoff.

Recommended next optimization is multiple ordered in-flight batches per
partition or a lower-cost per-batch eviction index, not another rate increase.

## Test Logs

```text
/data/crypto-exchange-data/logs/tests/
/data/crypto-exchange-data/benchmarks/nasdaq-rate-sweep/
```

Repository-local summaries and profiles:

```text
docs/testing/2026-12-11-native-nasdaq-deploy/
```

## 9. Follow-Up Optimization Validation

The follow-up patch addresses the snapshot publisher race and the unified
transaction wakeup storm identified in the Grafana/pprof analysis:

- serialize account snapshot publish and use unique temporary files;
- wake the exact next unified command waiter instead of broadcasting to all;
- use an atomic bootstrap-sealed fast path;
- raise the large-market `applyCh` default/depth to 256;
- preserve replay eviction cursors across batches;
- show total batch and pure UDS attempt latency together in Grafana;
- reuse the two-mutation stack buffer in finalize.

Post-change fixed-rate results:

| Scenario | Actual avg | Last 2m | Total p99 | CPU | Exchange RSS | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100K target, 512/512 | 99,723/s | 99,763/s | 99.8 ms | 3.43 cores | 3.45 GiB | 0 |
| 150K short stage, 512/512 | 133,508/s | 124,994/s | 99.1 ms | 4.00 cores | 3.38 GiB | 0 |

The full race test and `go vet` pass. The remaining secondary bottleneck is the
MySQL compact projection lag; the next architectural step is a lower-cost
per-market replay eviction queue and a truly sharded unified account writer.

## 10. Cancel Mix Observation

After adding separate replay counters, a 100K target run with `512/512` batches
for 180 seconds produced:

| Metric | Value |
| --- | ---: |
| active cancels | 8,215,495 |
| passive cancels | 613,231 |
| active cancel rate | 45,634/s |
| passive cancel rate | 3,406/s |
| active share | 93.05% |
| passive share | 6.95% |
| replacements | 614,347 |
| errors | 0 |

Active means an ITCH `Cancel`, `Delete`, or `Replace` initiated the cancel.
Passive means the replay adapter evicted a live order to respect outstanding
order limits.

## 11. Per-Market Eviction Queue Result

The replay planner now uses intrusive per-market and global FIFO nodes. In a
150K short stage (`60s` warmup plus `120s` sampling, batch `512/512`):

```text
actual average: 134,077 cmd/s
last 2 minutes: 146,140 cmd/s
total UDS p99: 97.7 ms
active cancels: 9,568,207 (45,556/s)
passive cancels: 4,328,054 (20,606/s)
errors: 0
```

`planEviction` is no longer a top replay CPU frame; `batchPlanner.lookup`
dropped to roughly 9% cumulative. The remaining replay costs are UDS I/O,
action application, and scheduler activity.
