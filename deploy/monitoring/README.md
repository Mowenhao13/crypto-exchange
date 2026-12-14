# Native Monitoring Deployment

This directory contains both a Docker Compose reference and the native systemd
deployment used on the current host. The current host does not use containers.

For panel-by-panel explanations of the provisioned Grafana dashboards, see:

- [`docs/monitoring/soak-dashboard-metrics.md`](../../docs/monitoring/soak-dashboard-metrics.md) (`crypto-exchange-soak`)
- [`docs/monitoring/etcd-control-plane-metrics.md`](../../docs/monitoring/etcd-control-plane-metrics.md) (`etcd-control-plane`, 5-node etcd control plane)

## Components

| Component | Unit | Bind address | Persistent storage |
| --- | --- | --- | --- |
| Kafka exporter 1.9.0 | `crypto-exchange-kafka-exporter.service` | `127.0.0.1:9308` | none |
| Prometheus 3.2.1 | `crypto-exchange-prometheus.service` | `127.0.0.1:9090` | `/data/crypto-exchange-data/monitoring/prometheus` |
| Grafana 11.6.0 | `crypto-exchange-grafana.service` | `100.110.246.22:3001` | `/data/crypto-exchange-data/grafana` |

Grafana binds only to the Tailscale IPv4 address, so the Mac peer can access it
through MagicDNS without exposing an unauthenticated LAN listener:

```text
http://mowenhao.tailb3fb0f.ts.net:3001/d/crypto-exchange-soak
```

The administrator password is generated once and stored in:

```text
/etc/crypto-exchange/grafana.env
```

## Install Or Update

```bash
sudo bash deploy/monitoring/install-native.sh
```

The installer is idempotent. It installs the pinned Grafana package, fetches the
Prometheus release when missing, builds the Kafka exporter when missing, installs
provisioning files and units, and verifies readiness.

## Verify

```bash
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://mowenhao.tailb3fb0f.ts.net:3001/api/health
curl -fsS http://127.0.0.1:9308/metrics
sudo bash deploy/verify-stack.sh
```

Grafana provisioning is read-only from the UI:

```text
/opt/crypto-exchange/monitoring/grafana/provisioning
/opt/crypto-exchange/monitoring/grafana/dashboards
```

Edit the repository files under `deploy/monitoring` and rerun the installer
rather than editing installed dashboards directly.
