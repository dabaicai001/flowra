<p align="center"><img src="docs/assets/flowra.svg" width="88" height="88" alt="Flowra"></p>

# Flowra · 流萤

[简体中文](README.md) · **English** · [Deployment](docs/deployment.md#production) · [Docs](docs/README.md) · [Test evidence](docs/evidence/README.md) · [AI guide](llms.txt)

Flowra is a distributed stream processing and change data capture (CDC) platform written in Rust. Use Studio to configure a MySQL snapshot, follow binlog changes and inspect the last checkpoint. The JSON CLI exposes the same permission model to automation.

**Release status** · The MySQL replication candidate for 0.2 passed an implementer review at [`5a1e1eb`](docs/f14.md#final-review). Independent acceptance and release authorization are pending. See [release readiness](docs/release-readiness.md) and [known limits](docs/support-matrix.md).

## How a job runs

1. **Studio** lets you choose tables, check field mappings and set placement rules. The Coordinator validates the plan and schedules it.
2. **Workers** run versioned plugins, split snapshots by primary key and exchange batches directly. The Coordinator stays out of the record path.
3. **Recovery** uses shared checkpoints and a target transaction ledger. A binlog gap stops replication for reconciliation. Tables commit independently.

## Deployment and operation

Copy the [inventory](examples/production/cluster.json) to `cluster.json` and set node addresses, DNS domain, shared PostgreSQL and S3 endpoints, and account roles. Build the release binaries and generate per-node production settings in a new directory.

```sh
cargo build --locked --release -p flowra -p flowra-mysql-source -p flowra-mysql-sink --bins
target/release/flowra-deploy cluster.json rendered
```

Follow the [deployment guide](docs/deployment.md#production) to provision certificates, encrypted vaults, signed grants, shared storage and resource isolation. Install the binaries on the service path and distribute each node’s directory under `rendered` to its host. Run the first three commands as separate services on their respective hosts. Use the last command to verify Worker registration.

```sh
flowra-coordinator --config /etc/flowra/coord-a/node.json
flowra-worker --config /etc/flowra/worker-a/node.json
flowra-worker --config /etc/flowra/worker-b/node.json
flowra --config /etc/flowra/coord-a/node.json --identity alice resources list node --json
```

[Configure Studio access and plugins](docs/ui02.md). Production requires client certificates and supports an additional password or enterprise OIDC login. Choose **Create workflow** to browse installed sources, transforms, actions and sinks. Workers fetch pinned artifacts on demand. The generator leaves infrastructure, secrets and release approval to the operator.

## Streaming development track

The Studio preview below shows a bounded order update and deletion. The canvas, Kafka, Doris, PostgreSQL CDC and SQL are implemented in the current development tree with per-item validation records ([combined record](docs/f14-f20.md)), but are outside the 0.2 MySQL replication candidate; each record still lists the gaps for continuous execution, full-chain fault recovery with the real connectors and production acceptance. See the [stream Worker](docs/stream-worker.md) for continuous execution and takeover.

![Studio showing a bounded order stream preview](docs/evidence/f14/studio/18-stream.png)

## Explore the project

| Goal | Resources · mostly in Chinese |
| --- | --- |
| Evaluate a deployment | [Operations](docs/deployment.md#production) · [Troubleshooting](docs/troubleshooting.md#prod-troubleshooting) · [Evidence index](docs/evidence/index.json) |
| Build an integration | [Architecture](docs/architecture.md) · [Plugins](docs/plugins.md) · [Streaming semantics](docs/streaming-cdc.md) · [AI capabilities](docs/ai-coverage.json) |
| Contribute | [Roadmap](docs/roadmap.md) · [Contributing](CONTRIBUTING.md) · [Report a security issue](SECURITY.md) |

**License** · [MIT + NO CLAUDE (MITNC-1.0)](LICENSE). The license excludes certain parties. Review the terms before using or redistributing the project.
