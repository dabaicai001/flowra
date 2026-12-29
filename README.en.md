# Flowra · 流萤

[简体中文](README.md) · **English** · [Quickstart](docs/quickstart.en.md) · [Docs](docs/README.md) · [Test evidence](docs/evidence/README.md) · [AI guide](llms.txt)

Flowra is a distributed stream processing and change data capture (CDC) platform written in Rust. Use Studio to configure a MySQL snapshot, follow binlog changes and inspect the last checkpoint. The JSON CLI exposes the same permission model to automation.

**Release status** · The MySQL replication candidate for 0.2 passed an implementer review at [`5a1e1eb`](docs/f14.md#final-review). Independent acceptance and release authorization are pending. See [release readiness](docs/release-readiness.md) and [known limits](docs/support-matrix.md).

## How a job runs

1. **Studio** lets you choose tables, check field mappings and set placement rules. The Coordinator validates the plan and schedules it.
2. **Workers** run versioned plugins, split snapshots by primary key and exchange batches directly. The Coordinator stays out of the record path.
3. **Recovery** uses shared checkpoints and a target transaction ledger. A binlog gap stops replication for reconciliation. Tables commit independently.

## Try it locally

Install stable Rust, a C/C++ toolchain and CMake. From the repository root, generate a new development cluster. The certificates last one day. Existing directories are preserved.

```sh
cargo run --locked --example dev_cluster
```

Run each line in a separate terminal.

```sh
cargo run --locked --bin flowra-coordinator -- --config run/cluster/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-a.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-b.json --console
cargo run --locked --bin flowra-studio -- --development --config run/cluster/coordinator.json --listen 127.0.0.1:9752
```

In the Coordinator console, enter `health` to confirm both Workers are online. Install a sample with `plugin install examples/plugins/normalize`, then enter `reload` on each Worker. Open [Studio](http://127.0.0.1:9752) to preview the plugin. Keep this development endpoint local.

The [walkthrough](docs/quickstart.en.md) includes a sample that trims `"  Ada  "` to `"Ada"`, scheduling examples and checkpoint recovery. To inspect permissions with a read-only identity, run

```sh
cargo run --locked --bin flowra -- --config run/cluster/coordinator.json --identity viewer capabilities --json
```

## Streaming development track

The Studio preview below shows a bounded order update and deletion. The canvas, Kafka, Doris, PostgreSQL CDC and SQL have [separate validation scopes](docs/f14-f20.md) outside 0.2. See the [stream Worker](docs/stream-worker.md) for continuous execution and takeover.

![Studio showing a bounded order stream preview](docs/evidence/f14/studio/18-stream.png)

## Explore the project

| Goal | Resources · mostly in Chinese |
| --- | --- |
| Evaluate a deployment | [Operations](docs/deployment.md#production) · [Troubleshooting](docs/troubleshooting.md#prod-troubleshooting) · [Evidence index](docs/evidence/index.json) |
| Build an integration | [Architecture](docs/architecture.md) · [Plugins](docs/plugins.md) · [Streaming semantics](docs/streaming-cdc.md) · [AI capabilities](docs/ai-coverage.json) |
| Contribute | [Roadmap](docs/roadmap.md) · [Contributing](CONTRIBUTING.md) · [Report a security issue](SECURITY.md) |

**License** · [MIT + NO CLAUDE (MITNC-1.0)](LICENSE). The license excludes certain parties. Review the terms before using or redistributing the project.
