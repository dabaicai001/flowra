<p align="center"><img src="docs/assets/flowra.svg" width="88" height="88" alt="Flowra"></p>

# Flowra · 流萤

[简体中文](README.md) · **English** · [Deployment](docs/deployment.md#production) · [Docs](docs/README.md) · [Test evidence](docs/evidence/README.md) · [AI guide](llms.txt)

**Data sync has cost us enough sleep.**

It’s 2 a.m. The job is running again. The alerts have cleared. One message in the team chat still has no reply.

> “Did all those price changes go through? If we replay the batch, will the orders we deleted come back?”

We built Flowra so the person on call can answer with evidence and get back to sleep.

Finance needs the latest total. The warehouse needs to know which orders were canceled. The fraud team needs every price change. One table has to serve all three.

Flowra is a distributed replication and stream processing platform written in Rust. Configure a snapshot and change data capture (CDC) in Studio, inspect checkpoints and track writes awaiting confirmation. The JSON CLI uses the same permissions.

| Route | How it works | Scope |
| --- | --- | --- |
| **MySQL → MySQL** | Follow the snapshot with binlog changes. Commit rows and the batch ledger together. | [0.2 replication candidate](docs/support-matrix.md) |
| **MySQL → Kafka** | Publish the snapshot and binlog changes in ordered batches. | [New plugin, one table per partition](docs/kafka-export.md) |
| **PostgreSQL → Kafka** | Capture changes with triggers and follow the initial snapshot by sequence number. | [New plugin, one table per partition](docs/kafka-export.md) |

Choose **Flowra JSON v1 (default), Canal JSON or Debezium JSON** for Kafka. For a view of the latest state, a separate batch job can apply Flowra JSON to dedicated **MySQL or PostgreSQL mirror tables**. It combines changes to each key within the batch and handles deletes.

**Three Kafka routes use distinct names (see the [T03 display dictionary](docs/v02/design/glossary.md)):**

- **Write to Kafka (database changes)**: database changes → Kafka topic (`org.flowra.kafka.sink`). It only publishes change events; it does not read Kafka or write back to a database. One table per task/partition, at least once, deduplicated downstream by event ID.
- **Read Kafka changes**: Kafka partition → shared change batches (`org.flowra.kafka.source`). It reads by explicit partition offset, provides no global order across partitions, and is currently an independent job not yet wired into managed sync.
- **Kafka → dedicated database mirror tables**: consumes Flowra JSON v1 and merges by primary key into dedicated latest-value mirror tables (`org.flowra.kafka.mirror`). It is not a generic row copy of arbitrary business tables and not a complete audit log; it is currently an independent job not yet wired into managed sync.

Studio’s goal-based plugin search and the sync wizard show the same display names, directions and limits; historical `plugin.toml` names remain searchable compatibility aliases. Pausing stops reading new batches, while the in-flight batch still commits before the task becomes paused. Drain/stop submits no new batches and keeps target data, the deduplication ledger, fences, checkpoints and audit records.

All six source and format combinations passed isolated local connector tests. Managed sync also ran end to end on a local production topology (1 Coordinator + 2 Workers, TLS/mTLS, signed native policy, cgroup v2) through the Studio wizard and the JSON CLI, and the keyed mirror ran as independent `jobs.submit` work. Delivery to Kafka is at least once, so retries can duplicate events. See [setup, format limits and measurements](docs/kafka-export.md).

## When to choose Flowra

If you need to keep two order tables in sync, Flowra handles binlog consumption, the handoff from snapshot to CDC and deduplication at the destination. This path runs without Kafka or Flink. You still need shared storage and dedicated Worker processes.

| Project | Typical use case | Flowra on these routes |
| --- | --- | --- |
| [Canal](https://github.com/alibaba/canal) | Subscribe to the MySQL binlog and forward changes to applications or a message queue | Writes directly to MySQL or publishes Canal JSON to Kafka |
| [Apache Flink](https://flink.apache.org/what-is-flink/flink-applications/) / [Flink CDC](https://github.com/apache/flink-cdc) | Configure database replication and schema evolution with Flink CDC or compute event-time windows with Flink | Lets you map tables and select nodes in Studio. Incompatible schema changes halt writes for review |
| [Debezium](https://github.com/debezium/debezium) | Publish database changes through Kafka Connect for multiple independent consumers | Publishes schemaless Debezium JSON directly from a Rust plugin without a separate Kafka Connect deployment |
| [DataX](https://github.com/alibaba/DataX) | Move data between different systems in offline batches | Follows inserts, updates and deletes after the snapshot in the same job |
| [Apache SeaTunnel](https://github.com/apache/seatunnel) | Build batch and streaming pipelines across systems using a wide range of connectors | Focuses on MySQL replication with per-job Worker placement, resource limits and per-table recovery |

**Before you choose** · The 0.2 candidate requires InnoDB source tables with a single-column integer primary key. Tables commit independently, with no cross-table atomicity. See the [support matrix](docs/support-matrix.md) for all requirements.

## Release status

**MySQL replication candidate for 0.2** · [`5a1e1eb`](docs/f14.md#final-review) passed an implementer review. [Independent acceptance and release authorization](docs/release-readiness.md) are pending.

**Streaming candidate (in preparation)** · The streaming canvas, Kafka, Doris, PostgreSQL CDC and continuous stream tasks are being brought into a new candidate; scope, the A/B/C gap ledger and unverified items are tracked in the [streaming candidate ledger](docs/streaming-candidate.md). The 0.2 candidate `5a1e1eb` is unchanged; the F24 72-hour soak has not run and independent acceptance and release authorization remain open.

## How MySQL to MySQL replication works

1. **Studio** lets you choose tables, check field mappings and set placement rules. The Coordinator validates the plan and schedules it.
2. **Workers** run versioned plugins, split snapshots by primary key and exchange batches directly. The Coordinator stays out of the record path.
3. **Recovery** starts from a shared checkpoint. If the destination commits a batch but the acknowledgment gets lost, the Worker checks the target ledger on retry and avoids writing that batch again. A binlog gap stops replication for reconciliation.

In [one failover drill](docs/f14.md#final-review) on the 0.2 candidate, the test ran continuous writes for 10 minutes in isolated Docker containers on one host and forcibly stopped the active Coordinator twice. After failover, a check of [all 600 updates](docs/evidence/f14/p10-600s.json) found **zero discrepancies**.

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

In Studio, the **Cluster nodes** list opens a standalone Worker detail page with identity, heartbeat and lease, scheduling capacity, host CPU/memory/disk/network samples (showing "no data" when a sample is missing), registered plugins versus the runtime boundary, current allocations and job history, node lifecycle and audit events, redacted configuration, and real maintenance state. The maintenance section offers **Drain (stop accepting new work)** and **Resume scheduling**: a dry-run previews current allocations, strict-pinned non-migratable waiting jobs and alternative node capacity before confirmation. Draining lets running allocations finish safely while strict-pinned jobs wait; resuming re-dispatches them by the original scheduling rules and never force-migrates running allocations. Runtime plugin loading is still delivered by T12. See the [Studio design](docs/studio.md), [Worker protocol](docs/workers.md) and [T04 record](docs/v02/records/T04.md).

The sidebar entry **Data → Data connections** manages reusable connections: name, direction, plugin and non-sensitive configuration, while passwords, tokens and private keys are held only through controlled credential references (the encrypted management vault or a Worker-private alias); table names, mappings and scheduling remain task parameters. Connections are tested on a real eligible Worker with its node and time recorded, show which sync tasks reference them, support revision-checked edits and admin rotation, and cannot be deleted while in use; identities without permission cannot list or read them. The sync wizard reuses saved connections and can create the first task. See the [Studio design](docs/studio.md), [AI CLI](docs/ai-cli.md) and [T06 record](docs/v02/records/T06.md).

**Create workflow** is a node canvas: the library supports search, categories, input/output descriptions, versions and compatibility hints; the canvas supports mouse and keyboard port wiring, multi-select, copy/paste, delete, undo/redo, zoom/fit/locate and shortcut help; the right panel reuses per-node dynamic forms, upstream/downstream wiring, run settings and single-node preview. Graph diagnostics list cycles, dangling inputs, missing plugins, incompatible direction/fields and the current sink publication boundary in one pass, each located to a node/port/field with a fix suggestion. Drafts autosave to the server and a per-identity local backup, recover after offline failures and compare local versus server revisions on conflict without overwriting other editors. Workflow preview reuses bounded `jobs.preview` on an independent Worker step by step, showing each step's input, output and field errors while skipping sinks (zero target writes). Publishing creates an immutable task version with pinned plugin versions/digests and starts no jobs. The current 0.2 logical plan still does not accept sink nodes (T24/T29 scope); target writes continue through sync tasks or native jobs. See the [Studio design](docs/studio.md), [AI CLI](docs/ai-cli.md) and [T07 record](docs/v02/records/T07.md).

The **Operations** sidebar group provides a home workbench, alerts and event search. The workbench prioritizes slow/high-load nodes, offline and lease anomalies, draining nodes, capacity/backpressure waits, strict-pinned waiters, failed jobs/syncs, pending output and lag/backlog, and drills down by time range into Workers, jobs, sync tasks, alert details and event search that retains filters. Alerts are derived read-only at request time from the real node directory/host samples, scheduler jobs, sync records, shared staging and audit; there is no persistent alert service, and an unavailable alert/workbench read never blocks job submission or dispatch. Event search filters by actor, operation, object, outcome, request id and time range, with pagination and the searchable retention range; only admins and unrestricted read-only identities may read audit events. Worker maintenance requires admin or operator; duplicate/unauthorized requests, request-id idempotency, operation records and audit are enforced server-side. Alert rule governance, accounts and the audit center remain in T14/T17/T38. See the [Studio design](docs/studio.md), [Scheduling](docs/scheduling.md), [AI CLI](docs/ai-cli.md) and [T08 record](docs/v02/records/T08.md).

## Streaming development track

The Studio preview below shows a bounded order update and deletion. The streaming canvas, Kafka, Doris, PostgreSQL CDC and continuous stream tasks are included in the [new streaming candidate](docs/streaming-candidate.md) (in preparation). For this round the frontend SQL plan entry is hidden (`SQL_ENTRY_ENABLED=false`) and SQL sliding/session windows are deferred; the F19 backend and historical validation remain, but are not a frontend deliverable. Each record still lists the gaps for continuous execution, full-chain fault recovery with the real connectors and production acceptance ([combined record](docs/f14-f20.md)). See the [stream Worker](docs/stream-worker.md) for continuous execution and takeover.

![Studio showing a bounded order stream preview](docs/evidence/f14/studio/18-stream.png)

## Explore the project

| Goal | Resources · mostly in Chinese |
| --- | --- |
| Evaluate a deployment | [Operations](docs/deployment.md#production) · [Troubleshooting](docs/troubleshooting.md#prod-troubleshooting) · [Evidence index](docs/evidence/index.json) |
| Build an integration | [Architecture](docs/architecture.md) · [Plugins](docs/plugins.md) · [Streaming semantics](docs/streaming-cdc.md) · [AI capabilities](docs/ai-coverage.json) |
| Contribute | [Roadmap](docs/roadmap.md) · [Contributing](CONTRIBUTING.md) · [Report a security issue](SECURITY.md) |

**License** · [MIT + NO CLAUDE (MITNC-1.0)](LICENSE). The license excludes certain parties. Review the terms before using or redistributing the project.
