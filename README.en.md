# Flowra

The [stream job guide](docs/stream-worker.md) covers SQL on Rust Workers, PostgreSQL lookup on cache misses, shared checkpoints, online rescaling and mirror reconciliation. Submit and cancel native jobs from the Studio editor. Version 0.1.1 can renew sessions on the same Worker allocation with `continuous-v1`. A single round remains the default.

> **Current status (2026-12-28)**　The 0.2 MySQL sync candidate `5a1e1eb` passed the [F14 implementer's review](docs/f14.md). Independent user acceptance and release authorization remain open. [F15–F23](docs/f14-f20.md) cover specific tested scenarios outside 0.2. See [stream capacity and upgrades](docs/stream-capacity.md) for quotas, retention and recovery. The F24 72-hour soak has not run.
>
> Historical entries below are retained in chronological order; statements such as "F14 paused", "no release authorized" or "P09–P12 not yet accepted" describe the state at that time, not the current conclusion. The current conclusion is the status above, the [F14 acceptance record](docs/f14.md) and the [support matrix](docs/support-matrix.md). The linked operations documents are currently in Chinese.

**F15–F20 development scope:** the node editor adds a [node canvas with single-upstream selection and upstream-preview reuse plus an SQL aggregate plan panel](docs/studio.md#f14-f20-studio-canvas), and the cluster nodes page shows [direct-transfer diagnostics](docs/studio.md#f14-f20-transfer-diagnostics) when Workers report them; `org.flowra.stream.sum@0.1.0` is an aggregation plugin limited to a single bounded preview ([semantics and limits](docs/streaming-cdc.md#f14-f20-stream-sum)), with no state persistence wired. These are local-verification features only; end-to-end production validation remains open and the F24 72-hour soak has not been run.

[P12c security migration](docs/p12c.md) requires a signed native policy and a separate trust file on production Workers. Production Studio requires browser client certificates and a `--browser-identities` mapping. Provision both before upgrading. Unsigned policies and shared browser identities are rejected. [This candidate's re-run](docs/p12c.md#同版复验) passed P03/P04/P05/P07/P09/P11/P12 drills and the browser check. P01b measured 1.424x against a 3x preset and P08 rose 17.09% against a 10% preset; per the user's 2026-12-28 baseline rule, the facts and gaps are recorded and both are accepted as passed. The intermittent combined-P06 timeouts were recorded as a non-blocking timing observation after each split run passed, and are now fixed by restoring dispatch state after a transient job-store failure. The complete [self-review manifest](docs/evidence/p12c/admission/review.json) passes `p12-gate.mjs self-review` in a worktree at candidate `134e7df`; P12 is passed. On 2026-12-28 the user authorized release; after the P06 timeout fix was regression-tested, F14 was opened. The F24 72-hour soak has not been executed.

New managed MySQL syncs wait **50 ms** by default before the next incremental poll. Existing jobs retain their settings. Set `pollIntervalMs` to 50–60000 ms via [`syncs.save`](docs/ai-cli.md). Scheduling, reads and commits add to the observed latency.

(Historical state) The [P-series self-review](docs/p01b-50.md) was blocked at that point; F14 was paused and no release was authorized. This was later superseded by [P12c](docs/p12c.md) and the user's 2026-12-28 rule; see the current status above. Workers report free slots at registration and send plugin results sooner. Stale drain requests can no longer pause resumed group members. The [drill report](docs/p12b.md) covers backup restoration and database failover.

[P12b retest](docs/p12b.md) uses Rust MySQL source 1.3.1 with sink 1.3.0. The source bounds reopens after early EOF and rechecks server identity and the original log range. A verified gap still stops synchronization.

[P11b and P12b](docs/p12b.md) add shared audit archives and capacity alerts. Rust MySQL source and sink 1.3.0 support compressed log shards as a pair. Published jobs retain their pinned plugins. At that point concurrent recovery and matched performance checks remained open and F14 stayed on hold (historical state).

[P11](docs/p11.md) adds the read-only `process.observe` API, Prometheus rules, separate latency measurements in Studio and an isolated restore drill. Rust MySQL source 1.2.1 reports log distance and source commit time. The sink stays at 1.2.0. Published jobs retain their pinned versions. Three restored data volumes reconciled across 12,000 rows in 55.24 seconds. [P12](docs/p12.md) adds evidence replay and independent admission checks. At that point catch-up and management connectivity failures under contention remained open and F14 stayed paused (historical state). The 72-hour product run belongs to F24 and has not been run; no release is authorized (F14 is still not accepted).

[P10](docs/p10.md) adds staging quotas, capacity warnings, idle deduplication and deferred collection to managed Rust MySQL 1.2.0 syncs. Studio can drain and stop a sync, move it to the recycle bin and reclaim its original identity. Published jobs keep their pinned versions. In a 600-second Docker simulation with three Coordinators and four Workers, all 600 updates matched in order across two leader crashes. At that point P11, P12 and F24 still had open gates and F14 was paused (historical state); F24 has still not been run.

**[P07](docs/p07.md) passed the [Docker multi-host simulation](docs/p07-docker.md)**. Studio supports multi-table groups, database discovery, automatic admission of new tables, dynamic scheduling, distributed primary-key range snapshots and bounded Worker transfers. The Rust 1.1.0 connectors commit each table independently. Across three steady-state trials, four Workers delivered 4.052 times the median throughput of one Worker. [P08](docs/p08.md) adds an end-to-end management connection deadline, queue backpressure and mixed-load validation. [P09](docs/p09.md) adds PostgreSQL leader leases, transactional fencing and authenticated Worker failover across Coordinator endpoints. Candidates validate local credentials before election. MySQL source 1.1.1 handles early end-of-stream at verified transaction boundaries. Existing jobs keep their pinned artifacts. (Historical state: at that point P09–P12 still had open gates and F14 was paused; see the top for the current P12/F14 status.)

**[P06f](docs/p06f.md) completes the P06 single-table production path (local isolated verification only; not whole-product production readiness; F14 was paused at that point, a historical state):** target plugin `org.flowra.mysql.sink@1.0.2` exposes `ledger_retention_batches` in its dynamic form. Real-service fixtures add a Coordinator SIGKILL during the source snapshot, source DDL `schema_changed` with zero target writes plus calibrated recovery, and a **10-minute** sustained sync (600 s, 1,799 transactions, 7,116/7,116 changes caught up; two Coordinator SIGKILL/restarts and one target write fault recovered through the original decision; target ledger bounded at 32 batches; Worker peak RSS 71,792 KiB). Per the user's 2026-12-25 decision, the **>=72-hour** unified soak moves to **F24**; P06 does not claim 72 hours. Real multi-host/HA, full GC/observability and release authorization were still P07-P12/F24 at that point (later delivery is covered by P12c and the top status).

[简体中文](README.md) · [Architecture](docs/architecture.md) · [Plugin contract](docs/plugins.md) · [Roadmap](docs/roadmap.md) · [Development plan](docs/development-plan.md)

**Production remediation is underway. F14 remains paused.** *(Historical milestone record; subsequent work delivered P02b–P12c, and F14 was opened. F14 passed self-review and release is pending authorization; see the current status at the top.)* [P01a](docs/p01.md) delivers trusted resident Rust plugin hosting, independent Worker authorization, per-allocation CPU/memory/Linux disk isolation, process-tree cleanup and bounded multi-page reads. P01a is accepted on local Windows/WSL and remote CI for the host-side scope only. [P02a](docs/p02.md) delivers the `flowra-store` production storage adapters: versioned PostgreSQL/MySQL 8 metadata (plans, jobs, sync tasks, commit decisions, idempotency, audit, migrations and rollback), an S3-compatible immutable content-addressed object store (SigV4, conditional writes, multipart retry/abort, integrity checks and a bounded rebuildable local cache), Flowra's built-in lightweight replicated blob store and an HDFS (WebHDFS) adapter, verified against isolated PostgreSQL 16, MySQL 8.0.46, RustFS/rclone, Apache Hadoop 3.3.6 and three real blob nodes, and accepted on [remote CI (including `storage` and `storage-backends` jobs)](https://github.com/dabaicai001/flowra/actions/runs/51309199514) for the adapter scope. At that point existing runtimes were not switched yet (P02b needed P03), and Rust MySQL connectors, cross-host cutover and end-to-end recovery were still pending; these were delivered later. P01b evaluates the real pipeline after P06. No release is approved for production.

**P03 delivers and accepts the cross-host security and credential foundation (local isolated verification and all six remote CI jobs in [run 51504253793](https://github.com/dabaicai001/flowra/actions/runs/51504253793) passed).** Explicit `development`/`production` modes and address validation replace hard-coded loopback assumptions in control, management, Studio and Worker exchange configuration (production is the default; loopback requires explicit development mode). The control plane enforces mTLS with node identity SANs, per-peer trust bundles and revocation state; the management API and Studio support TLS 1.3; leaf certificates can be issued, rotated and revoked with controlled old/new CA and leaf overlap. The new `flowra-security` crate provides a file-backed node PKI and an AES-256-GCM encrypted vault for database passwords, tokens and PEM private keys (rotation with an explicit grace window, rekey, and export only to a new 0600 file), plus offline `flowra security` commands. MySQL 8 metadata configuration accepts a custom CA and explicit server name, restricts plaintext to explicit loopback fixtures, and `reconnect` validates a replacement pool before replacing the old one. The management catalog adds the read-only `security` resource and `security.status`; AI coverage is 65 readables and 43 action mappings (15 resources, 31 operations). Local Windows workspace tests, WSL three-namespace non-loopback scenarios (control/management/exchange/Studio HTTPS, token and certificate rotation, wrong CA/identity/expiry/revocation rejection) and a real MySQL 8 TLS credential-rotation test passed. See the [P03 implementation, evidence and boundaries](docs/p03.md) (Chinese). This is not a production-readiness claim: real multiple hosts, failure recovery, long-duration operation and performance remain P09/P11/P12 gates.

**P02b completes the shared-persistence runtime cutover (local real-service acceptance and all seven remote CI jobs in [run 51527252071](https://github.com/dabaicai001/flowra/actions/runs/51527252071) passed).** `flowra-store` schema v3 adds `RuntimeRecordsStore` with atomic compare-and-swap batches, deletes and controlled migrations on PostgreSQL 16/MySQL 8. An explicit `storage` configuration loads database/S3 credentials from the encrypted vault and switches management drafts/idempotency/operations/events/plans, scheduler jobs, the plugin catalog and content-addressed artifacts, checkpoint decisions/manifests/snapshots and rebuildable object caches to shared services. On WSL with real PostgreSQL/RustFS, one Coordinator plus three Workers passed a 23-check scenario covering plugin install/job/checkpoint work, forced termination, clearing every local cache, restoring a `pg_dump` into a second metadata primary and switching to a fresh Coordinator, idempotent replay and rejection of a newer schema. Windows workspace: 235 tests, formatting, strict Clippy and builds passed; the seven remote CI jobs including the new `p02b` job all passed. See the [P02b implementation, evidence and boundaries](docs/p02b.md) (Chinese). This is still not production readiness; the next task is P04.

**[P04](docs/p04.md) passes local development acceptance (core implementation `cf4ace9`, candidate plugin `1.0.1`); production readiness is not claimed.** The new `flowra-mysql-source` crate provides a resident `rust-source-v1` plugin and the `org.flowra.mysql.source@1.0.1` dynamic form. Profiles reference encrypted vault entries only. Remote MySQL uses custom-CA/server-name TLS. Consistent snapshots stream parallel primary-key ranges directly into immutable shared objects, while checksum-protected handle manifests live in shared metadata. Native binlog reads verify every event byte range and CRC32, reassemble transactions, capture GTIDs/positions and fail explicitly on gaps, expiry, schema changes or quota exhaustion. [Local validation](docs/p04-validation.md) covers recovery after an interrupted upload, replay across 65 binlog files and a hot-read comparison with F13 on disposable services. A [10-minute fresh-write test](docs/p04-pressure.md) completed one 600-second single-host run: 2,401 fixed-rate transactions, at most 179 queued transactions under a slow store, and four disconnected uploads that preserved the parent position and caught up in 6.742 seconds (`57602e9`; all eight remote CI jobs passed in [run 51556421897](https://github.com/dabaicai001/flowra/actions/runs/51556421897)). A [source-fault check](docs/p04-faults.md) covers source stop/restart exact resume, CRC32 rejection of tampered binlog payloads, and explicit rejection of compressed and encrypted binlogs. Multi-host performance and production failure recovery were still open at that point (historical state); per the user's 2026-12-25 decision, the >=72-hour integrated soak moves to F24 and has not been run. F14 is still not accepted and no production release is authorized; see the top status.
**[P05](docs/p05.md) passes local development acceptance; production readiness is not claimed.** The new resident Rust native MySQL 8.0 target connector (`flowra-mysql-sink`, `org.flowra.mysql.sink@1.0.0`, `rust-sink-v1`, `end_to_end_exactly_once`) consumes P04 source handles from shared metadata/immutable objects without local source files. Target rows and the `_flowra_sink_*` ledger commit in one transaction, with `alreadyApplied` replay, stale/out-of-order/dangerous-DDL rejection, additive columns, explicit `rebase`, and bounded ledger retention. The disposable TLS MySQL source/target + PostgreSQL/RustFS suite passed 4/4 and a heavy million-row base plus single-transaction 15,000-change replay passed. On one local release host the mixed workload reached 8.33× the F13 Python baseline (incremental P99 39.24 ms); the base phase alone was 1.49× and is reported as a boundary. Real multi-host validation and release authorization remain with P10-P12; by the user's 2026-12-25 decision, the >=72-hour unified soak moves to F24. **[P06a](docs/p06.md) passes local development acceptance (production readiness is not claimed and parent P06 is not accepted).** With shared storage, the API and CLI can run single-table syncs on a designated Worker using Rust source 1.0.2 and sink 1.0.0. A durable checkpoint decision precedes sink dispatch, and retries retain the original batch. A disposable real-service fixture recovered automatically after the Coordinator was SIGKILLed following the target commit, and retried the original decision after the target rejected a write. All ten remote CI jobs, including the new `p06` job, passed on [run 51705629406](https://github.com/dabaicai001/flowra/actions/runs/51705629406) (attempt 2). **[P06b](docs/p06b.md) passes local development acceptance (production readiness is not claimed).** A task-pinned `timeoutMs` (default 60000, range 1000-86400000) flows from `Scheduling`/`jobs.submit`/`syncs.save` through the dispatch order into the Worker native host, replacing the hard-coded 60 seconds; on timeout the pending checkpoint is retained and the original batch can be retried. `PLUGIN_PROTOCOL` is now 7, so old and new components cannot be mixed. **[P06c](docs/p06c.md) passes local development acceptance (production readiness is not claimed).** The five-step Studio wizard pairs native Rust source/target plugins by their native permissions (Rust first by default, with target choices restricted to the source runtime), renders the manifests' dynamic forms, and points to deployment configuration when shared storage is missing. Sync lists and details show checkpoint id, run id, plan/manifest digests and pending output; a failed task with pending output offers "retry the original decision" and hides and rejects calibration. A real dual-MySQL TLS + PostgreSQL/RustFS fixture with Chromium verified page-driven creation, base writes, a rejected target trigger preserving the pending checkpoint, retrying the original decision through the page, and key-for-key source/target equality. Cross-batch resident sessions, multi-host recovery, performance and soak remain open under P06 and P10-P12.

Flowra is an open-source Rust project for distributed stream processing and change data capture (CDC). The goal is to let people connect databases, preview transformations, start jobs and diagnose delays from a browser. Developers describe connectors and operators in code and metadata so that the same interface can present new plugins.

**0.1 local-development scope · F07 integration acceptance passed** — Independent workers register over mutual TLS. The coordinator matches pools, worker allowlists, labels, capabilities, slots, CPU and memory, queues jobs by priority, dispatches counters and direct synthetic streams between two workers, and runs versioned example plugins inside a bounded WASM sandbox. The loopback management API and non-interactive `flowra` JSON CLI expose capabilities, resources, idempotent actions, confirmations, operation records and audit events. Studio provides the plugin catalog, dynamic forms, saved/reopenable drafts, pinned versions with explicit switch confirmation, bounded read-only previews, field-level error locations, the worker list, per-draft scheduling settings, placement estimates and the pending queue. F07 verifies the complete 0.1 AI read/write coverage manifest and permissions, the real browser flow, last-slot contention, strict and preferred worker constraints, disconnect/reconnect recovery, non-preemptive priority, all four allocation algorithms and resource release in a fresh isolated cluster. See the [F07 acceptance record](docs/f07.md) (Chinese) and the [deployment and operations manual](docs/deployment.md) / [troubleshooting manual](docs/troubleshooting.md) (Chinese); the Windows, Ubuntu and Studio CI jobs for `ea88d15` passed. This remains local development software: CPU and memory are reservation limits, worker and Studio management are loopback-only; credential management, canvas, multi-table CDC and the broader task center are still planned, while F13 delivers the single-table sync wizard. Acceptance does not authorize a release.

**F08 · plan validation, task versions, sharding and state (accepted: local verification and Windows/Ubuntu/Studio CI passed)** — The same Coordinator management API and `flowra` CLI now expose `plans.validate`, `plans.publish` and `plans.shards`. Publishing creates immutable task versions that pin plugin versions and digests, normalized configuration, scheduling, sharding and state schema versions; dragging nodes on a canvas does not change state identity. The Rust engine library `flowra::plan` provides canonical key encoding, deterministic key-group/unit assignment, keyed and operator state, event-time timers, strict snapshot encoding/decoding and a bounded deterministic reference runner for the built-in operators. Invalid graphs and unsupported change modes are rejected before publishing. State is not yet connected to Worker scheduling, real connectors or persistent snapshots (F09 onward), and 0.2 does not authorize a release. See the [F08 guide](docs/f08.md) (Chinese) and the [acceptance summary](docs/evidence/f08/acceptance.json).

**F09 · multi-input barriers, shared snapshots, durable commit decisions, recovery and write fencing (accepted: local verification and the [`a85d5c4` Windows, Ubuntu and Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51033332525) run passed)** — The Coordinator management API and `flowra` CLI add `checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput` and `checkpointRun`/`checkpoint`/`snapshot` resources. A checkpointed run pins a published plan version; operators upload strict `flowra-state@1` snapshots into the shared `checkpoints/` directory (content-addressed SHA-256, atomic write, interrupted temp-file cleanup). Once every participant has prepared and snapshot bytes are verified, `resolve` atomically records a `commit` decision and deterministic manifest; output handles move `prepared → commit_pending → committed/aborted` and are acknowledged idempotently. `recover` atomically advances the execution generation and fences old writers: without a commit decision it rolls back to the last committed checkpoint's positions, state snapshots and output handles; with a durable decision it returns `pendingOutputs` for idempotent completion by the new generation and never rolls committed output back. The Rust library `flowra::plan::barrier::BarrierAligner` aligns multiple inputs with bounded held records. Real cross-process tests kill the Coordinator during snapshot upload, before the decision and after the decision, then verify positions, state and handles. Real connectors, target writes, Worker stream scheduling and UI remain unfinished; 0.2 does not authorize a release. See the [F09 guide](docs/f09.md) (Chinese) and the [acceptance summary](docs/evidence/f09/acceptance.json).

**F10 · MySQL 8.0 snapshot source (accepted for local development)** Install the [source plugin](connectors/mysql-source) and configure a trusted digest and connection alias on the Worker. Studio supports discovery and bounded previews. Submit `operation=snapshot` via `jobs.submit` with one required Worker to stage an InnoDB consistent read in local SQLite using integer primary key ranges. The connector runs in a separate Python process. Upgrade both sides to plugin control protocol v6. See the [F10 guide](docs/f10.md) (Chinese).

**F11 · MySQL single-table change capture** [Source plugin](docs/f11.md) (Chinese; current version `0.3.0` since F12, while old `0.2.0` jobs keep their pinned artifact) uses the same `snapshot` operation. Set `config.cdc="start"` to reconcile concurrent commits and switch to incremental reads. Continue with the last successful `result.snapshot.handle` in `config.cdc`, keeping the same Worker and `input.snapshotId`. Each submission is time-bounded. Data stays on the Worker and log gaps stop the job. Shared checkpoint integration remains planned; F13 provides the guided sync workflow.

**F12 · MySQL idempotent target batch writer (accepted: local verification and the [`384ade6` Windows, Ubuntu and Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51229277163) run passed)** The [sink plugin](connectors/mysql-sink) `org.flowra.mysql.sink@0.1.0` consumes an F11 handle in an explicitly authorized Worker process. `apply` reconciles a base batch (deleting target rows absent from the source) or applies each incremental change in order (delete old key, overwrite new key) inside one InnoDB transaction together with a `_flowra_sink_*` batch ledger. Replaying the current handle returns `alreadyApplied` without another write; stale handles or divergent branches fail with `stale_batch`. F12 adds the `python-sink-v1` permission, the separate Worker `FLOWRA_SINK_POLICY` allowlist, manifest `outputLevel` (this sink declares `end_to_end_exactly_once` for local single-table batches) and a target schema contract: compatible added columns auto-apply only under `schema_policy=additive`, while the default `block`, column removal/rename, type changes and primary-key changes fail with `schema_change_blocked` and a durable change record. See the [F12 guide](docs/f12.md) (Chinese).

**F13 · five-step sync wizard, progress, lag, pause/resume, calibration and diagnostics (accepted: local verification and the [`34c4270` Windows, Ubuntu and Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482) run passed)** The Coordinator adds the `sync` resource and `syncs.save/test/start/pause/resume/calibrate/diagnose`. Studio walks through connections, table selection, mode, mapping and confirmation to create a local single-table sync; a chosen Worker establishes the baseline and keeps catching up in scheduled batches. The detail view shows exact committed full-load rows/shards, target ledger sequence, cumulative written/deleted rows, incremental transactions/changes/idle batches, source position and lag; idle polling never accumulates as lag or backlog. Pause takes effect after the in-flight batch commits to the target, and resume continues from the last committed source handle. Calibration first returns the destructive scope and requires a one-time confirmation token; confirmed calibration rebuilds the baseline in a new generation and calls the `rebase` operation of `org.flowra.mysql.sink@0.2.0` (which also adds read-only `test` for the wizard). `syncs.diagnose` and the Studio panel identify `binlog_gap`, schema changes, worker/plugin waits, the last valid position/handle and recovery actions. The AI coverage manifest grows to 62 readables and 39 action mappings. See the [F13 guide and local evidence](docs/f13.md) (Chinese).

> **P00 production-readiness review (2026-12-23, historical conclusion; P12 passed on 2026-12-28 and F14 was subsequently opened — see the current status at the top): at that point F14 was paused and current builds were not production software and had no performance baseline.** Every accepted feature to date is local-development scope only. Before production deployment, remediation tasks P01–P12 must deliver a Rust plugin runtime with real OS resource isolation, shared durable storage, cross-host security and credential management, Rust MySQL source/sink connectors, end-to-end checkpoints, multi-Worker sharded sync and failover, decoupled control loops, Coordinator high availability, data lifecycle/GC, observability/backup-restore and a production verification gate. Official plugins and connectors are Rust-first; **the Python connectors are historical F10–F13 local prototypes, not a production implementation, rollback path or production acceptance path**. Loopback-only addressing, local SQLite/file staging, single-Worker sync and reservation-only resource accounting are likewise not production designs. See the [P00 production-readiness audit](docs/p00.md) and [remediation schedule](docs/development-plan.md) (Chinese) for source evidence, acceptance scenarios and rollback plans. The precondition that F14 would not resume and no release would be authorized until P12 passed has been met for P12; F14 is still not accepted and release authorization remains separate.

## Production deployment and operations (0.2 production candidate)

The 0.2 production candidate is frozen at `5a1e1eb`; **F14 is still not accepted and no release is authorized**. The following documents are the candidate's operational delivery and do not constitute production readiness or a release authorization:

- [Support matrix and known limitations](docs/support-matrix.md): components × capabilities × status × evidence × limits, including P01b 1.424x / P99 84.3%, P08 +17.086%, the P06 intermittent-timeout observation, the unrun F24 72-hour soak, F15–F20 not belonging to 0.2, and Windows lacking disk rate limiting.
- [0.2 production-candidate deployment and operations](docs/deployment.md#production): prerequisites, PKI/rotation/revocation, Studio client certificates, vault and key handling, shared PostgreSQL/object storage, cgroup v2/Job Object/disk quotas, ports and startup order, configuration examples, drain/upgrade/rollback, backup and restore drills, monitoring/alerts/audit, recovery semantics, capacity/retention, and a pre-launch checklist.
- [Production troubleshooting by symptom](docs/troubleshooting.md#prod-troubleshooting): registration/version, TLS/certificates/revocation, policy signatures, plugin digests, scheduling resources, sync gaps/DDL/calibration, checkpoints/generations, shared storage/cache, disconnects/leader switch, backpressure/direct transfer, Windows disk quotas, and missing audit/monitoring.
- [F14 acceptance record](docs/f14.md) (self-review passed), [current architecture status](docs/architecture.md#current-status), and the [F15–F20 development record](docs/f14-f20.md) (in development, not accepted).

> **0.2 versus 0.3/0.4:** 0.2 covers only the MySQL sync-path production candidate and its operations delivery. The 0.3 streaming canvas (F15–F17) and 0.4 more compute entry points (F18–F20) are still in development and not accepted; they are neither 0.2 capabilities nor part of 0.2 production deployment. The F24 72-hour soak has not been run. The linked operations documents are currently in Chinese.

## Local development smoke test (not a production deployment)

The complete component topology, configuration reference, stop/backup/upgrade/rollback steps and symptom-to-fix tables are in the Chinese [deployment and operations manual](docs/deployment.md) (production: [§0](docs/deployment.md#production); local development: §1–§4 and §6–§7) and [troubleshooting manual](docs/troubleshooting.md). The [F07 acceptance record](docs/f07.md) lists the 0.1 evidence and known limits.

Install stable Rust, a C/C++ toolchain and CMake. Run this once at the repository root to generate one-day credentials and configs. An existing `run/cluster` directory will be preserved.

```sh
cargo run --locked --example dev_cluster
```

Run each command in a separate terminal.

```sh
cargo run --locked --bin flowra-coordinator -- --config run/cluster/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-a.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-b.json --console
```

Enter `health` in the coordinator terminal and verify two workers with two slots each, plus their `pool`, `labels`, `cpuMillis` and `memoryMiB`. Submit a job and wait about a second before checking its state.

```text
submit orders 3
status orders
```

Once the job is `Running`, check for two units on A and one on B. Enter `health` on each worker to inspect counters under `lease.execution.tasks` and the `capacity`, `reserved` and `free` balances under `lease.execution`. Enter `cancel orders` on the coordinator and check for `Cancelled`. Then try a scoped, sized job:

```text
submit zoned 2 probe mode=required workers=worker-a labels=tier:dev unit=1,1000,1024
status zoned
```

It starts only on A; `cancel zoned` releases the slots. Changing `mode` to `preferred` lets it run on B while A is offline, recording `fallback` on each assignment. See the [F03a guide](docs/f03a.md) for waiting reasons and `blocked` diagnostics.

With fresh development credentials and both workers online, try a direct transfer.

```text
submit stream 2 exchange
status stream
```

Once the job is `Running`, enter `health` on both workers. Inspect `lease.execution.tasks[0].exchange` for direction, peer, increasing record counts and the sender's peak unacknowledged bytes. The default is 128 records per batch with a 32 KiB payload window. Run `cancel stream` on the coordinator to release both slots. Older fixtures need new certificates and configs in a fresh directory. See the [F04 guide and benchmark](docs/f04.md).

### Install the example plugins and run bounded operators

Fresh development configs share `run/cluster/plugins`; a worker registers the enabled plugin artifacts under its `plugin` capability. Install and inspect the two examples on the coordinator:

```text
plugin install examples/plugins/normalize
plugin install examples/plugins/synthetic-source
plugin list
plugin show org.flowra.example.normalize@0.1.0
```

Install before starting workers, or type `reload` on a running worker to rescan the catalog and reconnect. Save this as `run/cluster/normalize.json`:

```json
{
  "config": { "column": "name" },
  "input": { "records": [{ "id": 1, "name": "  Ada  " }] }
}
```

```text
submit trim 1 plugin=org.flowra.example.normalize@0.1.0 payload=run/cluster/normalize.json
status trim
```

When the job is `Completed`, `result.records[0].clean_name` is `Ada` and `plugin` shows the fixed version and digest. Quote the whole `payload=...` argument when the path contains spaces. Install `examples/plugins/normalize-v2` and run `reload` to try the 0.2.0 whitespace-collapsing behavior; the old job keeps its 0.1.0 digest and result. `plugin disable ID@VERSION` blocks new submissions. See the [F05 guide](docs/f05.md) (Chinese) and [plugin contract](docs/plugins.md) for source pagination, permissions, package limits, sandbox boundaries and error codes.

### Inspect and operate through the JSON CLI

`dev_cluster` generates loopback management settings, discovery files and development tokens (`run/cluster/admin.token` and `viewer.token`; do not commit them). `flowra` defaults to `run/cluster/coordinator.json`, prints one JSON object to stdout and accepts `--json` anywhere. Discover capabilities as the read-only identity, then inspect the process, nodes and transfer metrics:

```sh
flowra --config run/cluster/coordinator.json --identity viewer capabilities --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json resources list job --limit 10 --json
flowra --config run/cluster/coordinator.json events list --limit 50 --json
```

Save an F05 plugin job as JSON with `jobId`, `plugin`, `config` and `input`, then validate and submit it. Writes require a request identifier; retrying the same request returns the stored result and reusing the key with different input returns a conflict:

```sh
flowra --config run/cluster/coordinator.json jobs validate --json < trim.json
flowra --config run/cluster/coordinator.json jobs submit --request-id trim-cli-01 --json < trim.json
flowra --config run/cluster/coordinator.json runs cancel --json --run-id RUN_ID --request-id stop-01
flowra --config run/cluster/coordinator.json invoke plugins.install --request-id install-01 --json <<'JSON'
{"path":"examples/plugins/normalize"}
JSON
```

`process.shutdown` requires confirmation: `--dry-run` returns a preview and a one-time token bound to identity, operation, input fingerprint and expiry; `--confirm TOKEN` performs the stop, while expired, mismatched or reused tokens are rejected. Exit codes are 0 for success (including a successful `Pending` query), 2 for input/configuration errors, 3 for denied access or confirmation, 4 for offline/timeout/unavailable and 1 for other failures. See the [F05a API, roles, limitations and evidence](docs/f05a.md) (Chinese), [AI contract](docs/ai-cli.md) and [coverage manifest](docs/ai-coverage.json). The loopback token API is a development interface, not a production remote service.

### Validate plans, publish versions and preview shards (F08)

The Coordinator management API and `flowra` CLI add `plans.validate`, `plans.publish` and `plans.shards`; `resources list operator` exposes the versioned contracts of six built-in streaming operators. Publishing pins plugin versions and digests, materializes normalized configuration, and fixes scheduling, sharding and state schema versions. Node state identity is derived only from the stable node ID, so moving nodes on the canvas or reordering them never changes state identity. Republishing semantically identical content is idempotent and returns the existing version; semantic changes allocate the next immutable version (`taskId@version`) while older versions stay readable. Example (after installing and enabling the example plugins):

```sh
flowra invoke plans.validate --json < plan.json
flowra invoke plans.publish --request-id publish-01 --dry-run --json < plan.json
flowra invoke plans.publish --request-id publish-01 --json < plan.json
flowra resources get plan orders-summary@1 --json
flowra invoke plans.shards --json <<< '{"keys":[{"order_id":1},{"order_id":10}],"sharding":{"keyGroups":64,"units":4}}'
```

Validation rejects cycles, missing fields, unknown or disabled plugins and incompatible change modes: `retract` or `upsert` changes connected directly to an append-only target or an F05 `transform` are blocked; use an operator that supports withdrawals or the explicit `flowra.changelog-encode` operator. F08 also delivers Rust library `flowra::plan` with canonical key encoding and deterministic sharding, keyed state, operator state, event-time timers, strict snapshot encode/decode and a bounded deterministic reference runner for the built-in operators. Real connectors, streaming job scheduling, shared snapshots and commit recovery remain goals of F09–F14. See the [F08 guide](docs/f08.md) (Chinese).

### Checkpoints, shared snapshots and recovery (F09)

Coordinator `management.checkpointDir` (default `checkpoints`, relative to the config directory) stores the shared checkpoint database `checkpoints.sqlite` and content-addressed `snapshots/<sha256>.json` state snapshots. The management API and `flowra` CLI add the `checkpointRun`, `checkpoint` and `snapshot` resources plus seven admin write operations:

```sh
flowra invoke checkpoints.open --request-id f09-open --json <<< '{"runId":"orders-run","planId":"orders-summary@1","participants":[{"id":"src","kind":"source"},{"id":"agg","kind":"operator"},{"id":"out","kind":"sink"}]}'
flowra invoke checkpoints.start --request-id f09-start --json <<< '{"runId":"orders-run","generation":1}'
flowra invoke checkpoints.snapshot --request-id f09-snap --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","state":{"encoding":"flowra-state@1","scope":null,"watermark":0,"nextTimerSeq":0,"keyedValues":[],"keyedLists":[],"keyedMaps":[],"operatorLists":[],"timers":[]}}'
flowra invoke checkpoints.prepare --request-id f09-prep-src --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"src","position":{"pos":1234}}'
flowra invoke checkpoints.prepare --request-id f09-prep-out --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"out","outputHandle":{"txn":"txn-01"}}'
flowra invoke checkpoints.resolve --request-id f09-resolve --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1}'
flowra invoke checkpoints.ackOutput --request-id f09-ack --json <<< '{"runId":"orders-run","generation":1,"handleId":"orders-run:1:out","outcome":"committed"}'
flowra resources get checkpoint orders-run@1 --json
flowra invoke checkpoints.recover --request-id f09-recover --json <<< '{"runId":"orders-run"}'
```

Without a durable commit decision `recover` rolls back to the last committed checkpoint's positions, snapshot state and output handles and aborts uncommitted handles. With a committed decision it returns `action=commit_pending` and `pendingOutputs` that the new generation must acknowledge idempotently. Old generations receive `stale_generation` on `start/snapshot/prepare/resolve/ackOutput`. Viewers can read runs, checkpoints and snapshots but cannot write; Workers return `coordinator_only`. The local MySQL source has no shared checkpoint integration yet. Target writes and Worker stream execution are pending. See the [F09 guide](docs/f09.md) (Chinese) for semantics, bounds and rollback.

### Edit nodes and preview in Studio

With the Coordinator and a Worker running, start the local Studio in another terminal. It listens on loopback only, defaults to the configured `admin` identity, keeps the management token inside the server process and is a local development service without login or remote access:

```sh
cargo run --locked --bin flowra-studio -- --development --config run/cluster/coordinator.json --listen 127.0.0.1:9752
```

The Studio frontend uses a **Linear / shadcn-style design language**: neutral surfaces with an indigo accent, 6–8px radii, a collapsible sidebar, a compact sync task list, locally bundled Lucide line icons, and light/dark modes. The palette button in the top bar cycles four accent palettes (indigo, iris, amber, teal) and remembers the selection; the normative token and component guide is in the [Studio design specification](docs/studio.md#studio-design-system) (Chinese).

Open `http://127.0.0.1:9752`. First install and enable an example plugin as shown above; a newly installed version only enters a Worker's execution snapshot after `reload` in its console. In **编辑器**, click **+** on a plugin. On narrow screens, expand **添加节点** to access the catalog. The form is generated from the plugin's `form.fields`; select the input column, save the draft, then refresh the page or reopen from **草稿** and the configuration and pinned version are preserved. Sample input is editable and validation errors appear next to the matching field with a stable code and JSON Pointer path. **运行预览** accepts enabled source/transform plugins only, allows at most 100 input records for a transform, and runs as a scheduled job on a matching Worker; it instantiates no sink and does not modify target data. If no Worker has the registered plugin version yet, the page shows the waiting reason and recovery guidance; after the Worker runs `reload`, the same preview job completes without resubmission. Catalog version switching previews field changes and preserves the previous job's pinned version. Draft writes use `expectedRevision` and return `draft_conflict` instead of overwriting concurrent edits. See the [F06 Studio guide](docs/f06.md) (Chinese) for APIs, boundaries, rollback and evidence. AI and scripts can use `flowra invoke drafts.save`, `flowra invoke jobs.preview` and `flowra resources get draft` against the same data.

Expand **运行设置** to set a pool, Worker selection, labels, per-unit resources, priority and versioned algorithm for this draft. **预览分配** estimates placement without reserving resources. Compare the result with **运行预览** and check pending jobs under **调度队列**. See the [F06a walkthrough and screenshots](docs/f06a.md).

Priority and placement algorithm are per-job options; defaults are `priority=normal` and `algorithm=balanced@1`:

```text
submit urgent 1 probe priority=critical
submit spreader 2 probe algorithm=spread
submit rr 2 probe algorithm=round_robin
```

`critical` never preempts a running instance; only a cancel or completion frees a slot for waiting jobs. `status` shows the original `priority`, the actual `effectivePriority` and `waitedMs`; waiting promotes one level every 30 minutes up to `high`. See the [F03b guide](docs/f03b.md) for algorithm rules, version rejection and recovery. Exit with `shutdown` or Ctrl+C.

Records persist in `run/cluster/jobs.sqlite`. Reusing an ID returns the original job, while changing its resources, scope, priority or algorithm returns `job_conflict`; choose a new ID for another run. See the [F03a configuration and recovery guide](docs/f03a.md) for upgrading F02 configs, [TLS troubleshooting](docs/f02.md) and the [offline example](docs/f01.md).

## Design priorities

- **Browser-first workflows.** The first planned workflow copies a MySQL table, follows subsequent changes and shows recovery progress in Studio.
- **One execution model.** Change events, keyed state and checkpoints are shared across synchronization and computation.
- **AI and automation.** F05a provides a [JSON CLI](docs/ai-cli.md) and unified capability catalog for everything already available in F01–F05, with identities/roles, idempotency, confirmations, persistent audit/operation records and a bidirectional coverage manifest. F06 adds matching machine operations for its Studio drafts and bounded previews; later milestones add connectors, CDC and further actions with the same contract.
- **Extensibility.** F05 implements SDK v1 pure-compute `source` and `transform` plugins, strict manifest/form validation, a content-addressed catalog and WASM sandboxing; F06 renders their forms dynamically in Studio. F10–F12 add trusted Python process sources and a `sink` output type through explicit Worker allowlists (`python-source-v1` / `python-sink-v1`) and require sinks to declare an output level. CDC aggregates, durable state and further Studio workflows remain on the same protocol roadmap, and submitted jobs already pin the exact plugin version and digest.
- **[Per-job scheduling](docs/scheduling.md).** Select eligible or preferred workers, CPU, memory, slots and queue priority. Choose balanced, spread, pack or round-robin placement for each job.
- **Rust runtime.** The coordinator assigns tasks to separate worker processes. If no worker matches, the task waits.

The [architecture](docs/architecture.md), [worker communication design](docs/workers.md), [Studio workflows](docs/studio.md), [CDC recovery model](docs/streaming-cdc.md) and [contribution guide](CONTRIBUTING.md) are currently in Chinese. Issues and pull requests in English are welcome. See [security reporting](SECURITY.md) and the [MITNC-1.0 license](LICENSE). MITNC-1.0 (MIT + NO CLAUDE) is a source-available licence, not an OSI open-source licence: it grants MIT-style permissions to everyone except Anthropic, PBC, its affiliates, and systems or agents acting for them under Section 2.
