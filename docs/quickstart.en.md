# Run Flowra locally

[Home](../README.en.md) · [中文](quickstart.md) · [Documentation](README.md)

Use a disposable cluster with test data only. Run each exercise with fresh job IDs. The CLI examples use Bash and assume the built `flowra` is on PATH. You can replace `flowra` with `cargo run --locked --bin flowra --`.

## Start the cluster and check scheduling

The complete component topology, configuration reference, stop/backup/upgrade/rollback steps and symptom-to-fix tables are in the Chinese [deployment and operations manual](deployment.md) (production: [§0](deployment.md#production); local development: §1–§4 and §6–§7) and [troubleshooting manual](troubleshooting.md). The [F07 acceptance record](f07.md) lists the 0.1 evidence and known limits.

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

It starts only on A; `cancel zoned` releases the slots. Changing `mode` to `preferred` lets it run on B while A is offline, recording `fallback` on each assignment. See the [F03a guide](f03a.md) for waiting reasons and `blocked` diagnostics.

With fresh development credentials and both workers online, try a direct transfer.

```text
submit stream 2 exchange
status stream
```

Once the job is `Running`, enter `health` on both workers. Inspect `lease.execution.tasks[0].exchange` for direction, peer, increasing record counts and the sender's peak unacknowledged bytes. The default is 128 records per batch with a 32 KiB payload window. Run `cancel stream` on the coordinator to release both slots. Older fixtures need new certificates and configs in a fresh directory. See the [F04 guide and benchmark](f04.md).

## Install the example plugins and run bounded operators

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

When the job is `Completed`, `result.records[0].clean_name` is `Ada` and `plugin` shows the fixed version and digest. Quote the whole `payload=...` argument when the path contains spaces. Install `examples/plugins/normalize-v2` and run `reload` to try the 0.2.0 whitespace-collapsing behavior; the old job keeps its 0.1.0 digest and result. `plugin disable ID@VERSION` blocks new submissions. See the [F05 guide](f05.md) (Chinese) and [plugin contract](plugins.md) for source pagination, permissions, package limits, sandbox boundaries and error codes.

## Inspect and operate through the JSON CLI

`dev_cluster` generates loopback management settings, discovery files and development tokens (`run/cluster/admin.token` and `viewer.token`; do not commit them). `flowra` defaults to `run/cluster/coordinator.json`, prints one JSON object to stdout and accepts `--json` anywhere. Discover capabilities as the read-only identity, then inspect the process, nodes and transfer metrics:

```sh
flowra --config run/cluster/coordinator.json --identity viewer capabilities --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json resources list job --limit 10 --json
flowra --config run/cluster/coordinator.json events list --limit 50 --json
```

Use [trim.json](../examples/quickstart/trim.json) from this repository. Replace `RUN_ID` with the returned run identifier. Cancel only active runs. The last line shows CLI installation for a plugin you have not installed yet. Reuse a request ID only when retrying the same input.

```sh
flowra --config run/cluster/coordinator.json jobs validate --json < examples/quickstart/trim.json
flowra --config run/cluster/coordinator.json jobs submit --request-id trim-cli-01 --json < examples/quickstart/trim.json
flowra --config run/cluster/coordinator.json runs status --json --run-id RUN_ID
flowra --config run/cluster/coordinator.json runs cancel --json --run-id RUN_ID --request-id stop-01
flowra --config run/cluster/coordinator.json invoke plugins.install --request-id install-01 --json <<< '{"path":"examples/plugins/normalize"}'
```

`process.shutdown` requires confirmation: `--dry-run` returns a preview and a one-time token bound to identity, operation, input fingerprint and expiry; `--confirm TOKEN` performs the stop, while expired, mismatched or reused tokens are rejected. Exit codes are 0 for success (including a successful `Pending` query), 2 for input/configuration errors, 3 for denied access or confirmation, 4 for offline/timeout/unavailable and 1 for other failures. See the [F05a API, roles, limitations and evidence](f05a.md) (Chinese), [AI contract](ai-cli.md) and [coverage manifest](ai-coverage.json). The loopback token API is a development interface, not a production remote service.

## Validate plans, publish versions and preview shards (F08)

The Coordinator management API and `flowra` CLI add `plans.validate`, `plans.publish` and `plans.shards`; `resources list operator` exposes the versioned contracts of six built-in streaming operators. Publishing pins plugin versions and digests, materializes normalized configuration, and fixes scheduling, sharding and state schema versions. Node state identity is derived only from the stable node ID, so moving nodes on the canvas or reordering them never changes state identity. Republishing semantically identical content is idempotent and returns the existing version; semantic changes allocate the next immutable version (`taskId@version`) while older versions stay readable. The [sample plan](../examples/quickstart/plan.json) sums order amounts by region.

```sh
flowra invoke plans.validate --json < examples/quickstart/plan.json
flowra invoke plans.publish --request-id publish-01 --dry-run --json < examples/quickstart/plan.json
flowra invoke plans.publish --request-id publish-01 --json < examples/quickstart/plan.json
flowra resources get plan orders-summary@1 --json
flowra invoke plans.shards --json <<< '{"keys":[{"order_id":1},{"order_id":10}],"sharding":{"keyGroups":64,"units":4}}'
```

Validation rejects cycles, missing fields, unknown or disabled plugins and incompatible change modes: `retract` or `upsert` changes connected directly to an append-only target or an F05 `transform` are blocked; use an operator that supports withdrawals or the explicit `flowra.changelog-encode` operator. F08 also delivers Rust library `flowra::plan` with canonical key encoding and deterministic sharding, keyed state, operator state, event-time timers, strict snapshot encode/decode and a bounded deterministic reference runner for the built-in operators. See the [F08 guide](f08.md) (Chinese).

## Checkpoints, shared snapshots and recovery (F09)

This exercise uses the local development backend. Use a fresh plan or reuse the published version. Substitute the returned snapshot digest for `<snapshotId>` before preparing the operator. For shared storage see [deployment](deployment.md#production).

Coordinator `management.checkpointDir` (default `checkpoints`, relative to the config directory) stores the shared checkpoint database `checkpoints.sqlite` and content-addressed `snapshots/<sha256>.json` state snapshots. The management API and `flowra` CLI add the `checkpointRun`, `checkpoint` and `snapshot` resources plus seven admin write operations:

```sh
flowra invoke plans.publish --request-id f09-plan --json < examples/quickstart/plan.json
flowra invoke checkpoints.open --request-id f09-open --json <<< '{"runId":"orders-run","planId":"orders-summary@1","participants":[{"id":"src","kind":"source"},{"id":"agg","kind":"operator"},{"id":"out","kind":"sink"}]}'
flowra invoke checkpoints.start --request-id f09-start --json <<< '{"runId":"orders-run","generation":1}'
flowra invoke checkpoints.snapshot --request-id f09-snap --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","state":{"encoding":"flowra-state@1","scope":null,"watermark":0,"nextTimerSeq":0,"keyedValues":[],"keyedLists":[],"keyedMaps":[],"operatorLists":[],"timers":[]}}'
flowra invoke checkpoints.prepare --request-id f09-prep-src --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"src","position":{"pos":1234}}'
flowra invoke checkpoints.prepare --request-id f09-prep-agg --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","snapshotDigest":"<snapshotId>"}'
flowra invoke checkpoints.prepare --request-id f09-prep-out --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"out","outputHandle":{"txn":"txn-01"}}'
flowra invoke checkpoints.resolve --request-id f09-resolve --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1}'
flowra invoke checkpoints.ackOutput --request-id f09-ack --json <<< '{"runId":"orders-run","generation":1,"handleId":"orders-run:1:out","outcome":"committed"}'
flowra resources get checkpoint orders-run@1 --json
flowra invoke checkpoints.recover --request-id f09-recover --json <<< '{"runId":"orders-run"}'
```

Without a durable commit decision `recover` rolls back to the last committed checkpoint's positions, snapshot state and output handles and aborts uncommitted handles. With a committed decision it returns `action=commit_pending` and `pendingOutputs` that the new generation must acknowledge idempotently. Old generations receive `stale_generation` on `start/snapshot/prepare/resolve/ackOutput`. Viewers can read runs, checkpoints and snapshots but cannot write; Workers return `coordinator_only`. See [P06](p06.md) for managed MySQL replication. See the [F09 guide](f09.md) (Chinese) for semantics, bounds and rollback.

## Edit nodes and preview in Studio

With the Coordinator and a Worker running, start the local Studio in another terminal. It listens on loopback only, defaults to the configured `admin` identity, keeps the management token inside the server process and is a local development service without login or remote access:

```sh
cargo run --locked --bin flowra-studio -- --development --config run/cluster/coordinator.json --listen 127.0.0.1:9752
```

The Studio frontend uses a **Linear / shadcn-style design language**: neutral surfaces with an indigo accent, 6–8px radii, a collapsible sidebar, a compact sync task list, locally bundled Lucide line icons, and light/dark modes. The palette button in the top bar cycles four accent palettes (indigo, iris, amber, teal) and remembers the selection; the normative token and component guide is in the [Studio design specification](studio.md#studio-design-system) (Chinese).

Open `http://127.0.0.1:9752`. First install and enable an example plugin as shown above; a newly installed version only enters a Worker's execution snapshot after `reload` in its console. In **编辑器**, click **+** on a plugin. On narrow screens, expand **添加节点** to access the catalog. The form is generated from the plugin's `form.fields`; select the input column, save the draft, then refresh the page or reopen from **草稿** and the configuration and pinned version are preserved. Sample input is editable and validation errors appear next to the matching field with a stable code and JSON Pointer path. **运行预览** accepts enabled source/transform plugins only, allows at most 100 input records for a transform, and runs as a scheduled job on a matching Worker; it instantiates no sink and does not modify target data. If no Worker has the registered plugin version yet, the page shows the waiting reason and recovery guidance; after the Worker runs `reload`, the same preview job completes without resubmission. Catalog version switching previews field changes and preserves the previous job's pinned version. Draft writes use `expectedRevision` and return `draft_conflict` instead of overwriting concurrent edits. See the [F06 Studio guide](f06.md) (Chinese) for APIs, boundaries, rollback and evidence. AI and scripts can use `flowra invoke drafts.save`, `flowra invoke jobs.preview` and `flowra resources get draft` against the same data.

Expand **运行设置** to set a pool, Worker selection, labels, per-unit resources, priority and versioned algorithm for this draft. **预览分配** estimates placement without reserving resources. Compare the result with **运行预览** and check pending jobs under **调度队列**. See the [F06a walkthrough and screenshots](f06a.md).

Priority and placement algorithm are per-job options; defaults are `priority=normal` and `algorithm=balanced@1`:

```text
submit urgent 1 probe priority=critical
submit spreader 2 probe algorithm=spread
submit rr 2 probe algorithm=round_robin
```

`critical` never preempts a running instance; only a cancel or completion frees a slot for waiting jobs. `status` shows the original `priority`, the actual `effectivePriority` and `waitedMs`; waiting promotes one level every 30 minutes up to `high`. See the [F03b guide](f03b.md) for algorithm rules, version rejection and recovery. Exit with `shutdown` or Ctrl+C.

Records persist in `run/cluster/jobs.sqlite`. Reusing an ID returns the original job, while changing its resources, scope, priority or algorithm returns `job_conflict`; choose a new ID for another run. See the [F03a configuration and recovery guide](f03a.md) for upgrading F02 configs, [TLS troubleshooting](f02.md) and the [offline example](f01.md).
