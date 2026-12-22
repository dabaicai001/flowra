# Flowra

[简体中文](README.md) · [Architecture](docs/architecture.md) · [Plugin contract](docs/plugins.md) · [Roadmap](docs/roadmap.md) · [Development plan](docs/development-plan.md)

Flowra is an open-source Rust project for distributed stream processing and change data capture (CDC). The goal is to let people connect databases, preview transformations, start jobs and diagnose delays from a browser. Developers describe connectors and operators in code and metadata so that the same interface can present new plugins.

**0.1 in development · F05** — Local workers register over mutual TLS. The coordinator matches pools, worker allowlists, labels, capabilities, slots, CPU and memory, queues jobs by priority and dispatches counters and direct synthetic streams between two workers. F05 adds a public plugin SDK, a local catalog with strict manifest/form validation, immutable versions and SHA-256 artifact digests, WASM sandbox execution, and example source and transform operators. A job pins its plugin version and digest; a worker runs it with bounded fuel and memory and returns a bounded result. CPU and memory remain reservation limits. Studio, real connectors and CDC are still planned.

## Local smoke test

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
- **AI and automation.** A planned [JSON CLI](docs/ai-cli.md) will let agents discover, read and act on everything available to the same user across Studio, APIs, administration tools and plugins, then verify the results.
- **Extensibility.** F05 implements SDK v1 pure-compute `source` and `transform` plugins, strict manifest/form validation, a content-addressed catalog and WASM sandboxing. CDC, aggregates, sinks, durable state and dynamic Studio forms remain on the same protocol roadmap; submitted jobs already pin the exact plugin version and digest.
- **[Per-job scheduling](docs/scheduling.md).** Select eligible or preferred workers, CPU, memory, slots and queue priority. Choose balanced, spread, pack or round-robin placement for each job.
- **Rust runtime.** The coordinator assigns tasks to separate worker processes. If no worker matches, the task waits.

The [architecture](docs/architecture.md), [worker communication design](docs/workers.md), [Studio workflows](docs/studio.md), [CDC recovery model](docs/streaming-cdc.md) and [contribution guide](CONTRIBUTING.md) are currently in Chinese. Issues and pull requests in English are welcome. See [security reporting](SECURITY.md) and the [MIT license](LICENSE).
