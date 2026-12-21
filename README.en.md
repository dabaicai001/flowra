# Flowra

[简体中文](README.md) · [Architecture](docs/architecture.md) · [Plugin contract](docs/plugins.md) · [Roadmap](docs/roadmap.md) · [Development plan](docs/development-plan.md)

Flowra is an open-source Rust project for distributed stream processing and change data capture (CDC). The goal is to let people connect databases, preview transformations, start jobs and diagnose delays from a browser. Developers describe connectors and operators in code and metadata so that the same interface can present new plugins.

**0.1 in development · F02** — Local workers register over mutual TLS, renew leases and reconnect. Dispatch, Studio and CDC are planned. This build is for local development only.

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

Enter `health` in the coordinator terminal. Both workers should appear with increasing `seq` values. Try `submit orders` to see `Pending` with reason `dispatch_unavailable`. Stop both workers and check `status orders` for `no_available_worker`. Use `shutdown` or Ctrl+C to exit. See the [F02 guide](docs/f02.md) and the [offline F01 example](docs/f01.md).

## Design priorities

- **Browser-first workflows.** The first planned workflow copies a MySQL table, follows subsequent changes and shows recovery progress in Studio.
- **One execution model.** Change events, keyed state and checkpoints are shared across synchronization and computation.
- **Extensibility.** New sources and operators declare their forms. A job revision will pin the exact plugin artifacts it uses.
- **[Per-job scheduling](docs/scheduling.md).** Select eligible or preferred workers, CPU, memory, slots and queue priority. Choose balanced, spread, pack or round-robin placement for each job.
- **Rust runtime.** The coordinator assigns tasks to separate worker processes. If no worker matches, the task waits.

The [architecture](docs/architecture.md), [worker communication design](docs/workers.md), [Studio workflows](docs/studio.md), [CDC recovery model](docs/streaming-cdc.md) and [contribution guide](CONTRIBUTING.md) are currently in Chinese. Issues and pull requests in English are welcome. See [security reporting](SECURITY.md) and the [MIT license](LICENSE).
