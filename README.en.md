# Flowra

[简体中文](README.md) · [Architecture](docs/architecture.md) · [Plugin contract](docs/plugins.md) · [Roadmap](docs/roadmap.md) · [Development plan](docs/development-plan.md)

Flowra is an open-source Rust project for distributed stream processing and change data capture (CDC). The goal is to let people connect databases, preview transformations, start jobs and diagnose delays from a browser. Developers describe connectors and operators in code and metadata so that the same interface can present new plugins.

**0.1 in development · F01** — Local coordinator and worker processes support configuration, structured logs and a pending queue on the coordinator. Registration, execution, Studio and CDC are planned. This build is for development only.

## Local smoke test

Install stable Rust and a native linker. From the repository root, run each command in a separate terminal.

```sh
cargo run --locked --bin flowra-coordinator -- --config examples/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config examples/worker.json --console
```

Enter these commands in the coordinator terminal.

```text
submit orders
status orders
health
```

The first two commands report `Pending` with reason `no_available_worker`. The third reports `pending: 1`. The worker's `health` reports `registered: false`. The processes do not yet communicate. Type `shutdown` or press Ctrl+C in each terminal to exit. The in-memory queue is lost on exit. See the [F01 checks](docs/f01.md).

## Design priorities

- **Browser-first workflows.** The first planned workflow copies a MySQL table, follows subsequent changes and shows recovery progress in Studio.
- **One execution model.** Change events, keyed state and checkpoints are shared across synchronization and computation.
- **Extensibility.** New sources and operators declare their forms. A job revision will pin the exact plugin artifacts it uses.
- **[Per-job scheduling](docs/scheduling.md).** Select eligible or preferred workers, CPU, memory, slots and queue priority. Choose balanced, spread, pack or round-robin placement for each job.
- **Rust runtime.** The coordinator assigns tasks to separate worker processes. If no worker matches, the task waits.

The [architecture](docs/architecture.md), [worker communication design](docs/workers.md), [Studio workflows](docs/studio.md), [CDC recovery model](docs/streaming-cdc.md) and [contribution guide](CONTRIBUTING.md) are currently in Chinese. Issues and pull requests in English are welcome. See [security reporting](SECURITY.md) and the [MIT license](LICENSE).
