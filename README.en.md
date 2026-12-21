# Flowra

[简体中文](README.md) · [Architecture](docs/architecture.md) · [Plugin contract](docs/plugins.md) · [Roadmap](docs/roadmap.md) · [Development plan](docs/development-plan.md)

Flowra is an open-source Rust project for distributed stream processing and change data capture (CDC). The goal is to let people connect databases, preview transformations, start jobs and diagnose delays from a browser. Developers describe connectors and operators in code and metadata so that the same interface can present new plugins.

**Status** — This branch contains design documents only. There is no deployable release. The proposed architecture separates coordinator traffic from direct data exchange between workers. See the [worker communication design](docs/workers.md), [Studio workflows](docs/studio.md) and [CDC recovery model](docs/streaming-cdc.md).

## Design priorities

- **Browser-first workflows.** The first planned workflow copies a MySQL table, follows subsequent changes and shows recovery progress in Studio.
- **One execution model.** Change events, keyed state and checkpoints are shared across synchronization and computation.
- **Extensibility.** New sources and operators declare their forms. A job revision will pin the exact plugin artifacts it uses.
- **[Per-job scheduling](docs/scheduling.md).** Select eligible or preferred workers, CPU, memory, slots and queue priority. Choose balanced, spread, pack or round-robin placement for each job.
- **Rust runtime.** The coordinator assigns tasks to separate worker processes. If no worker matches, the task waits.

The [design documents](docs/architecture.md) and [contribution guide](CONTRIBUTING.md) are currently in Chinese. Issues and pull requests in English are welcome. See [security reporting](SECURITY.md) and the [MIT license](LICENSE).
