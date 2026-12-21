# Flowra

[简体中文](README.md) · [Architecture](docs/architecture.md) · [Plugin contract](docs/plugins.md) · [Roadmap](docs/roadmap.md)

Flowra is an open-source Rust project for distributed stream processing and change data capture (CDC). The goal is to let people connect databases, preview transformations, start jobs and diagnose delays from a browser. Developers describe connectors and operators in code and metadata so that the same interface can present new plugins.

**Status** — Worker dispatch and plugin metadata prototype. Independent workers can advertise plugins and answer a coordinator's metadata request. The web application, executable plugins, stream runtime and database connectors are planned. Do not use the prototype with production data.

## Try the plugin inspector

With [stable Rust](https://rustup.rs/) and a native build toolchain installed, run these commands. No database credentials are needed.

```sh
git clone https://github.com/dabaicai001/flowra.git
cd flowra
cargo run --locked -p flowra -- inspect examples/plugins/mysql
cargo run --locked -p flowra -- inspect examples/plugins/mask
cargo test --workspace --locked
```

Each example pairs a `plugin.toml` manifest with a `schema.json` form. The inspector emits JSON containing the plugin metadata, destination in Studio and ordered controls. The MySQL example targets `connections` and the masking example targets `operators`. Neither example loads a plugin binary or accesses a database.

## Run the worker demo

Start the coordinator in one terminal and run the worker in a second terminal from the repository root. This batch dispatch prototype uses unauthenticated, unencrypted TCP. Keep it on a trusted, isolated development network.

```sh
cargo run --locked -p flowra -- coordinator 127.0.0.1:7800 org.example.mask@0.1.0
```

```sh
cargo run --locked -p flowra -- worker 127.0.0.1:7800 worker-b examples/plugins/mask
```

The coordinator prints the worker ID and catalog entry, then exits. See the [worker protocol](docs/workers.md).

## Design priorities

- **Browser-first workflows.** The first planned workflow copies a MySQL table, follows subsequent changes and shows recovery progress in Studio.
- **One execution model.** Change events, keyed state and checkpoints are shared across synchronization and computation.
- **Extensibility.** New sources and operators declare their forms. A job revision will pin the exact plugin artifacts it uses.
- **Rust runtime.** The coordinator assigns tasks to separate worker processes. If no worker matches, the task waits.

The [design documents](docs/architecture.md) and [contribution guide](CONTRIBUTING.md) are currently in Chinese. Issues and pull requests in English are welcome. See [security reporting](SECURITY.md) and the [MIT license](LICENSE).
