# Flowra · 流萤

[English](README.en.md) · [架构设计](docs/architecture.md) · [Worker 快速入门](docs/workers.md) · [插件开发](docs/plugins.md) · [路线图](docs/roadmap.md) · [参与贡献](CONTRIBUTING.md)

**Flowra 是一个以浏览器为主要入口的分布式 Rust 实时计算与变更数据捕获（CDC）开源项目。** 我们希望用户能在页面上选表、连接算子、预览结果，随后持续观察每一条数据同步任务。开发者用代码扩展数据源和算子，平台根据插件描述生成配置表单。

> **当前阶段 · Worker 调度与插件契约原型。** 独立 Worker 可以注册插件能力、接收描述任务并返回页面所需的 JSON。Web 工作台、可执行插件、数据库同步和流计算运行时仍在开发计划中。请勿用于生产数据。

## 从一张订单表开始

第一条计划交付的链路是 MySQL 到 MySQL 的全量与实时同步。用户在浏览器里选择两端连接、勾选订单表、检查字段映射，确认后启动。全量阶段显示已完成的分片，增量阶段显示延迟和最后恢复点。如果源端日志过期，页面要明确告诉用户哪些表受影响、如何重新校准。

同一张表也能作为流计算的输入。后续用户可在画布上加一个字段脱敏节点，或按地区聚合已付款金额。订单由 100 元改为 80 元时，聚合应扣减 20 元。同步与计算共用变更记录、状态和恢复机制。

## 设计概览

```mermaid
flowchart LR
    S["Studio · 同步向导和计算画布"] --> C["Coordinator · 计划编译与调度"]
    P["Hub · 插件目录"] -->|表单与能力| S
    P -->|固定版本| C
    C --> R["Workers · Rust 执行引擎"]
    I["输入 / CDC"] --> R --> O["输出"]
    R <--> K["状态与检查点"]
```

- **操作路径** · Web 完成日常任务，命令行和 SDK 面向自动化与开发。
- **扩展路径** · 数据源、CDC、算子和输出端使用统一的元数据协议。普通扩展无需为每个插件单写页面。
- **部署目标** · 从首版起采用 Coordinator + 独立 Worker。任务只在 Worker 上执行；没有匹配的 Worker 时等待资源。

## 现在可以试什么

安装 [Rust stable](https://rustup.rs/) 及本机编译工具后，在仓库根目录运行。以下示例使用测试描述文件，无需数据库、Node.js 或账号。

```sh
git clone https://github.com/dabaicai001/flowra.git
cd flowra
cargo run --locked -p flowra -- inspect examples/plugins/mysql
cargo run --locked -p flowra -- inspect examples/plugins/mask
cargo test --workspace --locked
```

第一个示例输出 `placement = "connections"`，表单包含主机、端口和凭证引用。第二个输出 `placement = "operators"`，表单包含字段选择器、保留字符数和掩码。修改 [schema.json](examples/plugins/mask/schema.json) 中的 `suffix` 默认值并重新运行，即可看到变化。检查失败时工具返回非零退出码。

### 启动独立 Worker

在终端 A 的仓库根目录启动 Coordinator。示例协议没有认证或加密，仅限隔离的开发环境，切勿暴露到公网。

```sh
cargo run --locked -p flowra -- coordinator 127.0.0.1:7800 org.example.mask@0.1.0
```

在终端 B 依次启动两个 Worker。第一个没有所需插件，第二个接收任务并返回脱敏算子的配置描述。协调端输出包含 `worker-b` 的 JSON 后退出。两端可分布在受信测试网络的不同主机，详见 [Worker 协议与部署](docs/workers.md)。

```sh
cargo run --locked -p flowra -- worker 127.0.0.1:7800 worker-a examples/plugins/mysql
cargo run --locked -p flowra -- worker 127.0.0.1:7800 worker-b examples/plugins/mask
```

## 阅读与开发

| 想了解什么 | 入口 |
| --- | --- |
| 模块边界、部署和数据流 | [系统架构](docs/architecture.md) |
| 向导、画布与异常处理 | [Studio 交互](docs/studio.md) |
| 使新插件出现在页面中 | [插件契约与扩展设计](docs/plugins.md) |
| 乱序、变更、恢复与数据一致性 | [流计算与 CDC](docs/streaming-cdc.md) |
| 当前进展与验收标准 | [路线图](docs/roadmap.md) |
| 开发环境与提交检查 | [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md) · [AI 协作规约](AGENTS.md) |

源代码从 [元数据契约](crates/flowra-plugin-api/src/lib.rs)、[检查工具](crates/flowra/src/main.rs) 和 [示例](examples/plugins) 开始阅读。

[MIT License](LICENSE) · Flowra Contributors
