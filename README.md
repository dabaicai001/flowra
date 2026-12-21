# Flowra · 流萤

[English](README.en.md) · [架构设计](docs/architecture.md) · [Worker 通信](docs/workers.md) · [插件开发](docs/plugins.md) · [开发排期](docs/development-plan.md) · [参与贡献](CONTRIBUTING.md)

**Flowra 是一个以浏览器为主要入口的分布式 Rust 实时计算与变更数据捕获（CDC）开源项目。** 我们希望用户能在页面上选表、连接算子、预览结果，随后持续观察每一条数据同步任务。开发者用代码扩展数据源和算子，平台根据插件描述生成配置表单。

> **0.1 开发中 · F01** 已提供本地 Coordinator 和 Worker 进程、配置与等待队列。Worker 注册、任务执行、Studio 和 CDC 仍在计划中。当前仅供开发验证。

## 本地试运行

安装 Rust stable 和本机链接器。在仓库根目录打开两个终端，每个终端运行一条命令。

```sh
cargo run --locked --bin flowra-coordinator -- --config examples/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config examples/worker.json --console
```

在 Coordinator 终端依次输入以下命令。

```text
submit orders
status orders
health
```

前两条均返回 `Pending` 和 `no_available_worker`，第三条显示 `pending: 1`。在 Worker 终端输入 `health` 会看到 `registered: false`。两者尚未联网。分别输入 `shutdown` 或按 Ctrl+C 退出，内存队列随进程清空。详见 [F01 配置与验证](docs/f01.md)。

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
- **作业调度** · 按作业选择 Worker 和资源规格，设置排队优先级，并选择负载均衡、分散部署、集中部署或轮询算法。
- **部署目标** · 从首版起采用 Coordinator + 独立 Worker。任务只在 Worker 上执行；没有匹配的 Worker 时等待资源。

## 文档导航

| 想了解什么 | 入口 |
| --- | --- |
| 模块边界、部署和数据流 | [系统架构](docs/architecture.md) |
| 指定执行节点、资源、作业优先级与调度算法 | [作业调度](docs/scheduling.md) |
| Worker 注册、批量调度、连接复用与流量控制 | [通信协议](docs/workers.md) |
| 向导、画布与异常处理 | [Studio 交互](docs/studio.md) |
| 使新插件出现在页面中 | [插件契约与扩展设计](docs/plugins.md) |
| 乱序、变更、恢复与数据一致性 | [流计算与 CDC](docs/streaming-cdc.md) |
| 当前进展与验收标准 | [路线图](docs/roadmap.md) |
| 开发 Agent 的任务顺序、依赖和工期 | [开发排期](docs/development-plan.md) |
| 贡献与协作规范 | [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md) · [AI 协作规约](AGENTS.md) |

[MIT License](LICENSE) · Flowra Contributors
