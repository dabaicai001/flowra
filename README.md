# Flowra · 流萤

[English](README.en.md) · [架构设计](docs/architecture.md) · [Worker 通信](docs/workers.md) · [插件开发](docs/plugins.md) · [开发排期](docs/development-plan.md) · [参与贡献](CONTRIBUTING.md)

**Flowra 是一个以浏览器为主要入口的分布式 Rust 实时计算与变更数据捕获（CDC）开源项目。** 我们希望用户能在页面上选表、连接算子、预览结果，随后持续观察每一条数据同步任务。开发者用代码扩展数据源和算子，平台根据插件描述生成配置表单。

> **0.1 开发中 · F05a** 本机可通过双向 TLS 注册 Worker，按资源池、节点名单、标签、槽位、CPU、内存和优先级调度，并在两个独立 Worker 之间直传合成记录；插件 SDK、本地插件目录、WASM 沙箱和示例算子已可固定版本运行。F05a 加入回环令牌管理 API、统一能力目录与非交互 `flowra` JSON CLI，可发现并读取 F01–F05 的全部已有资源，校验/提交/取消作业、管理插件、读取直传指标、分页读取审计事件，并支持幂等重试、权限、预览与确认令牌。当前仅供本地开发验证，CPU、内存为预留账本上限；Studio、真实连接器和 CDC 仍在计划中。

## 本地试运行

准备 Rust stable、C/C++ 工具链和 CMake。在仓库根目录运行一次以下命令，在 `run/cluster` 生成一天有效的测试证书和配置。已有目录不会被覆盖。

```sh
cargo run --locked --example dev_cluster
```

在三个终端中分别运行一条命令。

```sh
cargo run --locked --bin flowra-coordinator -- --config run/cluster/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-a.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-b.json --console
```

在 Coordinator 输入 `health`，确认两个节点各有两个槽位，并显示 `pool`、`labels`、`cpuMillis` 和 `memoryMiB`。然后输入以下命令，等待约一秒再查询状态。

```text
submit orders 3
status orders
```

进入 `Running` 后，分配列表应显示两个单元在 A，一个在 B。在两个 Worker 分别输入 `health`，观察 `lease.execution.tasks` 中的计数和 `lease.execution` 的 `capacity`、`reserved`、`free`。回到 Coordinator 输入 `cancel orders`，再次查询直到 `Cancelled`。再试一个带范围与资源的作业：

```text
submit zoned 2 probe mode=required workers=worker-a labels=tier:dev unit=1,1000,1024
status zoned
```

该作业只会在 A 上启动，`cancel zoned` 释放槽位。把 `mode` 改为 `preferred`，A 离线时会在 B 上运行并把 `fallback` 写进分配。等待原因和 `blocked` 缺口诊断见 [F03a 指南](docs/f03a.md)。

使用本版生成的配置，在两个 Worker 在线时试运行直传。

```text
submit stream 2 exchange
status stream
```

进入 `Running` 后，在两个 Worker 输入 `health`。核对 `lease.execution.tasks[0].exchange` 中的方向、对端、递增的记录数和发送端的在途字节峰值。默认每批 128 条，最多 32 KiB 未确认载荷。在 Coordinator 输入 `cancel stream` 释放资源。旧配置要在新目录生成开发证书和配置，详见 [F04 直传与压测](docs/f04.md)。

### 安装示例插件并运行有界算子

新的开发配置带有共享的 `run/cluster/plugins` 目录，Worker 的 `plugin` 能力随已启用插件摘要注册。在 Coordinator 输入以下命令安装并查看两个示例：

```text
plugin install examples/plugins/normalize
plugin install examples/plugins/synthetic-source
plugin list
plugin show org.flowra.example.normalize@0.1.0
```

在 Worker 启动前完成安装，之后启动即可；已运行的 Worker 输入 `reload` 重新扫描目录并重连。把下面内容保存为 `run/cluster/normalize.json`，然后在 Coordinator 提交并查询：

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

作业进入 `Completed` 后，`result.records[0].clean_name` 为 `Ada`，`plugin` 显示固定版本和摘要。路径含空格时用双引号包住整个 `payload=...` 片段。再安装 `examples/plugins/normalize-v2` 并 `reload`，0.2.0 会合并内部空白，旧作业仍保持 0.1.0 的摘要与结果；`plugin disable ID@VERSION` 阻止新提交。完整的数据源分页、权限、包限制、sandbox 边界和失败码见 [F05 插件与隔离执行](docs/f05.md) 及 [插件契约](docs/plugins.md)。

### 用 JSON CLI 查看和操作

`dev_cluster` 为三个进程生成回环管理配置、发现文件和开发令牌（`run/cluster/admin.token`、`viewer.token`；不要提交）。`flowra` 默认使用 `run/cluster/coordinator.json`，标准输出始终是一个 JSON 对象；`--json` 可放在任意位置。先用只读身份发现能力，再查看进程、节点和直传指标：

```sh
flowra --config run/cluster/coordinator.json --identity viewer capabilities --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json resources list job --limit 10 --json
flowra --config run/cluster/coordinator.json events list --limit 50 --json
```

把 F05 的插件作业保存成带 `jobId`、`plugin`、`config`、`input` 的 JSON 后，可校验和提交；写操作必须带请求标识，重复请求返回原结果，同键不同内容返回冲突：

```sh
flowra --config run/cluster/coordinator.json jobs validate --json < trim.json
flowra --config run/cluster/coordinator.json jobs submit --request-id trim-cli-01 --json < trim.json
flowra --config run/cluster/coordinator.json runs status --json --run-id RUN_ID
flowra --config run/cluster/coordinator.json runs cancel --json --run-id RUN_ID --request-id stop-01
flowra --config run/cluster/coordinator.json invoke plugins.install --request-id install-01 --json <<< '{"path":"examples/plugins/normalize"}'
```

需要确认的 `process.shutdown` 先用 `--dry-run` 取得预览和一次性令牌，再用 `--confirm TOKEN` 执行；令牌过期、身份不符或输入被替换都会拒绝。退出码约定：0 成功（含 Pending 查询）、2 输入/配置错误、3 无权限或确认被拒、4 离线/超时/不可用、1 其他失败。查看 [F05a 接口、权限、限制与验收](docs/f05a.md)、[AI 契约](docs/ai-cli.md) 和 [覆盖清单](docs/ai-coverage.json)；本地管理 API 是开发期回环令牌方案，不是生产远程接口。

优先级与分配算法按作业指定，默认 `priority=normal`、`algorithm=balanced@1`：

```text
submit urgent 1 probe priority=critical
submit spreader 2 probe algorithm=spread
submit rr 2 probe algorithm=round_robin
```

`critical` 不会抢占已运行的实例，只有取消或完成释放槽位后才轮到等待作业。`status` 同时显示原始 `priority`、实际 `effectivePriority` 和 `waitedMs`；等待每满 30 分钟自动提升一档，最多到 `high`。算法规则、版本拒绝与恢复行为见 [F03b 指南](docs/f03b.md)。用 `shutdown` 或 Ctrl+C 退出。

任务记录保存在 `run/cluster/jobs.sqlite`。重试同一 ID 会返回原任务，改变资源、范围、优先级或算法参数会返回 `job_conflict`，重新演练请换新 ID。已有 F02 配置需按 [F03a 配置与恢复说明](docs/f03a.md)升级。另见 [TLS 排障](docs/f02.md)和[无网络示例](docs/f01.md)。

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

- **操作路径** · Web 是日常主入口；F05a 已让 AI 和脚本通过[统一 JSON CLI](docs/ai-cli.md)发现并读写 F01–F05 的本地已有能力，带身份权限、幂等、确认、审计与覆盖清单。后续页面功能继续同步提供机器入口。
- **扩展路径** · F05 已实现纯计算 `source` 与 `transform` 的 SDK v1、严格清单/表单校验、内容寻址目录与 WASM 隔离执行；CDC、聚合、输出端、持久状态和动态 Studio 表单继续沿用同一协议目标。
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
| AI 与脚本查看/操作现有功能、管理 API 与覆盖清单 | [AI 全功能入口](docs/ai-cli.md) · [F05a 指南](docs/f05a.md) · [覆盖清单](docs/ai-coverage.json) |
| 乱序、变更、恢复与数据一致性 | [流计算与 CDC](docs/streaming-cdc.md) |
| 当前进展与验收标准 | [路线图](docs/roadmap.md) |
| 开发 Agent 的任务顺序、依赖和工期 | [开发排期](docs/development-plan.md) |
| 贡献与协作规范 | [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md) · [AI 协作规约](AGENTS.md) |

[MIT License](LICENSE) · Flowra Contributors
