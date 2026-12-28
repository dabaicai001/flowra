# Flowra · 流萤

**简体中文** · [English](README.en.md) · [快速开始](docs/quickstart.md) · [文档中心](docs/README.md) · [测试数据](docs/evidence/README.md) · [AI 导航](llms.txt)

Flowra 是用 Rust 编写的分布式流处理与数据同步平台。你可以在 Studio 里配置 MySQL 全量快照，接着从 binlog 捕获增量变更（CDC），查看同步延迟和最近的检查点。自动化工具可以通过 JSON CLI 在相同权限下操作。

**版本状态** · 0.2 MySQL 同步候选 [`5a1e1eb`](docs/f14.md#final-review) 已通过实现者自评，仍待独立验收和发布授权。查看[预发布评审清单](docs/release-readiness.md)和[已知限制](docs/support-matrix.md)。

## 一笔订单如何同步

1. **配置**　在 Studio 选择订单表、检查字段映射，指定可运行的节点和资源。Coordinator 校验计划并分配作业。
2. **执行**　独立 Worker 运行固定版本的插件，按主键范围分片读取快照，随后跟踪订单的修改和删除。记录在 Worker 之间直接传输。
3. **恢复**　根据共享检查点和目标事务账本恢复处理。遇到 binlog 缺口时停写并提示校准。多表按表独立提交。

## 本地试运行

准备 Rust stable、C/C++ 工具链和 CMake。在仓库根目录生成开发配置和有效期一天的测试证书。已有目录不会被覆盖。

```sh
cargo run --locked --example dev_cluster
```

在四个终端分别运行以下命令。

```sh
cargo run --locked --bin flowra-coordinator -- --config run/cluster/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-a.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-b.json --console
cargo run --locked --bin flowra-studio -- --development --config run/cluster/coordinator.json --listen 127.0.0.1:9752
```

在 Coordinator 控制台输入 `health`，确认两个 Worker 在线。输入 `plugin install examples/plugins/normalize` 安装示例，再在两个 Worker 控制台分别输入 `reload`。打开 [Studio](http://127.0.0.1:9752) 预览插件。此开发服务仅供本机使用。

[完整教程](docs/quickstart.md)演示如何把 `"  Ada  "` 清理为 `"Ada"`，并验证调度和检查点恢复。也可用只读身份查看可用操作。

```sh
cargo run --locked --bin flowra -- --config run/cluster/coordinator.json --identity viewer capabilities --json
```

## 流处理开发进展

下图展示 Studio 对订单改价和删除的有界预览。流式画布、Kafka、Doris、PostgreSQL CDC 和 SQL 各有[独立验证范围](docs/f14-f20.md)，均不属于 0.2。持续执行和故障接管见 [Worker 实测](docs/stream-worker.md)。

![Studio 中的订单流有界预览](docs/evidence/f14/studio/18-stream.png)

## 深入了解

| 目标 | 推荐阅读 |
| --- | --- |
| 评估部署 | [部署与运维](docs/deployment.md#production) · [按症状排障](docs/troubleshooting.md#prod-troubleshooting) · [测试数据清单](docs/evidence/index.json) |
| 开发集成 | [系统架构](docs/architecture.md) · [插件契约](docs/plugins.md) · [流计算语义](docs/streaming-cdc.md) · [AI 能力清单](docs/ai-coverage.json) |
| 参与项目 | [路线图](docs/roadmap.md) · [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md) |

**许可** · [MIT + NO CLAUDE（MITNC-1.0）](LICENSE) 对部分主体设有限制，使用或再分发前请阅读条款。
