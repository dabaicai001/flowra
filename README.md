<p align="center"><img src="docs/assets/flowra.svg" width="88" height="88" alt="Flowra"></p>

# Flowra · 流萤

**简体中文** · [English](README.en.md) · [生产部署](docs/deployment.md#production) · [文档中心](docs/README.md) · [测试数据](docs/evidence/README.md) · [AI 导航](llms.txt)

Flowra 是用 Rust 编写的分布式流处理与数据同步平台。你可以在 Studio 里配置 MySQL 全量快照，接着从 binlog 捕获增量变更（CDC），查看同步延迟和最近的检查点。自动化工具可以通过 JSON CLI 在相同权限下操作。

**版本状态** · 0.2 MySQL 同步候选 [`5a1e1eb`](docs/f14.md#final-review) 已通过实现者自评，仍待独立验收和发布授权。查看[预发布评审清单](docs/release-readiness.md)和[已知限制](docs/support-matrix.md)。

**流式新候选（准备中）** · 流式画布、Kafka、Doris、PostgreSQL CDC 与常驻流任务已纳入新候选范围；状态、A/B/C 缺口台账与未验证项见[流式新候选台账](docs/streaming-candidate.md)。旧 0.2 候选 `5a1e1eb` 不变，F24 的 ≥72 小时长稳未执行，独立验收与发布授权未完成。

## 一笔订单如何同步

1. **配置**　在 Studio 选择订单表、检查字段映射，指定可运行的节点和资源。Coordinator 校验计划并分配作业。
2. **执行**　独立 Worker 运行固定版本的插件，按主键范围分片读取快照，随后跟踪订单的修改和删除。记录在 Worker 之间直接传输。
3. **恢复**　根据共享检查点和目标事务账本恢复处理。遇到 binlog 缺口时停写并提示校准。多表按表独立提交。

## 部署与运行

以 [cluster.json](examples/production/cluster.json) 为模板，填写节点地址、域名、共享 PostgreSQL、S3 存储和账号角色。构建发行版后，一条命令生成各节点的生产配置。输出目录必须是新目录。

```sh
cargo build --locked --release -p flowra -p flowra-mysql-source -p flowra-mysql-sink --bins
target/release/flowra-deploy cluster.json rendered
```

按[生产部署手册](docs/deployment.md#production)准备证书、加密密钥库、签名授权、共享存储和资源隔离。将发行版加入服务路径，按节点分发 `rendered` 下的对应目录。前三条命令分别由各主机的服务管理器执行，最后一条检查 Worker 注册状态。

```sh
flowra-coordinator --config /etc/flowra/coord-a/node.json
flowra-worker --config /etc/flowra/worker-a/node.json
flowra-worker --config /etc/flowra/worker-b/node.json
flowra --config /etc/flowra/coord-a/node.json --identity alice resources list node --json
```

按[登录与插件配置](docs/ui02.md)启动 Studio。生产入口校验浏览器证书，可叠加密码或企业 OIDC。进入 **创建工作流**，从数据源、转换、行动和写入目标中选择已安装的插件。Worker 只在收到任务时读取指定版本的产物。部署工具只生成配置，基础设施、密钥和发布审批仍由运维方管理。

## 流处理开发进展

下图展示 Studio 对订单改价和删除的有界预览。流式画布、Kafka、Doris、PostgreSQL CDC 与常驻流任务已纳入[流式新候选](docs/streaming-candidate.md)（准备中）。按用户决定，前端 SQL 计划入口本轮隐藏（`SQL_ENTRY_ENABLED=false`），SQL 滑动/会话窗口不实现；F19 后端与历史验证保留，但不作为本轮前端交付。这些能力仍按各记录保留常驻执行、真实连接器全链故障恢复与生产验收缺口，见[联合记录](docs/f14-f20.md)。持续执行和故障接管见 [Worker 实测](docs/stream-worker.md)。

![Studio 中的订单流有界预览](docs/evidence/f14/studio/18-stream.png)

## 深入了解

| 目标 | 推荐阅读 |
| --- | --- |
| 评估部署 | [部署与运维](docs/deployment.md#production) · [按症状排障](docs/troubleshooting.md#prod-troubleshooting) · [测试数据清单](docs/evidence/index.json) |
| 开发集成 | [系统架构](docs/architecture.md) · [插件契约](docs/plugins.md) · [流计算语义](docs/streaming-cdc.md) · [AI 能力清单](docs/ai-coverage.json) |
| 参与项目 | [路线图](docs/roadmap.md) · [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md) |

**许可** · [MIT + NO CLAUDE（MITNC-1.0）](LICENSE) 对部分主体设有限制，使用或再分发前请阅读条款。
