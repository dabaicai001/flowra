<p align="center"><img src="docs/assets/flowra.svg" width="88" height="88" alt="Flowra"></p>

# Flowra · 流萤

**简体中文** · [English](README.en.md) · [生产部署](docs/deployment.md#production) · [文档中心](docs/README.md) · [测试数据](docs/evidence/README.md) · [AI 导航](llms.txt)

**天下苦数据同步久矣！**

凌晨两点，任务恢复了，告警也消了。群里还有一句话没人敢回。

> “刚才那批订单，改过的价都对了吗？删掉的那几笔，重跑一遍会不会又回来了？”

我们做 Flowra，就是想让值班的人能有凭有据地回答这句话，然后安心回去睡觉。

一张订单表，财务要最新的金额，仓库要知道哪笔订单取消了，风控要看到每一次改价。**同一笔变更，有人要结果，有人要过程。**

Flowra 用 Rust 实现数据同步与流处理。在 Studio 里选好源表和去向，就能配置全量快照与增量变更捕获（CDC），查看检查点和待确认的写入。JSON CLI 沿用同一套权限。

| 你的数据要去哪儿 | Flowra 怎么做 | 当前范围 |
| --- | --- | --- |
| **MySQL → MySQL** | 快照接续 binlog，目标库在同一事务里写数据和批次账本 | [0.2 单表与多表同步候选](docs/support-matrix.md) |
| **MySQL → Kafka** | 从快照开始，按顺序批量发布 binlog 变更 | [新插件，单表单分区](docs/kafka-export.md) |
| **PostgreSQL → Kafka** | 用触发器记录变更，按序号衔接初始快照与后续增删改 | [新插件，单表单分区](docs/kafka-export.md) |

写 Kafka 时可选 **Flowra JSON v1（默认）、Canal JSON、Debezium JSON**。已有消费者可以按消息结构选格式。只需要最新状态时，还可把 Flowra JSON 按批写回 **MySQL 或 PostgreSQL 专用镜像表**，同一主键在一批里只落最后一次变更，删除也会生效。

**先分清三条 Kafka 链路（统一展示名称见 [T03 展示字典](docs/v02/design/glossary.md)）：**

- **写入 Kafka（数据库变更）**：数据库变更 → Kafka 主题（`org.flowra.kafka.sink`），只写变更事件，不读 Kafka、不写回数据库；单表单分区，至少一次，按事件 ID 去重。
- **读取 Kafka 变更**：Kafka 分区 → 共享变更批次（`org.flowra.kafka.source`），按显式分区序号读取，跨分区不保证全局顺序，当前仅独立作业，尚未接入托管同步。
- **Kafka → 数据库专用镜像表**：消费 Flowra JSON v1，按主键合并写入只保留最新值的专用镜像表（`org.flowra.kafka.mirror`），不是任意业务表复制，也不是完整审计日志；当前仅独立作业，尚未接入托管同步。

Studio 节点的“按目标找插件”与同步向导用同一展示名、流向与限制；插件 `plugin.toml` 的历史清单名只作为兼容检索别名。

两种数据库源与三种格式的六种组合已通过本地隔离收发测试；托管同步也在本地生产拓扑（1 Coordinator + 2 Workers、TLS/mTLS、签名策略、cgroup v2）中经 Studio 向导与 JSON CLI 走通，按键镜像作为独立作业经 `jobs.submit` 验证。Kafka 按至少一次交付，重试可能重复；回写目前是独立批次作业。详见[配置、格式边界与实测](docs/kafka-export.md)。

## 什么时候选 Flowra

如果你要把订单表持续同步到另一个 MySQL 库，Flowra 负责读取 binlog、衔接全量与增量、在目标端去重。你无需自己编写消费程序，也无需为这条链路部署 Kafka 或 Flink。Flowra 本身需要共享存储和独立 Worker。

| 方案 | 适合的任务 | Flowra 在这些路径上的取舍 |
| --- | --- | --- |
| [Canal](https://github.com/alibaba/canal) | 订阅 MySQL binlog，把变更分发给业务系统或消息队列 | 可直接写入 MySQL，也可以给已有消费者发送 Canal JSON |
| [Apache Flink](https://flink.apache.org/what-is-flink/flink-applications/) / [Flink CDC](https://github.com/apache/flink-cdc) | 用 Flink CDC 配置整库同步和表结构演进，或用 Flink 做事件时间窗口计算 | 在 Studio 配置表映射和运行节点。遇到不兼容的表结构变更时停写，待人工处理 |
| [Debezium](https://github.com/debezium/debezium) | 通过 Kafka Connect 发布数据库变更，供多个下游独立消费 | Rust 插件直接写 Kafka，可选无 schema 包装的 Debezium JSON，无需单独部署 Kafka Connect |
| [DataX](https://github.com/alibaba/DataX) | 在异构数据源之间离线批量搬运数据 | 全量快照完成后继续跟踪新增、修改和删除，无需另起增量任务 |
| [Apache SeaTunnel](https://github.com/apache/seatunnel) | 用多种连接器搭建跨系统的批处理和流处理任务 | 可按同步作业指定 Worker 和资源配额，MySQL 多表任务按表独立恢复 |

**选型前请确认**　0.2 候选要求源表使用 InnoDB 和单列整数主键。多表独立提交，不保证跨表原子性。完整条件见[支持矩阵](docs/support-matrix.md)。

## 版本状态

**0.2 MySQL 同步候选** · [`5a1e1eb`](docs/f14.md#final-review) 已通过实现者自评，仍待[独立验收和发布授权](docs/release-readiness.md)。

**流式新候选（准备中）** · 流式画布、Kafka、Doris、PostgreSQL CDC 与常驻流任务已纳入新候选范围；状态、A/B/C 缺口台账与未验证项见[流式新候选台账](docs/streaming-candidate.md)。旧 0.2 候选 `5a1e1eb` 不变，F24 的 ≥72 小时长稳未执行，独立验收与发布授权未完成。

## 一笔订单如何从 MySQL 同步到 MySQL

1. **配置**　在 Studio 选择订单表、检查字段映射，指定可运行的节点和资源。Coordinator 校验计划并分配作业。
2. **执行**　独立 Worker 运行固定版本的插件，按主键范围分片读取快照，随后跟踪订单的修改和删除。记录在 Worker 之间直接传输。
3. **恢复**　Worker 从共享检查点恢复。如果目标库已提交、确认消息却没送达，重试时 Worker 会核对目标账本，已提交的批次不会再写一遍。遇到 binlog 缺口时停写并提示校准。

在 0.2 候选的[一次故障演练](docs/f14.md#final-review)中，测试程序在单台主机的 Docker 隔离环境中持续写入 10 分钟，期间两次强制终止主 Coordinator。接管后逐笔核对 [600 次更新](docs/evidence/f14/p10-600s.json)，**差异为 0**。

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

在 Studio 的“集群节点”列表可打开独立 Worker 详情：查看身份、心跳与租约、调度容量、宿主 CPU/内存/磁盘/网络采样趋势（缺失时显示“暂无数据”）、注册插件与运行时边界、当前分配与历史作业、节点生命周期与审计事件、脱敏配置和真实维护状态。维护分区提供“排空（停止接收新任务）”与“恢复调度”：先预检当前分配、严格指定且不可迁移的等待作业与替代节点容量，再确认提交；排空时运行中分配安全结束、严格指定节点的作业保持等待，恢复后按原调度规则重新派发，不强制迁移。插件实际加载/卸载仍由 T12 交付。详见 [Studio 设计](docs/studio.md)、[Worker 协议](docs/workers.md) 与 [T04 记录](docs/v02/records/T04.md)。

侧栏“数据 → 数据连接”提供可复用连接管理：保存名称、方向、插件与非敏感配置，密码/令牌/私钥只通过受控密钥引用（管理加密密钥库或 Worker 私有别名）持有；表名、映射与调度仍属于任务参数。连接在真实合格 Worker 上测试并记录节点与时间，可查看被哪些同步任务引用、按修订并发编辑、由管理员轮换密钥；在用连接禁止删除，无权限身份不能列出或直读。同步向导可复用已保存连接并创建首个任务。详见 [Studio 设计](docs/studio.md)、[AI CLI](docs/ai-cli.md) 与 [T06 记录](docs/v02/records/T06.md)。

“创建工作流”的节点画布支持节点库搜索/分类/输入输出说明/版本与兼容提示，拖拽或键盘端口连线、多选、复制粘贴、删除、撤销重做、缩放适配定位与快捷键帮助；右侧按节点复用动态表单、上游/下游连线、运行设置与单节点预览。图诊断一次列出环路、悬空输入、缺插件、方向/字段不兼容与写入目标发布边界并定位到节点/端口/字段；草稿自动保存并有本机暂存、离线恢复和保存冲突比较（不覆盖他人编辑）；流程预览逐步在独立 Worker 上显示各步输入输出与字段错误，写入目标跳过、目标端零写入；发布只创建固定插件版本/摘要的不可变任务版本，不启动作业。0.2 当前逻辑计划仍不接受写入目标节点（T24/T29 范围），写入链路继续走同步任务或原生作业。详见 [Studio 设计](docs/studio.md)、[AI CLI](docs/ai-cli.md) 与 [T07 记录](docs/v02/records/T07.md)。

侧栏“运维”分组提供首页（运维工作台）、告警与事件检索：工作台优先呈现慢节点/高负载、离线与租约异常、排空、容量/背压等待、严格指定节点等待、失败作业/同步、待确认输出与延迟积压，并可按时间范围下钻到 Worker、作业、同步、告警详情与保留筛选的事件检索；告警在读取时由真实节点目录/宿主采样、调度作业、同步记录、共享暂存与审计推导，不存在持久化告警服务，告警/工作台不可用不影响作业提交与派发。事件检索支持按操作人、操作、对象、结果、请求号与时间范围筛选、分页和保留范围，仅管理员与未受限只读身份可读。Worker 维护动作需要管理员或运维身份，重复/越权/请求号幂等与操作记录/审计均有服务端约束。告警规则治理、账号与审计中心仍由 T14/T17/T38 后续交付。详见 [Studio 设计](docs/studio.md)、[调度](docs/scheduling.md)、[AI CLI](docs/ai-cli.md) 与 [T08 记录](docs/v02/records/T08.md)。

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
