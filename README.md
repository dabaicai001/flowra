# Flowra · 流萤

> **当前状态（2026-12-28）：** 0.2 生产候选（冻结 `5a1e1eb`）的运行手册、支持矩阵与已知限制已补齐；**F14 仍未验收，未授权发布**（候选级证据链、无 Python 独立扫描、独立用户验收等尚未收口，见 [F14 验收记录](docs/f14.md)）。F24 的 72 小时综合长稳未执行。当前分支工作树 `a654519` 及未提交改动含 F15–F20（0.3 流式画布 / 0.4 更多计算入口），均开发中、未验收，不属 0.2。入口：[支持矩阵与已知限制](docs/support-matrix.md) · [0.2 生产候选部署与运维](docs/deployment.md#production) · [生产排障手册](docs/troubleshooting.md#prod-troubleshooting) · [系统架构当前状态](docs/architecture.md#current-status)。
>
> 以下按时间保留历史记录；其中出现的“F14 暂停 / 未授权发布 / P09–P12 尚未全部验收”等均为当时状态，不代表当前结论。当前结论以本顶部状态、[F14 验收记录](docs/f14.md) 与[支持矩阵](docs/support-matrix.md)为准。

**F14–F20 开发中（本次改动尚未验收、无发布授权）：** 节点编辑器新增[节点画布、单上游选择与上游预览以及 SQL 聚合计划面板](docs/studio.md#f14-f20-studio-canvas)，集群节点页在 Worker 上报时显示[直传诊断](docs/studio.md#f14-f20-transfer-diagnostics)；`org.flowra.stream.sum@0.1.0` 是仅支持单次有界预览的聚合插件（[语义与限制](docs/streaming-cdc.md#f14-f20-stream-sum)），未接入状态持久化。以上仅为本地验证范围，F14–F20 未验收，F24 的 72 小时综合长稳未执行。

[P12c 安全迁移](docs/p12c.md)改变两项启动要求。生产 Worker 使用签名原生策略和独立信任文件。生产 Studio 要求客户端证书及 `--browser-identities` 身份映射。升级前先分发配置，旧的无签名授权与共享浏览器身份会被拒绝。[本轮同版复验](docs/p12c.md#同版复验)中 P03/P04/P05/P07/P09/P11/P12 与浏览器检查通过。P01b 1.424×（预设 3×）、P08 +17.09%（预设 ≤10%）低于预设基准，按用户 2026-12-28 口径写清事实与差距后记通过；P06 全套合并运行的间歇超时先按分项通过记为不阻塞观测，随后已由调度器失效恢复修复并回归。[完整自评清单](docs/evidence/p12c/admission/review.json) 已在候选 `134e7df` 工作树通过 `p12-gate.mjs self-review`。P12 已通过；用户 2026-12-28 授权发布；P06 全套间歇超时已修复并回归，F14 已开启（F24 的 72 小时综合长稳未执行）。

新建托管 MySQL 同步的增量轮询默认等待 **50 ms**。既有任务保留原值。可在 [`syncs.save`](docs/ai-cli.md) 设置 `pollIntervalMs`，范围 50–60000 ms。实际延迟还包括调度、读取和提交时间。

（历史状态）[P 系列自评](docs/p01b-50.md)当时仍有阻塞项，F14 暂停、未授权发布；后续由 [P12c](docs/p12c.md) 与用户 2026-12-28 口径更新，当前状态见顶部。Worker 在注册时显示可用槽位，插件完成时提前发送回执。组同步恢复后，旧的排空请求不能再暂停已恢复的成员。[恢复演练](docs/p12b.md)记录了备份重建与主库切换结果。

[P12b 复验](docs/p12b.md) 的 Rust MySQL 源 1.3.1 对活跃日志正常提前结束做有限次重连，每次核对实例、文件和原区间。目标仍为 1.3.0。发现真实缺口继续停写。

[P11b 与 P12b](docs/p12b.md) 增加共享审计归档和容量预警。Rust MySQL 源和目标 1.3.0 配对支持压缩日志分片，已发布任务保留原插件。并发恢复和同版性能当时仍有未通过项，F14 当时继续暂停（历史状态）。

[P11](docs/p11.md) 增加只读 `process.observe`、Prometheus 规则、Studio 延迟分项和隔离恢复演练。Rust MySQL 源 1.2.1 提供日志位点差和源提交时间，目标沿用 1.2.0，已发布任务保持原版本。三套数据卷恢复耗时 55.24 秒，12,000 行逐键一致。[P12](docs/p12.md) 提供证据复核和独立准入检查。并发下曾发生追平超时及管理连接中断，当时 P 系列尚未全部验收（历史状态）。72 小时全产品长稳留在 F24，仍未执行。

[P10](docs/p10.md) 为托管 Rust MySQL 同步 1.2.0 增加共享暂存配额、容量预警、空闲去重和延迟回收。Studio 支持排空后停止、移入回收站、按原身份接管。已发布任务保持原插件版本。Docker 模拟 3 Coordinator 与 4 Worker 持续写入 600 秒，两次强杀主节点，600 次更新逐笔一致。当时 P11、P12 和 F24 仍有门禁、F14 暂停（历史状态）；F24 仍未执行。

**[P07](docs/p07.md) 已通过 [Docker 多主机模拟验收](docs/p07-docker.md)**。Studio 支持多表和整库同步、自动纳表、动态选点、跨 Worker 主键范围快照与有界直传。Rust 源、目标 1.1.0 按表独立提交。4 Worker 的稳态吞吐中位数为单 Worker 的 4.052 倍。[P08](docs/p08.md) 补齐管理 API 连接总时限、队满背压与三轮混合负载验证。[P09](docs/p09.md) 已实现 PostgreSQL 主租约、写入栅栏及 Worker 多地址重连，Docker 3 Coordinator + 4 Worker 六次切换与停机单主回退已通过，R19 主库联动切换已实测。竞选前检查本地身份与凭证。R21 修复活跃日志提前结束，MySQL 源升至 1.1.1，已发布任务保持原版本。（历史状态：当时 P09–P12 尚未全部验收、F14 暂停；后续 P12 与 F14 状态见顶部。）

**[P06f](docs/p06f.md) 已完成 P06 单表生产路径收口（本地隔离验证；不代表整产品生产就绪；当时 F14 暂停，属历史状态）**：目标插件 `org.flowra.mysql.sink@1.0.2` 动态表单支持 `ledger_retention_batches`；真实服务夹具补齐源快照中 Coordinator 强杀、源 DDL `schema_changed` 零写入与目标补列校准恢复，以及 **10 分钟**持续同步（600 秒/1,799 事务/7,116 变更全部追平，期间 2 次 Coordinator 强杀+1 次目标写入故障后按原决议恢复，目标账本保留 32 批、峰值 RSS 71,792 KiB）。按用户 2026-12-25 决定，原 **≥72 小时**综合长稳统一延期到 **F24**，P06 不声称完成 72 小时；真实多主机/HA、完整 GC/可观测性与发布授权当时仍归 P07–P12/F24（后续交付见 P12c 与顶部）。

[English](README.en.md) · [架构设计](docs/architecture.md) · [Worker 通信](docs/workers.md) · [插件开发](docs/plugins.md) · [开发排期](docs/development-plan.md) · [参与贡献](CONTRIBUTING.md)

**生产整改 P 系列已收尾：P12 通过，用户 2026-12-28 授权发布并允许 F14 后续恢复。** [P01a](docs/p01.md) 交付受信 Rust 常驻插件宿主、Worker 独立授权、任务级 CPU/内存/Linux 磁盘隔离、进程树回收和有界多页读取，本地 Windows/WSL 与远端 CI 已验收（仅宿主侧）。[P02a](docs/p02.md) 交付 `flowra-store` 生产存储适配器：PostgreSQL/MySQL 8 版本化元数据（计划、作业、同步、提交决议、幂等、审计与迁移/回退）、S3 兼容内容寻址不可变对象存储（SigV4、条件写入、分段上传重试/中止、完整性校验与有界可重建本地缓存）、Flowra 内置轻量复制 Blob 存储与 HDFS(WebHDFS) 适配器，通过隔离 PostgreSQL 16、MySQL 8.0.46、RustFS/rclone、Apache Hadoop 3.3.6 与三节点 Blob 真实服务实测及[远端 CI（含 `storage`、`storage-backends` 作业）](https://github.com/dabaicai001/flowra/actions/runs/51309199514)验收（适配器范围）；该段为当时里程碑记录（P02b 运行时切换及 P04–P12 已随后交付，见 [P12c](docs/p12c.md) 与顶部）。尚无生产发行版。

**P03 已交付并验收跨主机安全与凭证基础（本地隔离与[远端 CI run 51504253793](https://github.com/dabaicai001/flowra/actions/runs/51504253793)六作业全部通过）。** 新增显式 `development`/`production` 部署模式与地址校验（默认 production，回环仅显式开发模式），解除控制面、管理 API、Studio 与 Worker 直传的硬编码回环；控制面强制 mTLS 并绑定节点身份 SAN 与允许/吊销列表，管理 API 与 Studio 支持 TLS 1.3，节点证书可签发/轮换/吊销并支持新旧 CA/叶信任宽限。新增 `flowra-security`：文件后端节点 PKI、AES-256-GCM 加密密钥库（数据库密码、令牌、PEM 私钥封存/宽限轮换/导出到 0600 新文件）与 `flowra security` 离线命令。MySQL 8 元数据配置支持自定义 CA/服务器名校验并把明文限制在显式回环夹具，`reconnect` 在验证新连接池后替换旧池。管理 API 新增只读 `security` 资源与 `security.status`，AI 覆盖清单 65 条可读项/43 条动作映射（15 资源/31 操作）。本地 Windows 工作区测试与 WSL 三网络命名空间非回环场景（控制/管理/直传/Studio HTTPS/证书与令牌轮换、错误 CA/身份/过期/吊销拒绝）及真实 MySQL 8 TLS 凭证轮换通过；详见 [P03 实现、证据与边界](docs/p03.md)。这不是生产就绪声明，真实多机/故障/长稳与性能仍归 P09/P11/P12。

**[P02b](docs/p02b.md) 已完成共享持久存储运行时切换（本地真实验收与远端 CI 七作业全部通过）。** `flowra-store` schema v3 新增 `RuntimeRecordsStore`，在 PostgreSQL 16/MySQL 8 上提供原子 CAS 批写/删除与受控迁移；显式 `storage` 配置从加密 vault 读取数据库/S3 凭证，把管理草稿/幂等/操作/事件/计划、调度作业、插件目录与内容寻址制品、检查点决议/清单/快照切到共享后端，本地对象缓存可清空重建。WSL 真实 PostgreSQL/RustFS 上 1 Coordinator + 3 Worker 的安装/作业/检查点、强制终止、清空本地缓存、主库 `pg_dump` 恢复切换与新 Coordinator 核对、幂等重放、不兼容 schema 拒绝共 23 项检查通过；Windows 全工作区 235 项测试、格式、严格 Clippy 与构建通过；[远端 CI run 51527252071](https://github.com/dabaicai001/flowra/actions/runs/51527252071) 七作业（含新增 `p02b`）全部通过。详见 [P02b 实现、证据与限制](docs/p02b.md)；仍不是生产就绪声明，下一任务为 P04。

**[P04](docs/p04.md) 已通过本地开发范围验收（核心实现 `cf4ace9`，插件候选 `1.0.1`），不代表生产就绪。** 新 crate `flowra-mysql-source` 交付常驻 `rust-source-v1` 插件与 `org.flowra.mysql.source@1.0.1` 动态表单：profile 只引用加密 vault 条目，远程 MySQL 使用自定义 CA/服务器名 TLS；一致快照按整数主键范围并行流式读取，数据块直接写入共享内容寻址对象，句柄清单以校验和写入共享元数据；原生 binlog 逐事件字节/CRC32 校验，按事务重组并捕获 GTID/位点，断档/过期/结构变化/超配额显式失败不跳过。[本地复验](docs/p04-validation.md) 使用真实 TLS MySQL、PostgreSQL 和 RustFS，覆盖跨 65 个日志文件续读、上传中断恢复及与 F13 的热读对照。[10 分钟持续新写测试](docs/p04-pressure.md) 已在单台 WSL2 完成一次 600 秒运行：固定速率 2,401 笔事务，慢存储下最高积压 179 笔，4 次断连保留父位点并在 6.742 秒追平（提交 `57602e9`，[远端 CI](https://github.com/dabaicai001/flowra/actions/runs/51556421897) 八作业通过）。[源端故障专项](docs/p04-faults.md) 验证源库停机/重启续读、binlog 篡改 CRC32、压缩事务载荷及加密 binlog 显式拒绝。多机性能、生产环境故障恢复当时仍待验证（历史状态）；≥72 小时综合长稳移交 F24，仍未执行。当前 F14 仍未验收、未授权发布（见顶部）。
**[P05](docs/p05.md) 已通过本地开发范围验收；生产就绪未声明。** 新增 `flowra-mysql-sink` 常驻 Rust 原生 MySQL 8.0 目标连接器（`org.flowra.mysql.sink@1.0.0`，`rust-sink-v1`，`end_to_end_exactly_once`）：从共享元数据/不可变对象流式消费 P04 源句柄，不读源端本地文件；目标表数据与 `_flowra_sink_*` 幂等账本同事务提交，支持重复提交 `alreadyApplied`、旧句柄/乱序/危险 DDL 拒绝、兼容加列、校准 `rebase` 与可配置账本裁剪。真实 MySQL TLS 源/目标 + PostgreSQL/RustFS 标准套件 4/4、百万行基线与单事务 15,000 变更重场景通过；本机 release 混合负载对 F13 基线 8.33×（增量 P99 39.24 ms），单看基线阶段 1.49× 的边界已记录。真实多主机与发布授权仍待 P10–P12，≥72 小时综合长稳按用户决定移交 F24。**[P06a](docs/p06.md) 已通过本地开发范围验收（不代表生产就绪，P06 父项未验收）**。配置共享存储后，管理接口和 CLI 可在指定 Worker 上用 Rust 源 1.0.2 与目标 1.0.0 执行单表同步。检查点决议先于目标派发，失败重试保留原批次。一次性真实服务夹具验证了目标提交后强杀 Coordinator 的自动恢复，以及目标拒写后按原决议重试；Windows/Ubuntu 等工作区检查与新增 `p06` 共十项远端 CI 作业通过（[run 51705629406](https://github.com/dabaicai001/flowra/actions/runs/51705629406)，第 2 次运行）。**[P06b](docs/p06b.md) 已通过本地开发范围验收（不代表生产就绪）**：`Scheduling`/`jobs.submit`/`syncs.save` 的 `timeoutMs`（默认 60000，1000–86400000）随任务固定并经调度订单下发到 Worker 原生宿主，替换写死的 60 秒；超时保留待确认检查点，修复后按原批次重试。`PLUGIN_PROTOCOL` 升为 7，新旧组件不可混用。**[P06c](docs/p06c.md) 已通过本地开发范围验收（不代表生产就绪）**：Studio 五步向导按原生权限配对 Rust 源/目标（默认首选原生，目标列表与来源运行时一致），动态渲染原生表单，缺少共享存储时指出部署配置位置；任务列表与详情显示检查点编号、运行 ID、计划/清单摘要和待确认输出，目标提交待确认时提供“按原决议重试”并隐藏、拒绝校准。真实双 MySQL TLS + PostgreSQL/RustFS + Chromium 验证了页面创建、基线写入、目标触发器拒写后保留待确认检查点、按原决议重试确认以及源目标逐键一致。跨批常驻会话、多主机恢复、性能/长稳仍待 P06 后续与 P10–P12。

**Flowra 是一个以浏览器为主要入口的分布式 Rust 实时计算与变更数据捕获（CDC）开源项目。** 我们希望用户能在页面上选表、连接算子、预览结果，随后持续观察每一条数据同步任务。开发者用代码扩展数据源和算子，平台根据插件描述生成配置表单。

> **0.1 本地开发版 · F07 集成验收通过** 本机可通过双向 TLS 注册独立 Worker，按资源池、节点名单、标签、槽位、CPU、内存和优先级调度，并在两个 Worker 之间直传合成记录；插件 SDK、本地插件目录、WASM 沙箱和示例算子按固定版本运行。统一能力目录、回环管理 API 与非交互 `flowra` JSON CLI 已覆盖已交付功能；Studio 提供插件目录、动态表单、草稿保存/重开、受限只读预览、字段级错误定位、集群节点、草稿级运行设置、分配试算与调度队列。F07 在全新隔离环境用 1 个 Coordinator、2 个 Worker、Studio 与真实浏览器复核 AI 读写覆盖、权限、竞争、断连重连、优先级、四种分配算法和资源释放，并交付[部署手册](docs/deployment.md)、[排障手册](docs/troubleshooting.md)与[验收记录](docs/f07.md)；`ea88d15` 的 Windows、Ubuntu 与 Studio CI 均通过。**仍仅供本地开发验证**：CPU、内存为预留账本上限，多表 CDC、凭证管理、画布与更完整的任务中心仍在计划中；0.1 验收不授权发布。

**F08 · 计划校验、任务版本、分片与状态（已验收：本地验证与 Windows/Ubuntu/Studio CI 通过）** 在 Coordinator 的同一管理 API/CLI 增加 `plans.validate`、`plans.publish`、`plans.shards`，发布固定插件版本与摘要、规范化配置、调度与分片、状态 schema 版本的不可变任务版本；拖动画布不改变状态身份。Rust 引擎库 `flowra::plan` 交付规范键编码、确定性键组/单元分片、键控状态、算子状态、事件时间定时器、严格快照编解码与内置算子的有界参考执行；非法图与不兼容变更模式在发布前被拦截。状态引擎尚未接入 Worker 调度、真实连接器或持久快照（F09 起），0.2 仍不授权发布。详见 [F08 指南](docs/f08.md) 与[验收摘要](docs/evidence/f08/acceptance.json)。

**F09 · 多输入屏障、共享快照、持久提交决议、恢复与写入隔离（已验收：本地验证与 [`a85d5c4` 的 Windows、Ubuntu、Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51033332525) 通过）** Coordinator 管理 API/CLI 增加 `checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput` 与 `checkpointRun`/`checkpoint`/`snapshot` 资源：检查点固定到已发布计划版本，operator 上传严格 `flowra-state@1` 状态快照到共享 `checkpoints/` 目录（内容寻址 SHA-256、原子写入、中断临时文件清理），全部参与者准备且快照校验通过后原子记录 `commit` 决议与确定性清单，输出句柄按 `prepared→commit_pending→committed/aborted` 管理并可幂等确认。`recover` 原子递增执行代次并隔离旧代次写入：无提交决议时回滚到最后已提交检查点的位点/状态/句柄，已有决议时返回 `pendingOutputs` 由新代次幂等提交，绝不回滚已提交输出。Rust 库 `flowra::plan::barrier::BarrierAligner` 提供多输入屏障对齐与有界暂存；真实跨进程测试在快照阶段、决议前后强制终止 Coordinator 进程并核对位点、状态与输出句柄。真实连接器、目标写入、Worker 流任务调度与页面仍未交付，0.2 不授权发布。详见 [F09 指南](docs/f09.md) 与[验收摘要](docs/evidence/f09/acceptance.json)。

**F10 · MySQL 8.0 单表快照（本地开发范围已验收）** [源插件](connectors/mysql-source)通过现有目录和动态表单发现表、预检日志和权限、预览数据。管理员用 `jobs.submit` 的 `snapshot` 操作在指定 Worker 的独立 Python 进程读取 InnoDB 一致视图，按整数主键分片并暂存到本机 SQLite。需显式配置可信摘要和连接别名。插件控制协议升至 v6，请同时升级两端。见 [F10 配置、故障与取证](docs/f10.md)。

**F11 · MySQL 单表增量** [源插件](docs/f11.md)（F12 起当前版本 `0.3.0`，旧 `0.2.0` 句柄仍按原产物运行）沿用 `snapshot`。首次设置 `config.cdc="start"`，合并快照期间的事务后继续读取增量。续读时填入上一次成功的 `result.snapshot.handle`，保留同一台 Worker 和 `input.snapshotId`。每次提交有时限，数据仅存于本机，日志断档时停止。共享检查点联动仍待交付；五步同步向导由 F13 接管。

**F12 · MySQL 幂等目标批写（已验收：本地与 [`384ade6` 的 Windows、Ubuntu、Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51229277163)）** [目标插件](connectors/mysql-sink) `org.flowra.mysql.sink@0.1.0` 在另一被授权 Worker 进程中消费 F11 句柄：`apply` 在一个 InnoDB 事务内完成全量对账删除多余行或按序号删除旧键并覆写新键，同时写入 `_flowra_sink_*` 批次账本；同句柄重试幂等返回 `alreadyApplied`，旧写入/分支被 `stale_batch` 拒绝。新增 `python-sink-v1` 权限、Worker 的 `FLOWRA_SINK_POLICY` 目标授权、`outputLevel`（本插件声明 `end_to_end_exactly_once`，范围限本地单表批次）和目标结构契约：兼容新增列按 `additive` 策略自动应用，`block` 或删列、改类型、改主键等危险变化被 `schema_change_blocked` 阻止并留痕。详见 [F12 指南与实测](docs/f12.md)。

**F13 · 五步同步向导、进度、延迟、暂停恢复、校准与诊断（已验收：本地与 [`34c4270` 的 Windows、Ubuntu、Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482)）** Coordinator 新增 `sync` 资源与 `syncs.save/test/start/pause/resume/calibrate/diagnose`：在 Studio 通过连接、选表、方式、映射、确认五步创建本机单表同步，在指定 Worker 上建立基线并持续按批追平增量；详情页显示提交后的精确全量行数/分片、目标账本序号、累计写入/删除、增量事务/变更/空闲批次、源位点与延迟（空闲不累计）。暂停等待当前批次在目标提交完成后再生效，恢复从最后已提交源句柄续读。校准先返回破坏性修改范围并要求一次性确认令牌，确认后在新代次重读源快照、由目标插件 `org.flowra.mysql.sink@0.2.0` 的 `rebase` 对账覆盖并删除目标多余行；同版本新增只读 `test` 供向导检查连接与目标结构。`syncs.diagnose` 与页面诊断定位日志断档、结构变化、等待原因、最后有效位点/句柄并给出修复动作。AI 覆盖清单扩为 62 条可读项/39 条动作映射；详见 [F13 指南与本地实测](docs/f13.md)。

> **P00 生产就绪专项审查（2026-12-23，历史结论；P12 已于 2026-12-28 通过、F14 后续已开启，当前状态见顶部）：当时 F14 已暂停，当前版本不是生产系统，也没有性能达标证据。** 审查确认现有功能均属本地开发范围，生产部署前须完成 P01–P12 整改：Rust 插件运行时与真实资源隔离、共享持久存储、跨主机安全与凭证、Rust MySQL 源/目标连接器、端到端检查点、多 Worker 分片与故障接管、控制面解耦、Coordinator 高可用、生命周期回收、可观测性/备份恢复与生产验证门禁。正式插件与连接器以 Rust 为默认和首选，**Python 连接器仅作为 F10–F13 历史本地开发原型，不再作为生产实现、回退方案或生产验收路径**；回环地址、本地 SQLite/文件暂存、单 Worker 同步和仅记账的资源规格同样不得用于生产。源码证据、验收场景与回退办法见 [P00 生产就绪专项审查](docs/p00.md) 与[整改排期](docs/development-plan.md)；P12 通过前不恢复 F14、不授权发布（该前置条件已满足；F14 仍未验收，发布授权另行取得）。

## 生产部署与运维（0.2 生产候选）

0.2 生产候选冻结于 `5a1e1eb`，**F14 仍未验收、未授权发布**；以下文档为候选的运行交付，不构成生产就绪或发布授权：

- [支持矩阵与已知限制](docs/support-matrix.md)：组件 × 能力 × 状态 × 证据 × 限制；含 P01b 1.424×/P99 84.3%、P08 +17.086%、P06 间歇超时观测、F24 72 小时未执行、F15–F20 不属 0.2、Windows 无磁盘限速等。
- [0.2 生产候选部署与运维](docs/deployment.md#production)：部署前提、PKI/轮换/吊销、Studio 客户端证书、vault 与密钥、共享 PostgreSQL/对象存储、cgroup v2/Job Object/磁盘配额、端口与启动顺序、配置样例、排空/升级/回滚、备份恢复演练、监控告警/审计、恢复语义、容量保留与上线核对清单。
- [生产排障（按症状）](docs/troubleshooting.md#prod-troubleshooting)：注册/版本、TLS/证书/吊销、策略签名、插件摘要、调度资源、同步缺口/DDL/校准、检查点/代次、共享存储/缓存、失联/主切换、背压/直传、Windows 磁盘配额、审计/监控缺失。
- [F14 验收记录](docs/f14.md)（未验收）、[系统架构当前状态](docs/architecture.md#current-status)、[F15–F20 开发记录](docs/f14-f20.md)（开发中、未验收）。

> **0.2 与 0.3/0.4 边界：** 0.2 仅覆盖 MySQL 同步链路生产候选与运维交付；0.3 流式画布（F15–F17）与 0.4 更多计算入口（F18–F20）仍在开发中、未验收，不属 0.2 能力，也不纳入 0.2 生产部署。F24 的 72 小时综合长稳未执行。

## 本地试运行（仅本地开发验证，不是生产部署）

完整组件拓扑、配置字段、字段参考见[部署与运行手册](docs/deployment.md)（生产见 [§0](docs/deployment.md#production)，本地开发见 §1–§4、§6–§7）；常见启动、TLS、等待原因、插件与权限故障见[排障手册](docs/troubleshooting.md)；0.1 全链路复核结果与截图见 [F07 验收记录](docs/f07.md)。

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

### 校验、发布计划与分片预览（F08）

Coordinator 的管理 API 与 `flowra` CLI 新增 `plans.validate`、`plans.publish` 与 `plans.shards`，并可用 `resources list operator` 发现 6 个内置流算子的版本化契约。计划发布固定插件版本与摘要、规范化配置、调度/分片/状态 schema 版本；节点状态身份只由稳定节点 ID 推导，拖动画布或调整顺序不改变状态身份。同一任务语义相同的内容幂等返回原版本，语义变化创建下一个不可变版本（`taskId@version`），历史版本保持只读。示例（先安装并启用示例插件）：

```sh
flowra invoke plans.validate --json < plan.json
flowra invoke plans.publish --request-id publish-01 --dry-run --json < plan.json
flowra invoke plans.publish --request-id publish-01 --json < plan.json
flowra resources get plan orders-summary@1 --json
flowra invoke plans.shards --json <<< '{"keys":[{"order_id":1},{"order_id":10}],"sharding":{"keyGroups":64,"units":4}}'
```

校验拒绝环路、缺失字段、未知/禁用插件与不兼容的变更模式：例如把 `retract` 或 `upsert` 变更直接接到只追加目标或 F05 `transform` 会被拦截，需接入支持撤回的算子或显式编码算子 `flowra.changelog-encode`。F08 同时交付 Rust 库 `flowra::plan` 中的键编码与确定性分片、键控状态、算子状态、事件时间定时器、严格快照编解码及内置算子的有界参考执行；真实连接器、流作业调度、共享快照与提交恢复仍是后续 F09–F14 的目标。详见 [F08 指南](docs/f08.md)。

### 检查点、共享快照与恢复（F09）

Coordinator 的 `management.checkpointDir`（默认 `checkpoints`，相对配置目录）保存共享检查点库 `checkpoints.sqlite` 与内容寻址的 `snapshots/<sha256>.json`。管理 API/CLI 新增 `checkpointRun`、`checkpoint`、`snapshot` 资源与七个管理员写操作；先发布任务版本，再打开运行、开始检查点、上传算子状态快照、上报三类准备证据、记录提交决议，最后确认输出句柄：

```sh
flowra invoke plans.publish --request-id f09-plan --json < plan.json
flowra invoke checkpoints.open --request-id f09-open --json <<< '{"runId":"orders-run","planId":"orders-summary@1","participants":[{"id":"src","kind":"source"},{"id":"agg","kind":"operator"},{"id":"out","kind":"sink"}]}'
flowra invoke checkpoints.start --request-id f09-start --json <<< '{"runId":"orders-run","generation":1}'
flowra invoke checkpoints.snapshot --request-id f09-snap --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","state":{"encoding":"flowra-state@1","scope":null,"watermark":0,"nextTimerSeq":0,"keyedValues":[],"keyedLists":[],"keyedMaps":[],"operatorLists":[],"timers":[]}}'
flowra invoke checkpoints.prepare --request-id f09-prep-src --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"src","position":{"pos":1234}}'
flowra invoke checkpoints.prepare --request-id f09-prep-agg --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","snapshotDigest":"<snapshotId>"}'
flowra invoke checkpoints.prepare --request-id f09-prep-out --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"out","outputHandle":{"txn":"txn-01"}}'
flowra invoke checkpoints.resolve --request-id f09-resolve --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1}'
flowra invoke checkpoints.ackOutput --request-id f09-ack --json <<< '{"runId":"orders-run","generation":1,"handleId":"orders-run:1:out","outcome":"committed"}'
flowra resources get checkpoint orders-run@1 --json
flowra invoke checkpoints.recover --request-id f09-recover --json <<< '{"runId":"orders-run"}'
```

没有提交决议时 `recover` 回滚到最后已提交检查点的位点、快照状态与输出句柄并中止未提交句柄；已有提交决议时返回 `action=commit_pending` 与 `pendingOutputs`，由新代次幂等完成确认，不能回退造成重复输出。旧代次对 `start/snapshot/prepare/resolve/ackOutput` 全部返回 `stale_generation`。viewer 可读取运行/检查点/快照但不能写入；Worker 返回 `coordinator_only`。F10 的单表暂存尚未接入检查点，目标端写入和 Worker 流作业执行仍待后续任务。完整语义、上限与回退见 [F09 指南](docs/f09.md)。

### 用 Studio 编辑节点与预览

在 Coordinator 与 Worker 运行时，另开终端启动本地 Studio（只监听回环地址；默认身份 `admin`，令牌只保留在服务端；这是本地开发服务，没有登录或远程访问）：

```sh
cargo run --locked --bin flowra-studio -- --development --config run/cluster/coordinator.json --listen 127.0.0.1:9752
```

Studio 前端采用 **Linear / shadcn 风格设计语言**：中性灰白表面与靛蓝强调色、6–8px 圆角、可折叠侧栏、紧凑同步任务列表、随页面本地打包的 Lucide 线性图标，以及浅色/深色模式；顶栏调色板按钮可在靛蓝、鸢尾、琥珀、青瓷四套强调色间切换并记住选择，规范见 [Studio 设计规范](docs/studio.md#studio-design-system)。

浏览器打开 `http://127.0.0.1:9752`。先按上文安装并启用示例插件（新装的插件版本需要在 Worker 控制台执行 `reload` 才进入执行快照）。在“编辑器”的插件目录点击插件旁的“＋”，表单会按插件 `form.fields` 自动生成；选择输入字段、保存草稿，刷新页面或在“草稿”页重新打开后配置与固定版本保持不变。示例输入可编辑，校验出错会在对应字段显示错误码与 JSON Pointer 路径；“运行预览”只接受已启用的数据源/转换算子，输入记录最多 100 条，经调度在匹配 Worker 上执行，不创建写入端、不修改目标。若 Worker 尚未注册该插件版本，页面会保持等待并给出恢复指引；在 Worker 的 `reload` 后同一预览作业自动完成，结果显示在预览表中。目录版本切换会先提示字段变化并要求确认，旧作业仍保持原版本。草稿写入使用 `expectedRevision` 防止覆盖并发修改。接口、边界、回滚与验证见 [F06 Studio 指南](docs/f06.md)；AI/脚本可用 `flowra invoke drafts.save`、`flowra invoke jobs.preview` 与 `flowra resources get draft` 读写同一份数据。

展开“运行设置”选择资源池、Worker、标签、单元资源、优先级和算法，保存到当前草稿。点击“预览分配”查看候选节点、缺口和预计分配，再用“运行预览”核对实际节点。等待中的作业可在“调度队列”查看。窄屏下通过“添加节点”打开插件目录。参见 [F06a 指南与截图](docs/f06a.md)。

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

- **操作路径** · Web 是日常主入口；F06 已交付本地 Studio 的节点表单、草稿、受限预览与节点列表。F05a 已让 AI 和脚本通过[统一 JSON CLI](docs/ai-cli.md)发现并读写本地已有能力，带身份权限、幂等、确认、审计与覆盖清单；F06 新增的草稿与预览同步提供机器入口。后续页面功能继续同步提供机器入口。
- **扩展路径** · F05 已实现纯计算 `source` 与 `transform` 的 SDK v1、严格清单/表单校验、内容寻址目录与 WASM 隔离执行；F06 已让这些插件的表单由页面动态渲染。F10–F12 通过显式 Worker 授权接入受信 Python 进程源与 `sink` 输出端（`python-source-v1` / `python-sink-v1`），并强制声明输出等级；CDC、聚合、持久状态和更多 Studio 工作流继续沿用同一协议目标。
- **作业调度** · 按作业选择 Worker 和资源规格，设置排队优先级，并选择负载均衡、分散部署、集中部署或轮询算法。
- **部署目标** · 从首版起采用 Coordinator + 独立 Worker。任务只在 Worker 上执行；没有匹配的 Worker 时等待资源。

## 文档导航

| 想了解什么 | 入口 |
| --- | --- |
| 模块边界、部署和数据流 | [系统架构](docs/architecture.md) |
| 指定执行节点、资源、作业优先级与调度算法 | [作业调度](docs/scheduling.md) |
| Worker 注册、批量调度、连接复用与流量控制 | [通信协议](docs/workers.md) |
| Studio 当前实现：节点表单、草稿、受限预览、节点列表 | [F06 Studio 指南](docs/f06.md) |
| 向导、画布与异常处理目标设计 | [Studio 交互](docs/studio.md) |
| 使新插件出现在页面中 | [插件契约与扩展设计](docs/plugins.md) |
| AI 与脚本查看/操作现有功能、管理 API 与覆盖清单 | [AI 全功能入口](docs/ai-cli.md) · [F05a 指南](docs/f05a.md) · [覆盖清单](docs/ai-coverage.json) |
| 乱序、变更、恢复与数据一致性 | [流计算与 CDC](docs/streaming-cdc.md) |
| 当前进展与验收标准 | [路线图](docs/roadmap.md) |
| 开发 Agent 的任务顺序、依赖和工期 | [开发排期](docs/development-plan.md) |
| 0.2 生产候选部署与运维：PKI/TLS、Studio 客户端证书、vault、共享存储、资源隔离、升级回滚、备份恢复、监控告警 | [部署与运行手册 §0](docs/deployment.md#production) |
| 0.2 组件 × 能力 × 状态 × 证据 × 已知限制与未验证项 | [支持矩阵与已知限制](docs/support-matrix.md) |
| 0.2 生产候选验收复核（未验收）与收口项 | [F14 验收记录](docs/f14.md) |
| 生产整改 P03–P12c：安全基础、多 Worker 分片/直传、Coordinator 高可用、生命周期、可观测性/恢复、自评复核 | [P03](docs/p03.md) · [P07](docs/p07.md) · [P09](docs/p09.md) · [P10](docs/p10.md) · [P11](docs/p11.md) · [P12c](docs/p12c.md) |
| F15–F20 开发记录（0.3 流式画布 / 0.4 更多计算入口；未验收） | [F14–F20 联合开发记录](docs/f14-f20.md) |
| 0.1 本地开发组件拓扑、部署、配置与备份/回退（不用于生产验收） | [部署与运行手册](docs/deployment.md) |
| 启动失败、离线、等待原因、插件与页面排障；生产按 §11 | [排障手册](docs/troubleshooting.md) |
| 0.1 全链路集成验收证据与已知边界 | [F07 验收记录](docs/f07.md) |
| 计划校验、不可变任务版本、分片、状态与定时器（0.2 首项） | [F08 指南](docs/f08.md) |
| 多输入屏障、共享快照、持久提交决议、恢复与写入隔离（0.2 第二项） | [F09 指南](docs/f09.md) |
| 生产就绪专项审查、风险清单与整改 P01–P12（F14 已开启） | [P00 审查报告](docs/p00.md) |
| 生产存储适配器：PG/MySQL 元数据、S3/Flowra Blob/HDFS 不可变对象（P02a） | [P02a 实现、取证与回退](docs/p02.md) |
| 共享存储运行时切换：原子记录批写、管理/调度/插件/检查点切换、缓存重建与主库恢复验证（P02b） | [P02b 实现、边界与回退](docs/p02b.md) |
| 贡献与协作规范 | [贡献指南](CONTRIBUTING.md) · [安全反馈](SECURITY.md) · [AI 协作规约](AGENTS.md) |

许可证为 [MITNC-1.0](LICENSE)（MIT + NO CLAUDE，源码可用，**不是 OSI 开源许可证**）：对非排除方保留 MIT 式使用、修改、分发与商用权利；Anthropic, PBC 及其关联方、为其行事的系统与人员属于排除方，排除条款见许可证第 2 节。

[MITNC-1.0 License](LICENSE) · Flowra Contributors
