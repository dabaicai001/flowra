# 插件契约与扩展设计

[K01 / K02 原生连接器](kafka-export.md) 使用 `native-v1`。`select` 表单字段新增必填 `options` 字符串数组，1–64 个唯一非空选项，每项至多 128 字节，不允许控制字符。默认值与提交值必须属于选项集，其他组件不得带非空选项集。先升级表单读取端，旧端拒绝未知组件。事件写入以 `sink.mappingMode=event-v1` 声明，校验 `sourceContract`、所有者与单表限制，保留原字段名，无目标表 DDL。`ordered-feed-v1` 需两端流标识相同，`snapshot-log-v1` 需共享暂存 v1。

[UI-02b/e](ui02.md) 新增 11 种独立的 Rust WASM 包。行动类沿用 transform 契约，以 category 分组。注册只报告元数据，启动和重连不下载可执行文件。调度匹配固定版本及摘要，执行时复核启用状态、授权和产物，失败不换版。

[文档中心](README.md) · [算子样例](#stream-sum-plugin) · [Rust 连接器](p07.md) · [架构](architecture.md) · [Studio](studio.md) · [F05 实现与验收](f05.md)

## T11 离线导入、版本管理与引用检查（2026-12-31）

管理员可从浏览器把本地插件包导入目录：`plugins.import.begin` → `plugins.import.chunk`（十六进制块，4 KiB–128 KiB，默认 128 KiB，≤512 块）→ `plugins.import.status`（断传续传）→ `plugins.import.preview`（静态解析/依赖/冲突/信任）→ `plugins.import.commit`（按预览摘要复核后原子登记）→ `plugins.import.abort`；Studio 路由为同源 `POST /api/v1/plugins/import/{begin,chunk,preview,commit,abort}` 与 `GET /api/v1/plugins/import/status`。`plugins.uninstall` 在引用检查后仅把版本移出可调度目录；`plugins.switch`（`upgrade`/`rollback`）切换同 id 的可调度版本并保留全部旧版。**全部导入操作（含只读 preview/status）仅管理员可用**；既有 `plugins.install`/`enable`/`disable` 语义与渠道保持兼容。

- **包格式与上限**：仅未压缩 tar，归档根目录只允许 `plugin.toml`、`schema.json` 与 `plugin.wasm`（SDK v1 WASM）或 `plugin.bin`（原生）三个文件；36 MiB、64 条目、64 MiB 解压声明、512 块、8 个活动会话、128 MiB 暂存、30 分钟 TTL。显式拒绝 zip/gzip（不实现 zip 解压）、绝对路径/`..`/反斜杠、符号链接/硬链接、重复条目、未知条目与安装脚本、缺 manifest/schema/产物、超限；浏览器导入拒绝历史 Python 进程包（`untrusted_package`），既有受控 `plugins.install` 渠道仍可安装（生产模式拒绝历史 Python）。
- **信任链**：WASM 经 SDK v1 静态校验（版本、导入/导出签名、权限白名单；不实例化、不调用入口）；原生包通过静态可执行格式校验，但执行仍须 Worker 处签名的 `flowra.native.v1` 策略按固定摘要授权——预览明确给出 `worker-signed-policy-required` 警告与 `requiresNativePolicy`，登记不授权、不启动进程。目录仍只记录产物 SHA-256 与 `installKind=upload`，不伪造代码签名、不持久化来源路径。
- **分阶段上传与原子登记**：会话/块在共享模式写入共享元数据记录（scope `plugin.upload`/`plugin.upload.chunk`，可跨 Coordinator 重启/主机续传），本地开发模式写入插件目录 `uploads/`；上限按会话与总字节强制。`commit` 在目录锁内重新拼装、核对归档与产物摘要（不符 `preview_mismatch`）、重新解析依赖/冲突，再复用既有 `PluginStore::install`：共享模式先写内容寻址 `PluginPackage` 对象，再用 `ExpectedRevision` 原子写目录记录+修订号；本地 SQLite 单事务。**失败/中断不产生可见目录记录或半安装**；成功后删除暂存块并保留不含块的小提交标记至过期，使并发/丢响应重试 `commit` 幂等（`created=false, idempotent=true`）；`abort`/过期清理标记与块。
- **依赖**：`plugin.toml` 声明 `dependencies = ["id@约束", ...]`（`semver::VersionReq`，最多 16 项、禁自依赖/重复）。导入、`enable`、`switch` 均离线解析已安装目录：依赖须已安装、已启用、未卸载（缺依赖 `dependency_missing`、停用 `dependency_disabled`、已卸载 `dependency_uninstalled`）；卸载时被其它已安装插件依赖同样拒绝。解析不联网、不访问仓库。
- **卸载与历史保留**：`plugins.uninstall` 先对调度作业、已发布计划、同步任务、数据连接做有界扫描并检查依赖；任何引用/依赖存在，或扫描截断无法证明空闲（`plugin_references_incomplete`）时拒绝，`error.details.references`/`details.dependents` 列出对象（不返回配置/凭证）。通过后置 `uninstalled=true, enabled=false`：移出可调度目录，历史记录、固定摘要与制品对象**永不删除**，`resources get plugin` 仍解析；同版同摘要重新导入恢复为已启用（`restored=true`，不新建第二份制品）；同版异摘要始终 `version_conflict`，不覆盖。
- **升级/回退**：`plugins.switch` 要求 `fromVersion` 当前已启用且目标方向正确（upgrade 更高、rollback 更低）、目标依赖满足；一次目录修订启用目标并停用同 id 其它已启用版本；旧版记录/制品/摘要保留，已发布作业固定 `{id,version,digest}` 不变，Worker 需重载目录后更新注册快照。T12 的按任务运行时加载/卸载不在本卡：卸载/切换只影响目录与注册快照，不声称运行时已卸载。
- **AI/CLI 与证据**：`flowra invoke plugins.import.*`/`plugins.uninstall`/`plugins.switch`、`flowra resources get plugin` 与 `plugins.catalog` 同步暴露 `uninstalled`、`versions`、`dependencies`、`dependents` 与动作；`docs/ai-coverage.json` 新增 T11 6 条可读项/8 条动作映射。真实隔离浏览器回归见 [studio-e2e/t11-plugin-import.mjs](../studio-e2e/t11-plugin-import.mjs) 与 [T11 记录](v02/records/T11.md)。**边界**：本地隔离开发夹具已验证；真实 PostgreSQL/RustFS 共享后端的并发/崩溃恢复、跨主机切换与容量/签名轮换不属本卡（T12/T13/T32–T41）。

## T10 职责目录、版本详情与只读发现（2026-12-31）

插件中心把“连接器/算子职责”与“当前目录状态”放在同一份只读清单里：`flowra invoke plugins.catalog --json`（Studio 代理 `GET /api/v1/plugins/catalog`，入口 `#/plugins`）返回内置职责目录、已安装扩展、连接器家族聚合、安装/启用/Worker 注册状态和运行时边界；`flowra resources get plugin ID@VERSION`（Studio `#/plugin?id=…&version=…`）返回字段 schema、权限/依赖、摘要、安装渠道、真实关联对象和启停动作。**发现与详情只读取静态清单/表单、共享目录记录、Worker 注册快照与既有管理记录，不启动插件进程、不实例化 WASM、不提交作业、不改写作业/同步/连接/计划。** 运行时加载/实例化清单仍由 T12 交付，本页明确显示“暂无数据”，注册目录不得写作已加载；离线导入/版本管理已由 T11 交付（见上节）。

### 职责与能力矩阵

| 家族 | 条目（固定版本） | 方向/能力 | 输入 → 输出 | 格式/事件语义与交付保证 | 入口/替代 |
| --- | --- | --- | --- | --- | --- |
| Kafka 变更流 | `org.flowra.kafka.source@0.1.0` | 读取 Kafka（`read`） | Kafka 分区消息（显式 offset）→ 共享批次句柄 | 按显式 offset 读单主题/分区并暂存；仅独立作业、未接入托管同步；不单独声明端到端交付 | `connectors/kafka-source-rust`；Rust 原生 |
| Kafka 变更流 | `org.flowra.kafka.sink@0.1.0` | 事件写 Kafka（`write_events`） | 源共享变更批次 → Kafka 事件 | Flowra JSON/Canal JSON/Debezium JSON；至少一次，Kafka 已确认而账本未确认可重复，下游按事件 ID 去重；**不是数据库写入** | `connectors/kafka-sink-rust`；不得用按键镜像替代 |
| Kafka 变更流 | `org.flowra.kafka.mirror@0.1.0` | 消费 Kafka 后写数据库（`mirror`） | Kafka source 的 Flowra JSON 批次 → MySQL/PostgreSQL 专用镜像表与游标 | 仅 Flowra JSON v1；按主键合并为每键最新值；至少一次，游标/事件 ID 幂等；**不是事件写 Kafka，也不是通用 Sink** | `connectors/kafka-mirror-rust`；旧镜像任务固定原摘要 |
| MySQL 8 | `org.flowra.mysql.source@1.3.1` | 读取 MySQL（Rust 源） | MySQL 快照 + binlog → 共享对象/句柄 | 事务重组、GTID、断档/DDL 显式失败；读取不单独声明端到端等级；与 Rust 目标配对 | `connectors/mysql-source-rust`；替代旧 `org.flowra.mysql.snapshot@0.3.0`（新 ID） |
| MySQL 8 | `org.flowra.mysql.sink@1.3.0` | 写入 MySQL（Rust 目标） | 共享批次句柄 → 目标表 + 同事务账本/栅栏 | 单表批次端到端精确一次；幂等 `alreadyApplied`、结构门禁、旧代次/尝试拒写；校准需确认 | `connectors/mysql-sink-rust`；同 ID 下替代 0.2.0 |
| MySQL 8 | `org.flowra.mysql.snapshot@0.3.0`、`org.flowra.mysql.sink@0.2.0` | 历史 Python 源/目标 | 历史本地 SQLite/文件暂存 → 快照/批写 | **仅 F10–F13 本地开发原型，生产模式拒绝**；不得作为新任务或生产回退 | `connectors/mysql-source`、`connectors/mysql-sink`；迁移到 Rust 新 ID/版本，不静默升级 |
| PostgreSQL | `org.flowra.postgres.source@0.1.0`、`org.flowra.postgres.cdc@0.1.0` | 显式序号读取（`source`）/ 触发器 CDC（`cdc`） | 有序 feed / 触发器 CDC 页 → 共享批次与序号 | 普通读取与触发器 CDC 是不同捕获机制；CDC 需预置 schema 并搭配事件输出目标 | `connectors/postgres-source-rust`、`connectors/postgres-cdc-rust`；不可互换 |
| Doris | `org.flowra.doris.sink@0.1.0` | 写入 Doris 日志表 | 共享批次句柄 → Doris 独立日志表 | 至少一次，结果不明停止确认；仅独立作业，不自动确认/回收 | `connectors/doris-sink-rust`；非通用目标 |
| 流计算 | `org.flowra.stream.worker@0.1.1`、`org.flowra.stream.sum@0.1.0` | 常驻流作业 / 有界预览算子 | 变更流 + 水位 → 共享状态/输出批次；预览计算 → 撤回对/分组和 | 流作业至少一次并由独立确认治理；预览算子无跨批状态/检查点，不能宣称常驻聚合 | `connectors/stream-worker-rust`、`connectors/stream-sum`；不可互相替代 |
| 示例 | `org.flowra.example.normalize@0.1.0`、`@0.2.0`、`org.flowra.example.synthetic@0.1.0` | 示例转换/数据源 | 单批/合成 JSON → 单批记录/合成行 | 纯函数/示例数据源，不声明生产交付；同 ID 0.2.0 不自动替换 0.1.0 | `examples/plugins/*` |
| 原生示例 | `org.flowra.example.native-source@0.1.0`、`org.flowra.example.native-sink@0.1.0` | P01 运行时示例 | 测试输入 → native-v1 示例结果（不写真实目标） | 仅运行时/资源隔离验收，不声明生产连接器保证 | `examples/plugins/native-*` |

### 聚合、替代与迁移策略

- **Kafka 三方向不得混淆**：`read`（读取并暂存）、`write_events`（数据库变更写 Kafka 事件）、`mirror`（消费 Kafka Flowra JSON 批次后按键写数据库专用镜像表）是三个不同能力。事件写 Kafka 的目录/详情明确写“至少一次、下游按事件 ID 去重”；镜像明确写“仅 Flowra JSON v1、每键最新值、不是事件写 Kafka、不是通用 Sink”。页面按连接器家族与能力分组展示，不把三者合并为一个“Kafka 目标”。
- **MySQL 源/目标聚合与迁移**：Rust 1.3.x 源/目标是新任务入口；历史 Python `snapshot@0.3.0` / `sink@0.2.0` 仅保留解析与迁移说明，标记“历史 / 已弃用”，生产模式拒绝。旧同步已发布绑定保持原 ID、版本与摘要（若有）；升级必须新建任务并显式选 Rust 版本，禁止静默更换。旧目标 0.2.0 与 Rust 1.3.0 同 ID 的版本差异同样按固定版本处理。
- **相同 ID 多版本**：`org.flowra.example.normalize@0.1.0/0.2.0`、`org.flowra.mysql.sink@0.2.0/1.3.0` 不自动升级；`resources.get plugin`、同步/作业详情和目录条目始终显示固定版本与摘要，目录启停不改写已发布任务记录。
- **PostgreSQL**：`postgres.source` 与 `postgres.cdc` 按捕获机制区分，不因同属 PostgreSQL 家族而聚合为一个能力。
- **兼容别名**：面向用户的名称可调整（如“Kafka → MySQL / PostgreSQL 按键镜像”），机器 ID、版本、摘要与历史包路径保持不变；`resources get plugin` 的 `name` 为清单/兼容检索名称，展示名与能力标签可读但不得改写 ID。
- **不提前宣称**：`compatibility.productionEligible=false` 的历史/示例/预览条目只表示清单与文档事实，不等于生产就绪；全产品生产门禁、独立验收与发布授权仍按 P00/T41 执行。

### 版本详情与只读边界

- 详情字段：`form.fields`（key/label/component/required/default/options）、`permissions`、`compatibility`（SDK v1、控制协议 v10、执行方式、Worker 原生策略、生产路径资格）、`signature`（SHA-256 摘要、摘要范围、签名可用性；**目录不伪造独立签名**）、`installSource`（本地目录/归档渠道与安装时间；**不持久化本机来源路径**）、`status`（安装/启用/注册/可调度、在线/离线 Worker）、`actions`（启用/停用及确认、版本切换与 T11/T12 边界）、`references`。
- **真实引用**：`references.workers` 来自 Worker 注册目录快照；`jobs` 来自调度作业记录中固定的 `plugin`（有界最近扫描，带扫描数/截断标记）；`syncs` 来自同步记录来源/目标固定插件；`connections` 来自连接绑定的插件；`plans` 来自已发布计划节点固定插件与摘要。各分区均在服务端按调用者权限裁剪；无权限返回 `available=false`，不返回对象 ID；不编造对象或摘要。
- **启停**：详情页复用既有 `plugins.enable`/`plugins.disable`（管理员，确认弹窗、幂等请求号、审计/操作记录）。停用只阻止新任务准备与执行前复核，不删除历史/制品/账本；启用不自动让 Worker 加载或替换运行中版本，仍须 Worker `reload` 更新注册快照。T12 的按任务运行时加载/卸载不在本卡声称；T11 的浏览器离线导入/版本管理不在本卡声称。
- **验证**：`cargo test --lib` 的 `plugin::responsibility::tests` 校验职责表覆盖仓库全部 `plugin.toml` 且 Kafka 三角色/MySQL 迁移策略正确；`management::plugin_catalog::tests` 校验家族聚合/筛选/状态；`control::t10` 真实进程验证目录/详情/真实引用/固定摘要不变/只读与角色门禁；浏览器脚本见 [T10 记录](v02/records/T10.md)。AI 覆盖见 [ai-cli](ai-cli.md) 与 [ai-coverage.json](ai-coverage.json)。

<details>
<summary>按版本查阅实现变化与兼容性说明</summary>

[org.flowra.stream.worker 0.1.1](stream-worker.md)是 rust-source-v1 原生包。只接受 snapshot，snapshotId 绑定共享流名。管理员通过插件配置传受限 SQL、分片与控制动作，连接策略只由 Worker 配置。禁止以预览调用写操作。

原生快照扩展 `continuous-v1` 由配置显式选择。仅限独立原生源作业，不支持托管同步、范围快照和写入端。宿主向已获分配的进程提供 `FLOWRA_NATIVE_RENEWAL=1`。每次调用按原时限返回 snapshot 和布尔值 renewSession，缺字段报 invalid_renewal。返回 true 时宿主间隔至少一秒再次调用，每轮检查授权、租约和已有共享分配，旧宿主缺少能力标志时报 renewal_host_required。返回 false 时作业结束并报告 sessionRounds。旧包和未启用的配置继续执行单次调用。

[P12c](p12c.md) 在生产 Worker 强制 `flowra.native.v1` 签名授权。保留原插件协议与目录制品标识，不自动升级任务。独立部署签名和信任文件，运行中撤权时保留待确认决议。

Rust MySQL 源 1.3.1 兼容目标 1.3.0，保持对象格式不变。活跃日志完整事务边界提前结束时，整个窗口最多重连三次，每次核验实例身份和原区间。未完成事务、待处理 GTID、文件变化或次数耗尽返回 binlog_gap。参见 [P12b](p12b.md)。

[P12b](p12b.md) Rust MySQL 1.3.0 源和目标成对升级。仅 LogShard 的 ObjectRef 可增加 `codec: zstd-v1`，摘要覆盖存储字节，`bytes` 为解压后长度，上限 8 MiB。省略 codec 沿用原编码。新目标可读旧引用，旧目标不支持压缩，不得与新源配对。已发布任务不自动升级。

[P11](p11.md) Rust MySQL 源 1.2.1 在增量 `snapshot` 中可选返回 `sourceObservation`。`windowBytes` 为采样头与父位点间的日志字节，`remainingBytes` 为新批次末尾至该头的字节。空闲可为零。`lastCommitUs` 为最后一笔相关 GTID 事务的 immediate commit 时间，缺失或零视为未知。仅用作观测，不参与游标、摘要、提交或栅栏判断。沿用原控制协议、句柄和检查点格式，旧版读取无新增字段时保留未知。目标 1.2.0 不变，禁止替换已发布任务制品。

[P10](p10.md) 的 Rust MySQL 源和目标均为 1.2.0。源检查结果声明 `stageVersion=1`，目标声明 `sink.stageVersion=1`，不匹配时禁止启动。托管源由 Worker 注入 `FLOWRA_SYNC_STAGE`，块引用增加可选 `stage`，缺省沿用旧对象键。托管目标 `ledger_retention_batches=0` 或未传时保留 128 批，独立调用保留旧含义。既有任务不自动升级，两端均须固定制品。

## MySQL 源 1.1.1

[R21](p09.md#r21) 修复活跃日志在事务边界提前结束时的读取。原生协议、句柄编码、授权、目标 1.1.0 与配置字段均保持兼容。仅在正常 EOF 且没有进行中事务或待处理 GTID 时，允许对同一文件复核源实例和目录，从下一个预期字节重新打开一次。保留已验证事务及原高水位，继续执行位置、事件长度和 CRC32 检查。日志清理、重复提前结束、身份变化、驱动错误或事务中断均使本批失败，不发布新句柄。原任务保持固定版本和摘要，升级须显式选择新制品。

## P07 原生连接器 1.1.0

[范围协议及兼容性](p07-shards.md) 规定源 `discover` 的 `groupVersion`、`rangeVersion` 和 `snapshot` 的三阶段 `rangePlan`，目标 `test` 的 `sink.requireEmptyVersion` 和受管 `apply` 的 `requireEmpty`。启用新特性必须显式选择支持的源、目标清单和摘要。旧任务保持既有固定版本。插件只接受宿主授权的[直传配置](p07-transfer.md)，不接受作业自填的网络端点和私钥。现有 SDK、native-v1、单表输出语义不变。

</details>

> **P00 生产就绪转向（2026-12-23）：本文 F10–F13 的 `python-source-v1` / `python-sink-v1` 受信进程接口、`connectors/` 下的 Python 实现与相关测试，只记录本地开发阶段已交付原型，不是生产插件路线。** 正式 source、sink、transform 与后续算子/连接器以 Rust 为默认和首选：纯计算走 Rust→WASM 沙箱；受信连接器为 Rust 常驻原生进程/批量会话（P01）。MySQL 源与目标将由 P04/P05 用 Rust 重写，P01 落实 OS 级资源隔离与无 Python 运行时依赖。**生产路径、回退方案与生产验收不得依赖 Python 解释器**；跨主机 TLS、共享持久存储与多 Worker 分片分别由 P02–P07 交付。详见 [P00 生产就绪专项审查](p00.md) 与[整改排期](development-plan.md#p-remediation)。F14 已暂停。

### 受信原生进程协议 native-v1

[P01a 配置与测试](p01.md)（已通过本地与远端 CI 验收，仅宿主侧）适用于 `rust-source-v1` 或 `rust-sink-v1` 单一权限。包内为 `plugin.toml`、`schema.json` 和 `plugin.bin`，目录和 tar 限制一致。原生文件最大 32 MiB。安装只做静态检查。插件发行版本、SDK v1、Worker 控制协议 v6 与本地进程协议 native-v1 独立演进。旧 Worker 不上报未识别的原生产物，生产策略禁止历史 Python 包。更新含新权限的本地目录前先升级全部读取方并备份，旧版不能假定能解码新记录。

帧为 4 字节大端长度加 UTF-8 JSON，单帧 1–4194304 字节，每会话同时只有一帧请求在途。请求为 `{"apiVersion":"native-v1","id":1,"operation":"read","config":{},"input":{"offset":0,"limit":2}}`。成功响应为 `{"apiVersion":"native-v1","id":1,"ok":true,"result":{"records":[],"next":null,"done":true}}`。失败则为 `ok=false` 和 `error`。未知版本、非法长度或响应 ID 不匹配须终止。Worker 还会把异步结果及错误限制在 8 KiB 以内，避免多单元同时回执超出控制帧。

原生源 `read` 可同时给出 `input.pageSize` 和 `input.limit`（各 1–100），Worker 在同一分配内逐页按剩余条数调整 limit 并把上页 next 作为下页 offset。空页未完成、重复游标、超量或超时均失败，禁止把已读取部分当完整结果返回。目标端单批写入仍要求唯一指定 Worker。页面、CLI、AI 均不能直接调用宿主或修改 Worker 信任策略。

每个作业分配按实际 `cpuMillis`/`memoryMiB` 建立 OS 硬隔离：Linux 为独立 cgroup v2 叶组（CPU、内存、交换分区与核准整盘的读写 `io.max`，Worker 异常退出由同机 reaper 清理整组；内核拒绝在分区或伪设备上设置 `io.max`），Windows 为挂起加入的 Job Object（CPU/内存硬上限和进程树回收；Windows 不支持磁盘限速，带磁盘配额的授权在 Windows 拒绝）。`control.native_policy` 由部署方在 Worker 配置目录之外独立维护，与协调端 `control.production` 配合阻止历史 Python；它不是生产部署开关。Linux CI 用独立委派的 cgroup v2 子树验证，磁盘测试要求目录位于真实块设备（可用 `FLOWRA_IO_TEST_DIR` 指定；测试经 `/sys/dev/block` 解析包含该目录的整盘号）。

目标是让第三方开发者编写数据源、算子和输出实现，用户安装后能在相应页面配置。**F05 已实现纯计算 SDK v1 的 `source` 与 `transform`**：严格清单和表单校验、本地共享目录、不可变版本与 SHA-256 摘要、wasmi WASM 隔离执行、权限白名单、示例数据源与转换算子，以及按插件摘要调度的有界 Worker 作业。[F06](f06.md) 已实现动态表单；F10–F12 增加显式 Worker 授权的受信 Python 进程接口，F12 起 `sink` 类型经 `python-sink-v1` 可执行并声明 `output_level`（见 [F12](f12.md)）。CDC、聚合、状态检查点和生产级 Hub 服务仍是目标设计，文中明确标注；F14–F20 开发中提供了一个仅在单次有界预览内运行的 `stream.sum` 聚合插件（见第 4 节和 [F15](f15.md)），不代表这些目标已经交付。当前实现细节和逐项实测见 [F05](f05.md)。

## 1. 从描述到表单

以清理字段首尾空白的算子为例。插件通过 `plugin.toml` 描述身份和分类。

```toml
[plugin]
id = "org.example.normalize"
name = "规范字段"
version = "0.1.0"
type = "transform"
category = "数据清洗"
description = "选择需要清理首尾空白的字段。"
sdk_version = 1
# 仅当插件确实需要宿主能力时才添加：
# permissions = ["clock"]
```

同目录的 `schema.json` 描述表单。

```json
{
  "fields": [
    { "key": "column", "label": "输入字段", "component": "column-select", "required": true },
    { "key": "output", "label": "输出字段", "component": "text", "default": "clean_name" }
  ]
}
```

本地目录的 `plugin show ID@VERSION` 返回 `{plugin, placement, form}`；`form.fields` 保持声明顺序。本例的 `placement` 为 `operators`，字段依次为上游字段选择器和默认值为 `clean_name` 的文本框。空目录返回 `plugins: []`；读取清单和表单只解析数据，不实例化插件。

数据源沿用相同结构。例如数据源插件声明 `type = "source"`，放置位置为 `connections`，页面按组件生成连接参数。[合成行示例](../examples/plugins/synthetic-source) 的 `count` 是 `number`，`prefix` 是 `text`。

[T07](v02/records/T07.md) 在插件目录/摘要中增加只读 `io` 展示元数据，由静态清单与表单推导，不执行插件代码：`inputs`/`outputs`（当前为 `[]` 或 `["records"]`）、`inputDescription`/`outputDescription`、`previewable`（source/transform 为 true，sink 为 false）、`planNode`（sink 当前为 false：写入目标暂不进入逻辑计划，T24/T29 范围；预览也不实例化 sink，目标端零写入）、`requiresUpstream`、`acceptsChanges`/`producesChanges`（当前为 `["append"]` 或空）、`compatibility` 提示与 `fields` 配置字段摘要。它是展示/兼容提示而非新的执行契约；逻辑计划的权威校验仍由 `plans.validate/publish/diagnose` 解析固定版本与摘要后给出。旧目录读取方忽略 `io` 即可；新增字段不改变清单格式、SDK、包装校验或既有插件行为。

## 2. 描述协议 v1（F05 已实现）

- 清单必须有 `[plugin]` 表；该表和根均使用 `deny_unknown_fields`，未知字段（含 TOML 层重复键）直接报 `invalid_manifest`。
- 必填字段：`id`、`name`、`version`、`type`、`category`、`description`、`sdk_version`；`permissions` 可省略，默认空列表。
- `id` 至少两段，以点分隔，每段 1–63 字节，以小写 ASCII 字母开始，后续只允许小写字母、数字、`_`、`-`；整串最多 128 字节。每段和表单键都禁止保留名 `constructor`、`prototype`。
- `version` 是合法的语义化版本，不接受构建元数据（`+...`）；版本字符串最多 64 字节。`sdk_version` 必须是整数 1。名称、类别和说明不得为空白；名称最多 120 字符、类别 80、说明 2000。
- F05 接受 `type = "source"`（`connections`）和 `type = "transform"`（`operators`）。F12 起 `type = "sink"`（`outputs`）仅接受 `permissions = ["python-sink-v1"]` 并要求声明 `output_level`（`at_least_once`、`per_key_eventual`、`end_to_end_exactly_once`）；非 sink 声明 `output_level` 或 sink 缺少该字段、使用其他权限均被拒绝。`cdc`、`aggregate` 仍返回 `unsupported_plugin_type`。当前 sink 只支持受信进程脚本，不声称 WASM 沙箱内可执行。
- `permissions` 是权限名列表，最多 8 项且不得重复。SDK v1 唯一支持的权限名是 `clock`；其他值返回 `unsupported_permission`。标记为 `clock` 只允许导入一个返回毫秒的宿主函数，不授予文件、网络或凭证访问。
- 表单根只允许 `fields`，最多 64 个字段。字段键以小写 ASCII 字母开头，只允许小写字母、数字、下划线，最多 64 字节，表单内唯一；`label` 非空白且最多 120 字符。
- `required` 默认 `false`。`default` 缺省或为 JSON `null` 表示无默认值；`text`/`column-select` 默认必须是字符串，`number` 默认必须是数字，`secret-ref` 禁止设置具体默认值。未知组件返回 `unsupported_field_component`。
- 配置在提交时按表单校验并补全默认值：未知键、缺少必填、类型不符、空列名分别返回带 JSON Pointer 的稳定错误。`secret-ref` 只保留协议形状；F05 没有凭证库，配置任何非空引用以 `credential_unavailable` 拒绝，不伪造授权检查。

`plugin list` / `plugin show` 的 `plugin` 对象包含 `id`、`name`、`version`、`type`、`category`、`description`、`digest`、`sdkVersion`、`permissions`、`placement`、`enabled`、`installedAtMs`。`digest` 是 `plugin.wasm` 的 SHA-256 十六进制小写值。

## 3. 从代码到页面的目标路径

```mermaid
sequenceDiagram
    participant D as 开发者
    participant H as Hub / 本地目录
    participant S as Studio
    participant C as Coordinator
    participant W as Worker
    D->>H: 提交描述、产物、权限和摘要
    H->>H: 静态检查、来源验证、管理员授权
    H-->>S: 目录修订号变化
    S->>H: 获取可见插件、配置表单和能力
    S->>S: 按 placement 展示并绑定字段
    S->>H: 提交配置并校验输入输出
    H->>C: 提交有界输入与固定产物的作业快照
    C->>W: 按摘要预留并在匹配节点执行
    W-->>C: 有界的成功结果或失败原因
```

F05 提供了这条路径的目录、调度、Worker 和结果部分：本地共享 SQLite 目录以 `revision` 暴露变化，Worker 在 `reload` 后重新扫描目录；作业只会在匹配摘要的 Worker 上执行。F06 已交付本地 Studio 与受限预览，F06a 已加入作业运行设置。登录、向导和画布仍在规划中。

目录按插件 ID、版本和包摘要标识。同一 `(id, version)` 的产物、清单和表单不可覆盖；升级安装新版本，已发布作业固定 `{id, version, digest}`，升级不会改变它。停用阻止新任务准备，但不抹除历史记录。仍被任务引用的产物禁止直接清除（F05 的目录接口不提供删除操作）；正式 Hub 的紧急撤销、来源签名与共享对象存储仍待实现。

## 4. 可执行 SDK v1（F05 已实现）

公开 SDK 位于 [crates/flowra-plugin-sdk](../crates/flowra-plugin-sdk/src/lib.rs)。插件是 `wasm32-unknown-unknown` 的 cdylib，不链接 WASI；示例通过 `flowra_plugin_sdk::export_plugin!(handler)` 导出。

| 边界 | 形状 | 约束 |
| --- | --- | --- |
| 导出 `memory` | WebAssembly 线性内存 | 唯一数据交换区域 |
| 导出 `flowra_alloc(len: i32) -> i32` | 宿主写入请求 | `len` 为 1–32 KiB；返回 0 视为失败 |
| 导出 `flowra_entry(ptr: i32, len: i32) -> i64` | 读取请求并返回响应 | 返回值高 32 位是响应指针，低 32 位是长度（不超过 32 KiB），均检查边界 |
| 可选导入 `flowra_host.clock_ms() -> i64` | 当前 Unix 毫秒时间 | 只有清单含 `clock` 时链接器才注册；静态安装检查和运行时都核对 |

请求信封：

```json
{
  "apiVersion": "v1",
  "operation": "transform",
  "config": { "column": "name", "output": "clean_name" },
  "input": { "records": [{ "name": "  Ada  " }] }
}
```

成功响应 `{"apiVersion":"v1","ok":true,"result":{...}}`；插件可返回 `{"apiVersion":"v1","ok":false,"error":{"code":"...","path":"...","message":"..."}}`。两者均禁止未知信封字段。宿主将插件错误包装为 `plugin_error`，限制 `path`/`message` 长度并去除控制字符；无效信封、错误版本、越界指针、越界读取和超大响应映射为 `invalid_response` 或 `response_too_large`。

角色契约（F05）：

- **Source**：`operation` 必填。`discover` 返回 `{"schema":[{"name":"id","type":"integer","nullable":false}]}`；`read` 返回 `{"records":[{...}],"next":null,"done":true}`。schema 为 1–256 列，列名非空唯一，类型限于 `string`、`integer`、`number`、`boolean`、`object`、`array`、`timestamp`；`next` 为 `null`、字符串或数字，`done=true` 时必须为 `null`。宿主检查形状，分页语义由插件和请求约定（示例用 `offset`/`limit`）。
- **Transform**：操作只能是 `transform`；输入是 `{"records":[{...}]}`，最多 1024 条；输出必须是 `{"records":[{...}]}`。宿主在提交时对每个 `column-select` 字段检查每条输入的列存在且为字符串，路径形如 `/input/records/0/name`。`config` 缺省时使用表单默认值；未知键或错误类型在创建作业前拒绝。
- **Sink**：F12 仅支持可信进程 `sink`；F13 起操作可以是 `apply`、`inspect`、`test` 或 `rebase`。`apply`/`inspect`/`rebase` 的 `input` 必须只含 32 位小写十六进制 `batch`；`test` 的 `input` 为空对象或仅含合法 `table` 标识符。`config.schema_policy` 只接受插件表单默认的 `block` 或 `additive`。宿主检查 `apply`/`rebase` 结果含 `sink.handle`、布尔 `applied`/`alreadyApplied` 与合法 `output.level`，`inspect` 结果含 `sink.schemaStatus` 与 `output.level`，`test` 结果含布尔 `sink.connected`/`sink.tableExists`、可选有界 `columns`（≤256，至少含 `name`）与合法 `output.level`。`snapshot`/`apply`/`rebase`/`inspect`/`test` 必须是 `required` 单 Worker；`snapshot`、`apply` 与 `rebase` 禁止 `jobs.preview`，`inspect` 与只读 `test` 可预览。

[F08](f08.md) 为 0.2 引入的 `flowra.change-input`、`flowra.keyed-sum`、`flowra.tumbling-window`、`flowra.changelog-encode`、`flowra.append-sink`、`flowra.changelog-sink` 是流计算引擎的版本化内置原语（`resources list operator` 可读其契约），不是插件目录条目；F12 的 MySQL sink 是受信进程作业，尚未接入逻辑计划图节点（计划编译显式返回 `unsupported_plugin_kind`）。后续插件算子与输出端仍需走同一 SDK、目录与动态表单，并满足 F08 定义的变更模式契约；F14–F20 开发中的 `org.flowra.stream.sum@0.1.0` 是走该路径的预览计算插件（见下），尚未接入常驻运行、检查点或状态持久化。

当前实现的两个示例：`org.flowra.example.normalize` 0.1.0 去除首尾空白，0.2.0 同时合并内部空白；`org.flowra.example.synthetic` 0.1.0 按 `count`/`prefix` 发现 `id`、`name` 模式并分页生成确定性行。它们都用同一 SDK 和宿主目录协议，没有宿主内写死的插件分支。

<a id="stream-sum-plugin"></a>

### `org.flowra.stream.sum@0.1.0`（transform，开发版有界预览）

[`connectors/stream-sum`](../connectors/stream-sum) 是一个 `transform` 插件（`placement=operators`、`category=流计算`、`sdk_version=1`，无 `permissions`）。仓库不提交 WASM 产物：`node scripts/build-stream.mjs` 编译 `flowra-stream` 为 `wasm32-unknown-unknown`，并把清单、表单与 `plugin.wasm` 复制到 `<CARGO_TARGET_DIR 或 target>/packages/stream-sum`，之后按普通插件目录安装、启用，并在 Worker 执行 `reload`。

- **表单与配置**：字段为 `key`（主键字段）、`group`（分组字段）、`value`（整数求和字段）、`time`（事件时间字段，UTC 毫秒）、`window`（`changes`/`tumbling`/`sliding`/`session`）、`size`、`step`、`lateness`（毫秒）和 `partitions`（1–64）。配置按既有 SDK 表单校验补齐默认值后交给插件；插件拒绝未知键与不满足窗口约束的值。各字段语义、取值范围和窗口计算见[流计算与 CDC](streaming-cdc.md#f14-f20-stream-sum)。
- **输入**：操作只能是 `transform`，输入仍为 `{"records":[...]}`，单批最多 1024 条（`jobs.preview` 对 transform 另限 100 条）。每条记录是 `{partition?, op?, before?, after?, ts?}` 变更事件；`changes` 模式使用 `{before, after}` 镜像，窗口模式用 `watermark`、`idle`、`end` 控制事件时间。缺省 `op=change`，`partition` 仅在 `partitions=1` 时可省略。
- **输出**：`{"records":[...]}`，最多 1024 条。`changes` 模式输出 `{before, after}` 撤回对，窗口模式输出 `{<group>: 分组值, sum, windowStart, windowEnd}`，无法应用的迟到变更输出 `{op:"late", watermark, change}`。预览结束时插件自动为未结束分区追加 `end`，关闭剩余窗口。
- **限制**：仅在单次有界预览中运行；没有跨预览/跨批状态、常驻会话、检查点或恢复接线，不能声称生产可用。库内有 `Engine::snapshot`/`restore` 状态原语，但未通过当前插件入口暴露或接入 Worker；持续运行的独立插件见[流作业记录](stream-worker.md)，无发布授权。

Source 的连接测试、模式发现、分片枚举、限速读取，CDC 的全量切分和日志位置，以及 Sink 的幂等写入和事务句柄是协议后续职责，不属于 F05 的纯计算子集；F14–F20 的 `stream.sum` 只在单次请求内维护累加/撤回/窗口状态，仍未接入跨请求状态编码、检查点或迁移/拒绝规则。跨版本状态编码也尚未实现；未来接入持久状态时必须同时声明状态编码版本和迁移或拒绝规则。

## 5. 安装、权限与隔离（F05 已实现）

- **安装来源**：`plugin install <path>` 接受目录或普通 `.tar`。必需文件名固定为 `plugin.toml`、`schema.json`、`plugin.wasm`。清单 ≤ 32 KiB、表单 ≤ 64 KiB、WASM ≤ 4 MiB；归档 ≤ 8 MiB、最多 64 个条目、声明的解包总量 ≤ 16 MiB。归档条目必须是根级常规文件（允许目录条目，可选的其他常规文件不会保存或执行）；拒绝绝对路径、`..`、符号链接、硬链接和特殊文件。目录内三个必需文件不得是符号链接。
- **静态检查**：安装前用 wasmi 编译 WASM 并检查版本、导入和导出签名。除声明了 `clock` 权限的 `flowra_host.clock_ms () -> i64` 外，任何导入（包括全部 WASI、任意其他模块和错误签名）返回 `import_denied`；缺少合法导出返回 `missing_export`/`invalid_export`。安装过程中不调用插件入口。
- **不可变与完整性**：产物按 SHA-256 存入内容寻址目录。同 `(id, version)` 完全一致重装是幂等的 `created=false`；清单、表单或摘要任一改变返回 `version_conflict`。Worker 每次运行前核对启用状态、固定摘要和磁盘字节：`plugin_disabled`、`missing_artifact`、`artifact_digest_mismatch`、`artifact_mismatch` 都终止本次运行，不隐式换版本。
- **运行时隔离**：每个请求创建全新的 wasmi `Store` 和实例，结束后丢弃线性内存和表状态。线性内存上限 16 MiB，表 1 个/16,384 元素，实例 1 个，燃料 60,000,000；无文件、网络、环境变量或凭据导入。`fuel_exhausted` 和 `plugin_trap` 成为作业 `Failed` 的可读错误，Worker 不退出、槽位归还。后续作业重新从全新状态启动。
- **容量边界**：本地 payload 文件 ≤ 24 KiB，请求/响应各 ≤ 32 KiB，控制指令中的 `PluginRun` ≤ 32 KiB，控制帧上限 128 KiB（协议 v5）。每批最多 1024 条输入记录；结果在回传前再次按 schema 检查。超限错误明确，不截断数据。
- **部署边界**：F05 的目录是 HTTP 之外的共享本地 SQLite + 文件目录（WAL），适合本机一个 Coordinator 与两个开发 Worker。它不是生产级 Hub：没有账号权限、来源签名、远端同步或对象存储；Worker 在注册时快照启用产物，目录变化后用 `reload` 重新连接并刷新，不静默更改运行中的快照。WASM 边界不是 OS 级 CPU 配额；`cpuMillis`/`memoryMiB` 仅做调度预留，真正的进程级资源隔离已纳入 P01，生产持久存储与目录由 P02 交付，P01/P02 验收前不得用于生产。

## F10 可信进程源（本地开发阶段实现；P00 后仅作历史参考）

[MySQL 单表快照](f10.md) 复用 SDK v1 的 JSON 信封、版本固定与调度。仅 `type="source"` 可单独声明 `permissions=["python-source-v1"]`，目录或 tar 内使用 UTF-8 `plugin.py` 替代 `plugin.wasm`。清单、表单、文件名和摘要检查不运行脚本。Worker 还需通过目录外的授权文件批准完整 ID、版本、脚本 SHA-256、解释器和连接配置文件。纯计算 WASM 的导入权限不变。该模式只适合可信代码和隔离测试数据。

除 `discover/read` 外，进程源支持 `snapshot`，请求的 `input` 仅含 `snapshotId`，结果须有 `snapshot` 对象。必须指定一台 required Worker。禁止通过 `jobs.preview` 发起。独立进程响应上限 8 KiB，执行上限 60 秒。安装与执行示例、权限与兼容性见 [F10](f10.md)。

[F11](f11.md) 使用同一进程源接口。MySQL 插件 0.2.0 在动态配置中声明 `cdc` 和 `follow_seconds`，在 `result.snapshot` 中返回本批句柄、父句柄、全量高低位与事务进度。升级需单独安装并授权新版本与脚本摘要。旧作业继续固定原产物，SDK v1、控制协议 v6 与只读预览限制不变。

## F12 受信进程目标（本地开发阶段实现；P00 后仅作历史参考）

[F12](f12.md) 增加 `type = "sink"` 与权限 `python-sink-v1`，目录或 tar 内仍用 `plugin.py`；授权文件由独立的 Worker 环境变量 `FLOWRA_SINK_POLICY` 指定，条目仍为 `{plugin, python, profiles}`，子进程只接收 `FLOWRA_SINK_PROFILES`，看不到源端授权文件。未授权、摘要不匹配、崩溃、超时（`sink_timeout`）与超大回复分别被拒绝或以 `process_sink_denied`、`sink_process_failed`、`response_too_large` 失败；宿主只接受满足 sink 契约的信封与结果。`org.flowra.mysql.sink@0.1.0`（F12 验收版本）声明 `output_level = "end_to_end_exactly_once"`，范围为本地单表批次；其授权示例、账本表、结构门禁与回退见 [F12](f12.md)。旧作业固定 `{id, version, digest}`，升级源插件到 0.3.0 不会替换 0.2.0 作业。

F13 把当前目标插件升为 `org.flowra.mysql.sink@0.2.0`（同版本摘要变化，新作业需要重新安装并按新摘要授权；旧 `0.1.0` 作业继续固定原产物）：

- `test` 只读检查连接、MySQL 8.0 版本、目标表是否存在、当前列、是否存在数据与已有账本；不创建 `_flowra_sink_*`。
- `rebase` 仅由 F13 同步控制器在用户完成范围预览并提交确认令牌后，使用同一次确认所对应的新代次基线句柄调用。它在单个 InnoDB 事务内校验源列契约与目标结构，按主键覆盖全部源键并删除目标多余行，账本 `seq` 继续递增；危险结构变化仍返回 `schema_change_blocked`。普通 `apply` 对已存在账本的旧基线/分支仍以 `stale_batch` 拒绝。

<a id="f13-sync-protocol"></a>

## F13 同步连接器协议（当前受信进程子集；本地开发阶段实现）

F13 的 Coordinator 与 Studio 不写死插件 ID。通用同步控制器只依赖插件类型与下列由当前受信进程连接器约定的配置键；具体配置表单仍由插件 `schema.json` 动态提供：

- 源端须为 `python-source-v1` 进程源且支持 `snapshot`。同步控制器在每次源作业中填入 `config.table`、`config.cdc`（新基线 `start`，增量/续读为上次句柄）与 `config.follow_seconds=0`，其余表单配置（如 `profile`、`shard_rows`）来自 `syncs.save`；`input.snapshotId` 固定为 `{syncId}-g{generation}`。成功结果须含 `result.snapshot.handle/parent/base/position/transactions/changes`；首批 `parent=null` 且 `base.rowCount/shardCount` 用于进度。增量批次的 `parent` 必须等于当前源句柄，控制器不会跳过或合并缺口。
- 目标端须为 `python-sink-v1` 进程目标且支持 `apply`、`test`、`rebase`。`test` 用于向导只读检查，输入可选 `{"table": "<表名>"}`；`apply` 用于普通基线/增量批次，输入 `{"batch":"<32位小写句柄>"}`；`rebase` 仅用于已确认的校准新基线。成功结果须含 `result.sink.handle/applied/alreadyApplied/seq/rows/written/deleted/transactions/schemaVersion/output.level`。
- 同步任务固定为单 Worker、单单元，源与目标进程需在同一 Worker 上共享源暂存目录与 `sourceStage`；连接密码只在 Worker 私有别名文件中，不进入同步配置、任务、草稿或审计。同步向导对源表单屏蔽由协议管理的 `table`/`cdc`/`follow_seconds`，其他字段按目录动态渲染。

## P04 Rust MySQL 8.0 源连接器（本地开发范围验收通过，生产就绪未声明）

[`flowra-mysql-source`](../crates/flowra-mysql-source) 是首个交付的正式 Rust 数据源连接器，权限固定为 `rust-source-v1`，插件清单 [`connectors/mysql-source-rust/plugin.toml`](../connectors/mysql-source-rust/plugin.toml) 为 `org.flowra.mysql.source@1.0.1`。它是常驻原生进程，经 `native-v1` 长度前缀 JSON 帧处理 `discover`、受限 `read`/`snapshot`；同一分配内复用 MySQL 连接池、共享对象存储与共享元数据客户端。宿主对 native source 的 `snapshot` 输入只接受 `{snapshotId}`，本连接器动态表单字段全部进入 `config`，不把插件 ID、数据库驱动或密码写死在 Coordinator/Studio/AI 通用内核中。

- **凭证**：Worker 在进程级提供 `FLOWRA_NATIVE_PROFILES`（0600 非秘密 profile 文件，只含 vault 条目名称、host/port/database、TLS 模式、CA 路径、S3 端点/桶等）、`FLOWRA_VAULT` 与 `FLOWRA_VAULT_KEY_FILE`。宿主 `NativeSession::spawn_with_env` 只注入这三个绝对路径；密码、S3 AK/SK 由插件打开 P03 AES-256-GCM vault 获取。不得把凭证写入表单、任务、审计、日志或镜像。
- **TLS**：生产 profile 强制 `verify_full` 并同时给出 CA 与 server name；`disable` 与回环夹具只在显式 `development` profile 允许。MySQL 8.0 预检要求 ROW/FULL/FULL 元数据、CRC32、UTC、大小写敏感与足够 binlog 保留期及 SELECT/RELOAD/REPLICATION 权限。
- **操作**：`snapshot` 在 `config.cdc` 为空时返回纯一致快照；`cdc="start"` 返回基线加 `(low,high]` 已提交变更的句柄；`config.cdc=<32hex 父句柄>` 返回从父提交位点继续的增量批次。成功结果含 `result.snapshot.handle/parent/schemaDigest/planDigest/position/transactions/changes/base`，句柄 32 位十六进制；有界原生响应仍须 ≤8 KiB，数据只在共享内容寻址对象中。`follow_seconds>0` 当前显式返回 `follow_not_supported`（持续追平归 P06/P10）。
- **数据与状态**：快照行块写 `ObjectKind::Snapshot`，binlog 变更块写 `ObjectKind::LogShard`，句柄清单以规范化 JSON 校验和写入共享 `RuntimeRecordsStore` 的 `mysql-source.handles` scope。历史 Python 插件的本机 SQLite/文件暂存不进入此路径；旧 `python-source-v1` 仍仅作为 F10–F13 历史本地原型。
- **失败语义**：`binlog_gap`、`binlog_checksum_failed`、`binlog_corrupt`、`schema_changed`、`snapshot_quota_exceeded`、`binlog_transaction_quota_exceeded`、`row_too_large`、`unsupported_binlog_statement`、`binlog_transaction_compression_unsupported` 均显式失败且不发布部分事务/句柄；父句柄保留。完整实现、实测与未验证项见 [P04](p04.md)、[规模和性能复验](p04-validation.md)、[持续新写与上传中断](p04-pressure.md)、[源端故障与异常载荷](p04-faults.md)和[验收摘要](evidence/p04/acceptance.json)。

## P05 Rust MySQL 8.0 目标连接器（本地开发范围验收通过，生产就绪未声明）

[`flowra-mysql-sink`](../crates/flowra-mysql-sink) 是正式 Rust 目标连接器，权限固定为 `rust-sink-v1`，P05 交付清单为 `org.flowra.mysql.sink@1.0.0`；[P06e](p06e.md) 升至 `1.0.1`，P06f 将当前清单升为 `org.flowra.mysql.sink@1.0.2` 并把 `ledger_retention_batches` 加入动态表单，输出等级 `end_to_end_exactly_once`（scope `single_table_batch`）。常驻原生进程经 `native-v1` 帧处理 `apply`、`rebase`、`inspect`、`test`，复用目标 MySQL 连接池、共享元数据与对象存储客户端；动态表单字段为 `profile`、`schema_policy`、`ledger_retention_batches`，无 Python/本地源文件依赖。

- **输入与共享消费**：`input.batch` 为 32 位小写十六进制源句柄；连接器经 `HandleStore` 与 S3 不可变对象流式读取 P04 Rust 源连接器写入的快照块/日志变更块，校验 protocol、schema、事务计数、对象大小/SHA-256/行数。基线批对账目标多余主键并从不可变源数据批量覆写；增量按源事务归并每键最终镜像后批量删除/upsert。
- **同事务幂等账本**：目标库 `_flowra_sink_state`、`_flowra_sink_batches`、`_flowra_sink_schema` 与业务行在同一 InnoDB 事务提交；`GET_LOCK` 覆盖事务至 COMMIT/ROLLBACK 之后。重复提交当前/已提交句柄返回 `alreadyApplied=true` 且不重复写行；旧句柄 `stale_batch`，未知父链/缺基线 `batch_out_of_order`，摘要不符 `source_batch_corrupt`。
- **结构门禁**：`block` 默认阻止任何目标结构差异；`additive` 仅允许有安全默认值的非主键新增列并递增 `schema_version`；删除/改类型或顺序/改主键/无安全默认新增列均 `schema_change_blocked`，持久化 blocked 审计并复用相同 change_id。`rebase` 只接受 parent 为空的校准基线，普通 `apply` 对旧基线仍拒绝。`ledger_retention_batches` 为 P10 预备基础裁剪。
- **验证与边界**：真实一次性 TLS MySQL 源/目标 + PostgreSQL/RustFS 标准套件 4/4（原生帧常驻/8 KiB、幂等、并发、结构门禁/rebase、账本裁剪、错误 CA 拒绝），百万行基线 13.38 秒与单事务 15,000 变更 0.41 秒重场景通过；本机 release 混合负载对 F13 Python 基线 8.33×、增量 P99 39.24 ms（单看基线阶段 1.49×，已如实记录）。真实多主机故障切换、≥72 小时综合长稳、完整 GC/可观测性与提交后进程强杀注入归 P06/P10–P12。详见 [P05](p05.md) 与[验收摘要](evidence/p05/acceptance.json)。

## P06e 目标事务栅栏（已通过本地开发范围验收，不代表生产就绪）

P06e 已通过本地与远端 CI 的本地开发范围验收，父项范围见 [P06f](p06f.md)。把 Worker 侧校验推进到目标 MySQL 事务内：托管同步目标步骤经共享记录核验后，Worker 原生宿主向目标插件子进程只注入非秘密环境变量 `FLOWRA_NATIVE_SYNC_FENCE`（JSON `{syncId,generation,attempt}`）；它不是任务配置、控制帧字段或凭证，`native-v1` 与插件控制协议 v8 均不改变。`apply`/`rebase` 先以 (generation, attempt) 字典序单调推进目标库 `_flowra_sink_fences(sink_id, sync_id, generation, attempt)`，再在同一个 InnoDB 事务中于读取账本和写业务行前 `SELECT ... FOR UPDATE` 复核令牌与所有者。低于当前栅栏的旧代次/旧尝试、或尝试接管同一目标的其它同步 ID 分别返回 `stale_generation`、`sink_fence_owner_mismatch`，且不写入目标行或账本；同一当前令牌的重放仍返回 `alreadyApplied`。新令牌的 claim 会等待已持有栅栏行锁的旧事务提交或回滚，旧令牌在 claim 之后无法再进入写入事务。`inspect`/`test` 保持只读，未携带该环境变量的普通直连插件调用维持原行为，不属于托管同步保证。固定旧产物 `1.0.0` 的已发布任务不会静默获得该栅栏，需安装 `1.0.1` 并新建任务；回退到 `1.0.0` 时 `_flowra_sink_fences` 留作惰性表，不删除账本或数据。详见 [P06e](p06e.md)。

P06f 把 P05 已实现但此前未进入同步向导动态表单的 `ledger_retention_batches` 正式加入 `org.flowra.mysql.sink@1.0.2` 的表单（number，默认 0；正数在同一成功目标事务内裁剪旧账本批次与旧审计）。托管目标配置因此可由 `syncs.save` 固定保留批次数，并在 10 分钟持续同步中验证目标账本与业务表有界；这是 P10 完整生命周期治理之前的批次级基础裁剪，不替代对象/快照/历史/暂存 GC。P06f 同时补齐源快照中强杀、源 DDL `schema_changed` 后目标补列并校准恢复、持续写入期间 Coordinator 重启与目标触发器故障后的原决议恢复；详见 [P06f](p06f.md)。

## P06a 单表同步契约（本地开发范围验收）

源插件清单升至 1.0.2，discover 的 preflight.rowImage 返回已校验的源库行镜像设置。旧版 1.0.1 仍按原摘要运行，缺少该字段时增量向导拒绝启动。原生源和原生目标 1.0.0 通过共享存储配对，混用历史进程插件返回 mixed_sync_runtime。目标回执须匹配表、父句柄、批次和下一账本序号，applied 与 alreadyApplied 恰有一项为真。详见 [P06a](p06.md) 与[验收摘要](evidence/p06a/acceptance.json)；该验收仅覆盖单输入、单指定 Worker 的本地开发范围，不代表生产就绪。

## P06d 原生插件执行权限

[控制协议 v8](workers.md#原生插件订单-v8) 在原生进程启动前校验共享调度记录。同步源还要匹配当前快照与配置，目标还要匹配已提交决议、待确认句柄、操作和清单摘要。Worker 不向插件传递控制会话或调度身份。`native-v1` 帧、插件版本与固定制品摘要不变。失租中断、错误码与重试见 [P06d](p06d.md)。

## P06b 插件调用时限契约（本地开发范围验收）

调度字段 `timeoutMs`（1000–86400000 毫秒，默认 60000）随 `StartPlugin` 订单下发，Worker 原生宿主以它构造 `NativeLimits`；缺失时按 60000 处理，超界订单整批 `invalid_batch`，提交时 `invalid_timeout`。宿主超时返回 `native_timeout`，原生源/目标适配映射为 `source_timeout`/`sink_timeout`，作业失败并释放槽位，同步保留待确认检查点。`PLUGIN_PROTOCOL` 升为 7，新旧版本不能混用（握手 `incompatible_version`）。时限是单次调用上限，不是整批/整次同步上限；跨批常驻会话与自动分段尚未实现。详见 [P06b](p06b.md)。

## 6. 验收与交接

F05 的逐项输入、故障、预期结果、测试名和本地输出摘要见 [F05 实现与验收](f05.md)。后续任务必须保持的边界：

- 普通数据源、CDC、算子和输出端继续走统一 SDK、目录与动态表单。不要把具体插件 ID、数据库驱动或字段写死在通用内核和页面中；元数据发现不能执行插件代码。
- 插件公开的全部可读状态、配置和自定义操作同步进入 [AI 能力目录](ai-cli.md)，提供输入输出模式、权限、影响和确认要求。读取描述不能触发执行。F05a 已补齐现有控制台与目录的统一非交互 JSON CLI、回环管理 API、权限/幂等/审计和插件覆盖项；F06 起每项变更同步交付机器接口、覆盖清单与测试。F12 的插件摘要新增可选 `outputLevel`，只由声明了 `output_level` 的 sink 返回。
- 新的表单控件必须经过宿主支持和版本协商。优先用声明式条件、联动选项、字段映射和受限预览表达复杂界面。不得将清单内的 HTML 或脚本直接注入管理页面。
- 自 P00 起，正式插件与外部连接器必须使用 Rust：纯计算沿用 Rust→WASM 受限路径；受信连接器使用 Rust 常驻原生进程/批量会话和版本化协议，并施加 OS 级 CPU/内存/IO 限制与背压（P01）。生产实现、生产回退和生产验收路径不得包含 Python 解释器、每批重启子进程、逐行 JSON/SQLite 物化或同步阻塞轮询；现有 F10–F13 Python 连接器由 P04/P05 的 Rust 实现替代。验收至少覆盖无前端改动注册新类型、升级后旧任务仍运行、恶意描述和未授权导入被拒、缺失或篡改产物可见、插件崩溃被隔离并释放资源、Rust 产物与摘要固定、常驻复用、真实资源配额和性能门槛。

## T12 按任务运行时加载与卸载（本地范围，实现者自评）

**注册目录、安装目录与运行时清单是三种不同事实。** 安装目录是插件中心/共享制品库中的固定摘要记录；注册目录是 Worker 在会话中上报的可调度资格（`resources.plugins`）；运行时清单只来自 Worker 本机运行时注册表（`execution.runtime`），只记录真实任务当前持有引用的 WASM 模块、WASM 实例与原生受控进程，以及短时间释放记录。没有任务引用时运行时清单为空，不能用注册目录填充。

**按任务引用。** 每个 `StartPlugin` 调用在代码执行前取得一个任务引用（`job_id` + allocation），成功、失败、中止或释放时归还；WASM 同步调用与原生进程任务均为独立引用。同一 Worker 上同一固定制品（id/version/digest）可被并行任务引用同一份不可变已编译 WASM 模块，但每个调用仍创建新的 wasmi store（独立内存、表与 fuel），原生任务每次调用仍启动独立受控进程；凭证环境、配额、配置与任务状态不跨任务共享。引用计数在最后一个任务释放后归零。

**释放时限与失败清理。** 寄存器默认 `releaseGraceMs=1500`；最后一个引用正常释放后条目进入 `releasing`，在宽限内可被同一制品的后续任务复用，到期后移除模块/实例并计入 `releases`/`events`。显式中止、授权撤权、进程/实例失败立即清理，不保留可复用条目；WASM 编译失败不创建条目；本地缓存文件摘要不符在读取时拒绝（`artifact_digest_mismatch`），不会加载被篡改字节。Worker 会话替换、重载或重连会先取消旧执行再清空本机运行时清单。

**有界缓存。** `control.runtime`（仅 Worker）配置 `maxArtifacts`（默认 32，1–256）、`maxModuleBytes`（默认 64 MiB，1 MiB–1 GiB）、`maxInstances`（默认 64，1–512）与 `releaseGraceMs`（默认 1500 ms，100–60000）。达到上限时只淘汰已释放条目腾挪空间；活动条目绝不淘汰，无法容纳的新任务在启动前以 `runtime_cache_capacity_exceeded` 或 `runtime_instance_limit_exceeded` 明确拒绝。

**可核对字段。** `resources get node <id>` 的 `plugins.runtime` 与 `plugins.catalog().runtime`、`resources get plugin` 的 `runtime/status.runtime` 暴露：`state`（active/releasing/idle/offline）、`loadedArtifacts`/`releasingArtifacts`/`residentArtifacts`、`activeReferences`、`activeInstances`、`activeProcesses`、`modules`/`instances`/`processes`、`releases`、`events`、`counters`、`limits` 与 `workerRssBytes`。原生进程记录 PID、隔离方式（Windows Job Object / Linux cgroup v2）、加载耗时与退出时峰值 RSS；WASM 记录模块 ID/字节数/加载耗时、实例启动耗时与 Worker 进程 RSS 增量（快照以可用测量为准，缺失字段保持 `null`）。Worker 离线时 Coordinator 将当前驻留/引用/实例按 0 计并标记 `stale=true`，最后上报值仅保留在 `lastReported`，不计入插件中心“已加载”。

**边界（未在本卡声明）。** 不引入第二套执行路径、不把本地存储作为权威、不改变 T20-A v10 协议/租约/栅栏、T05 追溯、T06 连接、T10/T11 目录/导入或 P06/P07 检查点语义。T13 继续负责 512 版本/256 Worker/聚合 768、签名轮换、缓存淘汰策略与 OS 配额邻居隔离；本卡只实现运行时缓存与释放上限。真实 Kafka/MySQL/PostgreSQL 包在本地验证中已安装/注册，但连接外部服务的执行路径未在本卡隐含验证，任务路径由 normalize WASM 与受控 T05 原生夹具覆盖。
