# Flowra 开发排期

**当前领取入口**　[0.2 排期与执行手册](v02/README.md) · [进度表](v02/progress.md) · [T01–T41 工单](v02/tasks.md)。从主线 `abac582` 开始新一轮产品改进，先做页面深度与交互，随后逐项完成插件、账号、通用处理链、连接器和遗留验证。旧周次、候选名称和任务记录仅供追溯。下文 R32 由 T23、T34 和 T39 接续。

P06/P07 跟进 [R32](p00.md#r32--worker-同步读取共享元数据时停止续租)。复验双 Worker 接管、严格指定节点恢复、待确认输出重试和逐键对账。生产准入前还需在跨主机并发压力下核对心跳、租约失效与重连。

[K01 / K02 实测及开放项](kafka-export.md) · 连接器隔离与 1C+2W 生产拓扑托管整链（含 Studio 向导/CLI 走查、镜像 `jobs.submit`）通过（2026-12-29）；长稳、故障切换、性能与独立验收未完成。R31 继续跟踪生产门槛。

## K02 · Flowra JSON 下游按键镜像（本地验证通过，未验收）

接续 K01、F16 的 Kafka 共享批次，独立 Rust sink 按批更新 MySQL / PostgreSQL 专用镜像表，位点同事务提交。检查错分区、缺口、重放、主键变化、批量吞吐与最终键值。回退停用目标插件、保留 Kafka 位点和专用表。R31，非任意已有业务表覆盖。

## K01 · 数据库变更写入 Kafka（本地验证通过，未验收）

从 `1b3afd2` 接续 P06、F16、F18。补齐 Rust Kafka 目标、托管 PostgreSQL 触发器源、同步向导与 CLI 的格式选项。基线只有 Kafka 输入。按 MySQL / PostgreSQL × Flowra / Canal / Debezium JSON 核对快照、增删改、空值、重试、越序、消息上限、断连与故障恢复。按 R31 跟踪共享进度、确认缺失与重复事件。性能按写 Kafka 和消费落库分开验证。回退先停写、保留检查点和账本，停用新插件，恢复原制品。未验收，不改变冻结候选。

[文档中心](README.md) · [路线图](roadmap.md) · [生产整改](#p-remediation) · [任务记录](#任务记录) · [协作规约](../AGENTS.md)

**2026-12-28**　0.2 的 [F14](f14.md#final-review) 已通过限定范围的实现者自评，仍待[独立验收与授权](release-readiness.md)。[F15–F23](f14-f20.md) 及 [R27–R29](stream-worker.md) 另行取证。下表保留原始估时和依赖关系，周次不代表实际发布日期。

> **2026-12-25 长稳门禁调整（用户决定）：** P06 及当前整改阶段的持续同步专项采用 **10 分钟**真实服务持续写入+故障恢复验证，不再执行或要求 ≥72 小时专项；**≥72 小时**全产品综合长稳统一延期到 **F24** 验证并单独记录。任何任务不得把未执行的 72 小时写成已验证；P06/P12 的生产路径检查、真实多主机/安全/性能/故障恢复与 F14 发布授权仍按各自门槛执行，发布前不得声称已完成 F24 长稳。

## UI-02 工作流与访问管理（本地开发范围验证通过，实施者自评）

基线 main 1265cb5，接续 P03、P06c、F06、F17、F23。R14、R16 及 R30。本地验证见 [UI-02](ui02.md#验证与边界)。真实企业 IdP、多节点轮换、容量与故障实测仍待补充；F24 未执行，未授权发布。

| 阶段 | 交付及检查 | 回退 |
| --- | --- | --- |
| UI-02a | 创建工作流、按类型展示源/转换/行动/目标，真实安装包和空状态。删除草稿核对修订、拒绝越权、保留运行记录 | 备份管理库，停写后按原版本恢复误删草稿 |
| UI-02b | Rust WASM 算子在 Worker 验证输入、异常、输出，预览不写目标 | 停用新版本，保留旧摘要 |
| UI-02c | 账号密码、企业 OIDC、生产证书绑定、角色授权，验证错配、过期和越权 | 隔离入口并保留证书校验 |
| UI-02d | 部署入口、双语首页和标志，核对缺失配置失败、配置复用及敏感信息隔离 | 恢复原生产配置和已核准二进制 |
| UI-02e | Worker 按作业加载，按需选择注册版本。检查 16、17、256、超限、损坏、重连和分页 | 先恢复到最多 16 条的兼容目录，再回退 Worker 和 Coordinator |

## 流式新候选（准备中，2026-12-29 方案 2）

用户选择把流式画布、订单改价/删除有界预览、Kafka、Doris、PostgreSQL CDC 与常驻流任务纳入新候选。分支 `codex/streaming-release-candidate`（基线 `1265cb5` + UI-02 提交）；旧 0.2 候选 `5a1e1eb` 及其评审结论不变。按用户同日决定，前端 SQL 计划入口隐藏（`SQL_ENTRY_ENABLED=false`），SQL 滑动/会话窗口不实现；F19 后端与历史验证保留但不在本轮前端交付。范围、A/B/C 缺口台账、F24 边界与发布前必须保留的未验证项见[流式新候选台账](streaming-candidate.md)。**F24 的 ≥72 小时长稳未执行；独立验收与发布授权未完成；不是生产就绪。**

## 排期依据

按一个主要开发 Agent 顺序推进、每周 5 个工作日估算。W01 为启动后的第一个工作周，周次包含实现、联调、验证和缺陷修复。两周任务建议前 6 天开发，后 4 天用于集成、故障演练、回归和交接。实际耗时按环境和验收结果调整，不按周次自动放行。

| 周期 | 拟交付 | 用户能验收的结果 |
| --- | --- | --- |
| W01–W17 | 0.1 集群与工作台 | AI 可通过结构化 CLI 查看和操作同一身份可访问的全部功能，用户可在浏览器按作业配置 Worker、资源、优先级和调度算法，安装插件后自动生成表单并在匹配节点预览 |
| W18–W33 | 0.2 首条同步链路 | 通过页面完成 MySQL 全量加增量同步，进程故障后能恢复并对账 |
| W34–W45 | 0.3 流式画布 | 从画布配置窗口聚合，定位积压并核对更新和删除结果 |
| W46–W57 | 0.4 多入口开发 | PostgreSQL、SQL 和画布使用统一计划，危险结构变化可拦截 |
| W58–W67 | 0.5 弹性与高可用 | 能排空、扩缩容、切换协调者并核对状态 |
| W68–W75 | 1.0 发行评估 | 完成升级回滚、备份恢复、长期运行与支持矩阵评审 |

<details>
<summary>历次工期复估与 P00 整改背景</summary>

新增 F03a、F03b 和 F06a 三个各一周的调度任务，以及两周的 F05a 全产品 AI 操作入口，保留原任务编号。原 28 项工作的 75 周估算已冻结。

**优先看 W17 与生产就绪验收点。** P00 前原定 W33 的 0.2 验收点已冻结，改为在完成 P01–P12 后以真实多主机、生产性能、长稳和故障恢复证据验收。远期周次是容量预估：每个里程碑重新估算，未通过的任务顺延，更新受影响周次和原因。不要通过删减故障/性能验证赶进度。

**F02 后首次复估（2026-12-21）。** F01、F02 原计划占 W01–W03，实际均在 W01 验收。F03 已可启动。按剩余 12 周工作量从 W02 起算，0.1 最早预计 W13 验收。当时尚无持久化、资源隔离和页面联调的工时样本。F03、F03a 与 F03b 随后补上了本地 SQLite 任务记录、资源预留账本、优先级和分配算法，但仍没有操作系统级资源隔离和页面联调样本；周次与原估算暂不调整，保留 W14–W15 作为集成与故障回归余量，0.2 及以后暂不提前。

**新增全产品 AI 操作需求（2026-12-22）。** F05a 暂估两周，第一周建立能力目录、统一调用和本地生命周期接口，第二周补齐已有功能并核对权限、失败恢复和覆盖清单。F06 起顺延两周，0.1 最早预计 W15 验收，保留 W16–W17 作为集成与故障回归余量。后续每项功能的 AI 入口和验证计入对应任务，里程碑复估时核对工时。MCP 可适配同一接口，暂不单列工期。

**P00 生产优先复估（2026-12-23）。** P00 审查把生产基础整改插入 0.2，新增 P00–P12 共 13 项工作包；其中 P01–P12 按表中估时简单相加约 36–46 周（P01 3–4、P02 3–4、P03 2–3、P04 4–5、P05 3–4、P06 4–5、P07 4–5、P08 2、P09 3–4、P10 2–3、P11 3、P12 3–4；未扣除可并行部分，领取后按两周内子任务实测修正），且必须真实多主机环境与性能/长稳验证。原 0.2 W18–W33、0.3–1.0 W34–W75 全部为 P00 前旧估算，现已冻结失效，待各 P 任务实测后重新排期；F14 及后续 F15–F24 不得按旧周次自动放行。整改期间不领取 F14；P01–P12 完成后重估 0.3–1.0。

**[P07](p07.md) 已通过 [Docker 多主机模拟验收](p07-docker.md)**。Studio 支持多表和整库同步、自动纳表、动态选点、跨 Worker 主键范围快照与有界直传。Rust 源、目标 1.1.0 按表独立提交。4 Worker 的稳态吞吐中位数为单 Worker 的 4.052 倍。[P08](p08.md) 补齐管理 API 连接总时限、队满背压与三轮混合负载验证。[P09](p09.md) 已实现 PostgreSQL 主租约、写入栅栏及 Worker 多地址重连，Docker 3 Coordinator + 4 Worker 六次切换与停机单主回退已通过，R19 主库联动切换已实测。竞选前检查本地身份与凭证。R21 修复活跃日志提前结束，MySQL 源升至 1.1.1，已发布任务保持原版本。P09–P12 已全部验收（P12 于 2026-12-28 通过，用户授权发布），P06 超时修复已回归，F14 已开启；P01b 独立基线复验已按用户口径记录，≥72 小时综合长稳在 F24 执行。

</details>

## 各版本共同验收条件

[AI 可查看和操作全部功能](ai-cli.md)适用于所有排期编号。F05a 汇总并补齐 F01 至 F05 的能力，F06 起每项交付同步维护清单和测试。每个里程碑对照页面、管理接口、本地控制台、运维工具和插件，分别验证同权限下可读项、可执行项均达到 100% 覆盖。记录遗漏项及阻塞原因，补齐前不得通过验收。

## Agent 如何领取和交接

本节下列五条用于历史任务。当前 0.2 任务严格按[进度表](v02/progress.md)首个未验收编号串行领取，阻塞时只处理本卡，使用[交接模板](v02/record-template.md)记录证据。

1. 阅读 [AGENTS.md](../AGENTS.md)，查看任务记录及当前分支。用户指定任务时先核对依赖；未指定时选择编号最早、前置均已验收的任务。按[评审清单](release-readiness.md)核对候选和授权边界。
2. 每次只领取一个编号。在对应 Issue 或本文末尾的记录表注明负责人、分支和状态。若已有负责人，先核对交接信息。一个任务过大时可拆成子项，父项要等子项全部验收。
3. 开始前写明操作路径、失败场景、要比较的结果和验证环境。缺少外部依赖时明确记录阻塞原因，可先推进依赖已满足的独立项。
4. 提交时关联任务编号、改动、验证证据、限制与下一项。状态依次为待开始、进行中、待验证、已验收。缺少必需验证时标记阻塞；修复后重新验证，验收通过才解锁依赖项。
5. 每个里程碑在干净环境重走完整用户流程，更新路线图、支持范围和复现步骤。阶段评审与各子任务的验证都要保留。

## 0.1 · 从独立 Worker 到页面预览

参考 [作业调度](scheduling.md)、[通信设计](workers.md)、[插件契约](plugins.md) 和 [Studio](studio.md)。

| 编号 / 周次 | 前置 | 交付内容 | 必须提供的验收证据 |
| --- | --- | --- | --- |
| F01 · W01 | 无 | Rust 工作区、独立 Coordinator 与 Worker 进程、配置、日志和构建检查 | 干净环境可构建，分别启动和关闭两个角色，无 Worker 时任务保持等待 |
| F02 · W02–03 | F01 | 节点认证、双向长连接、协议版本、注册、租约、重连 | 两个独立 Worker 注册，拒绝无效凭证及不兼容版本；断网重连后拒绝旧会话 |
| F03 · W04–05 | F02 | 资源槽、能力匹配、批量派发、幂等取消、运行代次和持久化任务记录 | 同一连接连续派发，部分拒绝只重排失败项，重复请求不增加实例；重启协调端核对分配 |
| F03a · W06 | F03 | 作业资源池、Worker 名单和标签、严格与优先模式、槽位、CPU 和内存预留 | 指定节点离线验证等待与备选；并发抢最后一个槽、超时撤销、重复确认不超配，核对实际资源上限 |
| F03b · W07 | F03a | 作业优先级、等待提级、同级顺序、四种分配算法及版本快照 | 重启后排队顺序正确，运行作业不被抢占；同一候选快照逐项比对四种算法；旧版本和非法结果不能绕过限制 |
| F04 · W08–09 | F03b | Worker 间直接交换、有界缓冲、额度控制、控制消息优先级 | 两个进程直传数据，慢消费者限制内存增长，控制通道无业务记录；提交逐条和批量的对照结果 |
| F05 · W10–11 | F03 | 插件 SDK、目录、版本固定、权限和隔离执行，示例数据源与转换算子 | 无需改宿主注册两个插件；错误字段、越权、缺失产物被拒绝；插件升级不改变已发布任务 |
| F05a · W12–13 | F04、F05 | [AI 全功能入口](ai-cli.md)、能力发现、共享管理与本地接口、非交互 JSON CLI | 逐项核对 F01 至 F05 的全部可读信息与动作，验证离线管理、幂等、超时恢复、权限和脱敏 |
| F06 · W14–15 | F04、F05、F05a | Studio 节点列表、动态表单、草稿回显、受限预览、错误定位 | 浏览器录屏或截图，展示添加插件、编辑重开、无匹配节点、恢复调度和预览无目标写入 |
| F06a · W16 | F06、F03b | 作业运行设置、分配预览、策略回显、队列和等待原因 | 浏览器分别保存两份策略，重开后互不影响；分配预览不占资源，实际节点与资源可核对，越权被拒绝 |
| F07 · W17 | F06a | 0.1 集成验收、部署与排障文档 | 新环境启动一个协调端与至少两个 Worker，核对 AI 对全部功能的读写覆盖清单、权限和实际效果，走完页面流程，在竞争、断连和重连下验证节点约束、优先级、分配算法及资源释放 |

## 0.2 · 可恢复的 MySQL 同步

参考 [CDC 一致性与故障注入](streaming-cdc.md)。准备隔离的源库和目标库、可控的日志保留策略、共享快照存储与合成数据。

| 编号 / 周次 | 前置 | 交付内容 | 必须提供的验收证据 |
| --- | --- | --- | --- |
| F08 · W18–19 | F07 | 计划校验、任务版本、分片分配、键控状态、算子状态及定时器 | 非法图与不支持的变更模式被拦截；同一输入分区结果可重复，拖动画布不改变状态身份 |
| F09 · W20–22 | F08 | 多输入屏障、共享快照、持久提交决议、恢复和写入隔离 | 在快照中、决议前后终止进程，核对位点、状态和输出句柄；失效代次无法继续写 |
| F10 · W23–24 | F08 | MySQL 连接、权限和日志预检、表发现、主键分片及一致快照 | 使用真实隔离数据库，覆盖空表、倾斜、大表、权限不足和缺失主键；中断后确认分片边界 |
| F11 · W25–27 | F09、F10 | 增量读取、事务位置、分片高低位合并、全量切增量 | 快照时持续执行增删改和跨分片改键，追平到共同事务位置后逐键核对；断档可见且不跳过 |
| F12 · W28–29 | F11 | 目标端批写、幂等删除与覆写、输出等级、结构变化处置（已验收） | 注入提交响应丢失、重复回放和旧写入；验证目标多余行、金额、空值与删除，危险 DDL 被阻止 |
| F13 · W30–31 | F12 | 五步同步向导、进度、延迟、暂停恢复、校准和诊断 | 通过浏览器从创建连接走到恢复任务，错误可回到具体字段，校准前可见修改范围 |
| F14 · 实现者自评通过（原 W32–33 冻结） | P01–P12（2026-12-28 已满足；原为 F13；由 P00 暂停） | 0.2 生产候选故障演练、运行手册和能力矩阵 | **开启条件已满足（P01–P11 已验收、P12 已通过、P06 超时修复已回归）**：在独立多主机生产候选拓扑（跨主机 Coordinator/Worker、远程 TLS MySQL 8.0、PostgreSQL 与共享对象存储、Rust 连接器、无 Python）上复核整改结果，故障恢复/接管逐键对账无未解释差异；保存原始性能指标、恢复耗时、支持矩阵与已知限制。验收不授权发布。 |

F14 的旧范围（本地单机故障演练）已被 P06、P07、P09、P12 的生产验证吸收；恢复后的 F14 是 0.2 生产候选的最终独立用户验收，不再接受本地回环、SQLite、Python 连接器或模拟故障替代。恢复条件、源码风险清单与每项回退办法见 [P00 生产就绪专项审查](p00.md)。

<a id="p-remediation"></a>

## 生产就绪整改 · P00–P12（优先于 F14）

2026-12-26 用户更新适用于本表及后续里程碑。允许用 Docker 模拟独立主机，符合规定拓扑、资源和故障场景并达到原定量门槛即可通过对应验收。证据注明共享的物理宿主和实际隔离范围，物理容灾能力单独说明。P07 当前按 [Docker 验证方案](p07-docker.md) 执行。

P00 审查发现的问题编号 R01–R13 及完整源码证据见 [P00 报告](p00.md#2-阻塞项)（[高风险项](p00.md#3-高风险项)）；每项任务的完整交付、验收场景与回退办法见 [整改任务 P01–P12](p00.md#4-整改任务-p01p12)。下表用于领取与状态核对；估时为工作包级，领取后先拆成不超过两周的子任务并保留生产验收门槛。

| 编号 / 估时 | 前置 | 交付内容 | 必须提供的验收证据 | 回退办法 |
| --- | --- | --- | --- | --- |
| P00 · 已完成 | 无（F13 已验收） | 生产就绪专项审查；更新 AGENTS、架构、排期、路线图、README、插件契约，冻结 F14 | 每个风险可追到源码；每项有整改任务、失败场景和回退；旧文档不再引导直接领取 F14 | 仅文档：撤销提交；同步撤回各文件暂停指引，不影响运行产物/数据 |
| P01a | P00 | Rust SDK、WASM 与受信常驻进程，Worker 独立授权，任务级 CPU、内存、磁盘隔离及基准框架。 | 同一分配多批复用，错误授权与不支持配额拒绝。真实进程压力、邻居、超时、取消、崩溃、回收、版本固定和宿主基准有证据。 | 停派、排空、撤授权，保留版本与审计。 |
| P02a（已验收，含 MySQL/Flowra Blob/HDFS 追加后端；P02 父项未完成） | P00 | PostgreSQL/MySQL 元数据和 S3 兼容/Flowra 内置轻量 Blob/HDFS 不可变对象适配，定义版本、校验和提交接口。 | 真实外部服务验证部分上传、重复请求、损坏拒绝、故障重试及迁移回退（追加后端场景见 p02.md 补充后端章节）。 | 停写并保留旧存储只读副本，禁止无裁决双写；补充后端为增量适配器，回退保留已验收 PG/S3 实现。 |
| P02b（已验收，本地/真实验收与远端 CI 七作业通过） | P02a、P03 | 跨机切换管理、作业、插件、检查点与暂存后端，完成 P02。 | 3+ Worker、2 Coordinator 共享状态，清空本地缓存和主库切换后核对记录、决议与快照。 | 按同一恢复点恢复元数据和对象，拒绝不兼容版本。 |
| P03 · 2–3 周 | P00 | 跨主机安全通信与凭证管理：解除回环限制并校验地址；控制面 mTLS、管理 API TLS/认证；证书签发/轮换/吊销；远程 MySQL host/port/TLS/CA/服务器名校验；外部密钥库/Secret Manager 保存凭证、私钥与令牌，最小权限、轮换、审计、日志脱敏 | 多主机非回环互连；错误/过期/吊销证书、越权、明文降级、错误 CA/服务器名被拒；凭证轮换平滑重连；密钥不在配置/镜像/日志/任务/仓库；回环仅显式开发模式 | 新旧证书/密钥受控宽限期并行；只回滚到仍强制 TLS/认证的版本，禁止退回明文/匿名/回环；紧急吊销并停节点 |
| P04 · 4–5 周 | P01a、P02b、P03 | Rust MySQL 源连接器：替代 Python 源；远程 TLS MySQL 8.0；一致快照按主键范围流式分片并行读取，不整表写本地 SQLite；原生 binlog、事务重组、位点/GTID、轮转/断档/DDL 跟踪、持久续读句柄；大表/大事务/高频增量无硬编码上限，改为配置配额与背压 | 远程 TLS MySQL；快照中持续写并杀进程重启逐键对账；跨越 1,000,000 行、128 MiB 快照、32 MiB/64 范围 binlog、100,000 变更/64 MiB 上限；≥256 MiB 单事务/大表/DDL 正确；断档/过期/断网显式失败不跳过；吞吐对 F13 Python ≥5×、内存有界、分位延迟与饱和报告 | 旧 Python 仅只读历史归档，不进生产回退；Rust 连接器按版本/摘要固定，失败停新提交保留句柄；编码/句柄版本化迁移，不回退本地 SQLite |
| P05 · 3–4 周 | P01a、P02b、P03 | Rust MySQL 目标连接器：替代 Python 目标；远程 TLS；从共享存储/直接数据面消费批，不读源端本地文件；原生批量写入/删除/更新、连接池、提交与重试；同事务幂等账本、旧句柄/旧代次拒绝、结构变化与 rebase；账本可回收 | 远程 TLS 目标；提交响应丢失/重复回放/乱序/旧代次/分支拒绝；危险 DDL 阻止、兼容加列；大事务/百万级批/并发写正确；吞吐对基线 ≥5×、P99 提交延迟与资源报告；故障后逐键一致无重复副作用 | 固定旧 Rust 目标产物，停新提交排在途完成再回滚；备份并校验目标表与 `_flowra_sink_*` 后迁移；禁止回退读源本地文件的 Python 实现 |
| P06 · 4–5 周 | P02b、P04、P05 | 同步状态机接入 F09 检查点：屏障对齐、共享状态快照、持久提交决议、输出句柄确认、代次隔离接入真实 Rust CDC 链路；快照/增量边界、DDL、恢复计划、幂等完成；Studio/CLI 适配，表单继续动态描述 | 真实多主机 MySQL+共享存储：源快照中、屏障前、准备未决议、决议后提交前、目标提交后确认前逐点 `kill -9` 重启；核位点、状态、目标可见行与外部提交账本逐键无差异/无重复副作用；旧代次被拒；已提交不回滚；页面/CLI 一致；无 Python/本地 SQLite | 检查点协议与状态编码版本化，保留最近已提交决议/清单；失败停新提交并按旧版本可读数据回滚二进制；绝不回滚已提交外部写入 |
| P01b | P01a、P06 | 以真实 Rust MySQL 链路复验常驻会话与资源隔离，完成 P01。 | 同参考场景对 F13 吞吐 ≥3×、批处理 P99 ≤1/3，内存有界。至少三轮稳态与饱和，逐键对账和外部副作用一致。 | 不通过则阻塞 P12，保留证据并停用候选版本。 |
| P07 · 4–5 周 | P04、P05、P06 | 多表、多分片、多 Worker 并行同步与故障接管：多表/整库、按表与主键范围分片到多 Worker（遵守资源池/节点/标签/硬约束）；Worker 间有界直传与背压；Worker 失败重分配到合格节点、旧代次隔离；明确表内/跨表提交保证 | 3+ 主机多表同步；4 Worker 吞吐相对单 Worker ≥2.5× 并报告扩展效率；快照/增量中杀 Worker/断网，分片接管后逐键一致无重复/丢删；严格/优先约束不被绕过；大事务/持续 DDL 正确；在途字节有界、延迟分位与饱和报告 | 固定分片计划版本，重分配先提交边界；失败保留原计划与检查点；回滚到上一稳定调度/分片版本，未完成新计划作废重算，旧代次栅栏保持 |
| P08 · 2 周 | P02b | 控制循环与服务解耦：同步控制器从管理 API accept 线程剥离为独立有界异步任务；API 并发/连接/请求上限、超时、背压；不持锁等待磁盘/网络；优雅停机、重启从持久状态恢复 | 回归 R09：空载与持续饱和管理 API（慢/长连接、并发读写）下同步照常推进，提交/进度延迟相对空载偏差有阈值（目标 ≤10%）；慢请求不阻塞其他请求；队列有界；杀进程重启无重复启动 | 开关回退上一稳定运行时二进制并停新任务排空；数据 schema 兼容；接口向后兼容，不靠恢复单线程耦合修性能 |
| P09 · 3–4 周 | P02b、P03、P06、P08 | Coordinator 高可用与故障切换：≥3 Coordinator，基于共享元数据租约/选主与单调栅栏代次；仅有效主调度/提交；Worker 重连与分配重建；旧主/少数派拒绝；滚动重启、主动让主与恢复 | 3 主机 3 Coordinator+多 Worker：调度、检查点准备/决议、目标提交等阶段杀主/断网，实测切换耗时（目标 ≤30s）；新主不丢已提交、不重复启动、无双写；旧主恢复写入被拒；少数派不可提交；滚动升级/回滚通过 | 租约/选主保持单调 epoch 与 fencing；仅滚动回退上一稳定二进制并维持单主；保留备份；紧急可停写但禁止无栅栏双主 |
| P10 · 2–3 周 | P02b、P04、P05、P06 | 数据生命周期、配额与背压（含 [R22](p09.md#r22) 崩溃后旧读会话与存储争用）：源暂存/分片、快照、binlog、检查点、目标账本与历史配置保留期/配额；安全 GC/压缩/归档，保护活跃句柄与恢复点；空批/空闲轮询不无界增长；存储满背压诊断不丢未提交数据 | 当前阶段持续增量与故障恢复 10 分钟并验证空闲轮询，≥72 小时综合长稳交 F24，存储/账本达稳态上界；GC 在崩溃/并发提交/暂停恢复中不删引用数据；配额耗尽阻止新提交并可诊断续传；压缩归档后历史恢复/审计符合窗口；空批不膨胀账本 | 可即时关闭 GC 保留软删除窗口；回收前备份清单/共识；误删从对象存储版本/备份恢复检查点；不回退到无界增长模式进入生产 |
| P11 · 3 周 | P02b、P03、P06、P09 | 生产可观测性、告警、备份恢复与运行手册：结构化日志按 job/revision/run/node 关联；吞吐/分位延迟/积压/背压/存储配额/资源/检查点与提交失败/选主指标导出；告警、仪表盘、健康探针；PG/对象存储/检查点备份校验与恢复演练；部署/升级/回滚/扩缩/故障手册与支持矩阵 | 真实监控栈下积压/断档/存储将满/资源超限/提交失败/选主切换触发告警并恢复；日志指标 trace 定位到任务/节点且无密钥；干净环境按手册恢复备份逐键核对并报告 RPO/RTO；升级失败回滚；监控故障不影响数据正确性 | 监控故障数据面继续且背压有界；配置版本化可回滚；多代备份校验，恢复失败保留现场与上一代；回滚随版本使用对应手册 |
| P12 · 3–4 周 | P01a、P01b、P02a、P02b、P03、P04、P05、P06、P07、P08、P09、P10、P11 | 生产验证、性能门禁与发布准入：参考多主机生产候选拓扑执行性能基准（对比 F13 Python 基线及各项门槛，预热+三轮稳态+饱和）、当前阶段 10 分钟持续写入+故障恢复专项（≥72h 全产品长稳移交 F24）、大事务/并发 DDL/GC/页面流量由 F24 统一覆盖、混沌故障（杀源/目标/Worker/Coordinator、网络分区、存储故障、磁盘满、时钟偏移）、备份恢复与安全演练；关键性能/正确性检查接入可重复 CI/发布门禁 | P01–P11 证据齐备并独立复核；当前阶段 10 分钟窗口无未解释差异、内存/磁盘/账本有界；≥72h 长稳结论由 F24 单独记录且不得提前声称；按故障分类自动恢复或安全停写，恢复后逐键一致；性能报告含吞吐/分位延迟/CPU/峰值内存/在途字节/背压/扩展效率并达门槛；进程树/依赖确认无 Python；支持矩阵/限制/手册完整。任一项失败即阻断 F14 与发布，只新增整改任务，不得删断言/放阈值 | 不通过不恢复 F14、不发布；保留上一稳定版本与基线，修复后从失败场景重跑并更新基线；基线与发布候选绑定，回滚同时恢复手册/监控配置 |

**依赖复核**　P01–P11 与 [P12c](p12c.md) 的前置复核已完成。[F14](f14.md#final-review) 在冻结候选上通过限定范围的实现者自评。独立验收和发布授权另行记录。

## 0.3 至 1.0 · 滚动排期

2026-12-28 [R27、R28](stream-capacity.md)覆盖数据库容量和存量升级。[R29](stream-worker.md)新增 Rust Worker 持续执行、F17 慢节点定位、F18 独立镜像逐键修复、F19 维表回查、F21 在线切换和回退。F20 生产拓扑迁移、跨主机故障、续跑期间主库切换和全局安全回收仍需验证。

以下为工作包。每个版本启动前按上一阶段实测将工作包拆为不超过两周的子任务，补充接口、环境、验收数据和责任人。

**P00 说明：** 下表周次均为 P00 前旧估算，随 P00 冻结；P01–P12 已验收，P06 超时修复已回归，F14 已开启，按重估后的排期执行。选举/租约/故障切换基线、生产监控/备份恢复/密钥轮换基线已分别前移到 P09、P11，下表 F22/F23 只保留更上层的多可用区/治理增强，避免重复交付。

**2026-12-28 F14–F23 状态：** 按各项已覆盖的测试范围，原实现者自评记录为“通过（范围与边界见各记录）”；验收范围包括本地隔离/Docker 模拟多主机、参考执行/适配器实测与既有 P 基线证据，**不等于生产就绪或发布授权**。记录：[F14](f14.md)、[F15](f15.md)、[F16](f16.md)、[F17](f17.md)、[F18](f18.md)、[F19](f19.md)、[F20](f20.md)、[F21](f21.md)、[F22](f22.md)、[F23](f23.md)、[联合记录](f14-f20.md)。各记录“未覆盖/边界”章节列出的剩余项（如 F14 增量差异口径、F17 旧版混跑、F19 受限 SQL、F21 大规模缩放、F22 元数据主库切换引用、F23 逐对象 ACL 等）随发布决策一并披露。**F24 的 ≥72 小时全产品综合长稳未执行，F24 未验收；发布仍需另行授权。**

| 编号 / 周次 | 前置 | 交付范围 | 验收重点 |
| --- | --- | --- | --- |
| F15 · W34–37 | F14 | 事件时间、水位线、窗口和撤回聚合 | 乱序、空闲分区、迟到和地区变更的逐条预期值与恢复结果一致 |
| F16 · W38–41 | F15 | Kafka 输入、Doris 输出、插件交付语义 | 真实服务下重放、再分配、部分写入失败，分别标注连接器保证 |
| F17 · W42–45 | F16 | 可视化画布、算子预览、背压诊断和 0.3 验收 | 网页搭建订单聚合，改价和删除结果正确，可定位慢节点 |
| F18 · W46–49 | F17 | PostgreSQL CDC、模式变化、校验与修复 | 全量与增量切换、复制中断和危险 DDL 均有可复现结果 |
| F19 · W50–53 | F17 | SQL 入口、公共计划、时间区间和维表 Join | SQL 与画布对同一输入逐条比对，验证状态过期及撤回 |
| F20 · W54–57 | F18、F19 | 插件与任务版本迁移、保存点回滚、0.4 验收 | 旧任务保持旧产物，不兼容恢复被阻止，迁移失败可回退 |
| F21 · W58–62 | F20 | 排空、扩缩容、键组与定时器迁移 | 不同并行度间迁移并复核键集合、状态、窗口输出和资源释放 |
| F22 · 周次冻结 | F21 | 多协调端跨可用区扩展、容灾切换和 0.5 验收（单集群选主/租约/故障切换基线已前移至 P09） | 跨可用区网络分区和旧主回归时仅有效代次可提交，核对未决事务；验证 RPO/RTO |
| F23 · 周次冻结 | F22 | 细粒度权限、合规审计增强、告警/备份恢复扩展与升级演练（生产监控、备份恢复与轮换基线已前移至 P03/P11） | 跨权限访问被拒、日志脱敏、备份可恢复、升级失败可回滚 |
| F24 · 周次冻结 | F23 | 全产品多版本长期压测、跨区域容量与故障报告、1.0 发行评估（含 0.2 生产候选 ≥72 小时统一验证） | 至少 72 小时以上全产品稳定性记录、完整对账、已知限制与发布建议；发布需另行授权 |

## 任务记录

本表按交接时点保存。历史条目中的未完成项可能由后续子项关闭。当前版本状态见[路线图](roadmap.md)，旧版说明见[历史进度](https://github.com/dabaicai001/flowra/blob/0121aeff8388cc787a6bdbaa6aaa9dafdb8c1f30/docs/development-plan.md)。

提交前按 [验证与交接规约](../AGENTS.md) 更新本表或链接到对应 Issue。没有记录的任务默认为待开始。

| 任务 | 状态 | 负责人 / 分支 | 验证证据或阻塞原因 | 下一步 |
| --- | --- | --- | --- | --- |
| F01 | 已验收 | Codex / `codex/f01-runtime` | [本地验证](f01.md)及 [9bcc358 的 Windows、Ubuntu CI](https://github.com/dabaicai001/flowra/actions/runs/50808043891) 全部通过 | F02 |
| F02 | 已验收 | Codex / `codex/f02-control` | [Windows 14 项、WSL Ubuntu 15 项测试](f02.md)及 [d7dff36 的双平台 CI](https://github.com/dabaicai001/flowra/actions/runs/50810508513) 全部通过 | F03 资源槽、能力匹配与批量派发 |
| F03 | 已验收 | Codex / `codex/f03-dispatch` | [Windows 22 项、WSL Ubuntu 23 项通过](f03.md)及 [a6a67e6 的双平台 CI](https://github.com/dabaicai001/flowra/actions/runs/50818447340) 全部通过 | F03a 作业资源池与严格、优先模式 |
| F03a | 已验收 | Codex / `codex/f03a-resources` | [Windows 32 项、WSL Ubuntu 33 项通过](f03a.md)及 [7465299 的双平台 CI](https://github.com/dabaicai001/flowra/actions/runs/50820932288) 全部通过 | F03b 作业优先级与分配算法 |
| F03b | 已验收 | Codex / `codex/f03b-priority-algorithms` | [Windows 43 项、WSL Ubuntu 44 项通过](f03b.md)及 [81014f2 的双平台 CI](https://github.com/dabaicai001/flowra/actions/runs/50823774107) 全部通过 | F04 Worker 间直接交换、有界缓冲与额度控制 |
| F04 | 已验收 | Codex / `codex/f04-worker-exchange` | [Windows 51 项测试、三组直传压测及端口核对](f04.md)和 [9cbdc9f 的双平台 CI](https://github.com/dabaicai001/flowra/actions/runs/50947200463) 均通过 | F05 插件 SDK 与目录 |
| F05 | 已验收 | Codex / `codex/f05-plugin-sdk` | [本地验证](f05.md)：48 项单元、26 项进程、6 项示例与 2 项 SDK 测试，格式与 Clippy 通过；[`2e1efed` 的 Windows、Ubuntu CI](https://github.com/dabaicai001/flowra/actions/runs/50956541386) 全部通过 | F05a 统一 AI 能力目录与非交互 JSON CLI |
| F05a | 已验收 | Codex / `codex/f05a-ai-cli` | [本地验证](f05a.md)与[覆盖清单](ai-coverage.json)：54 项 `flowra` 单元、33 项进程测试（含 7 项真实 CLI/管理 API）、6 项示例和 2 项 SDK 测试；格式与严格 Clippy 通过；29 条可读项/16 条动作映射双向及字段 schema 核对通过；[`90f7c8e` 的 Windows、Ubuntu CI](https://github.com/dabaicai001/flowra/actions/runs/50966972759) 全部通过 | F06 Studio 节点列表、动态表单与受限预览 |
| F06 | 已验收 | Codex / `codex/f06-studio-forms` | [本地验证](f06.md)与[覆盖清单](ai-coverage.json)：57 项库单元、36 项进程测试、6 项示例与 2 项 SDK 测试，共 101 项通过；格式与严格 Clippy 通过；35 条可读项/18 条动作映射，目录 8/8 资源、12/12 操作；真实浏览器 E2E 与 7 张 Material You 设计语言截屏通过；[规范](studio.md)与 [AGENTS](../AGENTS.md) 已写入 Material You 令牌/组件规则，覆盖三套种子色及持久化切换；[`2a34dfe` 的 Windows、Ubuntu Rust CI 与 Studio 浏览器 CI](https://github.com/dabaicai001/flowra/actions/runs/50987476420) 全部通过；PR #12 发现 F04 数据 PIN 用例缺少双 Worker 注册同步，[`126d0b6` 修复后定向 20 轮与两次重复 CI 六项检查全部通过](https://github.com/dabaicai001/flowra/actions/runs/50990007454) | F06a 作业运行设置、分配预览、策略回显、队列和等待原因 |
| F06a | 已验收 | Codex / `codex/f06a-studio-scheduling` | [本地验证与交接](f06a.md)及[覆盖清单](ai-coverage.json)。Windows 102 项 Rust 测试、双 Worker 浏览器 15 个截图场景、策略回显、分配、只读权限、队列和恢复通过。[`afaa591` 的 Windows、Ubuntu 与 Studio CI](https://github.com/dabaicai001/flowra/actions/runs/50994335484) 全部通过。 | F07 · 0.1 集成验收与部署排障（已完成，见下一行） |
| F07 | 已验收 | Codex / `codex/f07-integration-acceptance` | [验收记录](f07.md)、[部署手册](deployment.md)、[排障手册](troubleshooting.md)、[验收摘要与截图](evidence/f07/acceptance.json)。本地 Windows：1 Coordinator + 2 Worker + Studio 真实 Chromium；39/39 可读项、19/19 动作映射、8/8 资源、13/13 操作、47 项附加检查；竞争下放行 critical→high→normal→low、非抢占、严格/优先约束、断连重连、四算法预测=实测、队列 25+2 分页、直传指标、token 不泄露；`cargo fmt`、严格 Clippy、`cargo test --locked --workspace` 102 项与 F06a 浏览器回归通过。[`ea88d15` 的 Windows、Ubuntu 与 Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51007021994) 全部通过（同提交 pull_request run 51007029395 的三作业也通过）；首次及第二次 CI 暴露的验收脚本心跳 seq/执行快照时序假设已在 `79c47f5`/`ea88d15` 修复并复测记录于 [f07.md](f07.md#远端-ci-记录)。 | F08 · W18–19 计划校验、任务版本、分片与状态（已完成本地验证，见下一行） |
| F08 | 已验收 | Codex / `codex/f08-plan-state` | [F08 实现与取证](f08.md)、[验收摘要](evidence/f08/acceptance.json)。本地 Windows：真实 Coordinator+CLI 的 6 项跨进程测试与 25 项库内单测（规范键编码/分片、键控与算子状态、定时器触发顺序与水位线、快照恢复、撤回求和与窗口迟到/重复执行、计划校验与布局无关状态身份、草稿发布与重启持久化、权限与 Worker 边界）；工作区 134 项通过（库 83、进程 43、示例 6、SDK 4，另 1 项原有忽略 SDK 文档示例）；`cargo fmt`、严格 Clippy、工作区构建与 `studio-e2e` 语法检查通过；覆盖清单扩为 47 条可读/22 条动作（10 资源/16 操作）双向与字段核对通过；完整 F07 浏览器回归通过（`F07 ACCEPTANCE OK: 39/39 readables, 19/19 actions, 47 additional checks, 12 screenshots`；脚本仅做 0.1 基线子集/清单范围/操作状态过滤的前向兼容调整，见 f08.md）。代码提交 [`9eccd7a` 的 push Windows、Ubuntu 与 Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51020903850) 与 [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51021363718) 全部通过；验收记录收尾提交 `de134ea` 的 [push CI](https://github.com/dabaicai001/flowra/actions/runs/51022592827) 与 [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51022602207) 亦全部通过，记录见 [f08.md](f08.md#远端-ci-记录)。 | F09 · 多输入屏障、共享快照、持久提交决议、恢复和写入隔离（已完成本地验证，见下一行） |
| F09 | 已验收 | Codex / `codex/f09-checkpoint-recovery` | [F09 实现与取证](f09.md)、[验收摘要](evidence/f09/acceptance.json)。本地 Windows：真实 Coordinator/CLI 5 项跨进程测试（目录/权限与计划固定、完整生命周期与幂等决议/输出确认、快照阶段杀进程回滚并隔离旧代次、全部准备未决议杀进程回滚、决议后杀进程返回 `commit_pending` 并幂等完成、Worker `coordinator_only`）与 12 项库内单测（屏障 4 + 检查点 7 + management 配置 1，含共享 blob 引用、严格输入/编码/上限、损坏快照、存储版本拒绝）；工作区 151 项通过（库 95、进程 48、示例 6、SDK 2，另 1 项原有忽略 SDK 文档示例）；`cargo fmt`、严格 Clippy、工作区构建与 `studio-e2e` 语法检查通过；覆盖清单扩为 53 条可读/29 条动作（13 资源/23 操作）双向与字段核对通过；完整 F07 浏览器回归通过（`F07 ACCEPTANCE OK: 39/39 readables, 19/19 actions, 47 additional checks, 12 screenshots`）。代码提交 [`a85d5c4` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51033332525)（Windows、Ubuntu、Studio）全部通过，记录见 [f09.md](f09.md#远端-ci-记录)。 | F10 · MySQL 连接、权限和日志预检、表发现、主键分片及一致快照 |
| F10 | 已验收 | Codex / `codex/f10-mysql-snapshot` | [实现、取证与回退](f10.md)。已用独立 Worker、CLI、Chromium、隔离 MySQL 8.0.46 核对空表、权限、日志、缺主键、倾斜大表中断重试与并发写入，180001 行逐字段核对，180 片边界复用。[`5992cba` 的 Windows、Ubuntu、Studio（含 Docker MySQL）CI](https://github.com/dabaicai001/flowra/actions/runs/51064489368) 全部通过。 | F11 增量读取、事务位置、分片高低位合并、全量切增量 |
| F11 | 已验收 | Codex / `codex/f11-mysql-cdc` | 基线 d273d86，依赖 F09、F10。[本地实测与回退](f11.md)。双 Worker，WSL 隔离 MySQL 8.0.46，180001 行、19 个事务逐键对账，验证取消、回放、轮转、断档、损坏和 DDL。 [代码提交 `eebe385` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51220949245) 和 [PR CI](https://github.com/dabaicai001/flowra/actions/runs/51221316765) 均通过。 | F12 目标端批写、幂等删除与覆写、输出等级、结构变化处置 |
| F12 | 已验收 | Codex / `codex/f12-mysql-sink` | [F12 实现与取证](f12.md)。基线 `0e46a64`，依赖 F11。本地 Windows + WSL 隔离 MySQL 8.0.46：`scripts/test_mysql_sink.py` 覆盖 1200 行基线与 3 个多余键、9 条增量变更、提交后响应丢失重试、旧句柄拒绝、兼容新增列 `block→additive`、删列危险 DDL 阻止；工作区格式、严格 Clippy、`cargo test --locked --workspace` 159 项与 F10/F11 180001 行回归通过。[`384ade6` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51229277163) Windows、Ubuntu、Studio 三作业全部通过。 | F13 五步同步向导、进度、延迟、暂停恢复、校准与诊断 |
| F13 | 已验收（仅本地开发范围） | Codex / `codex/f13-sync-wizard` | [F13 实现与取证](f13.md)与[验收摘要](evidence/f13/acceptance.json)。基线 `2d39067`，依赖 F12。本地两个独立隔离 MySQL 8.0.46、真实 Coordinator/Worker/CLI/Studio 与 Chromium：`scripts/test_mysql_sync.py` 18 项检查覆盖向导阻塞与字段路径、全量对账、增量追平、延迟空闲语义、暂停恢复、日志断档诊断、校准范围预览/一次性令牌/重建基线、仅快照与真实浏览器；新增 6 项 Rust 单测，工作区 165 项测试、严格 Clippy、F06a/F07 与 F10/F11/F12 回归通过。[代码提交 `34c4270` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482) Windows、Ubuntu、Studio 三作业全部通过。本地验收不代表生产就绪，见 P00。 | P00 生产就绪专项审查（已完成，见下行）；F14 已暂停 |
| P00 | 已验收 | DSH / `codex/p00-production-readiness` | [P00 审查与整改排期](p00.md)、[验收摘要](evidence/p00/acceptance.json)。基线 `07140f8`（F13 闪烁修复后）。只改文档：记录 R01–R13 源码证据与生产缺口，修订 [AGENTS](../AGENTS.md)、[架构](architecture.md)、排期、路线图、[插件契约](plugins.md) 与中英文 README；定义 P01–P12 的前置、验收、性能门槛与回退，暂停 F14 并明确恢复条件。本地 Markdown 链接/标题/源码行号/排期依赖与旧文档一致性检查通过；[提交 `0c3353c` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51261100208) Windows、Ubuntu、Studio 三作业全部通过。未改运行时代码，未重跑性能/故障/长稳测试，这些属于 P01–P12；P00 验收不授权发布。 | P01a 已验收（仅宿主侧）；P02a、P03 可独立推进 |
| P01a | 已验收（仅宿主侧，P01 父项未完成） | Codex / `codex/p01-rust-plugin-runtime` | [实现、复测与回退](p01.md)、[验收摘要](evidence/p01/acceptance.json)。R03、R04、R13、R14、R20。本地 Windows（184 项）与 WSL Linux cgroup v2（187 项、Linux Clippy）通过；覆盖独立授权、常驻复用、CPU/内存/磁盘配额（整盘设备）、邻居压力、超时/取消/崩溃/Worker 强杀清理与宿主基准；原始数据见 `docs/evidence/p01/`。最终代码提交 `128b39b` 的[推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51279771016)与 [PR CI](https://github.com/dabaicai001/flowra/actions/runs/51279779739) Windows/Ubuntu/Studio 三作业全部通过；首轮 `772594b` 的分区设备号测试失败已修正并保留记录。 | P02a、P03 可独立推进；P06 后复验 P01b；P01/P02 父项等各自子项；F14 暂停，无发布授权。 |
| P02a | 已验收（适配器范围；P02 父项未完成） | DSH / `codex/p02a-production-storage` | [实现、取证与回退](p02.md)、[验收摘要](evidence/p02a/acceptance.json)。基线 `7329cbe`，R05 及 R06/R07/R08/R10/R11/R19 共享存储契约。`flowra-store` 交付 PostgreSQL 元数据（plans/jobs/sync/commit/idempotency/audit、schema v1→v2 对象引用、迁移校验和与回滚）、S3 兼容内容寻址不可变对象（SigV4、条件 PUT、分段上传重试/Abort、完整性/版本拒绝）与有界可重建缓存。Windows：格式、严格 Clippy、bins/examples 构建、workspace **200 通过/10 忽略**（9 live 由脚本显式执行 + 1 原有忽略）；WSL Linux：`flowra-store` 16 单测与严格 Clippy 通过；`scripts/test_p02a_storage.py` 在一次性 PostgreSQL 16 上对 **RustFS 与 rclone v1.76.1 两个真实 S3 兼容实现各 9/9 场景通过**（部分上传/重试/Abort、损坏/截断/版本拒绝、缓存重建、元数据并发/CAS/迁移回退/篡改拒绝）。代码提交 `2aad608` 的[推送 CI run 51295839735](https://github.com/dabaicai001/flowra/actions/runs/51295839735) `storage`、Windows、Ubuntu、Studio 四作业全部通过。未切换现有运行时（P02b 需 P03）、未做多主机 TLS/备份恢复/GC/性能。 | P03 可独立推进；P02b 需要 P03，P02 父项待 P02b；F14 暂停，无发布授权。 |
| P02a 补充后端 | 已验收（适配器/内置 Blob 范围；P02 父项未完成） | DSH / `codex/p02a-extra-backends` | [实现、取证与回退](p02.md)、[补充验收摘要](evidence/p02a/backends-acceptance.json)。基线 `a743203`。MySQL 8 元数据适配器（5 项 live：CRUD/CAS/幂等/审计、提交决议与栅栏/审计回滚、幂等生命周期与恢复、迁移回退/校验和/版本篡改拒绝、多连接竞争）；Flowra 内置 Blob 节点/集群客户端（2 项 live：三节点法定人数、停节点/重启/损坏容错/失败关闭/故障后重试/全重启持久化；认证/schema/未完成上传不发布/单活写失败）；HDFS WebHDFS 适配器（2 项 live：内容寻址/原子发布/并发幂等/暂存遗留不可见/外部篡改拒绝；故障代理下 OPEN 503 重试、暂存 CREATE 响应丢失不发布可重试、RENAME 响应丢失识别 `AlreadyPresent`）。WSL 真实服务 MySQL 8.0.46、apache/hadoop:3.3.6、三节点 `flowra-blob-node` 全部通过；原 PG+RustFS 9/9 回归通过；工作区严格 Clippy 通过。代码提交 `263045b` 的[推送 CI run 51309199514](https://github.com/dabaicai001/flowra/actions/runs/51309199514) Windows、Ubuntu、Studio、storage、storage-backends 五作业全部通过。未做运行时切换、Blob 自动反熵/GC、Kerberos/TLS 生产策略、多主机故障切换/备份恢复/性能门槛。2026-12-24 修复提交 `c10d70b`（分支 `codex/p02a-storage-recovery`）补齐上述适配器缺陷并通过本地真实服务验证（MySQL 6/6、HDFS 2/2、Blob 4/4、Kerberos+HTTPS Hadoop 2 项），推送 CI run 51488928055 五作业全部通过，详见 [修复验收摘要](evidence/p02a/recovery-remediation.json)。 | P03 可独立推进；P02b 需要 P03，P02 父项待 P02b；F14 暂停，无发布授权。 |
| P03 | 已验收（本地隔离与远端 CI；安全/凭证基础范围） | DSH / `codex/p03-secure-connectivity` | [P03 实现、取证与边界](p03.md)、[验收摘要](evidence/p03/acceptance.json)。基线 `d0f9ac0`，代码提交 `c386816`。新增 `flowra-security` (PKI/加密 vault/CLI)、显式部署模式与地址校验、控制/管理/Studio/数据面 TLS 与身份校验、MySQL 自定义 CA/服务器名与 `reconnect`；Windows 工作区测试/格式/严格 Clippy/构建、WSL 三命名空间 **36** 项、真实 MySQL TLS 凭证轮换 **1/1** 通过；管理 `security` 资源/`security.status` 与 AI 覆盖 65/43。[推送 CI run 51504253793](https://github.com/dabaicai001/flowra/actions/runs/51504253793) Windows、Ubuntu、Studio、storage、storage-backends、security 六作业全部通过；首轮 `eb9834b` 的测试脚本问题已修复（run 51503004177 保留失败记录）。限制/回退见 p03.md（HSM/外部 Secret Manager/CRL、连接器、真实多机、性能/长稳/备份仍归后续）。 | P02b 已交付（见下一行）；P04/P05 可推进；P06/P09/P11/P12 未完成，F14 暂停，无发布授权。 |
| P02b | 已验收（本地/真实验收与远端 CI 七作业通过；共享存储运行时范围） | DSH / `codex/p02b-shared-runtime` | [P02b 实现、证据与边界](p02b.md)、[验收摘要](evidence/p02b/acceptance.json)。基线 `924bca0`。`flowra-store` schema v3 共享运行时记录（PG/MySQL 原子 CAS 批写/删除/前缀分页/迁移回退）；显式 `storage` 配置使用 vault 凭证、有界 S3 缓存，切换管理/调度作业/插件目录与制品/检查点决议与快照；Windows 235 passed/25 ignored、格式、严格 Clippy、构建通过；WSL 真实 PostgreSQL 16 + RustFS，1 Coordinator + 3 Worker，安装/作业/检查点/强制终止/清本地缓存/主库 dump 恢复到第二实例/新 Coordinator 核对、幂等重放、schema 99 拒绝共 **23** 项检查通过；`runtime_records_live` PG+MySQL **2** 通过，P02a metadata 6、MySQL live 6 回归通过。未做真实多主机、自动 HA、Runtime MySQL 端到端、性能/长稳/GC/备份演练（P09–P12）。代码提交 `307810f` 的[推送 CI run 51527252071](https://github.com/dabaicai001/flowra/actions/runs/51527252071) Windows、Ubuntu、Studio、storage、storage-backends、security 与新增 p02b 七作业全部通过；首轮脚本在 CI 未等 TCP 就绪的问题已修复并保留记录。 | P04 可领取（下一项），P05/P06 按依赖推进；F14 暂停，无发布授权。 |
| P04 | 已通过本地开发范围验收（功能、规模、性能、持续新写背压、源端故障专项）；生产多主机/长稳未验证，**非生产就绪** | DSH / `codex/p04-source-faults` | [P04 实现、验证与边界](p04.md)、[验收摘要](evidence/p04/acceptance.json)。基线 `71e59d4`，代码提交 `cf4ace9`。新增 `flowra-mysql-source` Rust 原生源、`org.flowra.mysql.source@1.0.0` 表单、vault 非秘密 profile 环境、共享 S3 对象分片/共享元数据校验句柄、原生 binlog 事务/GTID/断档/DDL/显式配额与 `NativeSession::spawn_with_env`。[规模与性能复验](p04-validation.md) 记录 R11、R13 的 `1.0.1` 候选结果。[10 分钟新写与背压](p04-pressure.md) 仅限单机源端：600 秒、2,401 笔事务、4 次断连重试成功、最高积压 179 笔、6.742 秒追平，PUT 正文峰值 131,423 字节、插件峰值 RSS 14,436 KiB。分支提交 `57602e9` 的[远端 CI run 51556421897](https://github.com/dabaicai001/flowra/actions/runs/51556421897) 八作业全部通过（`p04` 重场景 7/7、20 秒冒烟 1/1）。[源端故障与异常载荷](p04-faults.md) 在单台 WSL2 补齐：源库停机/重启后原父句柄恰好续读、binlog 篡改 CRC32 拒绝后恢复重读、压缩事务载荷与加密 binlog 拒绝并保留父位点（标准 9 通过/1 过滤、重场景 10 通过）。修复提交 `e083dc4` 的[远端 CI run 51568007996](https://github.com/dabaicai001/flowra/actions/runs/51568007996) 八作业全部通过；本地验收不代表生产就绪；多主机性能/故障切换、存储容灾、GC 归 P12，至少 72 小时综合长稳归 F24。`follow_seconds>0` 显式拒绝，源 MySQL 与元数据须分离，宿主 60s 超时未解。 | P05 可领取实现；P06/P07/P09–P12 及生产发布未解锁，F14 暂停，无发布授权。 |
| P05 | 已通过本地开发范围验收（真实服务目标写入、幂等账本、结构门禁/rebase、账本裁剪、原生帧、百万行与混合负载性能）；生产多主机/长稳未验证，**非生产就绪** | DSH / `codex/p05-rust-mysql-sink` | [P05 实现、验证与边界](p05.md)、[验收摘要](evidence/p05/acceptance.json)。分支基于 P04 本地验收提交 `60638a2`，实现提交 `8305aac`、`d4f85f6`。新增 `flowra-mysql-sink` Rust 原生目标与 `org.flowra.mysql.sink@1.0.0` 动态插件（`rust-sink-v1`、`end_to_end_exactly_once`）；共享 `HandleStore`/S3 源批次流式消费、单事务数据+`_flowra_sink_*` 账本、`GET_LOCK` 覆盖 COMMIT/ROLLBACK、重放 `alreadyApplied`、旧/乱序/危险 DDL 拒绝、兼容加列、`rebase`、`ledger_retention_batches` 裁剪、原生 `apply/rebase/inspect/test`。真实 MySQL TLS 源/目标 + PostgreSQL/RustFS 标准 4/4、百万行基线 13.38 秒/单事务 15,000 变更 0.41 秒重场景通过；本机 release 混合负载对 F13 Python 基线 8.33×、增量 P99 39.24 ms（基线单阶段 1.49×）。单机隔离证据，不代表生产就绪；真实多机、提交后进程强杀注入留待 P06/P10–P12，≥72 小时综合长稳归 F24。 | P06a 已领取；P07/P09–P12 及生产发布未解锁，F14 暂停，无发布授权。 |
| P06a（P06 子项） | 已通过本地开发范围验收（单输入管理同步控制器、共享决议与确认；不代表生产就绪，P06 父项仍未验收） | Codex / `codex/p06-checkpoint-sync` | [P06a 实现、验证与回退](p06.md)、[验收摘要](evidence/p06a/acceptance.json)。基线 `215a410`，实现提交 `d65c6ad`。R07：默认 1,024 共享队列按 1,000 条分页恢复并探测超容量；R10：单表 Rust 源 1.0.2/目标 1.0.0 在 1 Coordinator + 1 独立 Worker 上先持久化检查点决议再派发，目标确认与同步进度原子写入；未确认输出保留清单，`syncs.resume` 重试原批次、校准返回 `outputs_pending`，普通 F09 写操作返回 `sync_checkpoint_managed`；`storage.sync_checkpoint_history` 2–16（默认 8）仅裁剪已确认旧历史。WSL release 真实双 MySQL TLS + PostgreSQL + RustFS：目标提交后强杀 Coordinator 自动恢复，目标拒写后按原决议重试，源目标逐键一致（4 检查点/4 增量/3 行，账本与编号一致）。Windows 工作区 fmt、严格 Clippy 与 `cargo test --locked --workspace`：256 passed/0 failed/43 ignored。[远端 CI run 51705629406](https://github.com/dabaicai001/flowra/actions/runs/51705629406) 第 2 次运行十作业（含新增 `p06`）全部通过；首次 Windows 作业有 3 项既有进程夹具 5 秒事件超时，同提交重跑通过，与 P06a 断言无关。 | 失败停写、保留决议与账本，修复后按固定插件摘要重试原批次，禁止撤销外部提交或回退历史 Python。P06 父项仍需 Worker 侧代次隔离、分配超时/跨批会话、快照/屏障/DDL 故障、多输入与算子状态恢复、Studio 创建/重试页面、多机演练；未做性能/≥72h 长稳，F14 暂停。 |
| P06b（P06 子项） | 已通过本地开发范围验收（插件单次调用时限可配置与超时恢复；不代表生产就绪，P06 父项仍未验收） | DSH / `codex/p06b-execution-timeout` | [P06b 实现、验证与回退](p06b.md)、[验收摘要](evidence/p06b/acceptance.json)。基线 `6180c27`。R10：`Scheduling`/`jobs.submit`/`syncs.save` 新增 `timeoutMs`（1000–86400000 ms，默认 60000），随 Job 持久化并经 `StartPlugin` 订单到 Worker 原生宿主 `NativeLimits`，替换写死的 60 秒；默认值省略保持既有计划/同步摘要，非法值 `invalid_timeout`，重放不同值 `job_conflict`；`PLUGIN_PROTOCOL` 6→7。WSL release 真实双 MySQL TLS + PostgreSQL + RustFS：P06a 恢复/拒写重试继续通过；另建 `timeoutMs=1500` 同步，目标触发器 `SLEEP(2)` 使基线写入 `sink_timeout`，`pendingOutput=true` 且目标 0 行；删除触发器后 `syncs.resume` 重试原批次成功、源目标逐键一致且未校准。Windows fmt、严格 Clippy 与 `cargo test --locked --workspace`：259 passed/0 failed/43 ignored（含 51/51 进程测试）。 | 失败停写并保留决议/句柄/账本，修复后按固定插件摘要重试原批次；回滚须同时换回旧 Coordinator 与旧 Worker（协议 7→6，`incompatible_version`），非默认时限的持久化 Job 旧版本不可读须先排空。P06 父项仍需 Worker 侧代次隔离、跨批会话、更多进程故障/DDL、多输入与算子状态、Studio 页面、多主机演练；未做性能/长稳，F14 暂停。 |
| P06c（P06 子项） | 已通过本地开发范围验收（Studio 原生 Rust 配对向导、检查点展示与待确认输出原决议重试；不代表生产就绪，P06 父项仍未验收） | DSH / `codex/p06c-studio-native-sync` | [P06c 实现、验证与回退](p06c.md)、[验收摘要](evidence/p06c/acceptance.json)。基线 `0b3c37c`。R16：Studio 按原生权限族（`rust-source-v1`/`rust-sink-v1` 与历史 `python-*`）配对插件，默认优先可成对的原生插件，目标列表跟随来源运行时并自动对齐；表单继续由目录动态渲染。列表摘要新增 `checkpointId/pendingOutput`，详情显示运行 ID、检查点编号、计划/清单摘要；失败且待确认时展示“按原决议重试”并隐藏、拒绝校准（`outputs_pending`），只读身份无写操作。无表只读 `syncs.test` 仅对原生源省略 `cdc`，修复 `table_required` 发现失败并保留历史预检。WSL release 真实双 MySQL TLS + PostgreSQL/RustFS + Chromium：原生向导创建 `ui_orders` 同步，基线暂停后检查点与账本一致；目标触发器拒写 id=777 后 `pendingOutput=true` 且校准不可用；移除触发器后页面重试原决议成功，源目标逐键一致（1/2/777），390px 视口无溢出。F13 旧同步浏览器回归 18 项通过。Windows fmt、严格 Clippy、`cargo test --locked --workspace`：261 passed/0 failed/43 ignored（含 51/51 进程测试）。实现提交 `69e3ee6` 的[push run 51727039574](https://github.com/dabaicai001/flowra/actions/runs/51727039574) 首次仅既有 Windows 进程夹具 `restart_preserves_identity_and_fences_old_assignments` 时序失败（50/1），同提交 attempt 2 十作业全部通过；[PR run 51727110431](https://github.com/dabaicai001/flowra/actions/runs/51727110431) 首次十作业全部通过，`p06` 作业输出 `browser: true`。 | 失败停写并保留决议、句柄、目标表与账本，修复后仅按原决议重试原批次，禁止校准绕过或回退 Python 连接器；页面/摘要回退换回上一兼容二进制可保留全部数据。P06 父项仍需 Worker 侧代次隔离、跨批会话、更多进程故障/DDL、多输入与算子状态、多主机与性能/长稳演练；未做性能/长稳，F14 暂停。 |
| P06d（P06 子项） | 待验证（本地开发范围） | Codex / `codex/p06d-worker-fencing` | [Worker 原生作业代次核验](p06d.md)，基线 `29abd2c`，R07/R08。验证旧代次拒写、失租停止、原决议重试与账本核对。 | 停派保留决议，协议 v8 成对升级。后续补齐目标事务内栅栏、跨批会话及多机故障，F14 暂停。 |
| P06e（P06 子项） | 已通过本地开发范围验收（目标事务栅栏；不代表生产就绪，P06 父项未验收） | Codex / `codex/p06e-target-fencing` | [目标事务内代次栅栏](p06e.md)、[验证摘要](evidence/p06e/verification.json)，基线 `c58d98b`，实现提交 `c5a05f6`，R07/R08。宿主仅对托管目标注入 `FLOWRA_NATIVE_SYNC_FENCE`（持久 `generation/attempt`），目标插件 `1.0.1` 在 MySQL 事务内单调 claim 并锁定复核 `_flowra_sink_fences`；旧令牌/旧尝试与其它 syncId 分别 `stale_generation`/`sink_fence_owner_mismatch` 且零写入；P05 live 5/5、P06 夹具（含 Chromium 与真实二进制直接栅栏探针）、Windows 267 passed/0 failed/44 ignored，[推送 CI run 51748097961](https://github.com/dabaicai001/flowra/actions/runs/51748097961) 十作业首次全部通过。 | 停派排空并备份账本，保留栅栏表；旧插件 `1.0.0` 忽略新表可回退但不提供新栅栏。跨批会话、自动分段、多主机故障与长稳仍待 P06/P07/P09–P12，F14 暂停。 |
| P06f（P06 收口） | 已通过本地隔离验收（P06 单表生产路径；目标 1.0.2；10 分钟持续同步替代 72h，72h 移交 F24；非整产品生产就绪） | Codex / `codex/p06e-target-fencing` | [P06 收口记录](p06f.md)、[验证摘要](evidence/p06f/verification.json)。目标插件 `1.0.2` 动态表单加入 `ledger_retention_batches`；真实 WSL2 release 600 秒持续同步：1,799 事务、7,116/7,116 变更追平，2 次 Coordinator 强杀 + 1 次目标写入故障恢复，源目标逐键一致、账本 32 批且最大序号=已应用序号 210、Worker 峰值 RSS 71,792 KiB；另验证快照中 120,000 行基线强杀/重建、源 DDL `schema_changed` 零写入与校准恢复、Chromium 1.0.2 向导/待确认重试；远端 CI 保留功能/DDL/恢复/浏览器矩阵并设 `FLOWRA_P06_SOAK_SECONDS=0` 关闭 600 秒 soak，10 分钟由本地/准入门禁显式运行。 | 停派排空保留 `_flowra_sink_fences`、账本与栅栏字段；旧固定摘要不自动升级；不把 10 分钟写成 72h，真实多主机/HA/P12 发布与 F24 72h 仍待验收。 |
| P08 | 本地隔离验收通过 | Codex / `codex/p07-p08-completion` | [P08](p08.md)、[时限](p08-deadlines.md)、[三轮验证](evidence/p07-studio/verification.json)。R09 独立同步控制器、固定请求池、有界队列、总时限、队满拒绝与重启恢复。 | 排空后切换旧二进制与匹配配置，按原请求核对事务结果。 |
| P07 | Docker 多主机模拟通过 | Codex / `codex/p07-p08-completion` | [P07](p07.md) 与 [Docker 样本](evidence/p07/docker.json)。整库发现、空目标自动纳入、主键范围快照、Worker 直传、Studio 和动态调度。4 Worker 4.052×，快照杀进程 8.927 秒、增量断网 11.903 秒恢复。 | 暂停排空，保留计划与账本，详见 [回退](p07.md#升级与回退)。物理主机共享，未授权发布。 |
| [P09](p09.md) | 混版滚动与单独回归通过，R22 专项见 P10 | Codex / `codex/p09-coordinator-ha` | 基线 `5f8f1ae`，P02b/P03/P06/P08 已具备。R08/R19/R21，PostgreSQL 租约、调度与决议事务栅栏、Worker 多地址重连。WSL2 Docker 3 Coordinator + 4 Worker，强杀、断网、旧主恢复、主动让主，[最终复验](evidence/p09/docker-r21.json) 1.853–13.167 秒恢复全部注册（门槛 ≤30 秒），6 万行零差异，外部更新无重复。 | 停派排空，保留共享决议、账本与 epoch，已实测隔离全部新版进程后单主回退。[R19](evidence/p09/storage-r21.json) 主库联动 10.947 秒恢复注册，14.233 秒对账，以 `ee1d1dc` 为基线的[混版滚动](evidence/p09/rolling.json)历时 600 秒，三次接管 ≤0.717 秒，600 次更新逐笔一致。[R21](p09.md#r21) 记录源日志边界、背压与回退条件。P10 接续 [R22](p09.md#r22) 的旧读会话回收与存储争用验证，P12、F14 仍阻塞。 |
| [P10](p10.md) | 已实现，Docker 当前阶段专项记录见链接 | Codex / `codex/p10-storage-lifecycle` | 基线 `9fc8aa7`，依赖 P02b、P04、P05、P06。R10/R11/R17/R22/R23。托管源与目标 1.2.0、共享配额和回收、检查点引用与归档、Studio 软删除及原身份接管。3 Coordinator、4 Worker，600 秒与两次强杀，600 次更新逐笔核对。 | 出错时暂停、启用回收预演、保留恢复点及原版本，按同一切点恢复。P11 接续可观测性和 R23 并发读取中断关联诊断，P12 复核生产候选和争用，F24 综合长稳。 |
| [P11](p11.md) | [P11b 隔离演练](p12b.md)通过，父项待验收 | Codex / `codex/p12b-source-recovery` | 9354621，依赖 P02b、P03、P06、P09。R12/R18/R19/R24。首条审计归档、配额恢复、监控中断和冷备 12,000 行逐键核对。 | 保留已归档对象及其读者，补实际资源上限、时钟偏移、日志补回与跨故障域恢复。 |
| [P12](p12.md) | 已通过（P12c 自评，候选 `134e7df`；2026-12-28 用户授权发布） | Codex / `codex/p12-final-review` | [P12c 复验与自评清单](p12c.md)；P03/P04/P05/P07/P09/P11/P12 与浏览器通过，P01b/P08 差距按用户口径记录为通过，P06 全套间歇超时按用户处置记为不阻塞观测。 | 保留 R01–R26 逐项证据与历史失败记录；P06 全套间歇超时已修复并回归；F24 的 72 小时综合长稳仍未执行；F14 已开启。 |
| [F14–F20](f14-f20.md) | 实现者自评通过（范围与边界见各记录）；F15–F23 记录见 [F15](f15.md)–[F23](f23.md) | Codex / `codex/f14-f20-streaming` | 2026-12-28 用户指定合批，基线 `5a1e1eb`；F14 冻结候选复验+文档补丁，F15 事件时间引擎/WASM 预览，F16 真实 TLS 适配器 54 项，F17 画布/预览/诊断 e2e，F18 触发器 CDC+rebase 30 项，F19 区间/维表 Join+SQL↔图等价 194 项，F20 保存点迁移进程级/真实 PG+RustFS；F21 状态/定时器迁移，F22 跨区演练，F23 权限/脱敏/升级回滚 | 按 F14 → F15 → F16 → F17 → F18/F19 → F20 → F21 → F22 → F23 验收；F24 72 小时长稳未执行，未验收，无发布授权 |
