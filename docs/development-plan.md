# Flowra 开发排期

[项目首页](../README.md) · [AI 协作规约](../AGENTS.md) · [产品路线图](roadmap.md) · [系统架构](architecture.md)

**0.1 开发已从 F01 启动。** 实际进展见文末任务记录。排期不授权发布。路线图定义每个版本交付什么，本表供开发 Agent 按依赖选择任务、安排验证和交接。

**0.1 集成验收完成（2026-12-22）。** F01–F07 均已验收，0.1 规划的本地开发范围（集群、调度、直传、插件 SDK/目录、AI 入口、Studio 与运行设置）通过 [F07 验收](f07.md)：全新隔离集群中 39/39 可读项、19/19 动作映射与 8/8 资源、13/13 操作实测，并覆盖竞争、断连重连和资源释放；本地检查与 [`ea88d15` 的 Windows、Ubuntu、Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51007021994) 全部通过。0.1 仍只是本地开发版，不授权发布。

**F08 已验收（2026-12-22）。** `codex/f08-plan-state` 基于 `origin/main@c9c0511` 交付 0.2 首项任务：逻辑计划校验（环路、输入边、端口/配置、插件固定版本与摘要、变更模式逐边检查）、不可变任务版本（语义摘要、幂等发布、版本只增）、稳定状态身份（拖动画布/改顺序/改名/改配置不改变 `stateId` 或 `stateIdentity`）、确定性键组/单元分片，以及 Rust 库 `flowra::plan` 的键控状态、算子状态、事件时间定时器、严格快照编解码和内置算子有界参考执行；管理 API/CLI 新增 `plans.validate`、`plans.publish`、`plans.shards` 与 `plan`/`operator` 资源。本地检查与代码提交 [`9eccd7a` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51020903850) / [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51021363718)（Windows、Ubuntu、Studio 三作业）以及验收记录收尾提交 `de134ea` 的 [push CI](https://github.com/dabaicai001/flowra/actions/runs/51022592827) / [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51022602207) 全部通过，详见 [F08 实现与取证](f08.md) 和[验收摘要](evidence/f08/acceptance.json)。状态引擎尚未接入 Worker 调度、真实连接器或持久快照（共享快照、检查点提交与恢复由后续 F09 起交付）；验收范围不授权发布。

**F09 已验收（2026-12-22）。** `codex/f09-checkpoint-recovery` 基于 `origin/main@9761c60` 交付 0.2 第二项任务：多输入屏障对齐器（有界暂存、重复/乱序拒绝、与状态快照冻结联合验证）；共享检查点目录中内容寻址的严格 `flowra-state@1` 快照、原子写入/摘要校验/中断临时文件清理；检查点准备、原子持久提交决议与确定性清单、输出句柄 `prepared→commit_pending→committed/aborted`、恢复计划（未提交回滚/已提交幂等完成）、按执行代次隔离失效写入；Coordinator 管理 API/CLI 新增 `checkpointRun`、`checkpoint`、`snapshot` 资源与 `checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput`，AI 覆盖清单扩为 53 条可读项/29 条动作映射（13 资源、23 操作），Worker 返回 `coordinator_only`。本地通过格式、严格 Clippy、工作区测试（151 项 + 1 原有忽略 SDK 文档示例，其中 F09 新增 12 项库单测与 5 项真实 Coordinator/CLI 跨进程测试，包含在快照阶段、全部准备未决议时、决议后输出确认前强制终止进程并核对位点/状态/输出句柄及旧代次无法写）与 F07 浏览器回归；详见 [F09 实现与取证](f09.md) 与[验收摘要](evidence/f09/acceptance.json)。代码提交 [`a85d5c4` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51033332525)（Windows、Ubuntu、Studio 三个作业）全部通过；同提交 PR run 51033782904 的 Windows 作业暴露既有 F05 插件进程测试在 48 项默认并行下的 5 秒事件超时偶发（同作业 95 项库测试与全部 5 项 F09 跨进程测试通过），随后以 `.cargo/config.toml` 固定 `RUST_TEST_THREADS=4` 加固（提交 `9b8fcd6` 的 push/PR CI 51036378469、51036387623 全部通过，未放宽断言或超时），验收记录提交 `1426eba` 的 push/PR CI 51034434591、51034440739 亦全部通过，详见 [F09 实现与取证](f09.md#远端-ci-记录) 与[验收摘要](evidence/f09/acceptance.json)。[F10](f10.md) 已完成单 Worker MySQL 8.0 一致快照验收。[F11](f11.md) 已通过本地与远端 CI 验收。下一可领取任务为 F12。
**F09 已验收（2026-12-22）。** `codex/f09-checkpoint-recovery` 基于 `origin/main@9761c60` 交付 0.2 第二项任务：多输入屏障对齐器（有界暂存、重复/乱序拒绝、与状态快照冻结联合验证）；共享检查点目录中内容寻址的严格 `flowra-state@1` 快照、原子写入/摘要校验/中断临时文件清理；检查点准备、原子持久提交决议与确定性清单、输出句柄 `prepared→commit_pending→committed/aborted`、恢复计划（未提交回滚/已提交幂等完成）、按执行代次隔离失效写入；Coordinator 管理 API/CLI 新增 `checkpointRun`、`checkpoint`、`snapshot` 资源与 `checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput`，AI 覆盖清单扩为 53 条可读项/29 条动作映射（13 资源、23 操作），Worker 返回 `coordinator_only`。本地通过格式、严格 Clippy、工作区测试（151 项 + 1 原有忽略 SDK 文档示例，其中 F09 新增 12 项库单测与 5 项真实 Coordinator/CLI 跨进程测试，包含在快照阶段、全部准备未决议时、决议后输出确认前强制终止进程并核对位点/状态/输出句柄及旧代次无法写）与 F07 浏览器回归；详见 [F09 实现与取证](f09.md) 与[验收摘要](evidence/f09/acceptance.json)。代码提交 [`a85d5c4` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51033332525)（Windows、Ubuntu、Studio 三个作业）全部通过；同提交 PR run 51033782904 的 Windows 作业暴露既有 F05 插件进程测试在 48 项默认并行下的 5 秒事件超时偶发（同作业 95 项库测试与全部 5 项 F09 跨进程测试通过），随后以 `.cargo/config.toml` 固定 `RUST_TEST_THREADS=4` 加固（提交 `9b8fcd6` 的 push/PR CI 51036378469、51036387623 全部通过，未放宽断言或超时），验收记录提交 `1426eba` 的 push/PR CI 51034434591、51034440739 亦全部通过，详见 [F09 实现与取证](f09.md#远端-ci-记录) 与[验收摘要](evidence/f09/acceptance.json)。[F10](f10.md) 已完成单 Worker MySQL 8.0 一致快照验收。[F11](f11.md) 已通过本地与远端 CI 验收。F12 已实现并通过本地与真实隔离 MySQL 集成测试，尚待推送后的远端 CI 验收；详情见 [F12 实现与取证](f12.md)。

**F12 已验收（2026-12-23）。** `codex/f12-mysql-sink` 基于 `origin/main@0e46a64`（F11 合并后）交付：`flowra::output` 三档输出等级与多输出取最低档；`sink` 插件类型、`python-sink-v1` 权限、独立 `FLOWRA_SINK_POLICY` 授权与 Worker 进程宿主；受信目标插件 `org.flowra.mysql.sink@0.1.0` 在单个 InnoDB 事务内完成全量对账删除多余行与增量先删后写、同事务批次账本、当前句柄重试幂等、旧句柄/分支拒绝、模式契约与危险 DDL 阻止、兼容新增列按 `additive` 策略应用；源插件升为 0.3.0 保存只读列契约。AI 覆盖清单新增 `output.sink` 可读/动作条目并扩为 56 条可读项/32 条动作映射。本地 Windows + WSL MySQL 8.0.46 通过格式、严格 Clippy、工作区测试（159 项，另有 1 项原有忽略文档示例）、F12 集成脚本及 F10/F11 回归；详见 [F12 实现与取证](f12.md)。代码提交 [`384ade6` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51229277163) 的 Windows、Ubuntu 与 Studio（含 Docker MySQL 8.0.46 的 F12 脚本）三个作业全部通过。下一可领取任务为 F13。

**F13 已验收（2026-12-23）。** `codex/f13-sync-wizard` 基于 `origin/main@2d39067`（F12 合并后）交付：Coordinator 管理库 v4 `sync_tasks` 与持久化同步控制循环；`sync` 资源与 `syncs.save/test/start/pause/resume/calibrate/diagnose` 七个操作（AI 覆盖清单扩为 62 条可读项/39 条动作映射，14 资源、30 操作）；五步向导及字段级阻塞（连接只读预览、选表、方式预检、同名列自动映射/收窄/目标已有数据与账本检测、确认与固定插件摘要启动）；持久化进度与延迟（提交后精确全量行数/分片、目标 seq 与累计写入/删除、增量事务/变更/空闲批次、源位点、当前/最近非空延迟且空闲不累计）；安全批次边界暂停与续读恢复；校准 `--dry-run` 破坏性范围预览与一次性确认令牌，确认后新代次源重放与目标 `rebase` 对账；`syncs.diagnose` 与详情诊断（`binlog_gap`、结构变化、等待原因、最后有效位点与修复动作）；目标插件 `org.flowra.mysql.sink@0.2.0` 新增只读 `test` 与仅校准使用的 `rebase`；Studio 新增“同步”列表、五步向导与任务详情/校准预览/诊断/历史页面（Material You 令牌）。本地真实隔离双 MySQL 8.0.46（源/目标独立实例）+ Coordinator + Worker + CLI + Studio + Chromium 通过 `scripts/test_mysql_sync.py`（18 项检查含 `studio-e2e/f13.mjs`，生成三张截图）及 6 项新增 Rust 单测；工作区格式、严格 Clippy、165 项测试、F06a/F07 浏览器回归与 F10/F11/F12 回归通过；详见 [F13 实现与取证](f13.md)。代码提交 [`34c4270` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482) 的 Windows、Ubuntu 与 Studio（含双隔离 Docker MySQL 8.0 的 F13 脚本及真实浏览器）三个作业全部通过。下一可领取任务为 F14。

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

新增 F03a、F03b 和 F06a 三个各一周的调度任务，以及两周的 F05a 全产品 AI 操作入口，保留原任务编号。共 28 项工作，暂估 75 周。

**优先看 W17 与 W33 两个验收点。** 远期是容量预估。每个里程碑重新估算，未通过的任务顺延，更新受影响周次和原因。不要通过删减故障验证赶进度。

**F02 后首次复估（2026-12-21）。** F01、F02 原计划占 W01–W03，实际均在 W01 验收。F03 已可启动。按剩余 12 周工作量从 W02 起算，0.1 最早预计 W13 验收。当时尚无持久化、资源隔离和页面联调的工时样本。F03、F03a 与 F03b 随后补上了本地 SQLite 任务记录、资源预留账本、优先级和分配算法，但仍没有操作系统级资源隔离和页面联调样本；周次与原估算暂不调整，保留 W14–W15 作为集成与故障回归余量，0.2 及以后暂不提前。

**新增全产品 AI 操作需求（2026-12-22）。** F05a 暂估两周，第一周建立能力目录、统一调用和本地生命周期接口，第二周补齐已有功能并核对权限、失败恢复和覆盖清单。F06 起顺延两周，0.1 最早预计 W15 验收，保留 W16–W17 作为集成与故障回归余量。后续每项功能的 AI 入口和验证计入对应任务，里程碑复估时核对工时。MCP 可适配同一接口，暂不单列工期。

## 各版本共同验收条件

[AI 可查看和操作全部功能](ai-cli.md)适用于所有排期编号。F05a 汇总并补齐 F01 至 F05 的能力，F06 起每项交付同步维护清单和测试。每个里程碑对照页面、管理接口、本地控制台、运维工具和插件，分别验证同权限下可读项、可执行项均达到 100% 覆盖。记录遗漏项及阻塞原因，补齐前不得通过验收。

## Agent 如何领取和交接

1. 阅读 [AGENTS.md](../AGENTS.md)，查看任务记录及当前分支。用户指定任务时先核对依赖；未指定时选择编号最早、前置均已验收的任务。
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
| F14 · W32–33 | F13 | 0.2 故障演练、运行手册和能力矩阵 | 恢复时复核作业指定节点与资源，多节点重复终止与重启，逐键对账无未解释差异；保存原始指标、恢复耗时和已知限制 |

## 0.3 至 1.0 · 滚动排期

以下为工作包。每个版本启动前按上一阶段实测将工作包拆为不超过两周的子任务，补充接口、环境、验收数据和责任人。

| 编号 / 周次 | 前置 | 交付范围 | 验收重点 |
| --- | --- | --- | --- |
| F15 · W34–37 | F14 | 事件时间、水位线、窗口和撤回聚合 | 乱序、空闲分区、迟到和地区变更的逐条预期值与恢复结果一致 |
| F16 · W38–41 | F15 | Kafka 输入、Doris 输出、插件交付语义 | 真实服务下重放、再分配、部分写入失败，分别标注连接器保证 |
| F17 · W42–45 | F16 | 可视化画布、算子预览、背压诊断和 0.3 验收 | 网页搭建订单聚合，改价和删除结果正确，可定位慢节点 |
| F18 · W46–49 | F17 | PostgreSQL CDC、模式变化、校验与修复 | 全量与增量切换、复制中断和危险 DDL 均有可复现结果 |
| F19 · W50–53 | F17 | SQL 入口、公共计划、时间区间和维表 Join | SQL 与画布对同一输入逐条比对，验证状态过期及撤回 |
| F20 · W54–57 | F18、F19 | 插件与任务版本迁移、保存点回滚、0.4 验收 | 旧任务保持旧产物，不兼容恢复被阻止，迁移失败可回退 |
| F21 · W58–62 | F20 | 排空、扩缩容、键组与定时器迁移 | 不同并行度间迁移并复核键集合、状态、窗口输出和资源释放 |
| F22 · W63–67 | F21 | 协调者选举、租约隔离、故障恢复和 0.5 验收 | 网络分区和旧主回归时仅有效代次可提交，核对未决事务 |
| F23 · W68–71 | F22 | 权限审计、告警、备份恢复与升级演练 | 跨权限访问被拒、日志脱敏、备份可恢复、升级失败可回滚 |
| F24 · W72–75 | F23 | 长期压测、容量与故障报告、发行评估 | 至少 72 小时稳定性记录、完整对账、已知限制与发布建议；发布需另行授权 |

## 任务记录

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
| F13 | 已验收 | Codex / `codex/f13-sync-wizard` | [F13 实现与取证](f13.md)与[验收摘要](evidence/f13/acceptance.json)。基线 `2d39067`，依赖 F12。本地两个独立隔离 MySQL 8.0.46、真实 Coordinator/Worker/CLI/Studio 与 Chromium：`scripts/test_mysql_sync.py` 18 项检查覆盖向导阻塞与字段路径、全量对账、增量追平、延迟空闲语义、暂停恢复、日志断档诊断、校准范围预览/一次性令牌/重建基线、仅快照与真实浏览器；新增 6 项 Rust 单测，工作区 165 项测试、严格 Clippy、F06a/F07 与 F10/F11/F12 回归通过。[代码提交 `34c4270` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482) Windows、Ubuntu、Studio 三作业全部通过。 | F14 · 0.2 故障演练、运行手册和能力矩阵 |
