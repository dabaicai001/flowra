# Flowra 开发排期

[项目首页](../README.md) · [AI 协作规约](../AGENTS.md) · [产品路线图](roadmap.md) · [系统架构](architecture.md)

**0.1 开发已从 F01 启动。** 实际进展见文末任务记录。排期不授权发布。路线图定义每个版本交付什么，本表供开发 Agent 按依赖选择任务、安排验证和交接。

**0.1 集成验收完成（2026-12-22）。** F01–F07 均已验收，0.1 规划的本地开发范围（集群、调度、直传、插件 SDK/目录、AI 入口、Studio 与运行设置）通过 [F07 验收](f07.md)：全新隔离集群中 39/39 可读项、19/19 动作映射与 8/8 资源、13/13 操作实测，并覆盖竞争、断连重连和资源释放；本地检查与 [`ea88d15` 的 Windows、Ubuntu、Studio CI](https://github.com/dabaicai001/flowra/actions/runs/51007021994) 全部通过。0.1 仍只是本地开发版，不授权发布。

**F08 已验收（2026-12-22）。** `codex/f08-plan-state` 基于 `origin/main@c9c0511` 交付 0.2 首项任务：逻辑计划校验（环路、输入边、端口/配置、插件固定版本与摘要、变更模式逐边检查）、不可变任务版本（语义摘要、幂等发布、版本只增）、稳定状态身份（拖动画布/改顺序/改名/改配置不改变 `stateId` 或 `stateIdentity`）、确定性键组/单元分片，以及 Rust 库 `flowra::plan` 的键控状态、算子状态、事件时间定时器、严格快照编解码和内置算子有界参考执行；管理 API/CLI 新增 `plans.validate`、`plans.publish`、`plans.shards` 与 `plan`/`operator` 资源。本地检查与代码提交 [`9eccd7a` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51020903850) / [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51021363718)（Windows、Ubuntu、Studio 三作业）以及验收记录收尾提交 `de134ea` 的 [push CI](https://github.com/dabaicai001/flowra/actions/runs/51022592827) / [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51022602207) 全部通过，详见 [F08 实现与取证](f08.md) 和[验收摘要](evidence/f08/acceptance.json)。状态引擎尚未接入 Worker 调度、真实连接器或持久快照（共享快照、检查点提交与恢复由后续 F09 起交付）；验收范围不授权发布。

**F09 已验收（2026-12-22）。** `codex/f09-checkpoint-recovery` 基于 `origin/main@9761c60` 交付 0.2 第二项任务：多输入屏障对齐器（有界暂存、重复/乱序拒绝、与状态快照冻结联合验证）；共享检查点目录中内容寻址的严格 `flowra-state@1` 快照、原子写入/摘要校验/中断临时文件清理；检查点准备、原子持久提交决议与确定性清单、输出句柄 `prepared→commit_pending→committed/aborted`、恢复计划（未提交回滚/已提交幂等完成）、按执行代次隔离失效写入；Coordinator 管理 API/CLI 新增 `checkpointRun`、`checkpoint`、`snapshot` 资源与 `checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput`，AI 覆盖清单扩为 53 条可读项/29 条动作映射（13 资源、23 操作），Worker 返回 `coordinator_only`。本地通过格式、严格 Clippy、工作区测试（151 项 + 1 原有忽略 SDK 文档示例，其中 F09 新增 12 项库单测与 5 项真实 Coordinator/CLI 跨进程测试，包含在快照阶段、全部准备未决议时、决议后输出确认前强制终止进程并核对位点/状态/输出句柄及旧代次无法写）与 F07 浏览器回归；详见 [F09 实现与取证](f09.md) 与[验收摘要](evidence/f09/acceptance.json)。代码提交 [`a85d5c4` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51033332525)（Windows、Ubuntu、Studio 三个作业）全部通过；同提交 PR run 51033782904 的 Windows 作业暴露既有 F05 插件进程测试在 48 项默认并行下的 5 秒事件超时偶发（同作业 95 项库测试与全部 5 项 F09 跨进程测试通过），随后以 `.cargo/config.toml` 固定 `RUST_TEST_THREADS=4` 加固（提交 `9b8fcd6` 的 push/PR CI 51036378469、51036387623 全部通过，未放宽断言或超时），验收记录提交 `1426eba` 的 push/PR CI 51034434591、51034440739 亦全部通过，详见 [F09 实现与取证](f09.md#远端-ci-记录) 与[验收摘要](evidence/f09/acceptance.json)。[F10](f10.md) 已完成单 Worker MySQL 8.0 一致快照验收。[F11](f11.md) 已通过本地与远端 CI 验收。

**F12 已验收（2026-12-23）。** `codex/f12-mysql-sink` 基于 `origin/main@0e46a64`（F11 合并后）交付：`flowra::output` 三档输出等级与多输出取最低档；`sink` 插件类型、`python-sink-v1` 权限、独立 `FLOWRA_SINK_POLICY` 授权与 Worker 进程宿主；受信目标插件 `org.flowra.mysql.sink@0.1.0` 在单个 InnoDB 事务内完成全量对账删除多余行与增量先删后写、同事务批次账本、当前句柄重试幂等、旧句柄/分支拒绝、模式契约与危险 DDL 阻止、兼容新增列按 `additive` 策略应用；源插件升为 0.3.0 保存只读列契约。AI 覆盖清单新增 `output.sink` 可读/动作条目并扩为 56 条可读项/32 条动作映射。本地 Windows + WSL MySQL 8.0.46 通过格式、严格 Clippy、工作区测试（159 项，另有 1 项原有忽略文档示例）、F12 集成脚本及 F10/F11 回归；详见 [F12 实现与取证](f12.md)。代码提交 [`384ade6` 的 push CI](https://github.com/dabaicai001/flowra/actions/runs/51229277163) 的 Windows、Ubuntu 与 Studio（含 Docker MySQL 8.0.46 的 F12 脚本）三个作业全部通过。

**F13 已验收（2026-12-23）。** `codex/f13-sync-wizard` 基于 `origin/main@2d39067`（F12 合并后）交付：Coordinator 管理库 v4 `sync_tasks` 与持久化同步控制循环；`sync` 资源与 `syncs.save/test/start/pause/resume/calibrate/diagnose` 七个操作（AI 覆盖清单扩为 62 条可读项/39 条动作映射，14 资源、30 操作）；五步向导及字段级阻塞（连接只读预览、选表、方式预检、同名列自动映射/收窄/目标已有数据与账本检测、确认与固定插件摘要启动）；持久化进度与延迟（提交后精确全量行数/分片、目标 seq 与累计写入/删除、增量事务/变更/空闲批次、源位点、当前/最近非空延迟且空闲不累计）；安全批次边界暂停与续读恢复；校准 `--dry-run` 破坏性范围预览与一次性确认令牌，确认后新代次源重放与目标 `rebase` 对账；`syncs.diagnose` 与详情诊断（`binlog_gap`、结构变化、等待原因、最后有效位点与修复动作）；目标插件 `org.flowra.mysql.sink@0.2.0` 新增只读 `test` 与仅校准使用的 `rebase`；Studio 新增“同步”列表、五步向导与任务详情/校准预览/诊断/历史页面（Material You 令牌）。本地真实隔离双 MySQL 8.0.46（源/目标独立实例）+ Coordinator + Worker + CLI + Studio + Chromium 通过 `scripts/test_mysql_sync.py`（18 项检查含 `studio-e2e/f13.mjs`，生成三张截图）及 6 项新增 Rust 单测；工作区格式、严格 Clippy、165 项测试、F06a/F07 浏览器回归与 F10/F11/F12 回归通过；详见 [F13 实现与取证](f13.md)。代码提交 [`34c4270` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482) 的 Windows、Ubuntu 与 Studio（含双隔离 Docker MySQL 8.0 的 F13 脚本及真实浏览器）三个作业全部通过。F13 及此前全部验收只代表本地开发范围；F14 随即由 P00 暂停。

**P00 生产就绪专项审查完成并已验收（2026-12-23，本地文档验证与远端 CI 全部通过）。** 基线为包含 F13 闪烁修复的 `07140f8`，分支 `codex/p00-production-readiness`，整改排期提交 `0c3353c` 的[推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51261100208) Windows、Ubuntu、Studio 三作业全部通过。审查结论：F01–F13 尚不具备生产部署条件，存在跨主机回环硬编码、MySQL 连接地址/TLS 缺失、Python 每批子进程连接器、本地 SQLite/文件持久化、单表单 Worker、检查点未接入真实 CDC 链路、Coordinator 单点、资源仅记账、账本无回收、缺少生产可观测性与性能基线等阻塞/高风险项。P00 只修改规约、架构与排期，不改运行时源码；[P00 审查报告](p00.md)逐项记录源码证据、生产要求、整改任务与回退办法。自 P00 起：**F14 暂停，0.2 生产候选验收之前先完成整改任务 P01–P12；F14 仅在 P01–P11 全部验收且 P12 的生产性能、≥72 小时长稳、混沌恢复、备份恢复、安全与无 Python 检查全部通过后恢复**（详见 [F14 恢复条件](p00.md#5-f14-恢复条件与发布门槛)）。Python 仅保留为 F10–F13 历史本地原型，不进入生产路径、回退方案或生产验收；正式插件/连接器以 Rust 为默认和首选。

**P01a 已验收（2026-12-23，本地 Windows/WSL 与远端 CI 全部通过，仅宿主侧范围）。** `codex/p01-rust-plugin-runtime` 基于 `1c32cc0` 交付受信 Rust 常驻插件 SDK/宿主、Worker 独立 `native_policy` 授权、按作业分配的真实 CPU/内存/Linux cgroup v2 磁盘隔离、Windows Job Object 与 Linux reaper 进程树回收、有界多页读取、生产模式阻止历史 Python 包，以及宿主基准和隔离场景测试；本地 Windows/WSL 实测与原始数据见 [P01a 实现、取证与回退](p01.md) 与[验收摘要](evidence/p01/acceptance.json)。最终代码提交 `128b39b` 的[推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51279771016)与 [pull_request CI](https://github.com/dabaicai001/flowra/actions/runs/51279779739) Windows、Ubuntu（委派 cgroup v2 上 187 项测试含 Linux 隔离与 reaper）及 Studio 三作业全部通过；首轮 `772594b` 暴露的分区设备号测试问题已在 `128b39b` 修正并保留失败记录。P01a 只验宿主侧隔离/执行路径；真实 Rust MySQL 连接器、跨主机存储与 P01b 性能复验仍待后续任务，P01 父项未完成，F14 保持暂停。

**P02a 已验收（2026-12-23，适配器范围；P02 父项未完成）。** `codex/p02a-production-storage` 基于 `7329cbe`（含 P00、P01a）交付 `flowra-store`：PostgreSQL 版本化元数据（不可变计划、作业 generation、同步 revision、提交决议/清单摘要与 epoch 栅栏、幂等键、只追加审计、v2 内容寻址对象引用）及校验和/事务迁移与受控回退；S3 兼容不可变对象适配器（内容寻址与 schema 版本、SigV4、条件 PUT/分段 Complete、分段重试与 Abort、读取 SHA-256/长度/kind/schema 校验）和有界可重建本地缓存。通过隔离 PostgreSQL 16 + RustFS 与 rclone v1.76.1 两个真实 S3 兼容服务各 9/9 live 场景，并验证非法校验和/更新格式与 schema 拒绝、损坏与截断拒绝、部分上传中止与重试、重复请求幂等、多连接竞争和迁移回退；详见 [P02a 实现与取证](p02.md) 与[验收摘要](evidence/p02a/acceptance.json)。Windows 工作区检查 200 项通过、10 项忽略（9 项 live 由脚本显式执行 + 1 项原有忽略）；代码提交 `2aad608` 的[推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51295839735) `storage`、Windows、Ubuntu 与 Studio 四作业全部通过。P02a 未切换现有 Coordinator/Worker/同步运行时；P02b 需 P03 安全互连，P02 父项与 P12 未完成，F14 保持暂停，不授权发布。

**P02a 补充后端已验收（2026-12-23，同一适配器范围；P02 父项仍未完成）。** `codex/p02a-extra-backends` 基于 `a743203` 追加：`MetadataStore` 共享契约 + MySQL 8 适配器（二进制/ascii 标识列、事务/行锁/唯一约束、run fence 行锁、可重入 DDL 迁移与校验和/版本拒绝、审计原子性）；`flowra-blob` 框架内置轻量对象存储（单二进制节点 `flowra-blob-node`：SHA-256 内容寻址、临时文件 `sync_all` + 无覆盖硬链接原子发布、Bearer 令牌、可选 TLS 配置；`BlobClusterStore` 法定人数读写复制、损坏/缺失少数容错、低于法定人数失败关闭、失败写入不可读）；`HdfsObjectStore` WebHDFS 适配器（`_staging` 暂存 CREATE + 无覆盖原子 RENAME、307 跟随、OPEN 全量 SHA-256 校验、有界重试与冲突/损坏错误映射）。WSL Linux 真实隔离服务：MySQL 8.0.46 **5/5** 场景、Apache Hadoop 3.3.6（NameNode+DataNode）**2/2** 场景、三个真实 `flowra-blob-node` 进程 **2/2** 场景全部通过（`scripts/test_p02a_backends.py`）；原 PG+RustFS P02a live 9/9 回归通过；`flowra-store` 单元 22 项、`flowra-blob` 单元 4 项、WSL 工作区严格 Clippy 通过。代码提交 `263045b` 的[推送 CI run 51309199514](https://github.com/dabaicai001/flowra/actions/runs/51309199514) Windows、Ubuntu、Studio、`storage` 与新增 `storage-backends` 五作业全部通过。仍**未**切换现有运行时（P02b 需 P03），未做多主机 Blob 反熵/复制修复、Kerberos/TLS/凭证轮换、GC/备份恢复与性能门槛；详见 [补充后端合同与限制](p02.md) 与[补充验收摘要](evidence/p02a/backends-acceptance.json)。

**P02a 补充后端修复（2026-12-24，本地与远端 CI 验证）。** 分支 `codex/p02a-storage-recovery`（基线 `7df6f97`，代码提交 `c10d70b`）修复已复现缺陷：MySQL 中断迁移可重试/重连、迁移历史连续性与缺失 v1 记录拒绝、审计分页等待并发提交可见、非法列错误映射；HDFS `CREATE` 发送正文、重定向白名单、HTTPS + SPNEGO/可轮换 delegation token、简单认证仅限显式回环夹具；Flowra Blob 持久节点身份去重计票、自动巡检修复（仅读法定人数校验后修复，低于法定人数失败写入不扩散）、独立 GC 授权/退休权威与版本保留期防误删、配额/对象数/并发/单写者锁、重启恢复限额。本地 Windows 通过格式、严格 Clippy、bins/examples 构建与工作区 **214 通过/22 忽略**；WSL 真实服务 MySQL **6/6**、HDFS **2/2**、Blob **4/4**，真实 MIT KDC + HTTPS Hadoop 的 `hdfs_security --features kerberos` 两项通过（含票据接受、SPNEGO 写入/读取/幂等）。**仍未完成** P03 多主机 TLS/mTLS 与外部密钥轮换、HDFS HA/token 自动续期、P10 Blob 巡检/GC 退休权威接入运行时与备份恢复/72h 长稳、P11/P12 性能与混沌演练。代码提交 `c10d70b`（head `8d1e7e1`）的[推送 CI run 51488928055](https://github.com/dabaicai001/flowra/actions/runs/51488928055) Windows、Ubuntu、Studio、storage、storage-backends 五作业全部通过。证据见 [修复验收摘要](evidence/p02a/recovery-remediation.json)。

**P03 已验收（2026-12-24，本地隔离验证与远端 CI 全部通过）。** 分支 `codex/p03-secure-connectivity` 基于 `d0f9ac0` 交付显式 `mode` 与地址校验（默认 production，回环仅显式 development）、解除控制面/管理 API/Studio/Worker 直传回环硬编码；`flowra-security` 节点 PKI（签发、轮换、吊销、新旧 CA/叶信任宽限）和 AES-256-GCM 加密密钥库（令牌、数据库密码、PEM 私钥封存/轮换/导出，0600 与脱敏）；控制面 mTLS 身份 SAN/过期/错误 CA/吊销校验及每握手重载；管理 TLS 1.3 与令牌宽限轮换；Studio HTTPS/显式开发模式；MySQL 8 自定义 CA/服务器名校验、远端禁止明文和 `reconnect` 验证后替换连接池；管理目录只读 `security` 资源/`security.status`（AI 覆盖 65/43、15 资源/31 操作）。本地 Windows 全工作区通过（格式、严格 Clippy、bins/examples 构建与测试）；WSL Linux 三个非回环网络命名空间 `scripts/test_p03_multihost.py` 36 项检查通过（错误 CA/名称/身份/过期/吊销拒绝、令牌与证书轮换、Studio HTTPS、跨主机直传、私钥仅 0600 文件/封存导出与日志/配置无秘密）；真实 MySQL 8.0.46 TLS 与凭证轮换 `scripts/test_p03_mysql_tls.py` 1/1 通过。代码提交 `c386816` 的[推送 CI run 51504253793](https://github.com/dabaicai001/flowra/actions/runs/51504253793) Windows、Ubuntu、Studio、storage、storage-backends、security 六作业全部通过（首轮 `eb9834b` 的脚本缩进与 P02a ignored 过滤问题已修复并保留记录）。详见 [P03 实现、取证与边界](p03.md) 与[验收摘要](evidence/p03/acceptance.json)。**仍不是生产就绪**：命名空间/容器为单宿主机隔离夹具，节点 TLS 私钥仍由 0600 文件挂载、无 HSM/外部 Secret Manager 适配与在线 CRL/OCSP；P04/P05 Rust 连接器、P02b 切换、P06 检查点、P09/P11/P12 未完成；F14 暂停。下一步 P02b。

**P02b 已通过本地/真实验收与远端 CI（2026-12-24，远端 CI 七作业全部通过）。** 分支 `codex/p02b-shared-runtime` 基于 `924bca0`：`flowra-store` schema v3 新增 `RuntimeRecordsStore`（PG/MySQL 原子 CAS 记录批写、删除、前缀分页、受控迁移）；显式 `storage` 配置经加密 vault 读取元数据/S3 凭证，`flowra` 管理记录、调度作业、插件目录/制品、检查点决议/快照切到共享后端，本地对象缓存可清空重建；WSL 真实 PostgreSQL 16 + RustFS 脚本 `scripts/test_p02b_shared_storage.py` 用 1 Coordinator + 3 Worker 验证安装/作业/检查点、强制终止、清空全部本地缓存、`pg_dump` 到第二主库恢复并切换 Coordinator 后逐项一致、重放幂等、schema 99 拒绝，23 项检查通过；Windows 工作区格式、严格 Clippy、bins/examples 构建与 235 passed/25 ignored 通过；[推送 CI run 51527252071](https://github.com/dabaicai001/flowra/actions/runs/51527252071) 七作业全部通过，首轮 `cb07817` 的脚本在 CI 时序下未等 PostgreSQL TCP 就绪，已在 `307810f` 修复并重跑，不放宽断言。详见 [P02b 实现、证据与边界](p02b.md) 与[验收摘要](evidence/p02b/acceptance.json)。P02 父项完成但不代表生产就绪：真实多主机/高可用/备份长稳/性能仍归 P04–P12。下一步 P04。

**P04 实现与真实服务功能验证已提交（2026-12-24），性能门槛未完成，暂不标为已验收。** 分支 `codex/p04-rust-mysql-source` 基于 `71e59d4`，代码提交 `cf4ace9`：新增 `flowra-mysql-source` Rust 原生源连接器与 `org.flowra.mysql.source@1.0.0` 动态表单（`rust-source-v1`）；P03 加密 vault 凭据、远程 MySQL 8 TLS 自定义 CA/服务器名校验；一致快照按主键范围并行流式读取并直接写共享内容寻址对象，句柄清单以校验和存入共享元数据；原生 binlog 读取含事件逐字节核对/CRC32/轮转/断档/GTID/事务重组、DDL 跟踪、显式配额与按事务边界批次；`NativeSession::spawn_with_env` 只注入三个非秘密文件路径，宿主校验允许 native `snapshot`。基于 `f96e854` 的 [P04 复验](p04-validation.md) 在候选插件 `1.0.1` 中限制边界查询次数，复用已重置的 MySQL 连接和行缓冲，增加共享对象可见后中断、并发增删改恢复、1,000,001 行快照、256 MiB 单事务、65 个日志文件配额重试和 104,000 变更逐键复核，并单独记录与 F13 的本地热读对照。[持续新写专项](p04-pressure.md) 在单台 WSL2 完成一次 600 秒固定速率运行：2,401 笔事务、最高积压 179 笔、4 次断连后保留父位点并在 6.742 秒追平，PUT 正文峰值 131,423 字节、插件峰值 RSS 14,436 KiB。分支提交 `57602e9` 的[远端 CI run 51556421897](https://github.com/dabaicai001/flowra/actions/runs/51556421897) 八项作业全部通过（`p04` 重场景 7/7、20 秒冒烟 1/1）。生产参考拓扑的吞吐、跨主机故障切换仍需验证。项目功能全部完成后再统一做至少 72 小时的长稳与故障演练，P10/P12 继续要求这项证据。见 [P04 边界](p04.md)。P05/P06 不解锁生产验收，F14 暂停。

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

新增 F03a、F03b 和 F06a 三个各一周的调度任务，以及两周的 F05a 全产品 AI 操作入口，保留原任务编号。原 28 项工作的 75 周估算已冻结。

**优先看 W17 与生产就绪验收点。** P00 前原定 W33 的 0.2 验收点已冻结，改为在完成 P01–P12 后以真实多主机、生产性能、长稳和故障恢复证据验收。远期周次是容量预估：每个里程碑重新估算，未通过的任务顺延，更新受影响周次和原因。不要通过删减故障/性能验证赶进度。

**F02 后首次复估（2026-12-21）。** F01、F02 原计划占 W01–W03，实际均在 W01 验收。F03 已可启动。按剩余 12 周工作量从 W02 起算，0.1 最早预计 W13 验收。当时尚无持久化、资源隔离和页面联调的工时样本。F03、F03a 与 F03b 随后补上了本地 SQLite 任务记录、资源预留账本、优先级和分配算法，但仍没有操作系统级资源隔离和页面联调样本；周次与原估算暂不调整，保留 W14–W15 作为集成与故障回归余量，0.2 及以后暂不提前。

**新增全产品 AI 操作需求（2026-12-22）。** F05a 暂估两周，第一周建立能力目录、统一调用和本地生命周期接口，第二周补齐已有功能并核对权限、失败恢复和覆盖清单。F06 起顺延两周，0.1 最早预计 W15 验收，保留 W16–W17 作为集成与故障回归余量。后续每项功能的 AI 入口和验证计入对应任务，里程碑复估时核对工时。MCP 可适配同一接口，暂不单列工期。

**P00 生产优先复估（2026-12-23）。** P00 审查把生产基础整改插入 0.2，新增 P00–P12 共 13 项工作包；其中 P01–P12 按表中估时简单相加约 36–46 周（P01 3–4、P02 3–4、P03 2–3、P04 4–5、P05 3–4、P06 4–5、P07 4–5、P08 2、P09 3–4、P10 2–3、P11 3、P12 3–4；未扣除可并行部分，领取后按两周内子任务实测修正），且必须真实多主机环境与性能/长稳验证。原 0.2 W18–W33、0.3–1.0 W34–W75 全部为 P00 前旧估算，现已冻结失效，待各 P 任务实测后重新排期；F14 及后续 F15–F24 不得按旧周次自动放行。整改期间不领取 F14；P01–P12 完成后重估 0.3–1.0。

## 各版本共同验收条件

[AI 可查看和操作全部功能](ai-cli.md)适用于所有排期编号。F05a 汇总并补齐 F01 至 F05 的能力，F06 起每项交付同步维护清单和测试。每个里程碑对照页面、管理接口、本地控制台、运维工具和插件，分别验证同权限下可读项、可执行项均达到 100% 覆盖。记录遗漏项及阻塞原因，补齐前不得通过验收。

## Agent 如何领取和交接

1. 阅读 [AGENTS.md](../AGENTS.md)，查看任务记录及当前分支。用户指定任务时先核对依赖；未指定时选择编号最早、前置均已验收的任务。**生产优先阶段 P 任务优先于 F 任务，F14 已暂停不得领取；只有 P01–P11 验收且 P12 通过后，才按重估后的排期恢复 F14。**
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
| F14 · 暂停（原 W32–33 冻结） | P01–P12（原为 F13；由 P00 暂停） | 0.2 生产候选故障演练、运行手册和能力矩阵 | **仅在 P01–P11 全部验收且 P12 通过后恢复**：在独立多主机生产候选拓扑（跨主机 Coordinator/Worker、远程 TLS MySQL 8.0、PostgreSQL 与共享对象存储、Rust 连接器、无 Python）上复核整改结果，故障恢复/接管逐键对账无未解释差异；保存原始性能指标、恢复耗时、支持矩阵与已知限制。验收不授权发布。 |

F14 的旧范围（本地单机故障演练）已被 P06、P07、P09、P12 的生产验证吸收；恢复后的 F14 是 0.2 生产候选的最终独立用户验收，不再接受本地回环、SQLite、Python 连接器或模拟故障替代。恢复条件、源码风险清单与每项回退办法见 [P00 生产就绪专项审查](p00.md)。

<a id="p-remediation"></a>

## 生产就绪整改 · P00–P12（优先于 F14）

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
| P10 · 2–3 周 | P02b、P04、P05、P06 | 数据生命周期、配额与背压：源暂存/分片、快照、binlog、检查点、目标账本与历史配置保留期/配额；安全 GC/压缩/归档，保护活跃句柄与恢复点；空批/空闲轮询不无界增长；存储满背压诊断不丢未提交数据 | 持续增量+空闲轮询 ≥72h，存储/账本达稳态上界；GC 在崩溃/并发提交/暂停恢复中不删引用数据；配额耗尽阻止新提交并可诊断续传；压缩归档后历史恢复/审计符合窗口；空批不膨胀账本 | 可即时关闭 GC 保留软删除窗口；回收前备份清单/共识；误删从对象存储版本/备份恢复检查点；不回退到无界增长模式进入生产 |
| P11 · 3 周 | P02b、P03、P06、P09 | 生产可观测性、告警、备份恢复与运行手册：结构化日志按 job/revision/run/node 关联；吞吐/分位延迟/积压/背压/存储配额/资源/检查点与提交失败/选主指标导出；告警、仪表盘、健康探针；PG/对象存储/检查点备份校验与恢复演练；部署/升级/回滚/扩缩/故障手册与支持矩阵 | 真实监控栈下积压/断档/存储将满/资源超限/提交失败/选主切换触发告警并恢复；日志指标 trace 定位到任务/节点且无密钥；干净环境按手册恢复备份逐键核对并报告 RPO/RTO；升级失败回滚；监控故障不影响数据正确性 | 监控故障数据面继续且背压有界；配置版本化可回滚；多代备份校验，恢复失败保留现场与上一代；回滚随版本使用对应手册 |
| P12 · 3–4 周 | P01a、P01b、P02a、P02b、P03、P04、P05、P06、P07、P08、P09、P10、P11 | 生产验证、性能门禁与发布准入：参考多主机生产候选拓扑执行性能基准（对比 F13 Python 基线及各项门槛，预热+三轮稳态+饱和）、≥72h 长稳（持续写+大事务+并发 DDL+GC+页面流量）、混沌故障（杀源/目标/Worker/Coordinator、网络分区、存储故障、磁盘满、时钟偏移）、备份恢复与安全演练；关键性能/正确性检查接入可重复 CI/发布门禁 | P01–P11 证据齐备并独立复核；≥72h 无未解释差异、内存/磁盘/账本有界稳态；按故障分类自动恢复或安全停写，恢复后逐键一致；性能报告含吞吐/分位延迟/CPU/峰值内存/在途字节/背压/扩展效率并达门槛；进程树/依赖确认无 Python；支持矩阵/限制/手册完整。任一项失败即阻断 F14 与发布，只新增整改任务，不得删断言/放阈值 | 不通过不恢复 F14、不发布；保留上一稳定版本与基线，修复后从失败场景重跑并更新基线；基线与发布候选绑定，回滚同时恢复手册/监控配置 |

**领取顺序**　P01a、P02a、P03、P02b 已验收（P01a/P02a 为表列适配器/宿主范围；P03/P02b 验收范围见各自记录，仍需 P12 才构成生产就绪）；P02b 已通过本地/真实验收与远端 CI 七作业（见 [p02b](p02b.md)），P02 父项完成。P04 已提交实现与真实服务功能验证（`cf4ace9`，见 [p04](p04.md)），[本地热读对照](p04-validation.md) 尚不能证明生产参考环境 ≥5× 吞吐与资源门槛，**仍停留在 P04 性能与专项验收，不标为已验收，不领取 P05/P06**。P06 接通真实链路后，P01b 才能复验与 F13 同场景的性能。P01a/P02a/P03/P02b 的验收不关闭 [R14–R20](p00.md#复核追加风险与验收责任) 的后续责任。P12 收齐全部子项与专项证据后复核；F14 保持暂停。

## 0.3 至 1.0 · 滚动排期

以下为工作包。每个版本启动前按上一阶段实测将工作包拆为不超过两周的子任务，补充接口、环境、验收数据和责任人。

**P00 说明：** 下表周次均为 P00 前旧估算，随 F14 暂停一并冻结；待 P01–P12 验收后重新估算并更新。选举/租约/故障切换基线、生产监控/备份恢复/密钥轮换基线已分别前移到 P09、P11，下表 F22/F23 只保留更上层的多可用区/治理增强，避免重复交付。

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
| F24 · 周次冻结 | F23 | 全产品多版本长期压测、跨区域容量与故障报告、1.0 发行评估（0.2 生产候选 ≥72 小时验证在 P12） | 至少 72 小时以上全产品稳定性记录、完整对账、已知限制与发布建议；发布需另行授权 |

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
| F13 | 已验收（仅本地开发范围） | Codex / `codex/f13-sync-wizard` | [F13 实现与取证](f13.md)与[验收摘要](evidence/f13/acceptance.json)。基线 `2d39067`，依赖 F12。本地两个独立隔离 MySQL 8.0.46、真实 Coordinator/Worker/CLI/Studio 与 Chromium：`scripts/test_mysql_sync.py` 18 项检查覆盖向导阻塞与字段路径、全量对账、增量追平、延迟空闲语义、暂停恢复、日志断档诊断、校准范围预览/一次性令牌/重建基线、仅快照与真实浏览器；新增 6 项 Rust 单测，工作区 165 项测试、严格 Clippy、F06a/F07 与 F10/F11/F12 回归通过。[代码提交 `34c4270` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51243747482) Windows、Ubuntu、Studio 三作业全部通过。本地验收不代表生产就绪，见 P00。 | P00 生产就绪专项审查（已完成，见下行）；F14 已暂停 |
| P00 | 已验收 | DSH / `codex/p00-production-readiness` | [P00 审查与整改排期](p00.md)、[验收摘要](evidence/p00/acceptance.json)。基线 `07140f8`（F13 闪烁修复后）。只改文档：记录 R01–R13 源码证据与生产缺口，修订 [AGENTS](../AGENTS.md)、[架构](architecture.md)、排期、路线图、[插件契约](plugins.md) 与中英文 README；定义 P01–P12 的前置、验收、性能门槛与回退，暂停 F14 并明确恢复条件。本地 Markdown 链接/标题/源码行号/排期依赖与旧文档一致性检查通过；[提交 `0c3353c` 的推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51261100208) Windows、Ubuntu、Studio 三作业全部通过。未改运行时代码，未重跑性能/故障/长稳测试，这些属于 P01–P12；P00 验收不授权发布。 | P01a 已验收（仅宿主侧）；P02a、P03 可独立推进 |
| P01a | 已验收（仅宿主侧，P01 父项未完成） | Codex / `codex/p01-rust-plugin-runtime` | [实现、复测与回退](p01.md)、[验收摘要](evidence/p01/acceptance.json)。R03、R04、R13、R14、R20。本地 Windows（184 项）与 WSL Linux cgroup v2（187 项、Linux Clippy）通过；覆盖独立授权、常驻复用、CPU/内存/磁盘配额（整盘设备）、邻居压力、超时/取消/崩溃/Worker 强杀清理与宿主基准；原始数据见 `docs/evidence/p01/`。最终代码提交 `128b39b` 的[推送 CI](https://github.com/dabaicai001/flowra/actions/runs/51279771016)与 [PR CI](https://github.com/dabaicai001/flowra/actions/runs/51279779739) Windows/Ubuntu/Studio 三作业全部通过；首轮 `772594b` 的分区设备号测试失败已修正并保留记录。 | P02a、P03 可独立推进；P06 后复验 P01b；P01/P02 父项等各自子项；F14 暂停，无发布授权。 |
| P02a | 已验收（适配器范围；P02 父项未完成） | DSH / `codex/p02a-production-storage` | [实现、取证与回退](p02.md)、[验收摘要](evidence/p02a/acceptance.json)。基线 `7329cbe`，R05 及 R06/R07/R08/R10/R11/R19 共享存储契约。`flowra-store` 交付 PostgreSQL 元数据（plans/jobs/sync/commit/idempotency/audit、schema v1→v2 对象引用、迁移校验和与回滚）、S3 兼容内容寻址不可变对象（SigV4、条件 PUT、分段上传重试/Abort、完整性/版本拒绝）与有界可重建缓存。Windows：格式、严格 Clippy、bins/examples 构建、workspace **200 通过/10 忽略**（9 live 由脚本显式执行 + 1 原有忽略）；WSL Linux：`flowra-store` 16 单测与严格 Clippy 通过；`scripts/test_p02a_storage.py` 在一次性 PostgreSQL 16 上对 **RustFS 与 rclone v1.76.1 两个真实 S3 兼容实现各 9/9 场景通过**（部分上传/重试/Abort、损坏/截断/版本拒绝、缓存重建、元数据并发/CAS/迁移回退/篡改拒绝）。代码提交 `2aad608` 的[推送 CI run 51295839735](https://github.com/dabaicai001/flowra/actions/runs/51295839735) `storage`、Windows、Ubuntu、Studio 四作业全部通过。未切换现有运行时（P02b 需 P03）、未做多主机 TLS/备份恢复/GC/性能。 | P03 可独立推进；P02b 需要 P03，P02 父项待 P02b；F14 暂停，无发布授权。 |
| P02a 补充后端 | 已验收（适配器/内置 Blob 范围；P02 父项未完成） | DSH / `codex/p02a-extra-backends` | [实现、取证与回退](p02.md)、[补充验收摘要](evidence/p02a/backends-acceptance.json)。基线 `a743203`。MySQL 8 元数据适配器（5 项 live：CRUD/CAS/幂等/审计、提交决议与栅栏/审计回滚、幂等生命周期与恢复、迁移回退/校验和/版本篡改拒绝、多连接竞争）；Flowra 内置 Blob 节点/集群客户端（2 项 live：三节点法定人数、停节点/重启/损坏容错/失败关闭/故障后重试/全重启持久化；认证/schema/未完成上传不发布/单活写失败）；HDFS WebHDFS 适配器（2 项 live：内容寻址/原子发布/并发幂等/暂存遗留不可见/外部篡改拒绝；故障代理下 OPEN 503 重试、暂存 CREATE 响应丢失不发布可重试、RENAME 响应丢失识别 `AlreadyPresent`）。WSL 真实服务 MySQL 8.0.46、apache/hadoop:3.3.6、三节点 `flowra-blob-node` 全部通过；原 PG+RustFS 9/9 回归通过；工作区严格 Clippy 通过。代码提交 `263045b` 的[推送 CI run 51309199514](https://github.com/dabaicai001/flowra/actions/runs/51309199514) Windows、Ubuntu、Studio、storage、storage-backends 五作业全部通过。未做运行时切换、Blob 自动反熵/GC、Kerberos/TLS 生产策略、多主机故障切换/备份恢复/性能门槛。2026-12-24 修复提交 `c10d70b`（分支 `codex/p02a-storage-recovery`）补齐上述适配器缺陷并通过本地真实服务验证（MySQL 6/6、HDFS 2/2、Blob 4/4、Kerberos+HTTPS Hadoop 2 项），推送 CI run 51488928055 五作业全部通过，详见 [修复验收摘要](evidence/p02a/recovery-remediation.json)。 | P03 可独立推进；P02b 需要 P03，P02 父项待 P02b；F14 暂停，无发布授权。 |
| P03 | 已验收（本地隔离与远端 CI；安全/凭证基础范围） | DSH / `codex/p03-secure-connectivity` | [P03 实现、取证与边界](p03.md)、[验收摘要](evidence/p03/acceptance.json)。基线 `d0f9ac0`，代码提交 `c386816`。新增 `flowra-security` (PKI/加密 vault/CLI)、显式部署模式与地址校验、控制/管理/Studio/数据面 TLS 与身份校验、MySQL 自定义 CA/服务器名与 `reconnect`；Windows 工作区测试/格式/严格 Clippy/构建、WSL 三命名空间 **36** 项、真实 MySQL TLS 凭证轮换 **1/1** 通过；管理 `security` 资源/`security.status` 与 AI 覆盖 65/43。[推送 CI run 51504253793](https://github.com/dabaicai001/flowra/actions/runs/51504253793) Windows、Ubuntu、Studio、storage、storage-backends、security 六作业全部通过；首轮 `eb9834b` 的测试脚本问题已修复（run 51503004177 保留失败记录）。限制/回退见 p03.md（HSM/外部 Secret Manager/CRL、连接器、真实多机、性能/长稳/备份仍归后续）。 | P02b 已交付（见下一行）；P04/P05 可推进；P06/P09/P11/P12 未完成，F14 暂停，无发布授权。 |
| P02b | 已验收（本地/真实验收与远端 CI 七作业通过；共享存储运行时范围） | DSH / `codex/p02b-shared-runtime` | [P02b 实现、证据与边界](p02b.md)、[验收摘要](evidence/p02b/acceptance.json)。基线 `924bca0`。`flowra-store` schema v3 共享运行时记录（PG/MySQL 原子 CAS 批写/删除/前缀分页/迁移回退）；显式 `storage` 配置使用 vault 凭证、有界 S3 缓存，切换管理/调度作业/插件目录与制品/检查点决议与快照；Windows 235 passed/25 ignored、格式、严格 Clippy、构建通过；WSL 真实 PostgreSQL 16 + RustFS，1 Coordinator + 3 Worker，安装/作业/检查点/强制终止/清本地缓存/主库 dump 恢复到第二实例/新 Coordinator 核对、幂等重放、schema 99 拒绝共 **23** 项检查通过；`runtime_records_live` PG+MySQL **2** 通过，P02a metadata 6、MySQL live 6 回归通过。未做真实多主机、自动 HA、Runtime MySQL 端到端、性能/长稳/GC/备份演练（P09–P12）。代码提交 `307810f` 的[推送 CI run 51527252071](https://github.com/dabaicai001/flowra/actions/runs/51527252071) Windows、Ubuntu、Studio、storage、storage-backends、security 与新增 p02b 七作业全部通过；首轮脚本在 CI 未等 TCP 就绪的问题已修复并保留记录。 | P04 可领取（下一项），P05/P06 按依赖推进；F14 暂停，无发布授权。 |
| P04 | 实现、真实服务功能与单机 10 分钟背压专项通过；生产性能门槛待补，**未验收** | DSH / `codex/p04-source-backpressure` | [P04 实现、验证与边界](p04.md)、[验收摘要](evidence/p04/acceptance.json)。基线 `71e59d4`，代码提交 `cf4ace9`。新增 `flowra-mysql-source` Rust 原生源、`org.flowra.mysql.source@1.0.0` 表单、vault 非秘密 profile 环境、共享 S3 对象分片/共享元数据校验句柄、原生 binlog 事务/GTID/断档/DDL/显式配额与 `NativeSession::spawn_with_env`。[规模与性能复验](p04-validation.md) 记录 R11、R13 的 `1.0.1` 候选结果。[10 分钟新写与背压](p04-pressure.md) 仅限单机源端：600 秒、2,401 笔事务、4 次断连重试成功、最高积压 179 笔、6.742 秒追平，PUT 正文峰值 131,423 字节、插件峰值 RSS 14,436 KiB。分支提交 `57602e9` 的[远端 CI run 51556421897](https://github.com/dabaicai001/flowra/actions/runs/51556421897) 八作业全部通过（`p04` 重场景 7/7、20 秒冒烟 1/1）。仍需多主机性能、源故障切换、存储容灾、GC 和综合长稳验证。`follow_seconds>0` 显式拒绝，源 MySQL 与元数据须分离，宿主 60s 超时未解。 | 继续 P04 性能与故障补证，P05/P06 未解锁，F14 暂停，无发布授权。 |
