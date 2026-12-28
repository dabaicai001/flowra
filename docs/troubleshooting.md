# Flowra 0.1 排障手册

[P11](p11.md) 先核对采样时间、当前主和 Worker 注册，关联任务、修订、运行、作业及检查点。遇到 `service_unavailable` 保留原响应、节点进程状态、租约退出原因、数据库等待及宿主 I/O 压力。不明提交保持停写，禁止重发未核对的变更。`FlowraLogGap` 须找回连续日志或授权校准。压力复验和阻塞记录见 [P12](p12.md)。

[P10 排障与回退](p10.md) 中，`staging_quota_exceeded` 或 `snapshot_quota_exceeded` 要先查用量、活动恢复点、GC 失败和存储余量。扩容或等待安全回收后按原位点重试。`snapshot_lock_timeout` 时检查旧 SELECT 和长事务，等待释放。`sync_revision_conflict` 时重新读取范围并预览，`outputs_pending` 时按原决议完成确认。禁止清账本、删除对象或跳过位点。

## 活跃源日志提前结束

原生 MySQL 源报 `binlog_gap` 时先保留父句柄、最后已提交文件和偏移、错误时间及目标账本。由源库管理员核对实例 UUID、`SHOW MASTER STATUS`、`SHOW BINARY LOGS`、清理与切主记录。目录存在不能证明中间事件完整。1.1.1 只在干净的事务边界对提前 EOF 做一次同位置复读。持续 EOF、缺口、异常事件或校验错误均停写。连接驱动错误单独报告 `mysql_error`。检查服务可达性、TLS 和连接数，不要改位点、删除账本或开启无限重试。按[处置步骤](p09.md#r21)核对原位点与目标副作用后恢复。

## PostgreSQL 候选协调者没有接管

先检查进程日志和当前主的 `process.health`。出现 `coordinator_standby` 时，候选尚未取得写权，不对外监听。主节点正常工作时，备用端口连接失败符合预期。

- `identity_mismatch` 或 `certificate_revoked` 表示候选控制证书的节点 ID、角色或吊销状态错误。核对 `node_id`、节点清单和 Worker 配置的 `server_id`。修复时为该节点签发自己的证书，保持身份检查开启。
- `cannot open credential` 时按配置文件所在目录解析控制、管理的 CA、证书和密钥引用，检查运行账户读取权限。修复挂载后逐个重启候选并观察待命事件，确认原主任期和在线 Worker 数不变。
- 出现 `coordinator_lease_lost` 或竞选超时时，检查主库可写性、同步复制等待和连接质量。若提升了备库，核对同步等待名单不会指向它自己。不要清空租约行或手工跳过检查点。按 [P09](p09.md) 恢复唯一写主并核对目标账本。

## 原生作业被 Worker 拒绝

读取 `syncs.diagnose` 和子作业。遇到 `stale_assignment` 或 `stale_sync_assignment` 时核对运行 ID、分配代次、节点会话、同步尝试与检查点。遇到 `stale_generation` 时，目标 MySQL 的 `_flowra_sink_fences` 已推进到更新代次/尝试，旧进程的 `apply`/`rebase` 不会写入目标行或账本；`sink_fence_owner_mismatch` 表示另一同步 ID 试图接管同一目标表，应停写并核对目标账本、同步记录与栅栏所有者，不要删除栅栏表绕过。遇到 `assignment_unavailable` 或 `invalid_assignment` 时检查共享元数据可用性与记录版本。失租或 `assignment_expired` 后确认旧进程已停止，核对目标账本。仅在修复后通过 Studio 或 `syncs.resume` 按原决议重试，核对相同清单摘要和目标可见行。禁止删除决议、栅栏行或用校准跳过待确认输出。详见 [P06d](p06d.md)、[P06e](p06e.md)。

[P01a 故障定位](p01.md)（已通过本地与远端 CI 验收，仅宿主侧）包括原生授权、配额与会话错误。先核对节点能力和策略，缺少硬隔离必须修复环境，不可关闭限制。

[项目首页](../README.md) · [部署与运行手册](deployment.md) · [开发排期](development-plan.md) · [F07 验收记录](f07.md) · [AI CLI](ai-cli.md)

本手册面向 Flowra 0.1 本地开发部署（F01–F07）。排障时先保留现场：**不要删除或覆盖 `jobs.sqlite`、`management.sqlite`、`plugins/`、令牌或证书**；先确认症状属于哪一层，再用只读健康命令核对状态。仅开发/验收环境可使用本手册命令，不要把真实数据或凭证用于复现。

> **P00 生产就绪专项审查（2026-12-23）：** 本手册仅覆盖本地开发部署与 F10–F13 的本地同步排障，不构成生产运行手册；F14 已暂停。生产路径的故障恢复、告警、备份恢复与运行手册由 P11/P12 交付，差距见 [P00 审查报告](p00.md)。

## 1. 一次收集最小现场

```sh
flowra --config run/cluster/coordinator.json config validate --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/coordinator.json invoke process.health --json
flowra --config run/cluster/coordinator.json resources list node --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json resources list plugin --json
flowra --config run/cluster/coordinator.json resources get job JOB_ID --json
flowra --config run/cluster/coordinator.json resources list operation --limit 50 --json
flowra --config run/cluster/coordinator.json events list --limit 50 --json
```

CLI 失败时标准输出仍是单个 JSON；把 `error.code/kind/retryable/path/details` 与退出码一起看。`--json` 可放在任意位置，退出码约定：0 成功（含合法 `Pending`）、2 输入/配置错误、3 无权限或确认问题、4 离线/超时/不可用、1 其他失败（冲突/不存在/存储）。原始进程日志/控制台事件走标准输出，CLI 日志走标准错误；**不要粘贴令牌、私钥、业务原文或完整运行目录**。上报时只保留脱敏错误码、时间、角色、节点 ID 与必要日志摘要。

## 2. 先判断哪一层不可用

| 现象 | 先查 | 常见原因 / 下一步 |
| --- | --- | --- |
| 可执行文件直接退出，输出 `{"event":"error",...}` | 进程标准错误里的 `reason`、配置合法性 | 见第 3 节。配置解析失败不回退默认值；修好再重启 |
| CLI 返回退出码 4、`error.code=service_unavailable` | `error.details.nodeId/role/discovery`；对应进程是否仍活着；发现文件是否存在且属于当前进程 | 进程未启动/已退出、管理段未配置、`--config` 指错文件、崩溃留下过期发现文件或端口被其他程序占用。详见第 5 节 |
| CLI 正常，但 `resources list node` 缺少某 Worker | 该 Worker 进程日志与 `resources list process` 中 `health.registered`、`last_control_error` | 启动参数/证书/ID/协议或租约问题，见第 4 节 |
| Worker 在线，作业一直 `Pending` | `state/reason/blocked/assignments`、`jobs.queue`、Worker `execution.free/reserved` | 调度约束或资源不足，按第 6 节等待原因处理；不要绕过调度改库 |
| 插件已安装但预览/插件作业等待或失败 | `resources list node` 的 `resources.plugins` 摘要、作业 `plugin/error`、目录列表 | Worker 快照尚未 `reload`、版本/摘要不匹配、字段错误或产物损坏，见第 7 节 |
| 浏览器显示“Studio 离线”或错误横幅 | Studio 进程/Port、`GET /api/v1/studio`、Coordinator 管理 API | Studio 可独立存活；Coordinator 离线时页面只展示错误和重试，见第 8 节 |
| 直传作业不 Running 或指标空 | 进程内 `exchange.error`、节点交换对端/端口、`exchangePeers` | 见第 9 节；先取消作业再改配置，不热改证书 |

## 3. 启动、配置与端口错误

先运行 `flowra --config <对应配置> config validate --json`（完全离线，不连接服务）。合法时退出 0，`result.valid=true` 并给出 `config.nodeId/role/controlConfigured/managementConfigured`；非法时退出 2，`error.code=invalid_config`。`management_not_configured` 说明配置缺少 `management` 段，只可做本地校验。

| 错误 / 现象 | 含义与处置 |
| --- | --- |
| `config_not_found` / `cannot read config file` | `--config` 路径错误或相对当前目录不存在；改用绝对路径 |
| `invalid config at line X, column Y (check role, node_id, max_pending and control)` | JSON 语法错、未知字段、类型不符或显式 `null`。配置 ≤16 KiB，未知字段被拒；定位行列并修正，不靠删字段猜 |
| `config role does not match executable` | 拿 `flowra-worker` 读了 `coordinator.json`，或反之。使用各自身份的配置 |
| `invalid node_id: expected 1-64 ASCII letters, digits, '.', '_' or '-'` | `node_id` 不满足规则；同时检查 `control.workers` 与证书绑定 ID |
| `max_pending must be in 1..=65536` / `max_pending is coordinator-only` | 仅 Coordinator 可设排队上限；Worker 删除该字段 |
| `invalid control.address` / `invalid management.address` / production loopback/tls 相关启动失败 | 配置默认 `mode:"production"`，要求非回环具体地址、明确端口、TLS 凭据与撤销状态；跨主机修复地址/证书/CA/vault，不能改回回环降级。仅在隔离开发时显式设 `mode:"development"` 并使用回环地址。见 [P03](p03.md) 与[部署手册](deployment.md) |
| `worker needs a nonzero port and no worker allowlist` / `control bind failed` | Worker 的 `control.address` 必须是 Coordinator 已监听的非零端口；Coordinator 端口冲突时更换 `coordinator.control.address` 并同步改所有 Worker 的 `control.address` |
| `resources are worker-only` / `invalid worker resources or job_store` / `worker resources invalid` | 只有 Worker 有 `resources`；槽位 1–8、CPU/内存为正、能力/标签/池名合法。Coordinator 不写 `resources` 或 `exchange` |
| `plugins requires a directory` / `plugins require resources` / `plugins require plugin capability` | `control.plugins` 必须是目录而非 `:memory:`/空；Worker 同时要有 `resources` 与 `plugin` 能力；确保 Coordinator 和 Worker 就目录解析到同一实际路径 |
| `management.identities needs at least one admin`、`token for identity X is invalid`、`cannot open token file for identity X` | 至少一个 admin；令牌文件是 ≤4 KiB 普通文件（非符号链接），内容为 16–256 个 ASCII 图形字符，不含引号/反斜杠。检查路径相对配置目录与权限 |
| `management.store requires a file`、`management.confirmationTtlMs must be in 10..=3600000` | 管理存储用文件路径与 `jobs.sqlite` 分开；确认 TTL 在范围内 |
| `flowra-studio` 启动或证书校验失败 | `bind_failed` 检查端口和权限。开发用 `--development --listen 127.0.0.1:<空闲端口>`。生产用具体非回环监听和 `--tls-cert`、`--tls-key`、`--tls-ca`、`--browser-identities`。403 先查[证书指纹与角色](p12c.md)，代理失败核对 `management.tls` 和发现文件。禁止恢复共享管理员身份。 |
| `native_not_authorized`、`native_authorization_revoked` 或生产插件无候选 | 核对 Worker 的[签名、授权摘要和依赖](p12c.md)，检查目录权限与磁盘设备。恢复前查待确认决议和外部副作用，重新加载可信配置，禁止自动信任目录。 |
| 进程 `started` 事件没有 `control_address` 或没有管理监听 | 检查对应配置是否省略了 `control`/`management`；0.1 正常完整部署二者均应配置。忽略 `control` 会回到 F01 无调度模式（见第 6 节 `dispatch_unavailable`） |
| 第二天启动全部 TLS 失败 | 开发证书只有一天有效期（生成时 `now-60s` 到 `now+24h`）。停集群并备份后重新生成隔离目录，不能只换单边文件 |
| `cannot open storage encrypted vault` / `missing or invalid storage secret` / `shared storage requires an external vault key file` | P02b 共享存储启动失败：检查 `storage.vault`、`storage.vault_key_file`（或 `FLOWRA_STORAGE_VAULT_KEY_FILE`）相对配置目录的路径和 0600 权限，并确认 vault 中有 `*_secret` 引用的条目；不要把密码写进配置作为修复 |
| `shared metadata schema is behind v3` / `shared metadata schema is newer than this runtime` | 共享元数据库 schema 迁移问题：停写并用受控迁移升级旧库；更高版本必须保持停写，升级兼容运行时或恢复匹配备份，禁止手改版本号或降级猜测 |
| `production shared metadata requires TLS verification` / `MySQL TLS requires caCert and serverName` / `production object storage requires HTTPS` | Production `storage` 配置必须启用数据库 TLS/CA/主机名校验与 HTTPS S3 endpoint；开发隔离夹具的明文选项不能带入生产。检查证书/主机名/地址，不能降级 |
| 清空本地缓存后读不到插件或快照 | 权威副本应在共享 S3/数据库；确认 `storage.metadata` 与 `storage.objects` 指向同一集群，查对象存储可达性/权限和 `storage.cache_dir`，清空本地 `plugin-cache`/`storage-cache`/`checkpoint-cache` 只触发重建，不能改回本地目录做权威存储。详见 [P02b](p02b.md) |

配置修改只在重启对应进程后生效；静态 `resources`、证书和 `control.plugins` 不是热配置。不要同时编辑运行中的 SQLite 或手改节点身份来绕过约束。

## 4. Worker 注册、心跳与重连

以 Coordinator 的 `resources list node`（或 `invoke process.health`）看在线节点；以 Worker 自己的 `flowra --config worker-a.json resources list node --json` 看 `lease` 和 `execution`。Worker 退出或失联后，Coordinator 在租约到期（约 3 秒）后移除节点；正常 `reload`、重启或断线重连通常得到新 `session`，下一次心跳 `seq` 重新增长。客户端应看当前快照而不是缓存旧 session。

| Worker `health.registered=false` 时 `last_control_error` | 排查 |
| --- | --- |
| `connect_failed` | Coordinator 未监听/`control.address` 写错或端口无进程；先查 Coordinator `started` 事件中的 `control_address` |
| `tls_rejected` | CA/服务端名称/有效期/用途不匹配：Coordinator 服务名 `localhost`；Worker 证书由同一套生成器签发且用途适合；过期重新生成整套凭据 |
| `identity_mismatch` | `node_id` 与 `coordinator.control.workers` 里该证书的绑定 ID 不一致，或拿错证书文件 |
| `already_online` | 同一 `node_id` 已有健康会话（重复启动同配置）。先停重复进程；不要让两个进程共用 ID/证书 |
| `incompatible_version` / `registration_failed` | 混用了不同协议版本/构建的 Coordinator 与 Worker，或帧不符合当前协议；全部进程换用同一版本并核对配置 |
| `expired` / `invalid_heartbeat` / `invalid_ack` / `timeout` | 心跳/确认丢失、进程暂停或会话被替换。查机器阻塞与网络；重启该 Worker，让它用新 session 重新注册。旧 session/旧代次不会继续有效 |
| `disconnected` / `reload_requested` | 常见于 `reload` 或主动断开后过渡期；等待几秒确认是否重新出现并更新插件摘要。若一直不恢复，按上表查后续实际错误 |

Coordinator 的 `health.last_control_error` 只保留最近一次控制错误摘要；`workers` 是当前在线租约。`reload` 由管理员在目标 Worker 上调用 `invoke process.reload` 或控制台 `reload`，**只影响该 Worker**；不要用重启 Coordinator 来刷新插件目录。

## 5. 管理 API、身份与幂等

- **`service_unavailable`（退出 4，`retryable=true`）**：对应进程离线或发现文件缺失/过期。`error.details` 含 `nodeId/role/discovery`。先确认进程还在运行（看终端/日志），再用生成时的 `--config` 绝对路径；每个进程有自己的 `<node_id>.management.json`。如果进程已死而文件残留，确认没有同 ID 新进程后移除陈旧发现文件并重启；**不要手动伪造发现文件**。若 `error.code=management_not_configured`，给该进程配置 `management` 段。
- **`timeout`（退出 4）**：服务在 `--timeout-ms`（1–600000，默认 10000）内未响应。检查进程是否卡顿/资源耗尽；可临时增大超时定位，但不能把超时当成功或自动重复非幂等写。响应丢失后使用**原 `--request-id`** 重试，服务端会重放原结果（`replayed:true`、同 `executionId`/`runId`）；同键不同内容返回 `request_conflict`（退出 1），换新键才能表达新操作。
- **`unauthorized`（原始管理协议）**：令牌错误或缺失；核对 `--identity` 名称、`management.identities` 配置和令牌文件，不改写正常令牌。CLI 报告 `unknown_identity`（退出 2）时是配置里没有该身份名。
- **`permission_denied`（退出 3）**：`viewer` 不能执行任何写操作（安装/启停插件、重载/关闭、提交/取消/预览、草稿保存）；这是服务端权限执行，不是按钮故障。用合法 admin 身份，或保持只读查看。不要在页面/SDK 侧绕过重试。
- **`confirmation_required` / `confirmation_invalid` / `confirmation_expired`（退出 3）**：`process.shutdown` 必须先用 `--dry-run` 取得绑定身份、输入、操作且未过期的令牌，再用 `--confirm TOKEN`；同输入但身份/操作不符、重复消耗、过期都失败。默认 TTL 60 秒。确认令牌与幂等 `requestId` 分开：确认只在首次真执行前消费，重放同 requestId 不要求再确认；`operations status` 不会返回令牌原文。
- **`unknown_resource_type` / `unknown_filter` / `resource_not_found`**：分别查 `capabilities` 的资源/过滤键、`resources list` 的稳定 ID；已取消/已结束任务仍在作业记录中；未创建成功的提交本来就不会有作业。
- **`draft_conflict`（退出 1）**：草稿已被另一会话更新，`expectedRevision` 过期。Studio 会显示“重新加载草稿”；先读回最新修订再合并保存，不要绕过版本覆盖。`request_conflict` 是同一请求键不同内容；换新键。
- **审计里看不到失败的写操作**：先确认调用到了服务端（离线/身份解析错误在客户端发生，不产生服务端事件）；成功/失败的操作记录和审计分别查 `resources list operation` 与 `events list`。`viewer` 被拒会在 `events` 留下 `outcome=denied`、`detail=permission_denied`；重放是 `replayed`；干跑是 `dry_run`。

## 6. 调度等待、资源与不回退规则

提交后先读 `resources get job <id>` 或 `runs status --run-id <run_id>` 的 `state`、`reason`、`blocked`、`assignments`、`perUnit`、`algorithm`、`priority/effectivePriority`、`plugin`；待排队列表用 `invoke jobs.queue`（每页最多 25，游标为不透明偏移字符串，空/非法游标返回 `invalid_cursor`）。合法等待不是失败，不要重复提交新作业绕过资源约束。

| `reason`（或 fallback） | 说明与处理 |
| --- | --- |
| `no_available_worker` | 当前没有在线 Worker；或旧式无控制连接模式根本没有调度器。启动/恢复 Worker，或检查配置 |
| `dispatch_unavailable` | Coordinator 没有调度器（省略 `control`/`job_store` 的 F01 兼容模式），或对 Worker 请求了仅 Coordinator 的执行操作。完整 0.1 部署需 Coordinator 配置 `control` + `job_store` + `plugins` |
| `pool_unavailable` | 有在线 Worker，但不在作业指定 `pool`。核对 `resources.pool` 与作业 `pool` |
| `placement_unavailable` | `placement.mode=required` 的名单内没有在线节点。严格模式不会改用名单外节点；恢复指定 Worker 或显式调整该作业策略（新提交/受控版本） |
| `capability_unavailable` | 范围内节点缺作业所需 `capabilities`（`probe`/`alpha`/`beta`/`exchange`/`plugin` 等）；核对 Worker 配置能力与作业 `capability` |
| `labels_unavailable` | `placement.labels` 是硬过滤，所有键值必须同时匹配在线节点；核对节点标签与作业标签（例如 `zone=west` 只命中 `worker-b`） |
| `plugin_unavailable` | 没有在线且注册了固定 `plugin.id@version + digest` 的 Worker。安装正确版本、使插件启用、让对应 Worker 执行 `reload`/重启；已固定摘要的作业不会因另一版本存在而放行，也不会自动升级 |
| `exchange_peer_unavailable` | 没有满足池/标签/资源且可用的交换对端；检查两个 Worker 的 `exchange.peers`、数据证书用途、端口和 `exchangePeers` |
| `insufficient_resources` | 当前没有单个节点能容纳整个执行单元或整组。读 `blocked.required` 与 `blocked.nodes[].free/short`：`short` 列出缺的 `slots`/`cpuMillis`/`memoryMiB`。等运行作业释放或调整资源/范围；CPU/内存是**预留账本**，不是 OS 计量，也不能用实际 RSS 小于预留来要求超配 |
| `queue_full` | 待处理/活动作业到达 Coordinator 的 `max_pending`（默认 1024）上限。取消不需要的等待作业；维护窗口可调大 `max_pending` 并重启 Coordinator，但先确认资源与观测能力，不能靠队列满伪造成功 |
| fallback `preferred_unavailable` / `preferred_insufficient_resources` | 不是等待失败：`placement.mode=preferred` 已按策略使用同池备选节点，`assignments[].worker` 与 `fallback` 记录了原因。首选节点恢复后正在运行的任务不会无提示迁移/抢占 |
| `algorithm_invalid_result` / `unsupported_algorithm` | 算法版本不受支持（0.1 仅 `balanced/spread/pack/round_robin` 的版本 `1`），或算法返回非法节点。提交/校验直接拒绝；旧作业记录不会静默切默认算法，需使用受支持版本的新作业 |

优先级规则补充：新提交的 `critical` 不会抢占已 Running 的任务，只影响下一份释放出的资源；`priority` 与 `effectivePriority` 同时显示。等待每累计 30 分钟自动提一级（最多 `high`），`waitedMs` 随作业保存；轮询 `jobs.queue` 可观察。高优先级持续到达时等待提级不保证固定时延，应扩容或释放容量。

若任务一直 `Pending` 且原有 Worker 已离线：看 `previous`（旧分配）与 `generation/rejected` 仅说明恢复/重排事实；严格模式等待原范围重新合格，不会占用空闲但不在范围内的节点。失败/取消后再观察 Worker 自读 `execution.free/reserved/tasks` 与 `starts/pluginRuns`，确认槽位归还；不要仅以作业状态断言资源已释放。

## 7. 插件、目录、预览与数据

| 现象 | 检查与处置 |
| --- | --- |
| 已安装插件，但作业/页面等待 `plugin_unavailable` | `resources list node` 的 `resources.plugins` 是否含精确 `id@version` 与 `digest`。新安装/启用不会自动进入运行中 Worker 快照：对相关 Worker 调 `process.reload` 或控制台 `reload`，等待重新注册；`synthetic` 数据源是 `org.flowra.example.synthetic@0.1.0`，转换插件是 `org.flowra.example.normalize@0.1.0`/`0.2.0` |
| 安装报错（`invalid_manifest`、`missing_manifest`、`missing_schema`、`missing_artifact`、`invalid_package`、`package_too_large`、`unsafe_package_entry` 等） | 确认传入的是插件目录或合法 `.tar`，不是随便的目录/单文件；检查 `plugin.toml`、`schema.json`、`plugin.wasm` 是否齐全、路径在 Coordinator 工作目录可解析且布局安全；重启不修复不合法的包 |
| `unknown_field` / `required_field` / `invalid_type` / `unknown_column`，带 `error.path` | 输入不符合 `form.fields` 或示例输入列。`unknown_field` 通常是 `/config/<key>`（例如 `/config/extra`）；无效列通常指向 `/input/records/<i>/<column>`（例如 `/input/records/0/name`）。修正配置或补上样本列后重新校验，不丢弃原始未声明字段时页面/API 会保留并报错 |
| `preview_limit_exceeded`、`path=/input/records` | `jobs.preview` 的 `transform` 输入记录数超过 100；减少样本或改用正式插件作业（受同样燃料/响应大小边界约束） |
| 预览提交后 `Failed` 且 `error` 有 `plugin_error`/稳定码 | 查作业 `error.code/path/retryable` 与 Worker 目录：可能配置校验、缺失/损坏产物摘要、WASM 燃料/内存或 32 KiB 结果上限。`artifact_digest_mismatch`/`artifact_mismatch`/`missing_artifact` 不是重试可修复的；恢复正确启用产物/匹配版本，或新建已修正配置的作业 |
| 插件升级后仍运行旧行为 | 0.1 的作业在提交时固定 `id/version/digest`；已提交/已完成作业保持旧摘要，这是预期。草稿切换版本需在页面确认并保存；让新作业使用新版本则确保 Worker reload 后注册了新版本并提交新作业 |
| `plugins.disable` 已停用但仍有旧作业在运行 | 停用阻止新作业准备/执行前复核，不删除历史；已进入执行的任务可能完成到已有边界。可用 `jobs.cancel` 取消具体 run；不要删除目录文件 |
| Studio 页面显示表单默认值与预期不同 | 只有缺失字段才用默认值；显式空串 `""`、`0`、`false` 应保留。切换样本列后出现 `unknown_column` 是输入约束；改回存在的列并重新校验。不要手改 SQLite 草稿 |
| MySQL 源/目标插件作业等待或报 `process_source_denied`/`process_sink_denied` | 安装的是 F10–F12 进程插件但 Worker 缺少对应策略文件、路径非绝对、Python/摘要不匹配或未 `reload`。源用 `FLOWRA_SOURCE_POLICY`，目标用独立 `FLOWRA_SINK_POLICY`；核对 `resources list node` 的插件摘要与策略条目完全一致 |
| 目标作业 `source_stage_missing` / `source_batch_missing` / `source_schema_missing` | 目标别名 `sourceStage` 必须指向同一 Worker 的源暂存目录且 `snapshots.sqlite` 存在；句柄须来自已完成源作业且由 0.3.0 源插件产生（0.2.0 旧句柄没有 `schemas` 行）；重新建立基线，勿编辑 SQLite |
| 目标作业 `stale_batch` / `batch_out_of_order` | 目标账本已有更新的 `head` 或该句柄已应用在更早序号：从当前 `result.sink.handle` 续读，勿重放旧基线或并行分支。`alreadyApplied=true` 是提交响应丢失后重试成功的正常幂等结果，不要删账本强行重写 |
| 目标作业 `schema_change_blocked` | 查看 `resources get job` 错误中的分类与 change id，或 `jobs.preview` 的 `inspect` 返回 `schemaStatus/schemaClassification`。兼容新增列可显式使用 `schema_policy=additive`；删列/改名/类型或主键变化属于危险 DDL，不能用策略放行，需停作业、核对并人工修复目标结构或显式重建契约/基线 |
| 目标作业 `permission_denied` / `lock_timeout` / `sink_process_failed` | 核对目标账号是否具备目标库 SELECT/INSERT/UPDATE/DELETE/CREATE/CREATE TEMPORARY TABLES；同表其他作业持锁时按退避重试；`sink_process_failed` 后先用同句柄重试并核对账本（可能已提交），不要直接改目标行 |
| F13 同步详情显示 `binlog_gap` 并失败 | 源 binlog 已不再保留最后已提交位点。查看 `syncs.diagnose` 或详情的受影响表、`lastValid.sourcePosition/sourceHandle/lastAppliedSeq`；修复源日志保留策略后先 `syncs.calibrate --dry-run` 核对将重读源全量快照、覆盖全部源键并删除目标多余行的范围，再带 `--confirm` 执行。不要手动改句柄或跳到最新位点；校准前可暂停任务并核对目标数据 |
| 同步向导 `table_not_found` / `target_table_missing` / `target_extra_columns` / `target_column_narrowed` | 源表错误定位 `/source/config/table`；目标表不存在先按源结构手工建表（不自动建表）；目标缺列、多余列或类型收窄/主键不一致按 `mapping` 逐列比较修复后重新 `syncs.test`；不要绕过向导直接编辑账本 |
| 同步向导 `target_ledger_exists` | 目标表已有 `_flowra_sink_*` 账本。打开原同步任务继续/恢复/校准，或在备份并明确停用旧任务后显式清理账本再新建任务；不要并行两个同步写同一目标表 |
| 同步等待 `plugin_unavailable`/`worker_unavailable`/`insufficient_resources` | 同步固定在所选 Worker，不会自动改用其他节点。`syncs.diagnose` 的 `live` 给出子作业、等待原因与等待时长；确认 Worker 在线、两个插件 `id@version@digest` 已授权并 `reload`、资源足够后等待自动调度；可在 `syncs.diagnose.issues[].actions` 查看修复动作 |
| 同步校准被拒绝 `confirmation_required` / `confirmation_invalid` / `confirmation_expired` | 先 `syncs.calibrate --dry-run` 取得范围和令牌，再以同一输入、同一身份带 `--confirm TOKEN` 执行；令牌一次性且到期需重新预览。目标危险 DDL `schema_change_blocked` 不能靠校准绕过，先修复目标结构或按策略处理 |
| F13 连续增量很快报 `unsupported_binlog_statement` | 源与目标共用同一 MySQL 实例时，目标账本/临时表 DDL 会进入源 binlog。F13 连续同步要求源与目标使用独立 MySQL 实例；若本地单实例只能按 F12 批式方式先捕获源批次再写入，不能作为连续增量环境 |

插件权限拒绝 `permission_denied` 是正常的越权防护；目录读取不执行插件代码。插件运行全部在独立 Worker，Coordinator 或 Studio 中看不到插件执行是设计边界，不是配置遗漏。

## 8. Studio 页面问题

- **页面打不开/端口错误**：Studio 进程可能未启动、绑定失败或模式/TLS 参数不匹配；看其标准输出 `studio_started`/标准错误 `error`。开发模式默认 `http://127.0.0.1:9752` 并需 `--development`；生产模式 `studio_started` 的 `address` 是 `https://…`，浏览器须信任配置的 CA 与服务器名/IP SAN，不能把开发模式端口转发到不可信网络。
- **Studio 离线视图**：Studio 可独立于 Coordinator 运行；`GET /api/v1/studio` 返回 503 `service_unavailable` 时页面给出重试。恢复 Coordinator 后点“重新连接”。这不代表草稿丢失，但不要继续对离线页面提交修订。
- **横幅保存失败**：`draft_conflict` 按提示重新加载；`permission_denied` 说明当前 Studio 以 `viewer` 启动（只读），重启为 admin 才可写；`service_unavailable` 是 Coordinator/管理接口离线；`invalid_*` 类错误按表单字段与错误路径修正。
- **预览等待**：页面会每约 500ms 轮询 `GET /api/v1/jobs/{id}`。`plugin_unavailable` → 在 Worker `reload`；`placement_unavailable`/`insufficient_resources` → 恢复指定 Worker/释放资源；成功后同一等待作业会在页面自动更新，无需重发（重发会产生新预览作业并消耗新幂等键）。严格约束/等待原因不会被页面静默放宽。
- **预览结果不是目标数据**：0.1 `source`/`transform` 预览受 100 条样本、32 KiB 结果与 Worker 燃料限制；它不是 SQL 控制台/真实连接器，也没有写入目标。示例输入只在本次编辑会话使用，不持久化。看到“只读 · 无目标写入”属于边界声明，别据此期待写入。
- **页面节点或目录信息旧**：目录在“刷新目录”后更新，节点页刷新/重新导航才重新拉取；Worker 的插件快照仍需 Worker `reload`。这期间旧快照不会被当成新版本匹配。
- **同步页向导校验不过**：连接测试为只读作业，状态会先显示“正在检查”；失败看 `sync-error` 的 `code`/`path` 或步骤底部阻塞列表，按字段下方错误修正后重新测试。已修改未保存的表/方式/映射会禁用“下一步”；方式或连接变化后需要重新测试并重新确认映射。
- **同步详情不前进或一直等待**：每约 0.7 秒轮询 `GET /api/v1/syncs/{id}`；等待时先看“诊断”面板的 `live` 等待原因与“诊断”按钮刷新 `syncs.diagnose`。暂停会在当前批次目标提交完成前显示“正在暂停”，不要重复点击；恢复/校准使用各自按钮，校准必须先看到范围预览并确认。
- **同步页 404 或身份只读**：`sync_not_found` 返回 404 时确认任务 ID 与 Coordinator 管理库未被清理；viewer 身份只能看列表/详情/诊断，新建、保存、测试、启动、暂停、恢复、校准按钮禁用并由服务端再次返回 `permission_denied`。
- **键盘/动效/尺寸**：Studio 已实现靛蓝、鸢尾、琥珀、青瓷四套强调色与浅色/深色模式、侧栏折叠与记忆、减少动态效果和窄屏底部导航；若异常，记录视口、`prefers-color-scheme`、`prefers-reduced-motion`、已保存的 `flowra-studio-*` 偏好、控制台错误与截图，按 [Studio 规范](studio.md#studio-design-system) 与 [UI-01 证据](ui-01.md)核对。页面动态内容只作文本，不应注入 HTML。

## 9. 直传（Exchange）与指标

- 0.1 直传作业必须 `capability="exchange"`、`units=2`；两个独立 Worker 需互列在 `control.exchange.peers` 并都具有 `exchange` 能力，证书用于数据服务端/客户端。`Coordinator` 节点快照的 `execution` 可能为空；用每个 Worker 自己的 `flowra --config worker-*.json resources list node --json` 查看 `lease.execution.tasks[].exchange` 的 `direction/peer/port/connected/records/frames/windowBytes/inFlightBytes/peakInFlightBytes/creditWaitUs/ackUs/error`。
- 看不到直传任务：检查作业是否 `Running`、两个 Worker 是否在线并分配到不同节点（`exchange_peer_unavailable` 表示缺合格对端）；检查两端 `exchangePeers` 与 `plugin` 等其他约束。
- 任务秒失败/取消：读 Worker 的 `exchange.error`。常见码：`data_identity`（对端证书/身份不匹配）、`data_attempt`（版本/代次不匹配）、`data_length`、`data_sequence`（帧/顺序异常）；按 [F04 指南](f04.md) 修复后取消旧作业并使用新作业 ID。诊断随槽位释放而消失，先保存自读节点输出与错误再取消。
- 大量记录不是内存无限；额度、在途字节与背压见[Worker 通信](workers.md)。升级、重跑或取消后确认两端 `tasks` 清空、`free` 恢复满额再开始下一轮。

## 10. 仍无法定位时

1. 记录时间（带时区）、操作系统、工具链（`rustc --version`、`node --version`）、提交号、启动命令（去除令牌）。
2. 保存脱敏的进程标准输出/错误开头与结尾（错误 code/path/retryable、控制事件原因），不要在日志中打印完整配置或环境变量。
3. 保留停写的 `run/cluster` 副本（受控保管），按[部署手册](deployment.md#6-备份升级与回退本地开发)备份/回退；不要删除旧数据库尝试“重来”。
4. 若问题安全相关（令牌或私钥泄露、未授权访问、路径绕过），按 [SECURITY.md](../SECURITY.md) 私下报告，不在公开 Issue 附敏感信息。

验收复现与已核对边界见 [F07 验收记录](f07.md)。
