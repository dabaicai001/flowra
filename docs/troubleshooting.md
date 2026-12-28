# Flowra 排障手册（0.2 生产候选与本地开发）

[文档中心](README.md) · [候选排障](#prod-troubleshooting) · [独立验收](release-readiness.md) · [部署与运行手册](deployment.md#production) · [支持矩阵](support-matrix.md) · [开发排期](development-plan.md) · [F14 验收记录](f14.md) · [F07 验收记录](f07.md) · [AI CLI](ai-cli.md)

> **范围（2026-12-28）：** 0.2 生产候选（冻结 `5a1e1eb`）排障按 [§11 生产候选排障](#prod-troubleshooting) 执行；§1–§10 保留为通用与本地开发排障，生产场景可复用其中的配置、身份、等待原因与直传基础。**F14 仅通过自评、未授权发布**；F15–F23 仅按各自范围自评，不属 0.2；F24 的 72 小时综合长稳未执行。部署前提与步骤见[部署手册](deployment.md#production)，能力/证据/限制见[支持矩阵](support-matrix.md)。
>
> **先保留现场：** 不要删除或覆盖共享对象、账本、栅栏、检查点决议、审计、`pki.json`、签名策略、vault/主密钥或配置；先确认症状属于哪一层，再用只读命令核对。除非已确认是隔离开发/演练环境，否则不要把真实数据、凭证或生产归档用于复现。生产命令示例使用 `/etc/flowra/` 配置路径与管理员身份；查看 `sync`/`job`/事件/审计等资源在 TLS 管理入口需 admin（`process.health`、`process.observe`、`security.status` 与 node/process/security/algorithm 资源可用只读身份）。

[P11](p11.md) 先核对采样时间、当前主和 Worker 注册，关联任务、修订、运行、作业及检查点。遇到 `service_unavailable` 保留原响应、节点进程状态、租约退出原因、数据库等待及宿主 I/O 压力。不明提交保持停写，禁止重发未核对的变更。`FlowraLogGap` 须找回连续日志或授权校准。压力复验和阻塞记录见 [P12](p12.md)。

[P10 排障与回退](p10.md) 中，`staging_quota_exceeded` 或 `snapshot_quota_exceeded` 要先查用量、活动恢复点、GC 失败和存储余量。扩容或等待安全回收后按原位点重试。`snapshot_lock_timeout` 时检查旧 SELECT 和长事务，等待释放。`sync_revision_conflict` 时重新读取范围并预览，`outputs_pending` 时按原决议完成确认。禁止清账本、删除对象或跳过位点。

## 活跃源日志提前结束

原生 MySQL 源报 `binlog_gap` 时先保留父句柄、最后已提交文件和偏移、错误时间及目标账本。由源库管理员核对实例 UUID、`SHOW MASTER STATUS`、`SHOW BINARY LOGS`、清理与切主记录。目录存在不能证明中间事件完整。1.1.1 起（0.2 候选为 1.3.1）只在干净的事务边界对提前 EOF 做一次同位置复读。持续 EOF、缺口、异常事件或校验错误均停写。连接驱动错误单独报告 `mysql_error`。检查服务可达性、TLS 和连接数，不要改位点、删除账本或开启无限重试。按[处置步骤](p09.md#r21)核对原位点与目标副作用后恢复。

## PostgreSQL 候选协调者没有接管

先检查进程日志和当前主的 `process.health`。出现 `coordinator_standby` 时，候选尚未取得写权，不对外监听。主节点正常工作时，备用端口连接失败符合预期。

- `identity_mismatch` 或 `certificate_revoked` 表示候选控制证书的节点 ID、角色或吊销状态错误。核对 `node_id`、节点清单和 Worker 配置的 `server_id`。修复时为该节点签发自己的证书，保持身份检查开启。
- `cannot open credential` 时按配置文件所在目录解析控制、管理的 CA、证书和密钥引用，检查运行账户读取权限。修复挂载后逐个重启候选并观察待命事件，确认原主任期和在线 Worker 数不变。
- 出现 `coordinator_lease_lost` 或竞选超时时，检查主库可写性、同步复制等待和连接质量。若提升了备库，核对同步等待名单不会指向它自己。不要清空租约行或手工跳过检查点。按 [P09](p09.md) 恢复唯一写主并核对目标账本。

## 原生作业被 Worker 拒绝

读取 `syncs.diagnose` 和子作业。遇到 `stale_assignment` 或 `stale_sync_assignment` 时核对运行 ID、分配代次、节点会话、同步尝试与检查点。遇到 `stale_generation` 时，目标 MySQL 的 `_flowra_sink_fences` 已推进到更新代次/尝试，旧进程的 `apply`/`rebase` 不会写入目标行或账本；`sink_fence_owner_mismatch` 表示另一同步 ID 试图接管同一目标表，应停写并核对目标账本、同步记录与栅栏所有者，不要删除栅栏表绕过。遇到 `assignment_unavailable` 或 `invalid_assignment` 时检查共享元数据可用性与记录版本。失租或 `assignment_expired` 后确认旧进程已停止，核对目标账本。仅在修复后通过 Studio 或 `syncs.resume` 按原决议重试，核对相同清单摘要和目标可见行。禁止删除决议、栅栏行或用校准跳过待确认输出。详见 [P06d](p06d.md)、[P06e](p06e.md)。

[P01a 故障定位](p01.md)（已通过本地与远端 CI 验收，仅宿主侧）包括原生授权、配额与会话错误。先核对节点能力和策略，缺少硬隔离必须修复环境，不可关闭限制。

本手册的 §1–§10 覆盖通用配置/注册/身份/调度/插件/Studio/直传排障，并保留 0.1 本地开发场景的原始命令与边界；本地开发模式（回环、`tokenFile`、本地 SQLite/目录、Python 历史插件）**不用于生产或生产验收**。生产候选请先读 §11，字段与命令以[部署手册 §0](deployment.md#production) 和 [AI CLI](ai-cli.md) 为准。验证范围与已核对边界见 [F07](f07.md)；0.2 候选证据边界见 [F14](f14.md) 与[支持矩阵](support-matrix.md)。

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

1. 记录时间（带时区）、操作系统/内核/Docker（若使用）、工具链（`rustc --version`、`node --version`）、提交号与二进制 SHA-256、启动命令（去除令牌）。
2. 保存脱敏的进程标准输出/错误开头与结尾（错误 code/path/retryable、控制事件原因、`coordinator_standby/elected/lease_lost`、`native_authorized/revoked`），不要在日志中打印完整配置或环境变量。
3. 保留停写现场（共享元数据、对象、目标账本、决议、审计、配置/策略/信任文件）；本地开发可按[部署手册 §6](deployment.md#6-备份升级与回退本地开发)备份/回退，生产按[部署手册 §0.10](deployment.md#production) 的备份恢复流程处理。不要删除旧数据库/对象尝试“重来”。
4. 若问题安全相关（令牌或私钥泄露、未授权访问、路径绕过），按 [SECURITY.md](../SECURITY.md) 私下报告，不在公开 Issue 附敏感信息。

验收复现与已核对边界见 [F07 验收记录](f07.md)；生产候选的证据与未验证项见 [F14](f14.md) 与[支持矩阵](support-matrix.md)。

<a id="prod-troubleshooting"></a>

## 11. 0.2 生产候选排障（按症状）

本节面向 0.2 生产候选（冻结 `5a1e1eb`）的 `mode:"production"` 部署。命令示例使用 `/etc/flowra/` 下的配置与 `admin` 身份；只读监控可用 `monitor` 身份，但 `sync`/`job`/事件/操作结果/审计与所有权写操作需要 `admin`（TLS 管理入口的 `viewer` 权限见 [P12c §R16](p12c.md)）。**通用原则：** 先停写并保留现场 → 只读核对 → 按原决议/原位点恢复 → 逐键对账。无法确认外部副作用时保持停写，不得用“重试到成功”掩盖问题。

### 11.1 无法注册：`incompatible_version`、`already_online`、`identity_mismatch`

- **现象：** Coordinator 的 `resources list node` 缺少 Worker；Worker 日志或自身 `process.health`/`resources list node` 显示 `health.registered=false`，`last_control_error` 为 `connect_failed`、`tls_rejected`、`identity_mismatch`、`already_online`、`incompatible_version`、`registration_failed`、`expired`、`invalid_heartbeat`、`invalid_ack`、`timeout`、`disconnected` 或 `reload_requested`。
- **检查：**

```bash
flowra --config /etc/flowra/worker-a/worker.json --identity admin resources list node --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources list node --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin invoke process.health --json <<< '{}'
flowra --config /etc/flowra/worker-a/worker.json --identity admin config validate --json
```

核对 Worker `control.address`/`alternates`（是否指向当前主候选、`server_name`/`server_id` 是否与对端证书一致）、当前主的 `control.workers` 允许列表与 trust 束、双方二进制提交/摘要与协议版本、Worker 日志中的 `started` 与 `last_control_error`。当前备选主未持租不监听，`connect_failed` 若指向备机属预期，Worker 应轮换到实际主。
- **原因：** 协议/构建混用（0.2 候选为插件协议 v8；与 v7 等混用返回 `incompatible_version`）；同一 `node_id` 重复启动（`already_online`）；证书节点 ID/角色不匹配或拿错证书；Coordinator `control.workers` 缺该 Worker 的 trust 束；Worker `server_id`/`server_name` 填错；网络/防火墙/端口；心跳丢失、进程暂停或旧 session 被替换。
- **处置：** 混用版本时停掉全部旧/新组件，统一到同一候选与配置后再启动（不得只升一端）。重复进程先停重复实例，禁止共用 ID/证书。身份问题为节点重签独立证书并同步 `control.workers` trust 束；错误 `server_id` 修正后重启。`expired`/心跳问题查机器阻塞/网络/时钟，重启该 Worker 以新 session 注册；旧 session 与旧代次不得继续使用。安全停写期间保留共享决议与账本，不在未知外部副作用下重放。
- **禁止：** 改一个小版本绕过 `incompatible_version`；关闭 TLS/身份校验；删除/伪造 `control.workers` 或发现文件；让两个进程共用 `node_id`/证书；在 Worker 未注册时改库“补”节点。
- **证据入口：** [P03](p03.md) §2、[P09](p09.md) §启动与配置、[P06b](p06b.md)（v7 不兼容）、[P06e](p06e.md)（v8）、[F14](f14.md) §3.4。

### 11.2 TLS、证书、吊销与 Studio 客户端证书

- **现象：** Worker `tls_rejected`/`identity_mismatch`/`certificate_revoked`；CLI `service_identity_mismatch` 或连接 TLS 失败；候选竞选前退出（`identity_mismatch`、`cannot open credential`）；Studio 浏览器握手失败或返回 403 `permission_denied`，日志出现 `studio_access_denied`。
- **检查：**

```bash
flowra security pki-show /etc/flowra/pki
flowra security pki-verify /etc/flowra/pki/nodes/worker-a.der
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin invoke security.status --json <<< '{}'
```

核对 `control.server_name`/`server_id` 与对端证书 SAN；`ca-bundle.pem` 是否包含当前/旧 CA；`pki.json` 是否已同步到所有 Coordinator、Worker 与数据面 peer（撤销的序列号）；Studio `--tls-cert/--tls-key/--tls-ca/--browser-identities` 是否同时提供且匹配；浏览器叶证书 DER 的 SHA-256 是否在绑定文件且对应身份有效；是否满足同源与 JSON 写请求要求；文件/私钥权限与路径（相对配置目录）是否正确。`security.status` 只返回部署模式/TLS/vault 等状态，不返回证书、私钥或令牌原文。
- **原因：** 错误 CA、错误主机名、过期叶、已吊销序列号、只更新单边 trust/`pki.json`、新旧 CA 过渡错误；证书与私钥不配对、私钥权限不可读（`cannot open credential`）；Studio 证书不受 `--tls-ca` 信任、未绑定/重复指纹/无效绑定文档、缺少客户端证书、反向代理剥离客户端证书、跨站或非 JSON 写请求、把自动化身份绑定给浏览器。管理令牌错误/过期是另一类问题，见 §5 与 §11.9。
- **处置：** 按 [部署手册 §0.2](deployment.md#production) 重新签发/分发正确 trust 与撤销表；叶轮换保留旧/新 trust 宽限，先分发 trust 再换叶，确认新连接后撤销旧序列并移除旧叶；CA 轮换先并入新 CA、逐节点迁移叶、最后 `pki-retire-previous-ca`。Studio 为每人签发独立客户端证书并加入绑定，删除旧指纹后原子替换绑定文件；证书泄漏立即停写/停派、撤销序列号并向全部节点分发 `pki.json`，重签后逐键核对目标状态再恢复。**不关闭 TLS、不降级明文/回环、不跳过吊销**；旧长连接需结束或重连才重新校验。
- **禁止：** 只改单节点信任/撤销表；把 CA 私钥或节点私钥放进仓库/配置/日志；复用节点私钥作为浏览器客户端证书；让浏览器共享自动化身份；用 `--identity` 启动生产 Studio；忽略 `studio_access_denied` 改为宽放代理。
- **证据入口：** [P03](p03.md) §2、§验收场景；[P12c](p12c.md) §R16；[p03.json](evidence/p12c/p03.json)（44 项）；[部署手册 §0.2–0.3](deployment.md#production)。

### 11.3 策略签名被拒：`native_not_authorized`、`native_authorization_revoked`、`disk_quota_required`

- **现象：** 原生作业/同步失败或等待；Worker 不上报目标插件、作业报 `native_not_authorized`（含策略/信任/摘要/权限/平台不匹配的各种拒绝）；运行中报 `native_authorization_revoked`；生产策略缺磁盘授权报 `disk_quota_required`；Windows 上带 `disk` 报 `isolation_unavailable`；旧 Python 包报 `legacy_python_disabled`。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get plugin org.flowra.mysql.source@1.3.1 --json
flowra --config /etc/flowra/worker-a/worker.json --identity admin resources list node --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get job JOB_ID --json
```

在 Worker 主机核对 `native_policy` 指向的 `policy.json`、同目录 `.sig` 与 `.trust`：策略 ≤64 KiB、trust 恰为 64 字节（前 32 字节 Ed25519 公钥 + 后 32 字节 `SHA-256(policy.json)`）、`.sig` 为 64 字节签名；用发布方受控验证流程核对 Ed25519 签名与 `sha256(policy)` 一致、`format=="flowra.native.v1"`、`dependencyLockSha256` 与制品归档 `Cargo.lock` 一致；逐条比较 `artifact.id/version/digest`、`permission`（`rust-source-v1`/`rust-sink-v1`）、`platform`（如 `linux-x86_64`）、`disk.major/minor/bytesPerSecond`。文件须为部署账户管理、Worker 只读的普通文件（非符号链接），所在目录不可被 Worker/插件写入。日志应出现 `native_authorized` 或 `native_authorization_revoked` 事件。
- **原因：** 仍用旧裸数组或未签名文档；修改策略后未重签/未同步 `.trust`；公钥来源错误；制品摘要/版本/权限/平台与实际不符；生产缺 `disk`（`disk_quota_required`）；Windows 或 `bytesPerSecond=0`/非 Linux（`isolation_unavailable`）；文件不可读/被改动/被删除；策略替换导致在途授权整体变化；依赖清单与构建不对应（由发布审查核实）；旧 Python 插件被生产策略拒绝。
- **处置：** 在受控签名环境重签**完整策略原文**并从独立可信渠道更新信任锚；先排空相关分配，再原子切换策略/签名/信任文件并逐台 `reload`，核对 `process.health`、可调度制品与任务状态。运行中撤权：在所有 Worker 撤下/替换对应信任文件，宿主在约 500 ms 轮询内终止调用（不保证最坏停机时间）；检查目标事务是否已提交、`_flowra_sink_fences` 与待确认输出，按原决议重试/恢复，不删除待确认决议。若缺 `disk` 或平台不支持，修复为 Linux 委派 cgroup v2 + 真实整盘授权，不能“去掉磁盘限制再跑”。
- **禁止：** 关闭 `production`/严格模式或降级为开发模式；在 Worker 上放签名私钥；从插件包读取信任锚；跳过 `disk`、把速率设为 0、在 Windows 声称生产签名原生隔离；覆盖已授权摘要；运行中热改策略却不 reload/核对；撤销后用校准跳过待确认输出。
- **证据入口：** [P12c](p12c.md) §R14；[P01](p01.md) §运行与信任边界；[faults.json](evidence/p12c/faults.json)（`native_authorization_revoked`，4.262 秒，`pending:true`，差异 0）；[部署手册 §0.8](deployment.md#production)。

### 11.4 插件版本/摘要不匹配与 `plugin_unavailable`

- **现象：** 作业/同步 `Pending`，原因 `plugin_unavailable`；安装报 `invalid_manifest`、`missing_manifest`、`missing_schema`、`missing_artifact`、`invalid_package`、`unsafe_package_entry`、`artifact_digest_mismatch`、`artifact_mismatch`；升级后仍运行旧行为。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin plugins list --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get plugin org.flowra.mysql.sink@1.3.0 --json
flowra --config /etc/flowra/worker-a/worker.json --identity admin resources list node --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin invoke syncs.diagnose --json <<< '{"syncId":"orders"}'
```

核对 `resources.plugins` 中的精确 `id@version@digest` 与权限、`resources get job` 的 `plugin` 固定信息、`resources get sync` 的源/目标固定版本与摘要、`syncs.diagnose.issues[].code` 与 `live`。新安装/启用不会自动进入运行中 Worker 快照，需在目标 Worker `process.reload`（或重启）后再核对。
- **原因：** 未安装/被禁用；Worker 未 reload 旧快照；插件摘要与策略不一致；已发布任务/同步固定旧版本（预期，不是故障）；源/目标只装了一端或权限对不上；包布局/清单/产物损坏。`artifact_digest_mismatch`/`missing_artifact` 不会靠重试恢复。
- **处置：** 安装正确新版本（保留旧版本与摘要），按 §11.3 更新签名授权，对相关 Worker `reload`；`plugin_unavailable` 是合法等待，恢复节点/插件后同一作业会自动匹配；已固定旧摘要的任务继续用旧版本，不静默升级；需要新版本时新建作业/同步。作业失败按 `error.code/path/retryable` 修复配置/产物，不手改数据库或目录。
- **禁止：** 修改/覆盖已发布版本的产物摘要；直接编辑目录文件或元数据“修摘要”；删除旧版本导致运行任务找不到产物；为等待中的作业换新 `requestId` 重发制造重复；以非匹配版本放行固定摘要作业。
- **证据入口：** [P05](p05.md)、[P06c](p06c.md)、[P07](p07.md) §当前入口与语义；[AI CLI](ai-cli.md) §F13；[F14](f14.md) §3.4（P07 插件摘要绑定缺口）。

### 11.5 调度等待与资源不足

- **现象：** 作业长期 `Pending`；`reason` 为 `no_available_worker`、`pool_unavailable`、`placement_unavailable`、`capability_unavailable`、`labels_unavailable`、`plugin_unavailable`、`exchange_peer_unavailable`、`insufficient_resources`、`queue_full` 或 `dispatch_unavailable`；同步报 `worker_unavailable`、`insufficient_resources`、`plugin_unavailable`；`syncs.diagnose.live` 显示等待时长与子作业。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get job JOB_ID --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin invoke jobs.queue --json <<< '{}'
flowra --config /etc/flowra/worker-a/worker.json --identity admin resources list node --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get sync orders --json
```

读取 `state/reason/blocked/assignments/previous/generation/rejected` 与 `blocked.nodes[].free/short`（`slots`/`cpuMillis`/`memoryMiB`），核对 Worker 的 `execution.capacity/reserved/free/tasks`、`resources.pool/labels/capabilities/plugins`；同步还要核对 `scheduling`（固定 Worker 不自动迁移，多表动态放置按约束重排）与目标锁/配额。
- **原因：** 在线 Worker 不足或不在池/标签/能力/名单内；固定 Worker 离线或资源被占；`required` 名单无在线节点（严格模式不会用名单外节点）；持续队列满（`max_pending`）；单个执行单元大于任何节点可容纳资源；同步固定单 Worker 时目标 Worker 离线；`dispatch_unavailable` 为省略 `control`/`job_store` 的非完整兼容模式或向非 Coordinator 请求执行操作；`fallback` 下的 `preferred_unavailable` 是预期降级使用备选，不是失败。
- **处置：** 恢复/扩容符合条件的 Worker 或释放容量；调整新提交/新同步的合法调度策略；`queue_full` 可取消不需要的等待作业，维护窗口调整 `max_pending` 并重启 Coordinator；同步按 `syncs.diagnose.issues[].actions` 修复等待原因后等待自动调度。**等待不是失败，不要重复提交新作业绕过资源约束。** 若任务一直 Pending 且原 Worker 离线，核对 `previous`/`generation` 与严格范围，不占用范围外空闲节点。
- **禁止：** 手改作业记录/节点容量/资源预留；用实际 RSS 小于预留要求超配；杀掉其他租户任务“腾槽”；把固定 Worker 同步改为另一 Worker 重放旧基线；关闭调度约束让作业落任意节点。
- **证据入口：** [P08](p08.md)、[P07](p07.md)（动态选点/接管）、[p08-deadlines.md](p08-deadlines.md)、[AI CLI](ai-cli.md) §F13；[F14](f14.md) §3.2（加速/接管）。

### 11.6 同步落后、`binlog_gap`、DDL `schema_changed` 与校准

- **现象：** 延迟/积压持续增长；`syncs.diagnose` 或 `progress.lastError.code` 为 `binlog_gap`、`schema_changed`、`schema_change_blocked`、`stale_batch`、`batch_out_of_order`、`target_ledger_exists`、`target_not_empty`、`source_stage_missing`、`unsupported_binlog_statement`、`snapshot_lock_timeout`、`group_calibration_unsupported`；校准被拒（`confirmation_required`、`outputs_pending`、`sync_running`、`schema_change_blocked`）。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get sync orders --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin invoke syncs.diagnose --json <<< '{"syncId":"orders"}'
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get job JOB_ID --json
```

看 `progress.lag`（`state/backlogBatches/backlogChanges/endToEndLagMs`）、`lastError`、`issues`、`live`、`lastValid`（最后已应用句柄/序号/模式版本、最后有效源句柄/位点、受影响表）；同步查源实例 UUID、`SHOW MASTER STATUS`、`SHOW BINARY LOGS`、清理/切主记录与日志保留策略；核对目标 `_flowra_sink_state`/`_flowra_sink_batches` 的序号、目标触发器/外部更新计数、`pendingOutput`；核对 Worker 背压、目标锁/配额与 `lifecycle` 告警。普通追平窗口内短暂等待可观察，持续落后按告警与上述证据定位。
- **原因：** 源 binlog 被清理/不足或过早 EOF（1.3.1 仅在干净事务边界对提前 EOF 做一次同位置复读；真实缺口/持续 EOF/校验/身份错误仍停写）；DDL（含窗口内无关 DDL 的保守停止）；源与目标共用 MySQL 实例导致账本 DDL 进入源 binlog；压缩/加密 binlog 或未支持语句；目标表结构变化/锁等待/权限/配额；校准操作作用于运行中或待确认输出；试图对多表组整体校准。
- **处置（安全停写）：** 保留父句柄、最后已提交文件/偏移、错误时间、目标账本/栅栏与待确认状态，先暂停同步并停写。**`binlog_gap`：** 找回同实例连续日志并核对原位点后再恢复；找不到则停写，按 `syncs.calibrate --dry-run` 预览破坏性范围（重读源全量、覆盖全部源键、删除目标多余行、旧句柄失效）→ 同一输入、身份、一次性 `--confirm` 执行；校准前核对目标数据/额外行/无关负载，校准后逐键对账。**`schema_changed`/危险 DDL：** 目标保持旧结构且未写入；人工修复目标结构（如补可空列）或走成员级校准；删除/改名/类型/主键变化不能靠 `schema_policy` 放行。**`outputs_pending`：** 先按原决议重试，校准会被拒绝。**源与元数据共用实例：** 必须拆分源/目标/元数据实例，不能靠跳过事件继续。
- **禁止：** 手工改位点/句柄、跳到最新 binlog、删除/重建账本或栅栏、用校准绕过待确认输出、对多表组做整体校准、在运行中/暂停未完成时校准、删源日志、把 `binlog_gap` 当可自动跳过的告警、改目标行“对齐”而不留账本证据。
- **证据入口：** [P04](p04.md)、[P06f](p06f.md)（源 DDL 校准恢复）、[P07](p07.md)、[p07-shards.md](p07-shards.md)、[P09](p09.md) §R21、[P10](p10.md)、[P11](p11.md)；[AI CLI](ai-cli.md) §F13。

### 11.7 检查点 `commit_pending`、`stale_generation` 与恢复

- **现象：** 同步失败并提示待确认输出；`progress.checkpoint.pendingOutput=true`；`resources get checkpoint` 显示 `commit_pending` 或未确认句柄；错误码 `outputs_pending`、`stale_generation`、`stale_assignment`、`stale_sync_assignment`、`assignment_expired`、`sink_fence_owner_mismatch`、`sink_timeout`、`source_timeout`、`source_process_failed`、`sink_process_failed`；普通 F09 写操作对托管运行返回 `sync_checkpoint_managed`。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get sync orders --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get checkpoint RUN_ID@CHECKPOINT_ID --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get job JOB_ID --json
```

核对 `progress.checkpoint` 的 `runId/checkpointId/planDigest/manifestDigest/pendingOutput`、`progress.applied.lastHandle/seq`、`generation/attempt`；目标库核对 `_flowra_sink_fences`（sync ID、generation/attempt、栅栏所有者）与账本序号；确认旧执行进程/旧 Worker 已停止；`syncs.diagnose` 的 `issues`/`live`。`stale_generation` 表示目标事务栅栏已前进到更新代次/尝试，旧 `apply`/`rebase` 未写入目标行或账本；`stale_assignment` 表示 Worker 分配/同步已变化；`sink_fence_owner_mismatch` 表示另一同步 ID 试图占用同一目标表。
- **原因：** Coordinator/Worker 在“决议已持久化、目标已提交/未提交、确认未持久化”之间崩溃或失联；Worker 超时/进程退出/被接管；旧进程延迟重试；同一目标表被另一同步/旧任务占用；请求响应丢失；`timeoutMs` 过短或目标锁等待；手动并发调用旧 F09 操作。
- **处置（安全停写）：** 保留原检查点决议、清单、待确认输出、目标账本与栅栏，不发布新输入。确认旧进程已停；通过 `syncs.resume` 按原决议重试原批次（同批次、同摘要幂等，已提交会返回 `alreadyApplied`，不要重复写入）。响应丢失用**原 `requestId`** 核对/重试；`stale_generation`/`stale_assignment` 等由系统按新代次重试，不要手工改 generation/attempt；`sink_fence_owner_mismatch` 需停写并核对目标账本、同步记录与栅栏所有者，确认归属后修复，不能删除栅栏表或将错就错。`sink_timeout`/`source_timeout` 先查目标锁/慢触发器/源延迟，再按原决议重试。
- **禁止：** 用 `checkpoints.recover`、校准或删除决议来“回滚”已提交输出；删 `_flowra_sink_fences`/账本/待确认批次；在校准入口看到 `outputs_pending` 时绕过；改 `generation`/`attempt`/`syncId` 抢占目标；换新 `syncId` 接管原目标；把 `alreadyApplied` 当成重复写入再改目标。
- **证据入口：** [P06](p06.md)、[P06d](p06d.md)、[P06e](p06e.md)、[P06f](p06f.md)；[faults.json](evidence/p12c/faults.json)（目标事务中退出 3.842 秒、运行中撤权 4.262 秒，均 `pending:true`、差异 0）；[p12c/browser.json](evidence/p12c/browser.json)。

### 11.8 共享存储、对象存储故障与缓存

- **现象：** `storage_error`、`service_unavailable`、`staging_quota_exceeded`、`snapshot_quota_exceeded`、`snapshot_lock_timeout`、`shared_storage_required`、`cannot open storage encrypted vault`、`missing or invalid storage secret`、`shared metadata schema is behind v3`、`shared metadata schema is newer than this runtime`、`production shared metadata requires TLS verification`、`production object storage requires HTTPS`；插件/快照读取失败、清缓存后“找不到插件/快照”、`lifecycle_sweep_failed`/`lifecycle_history_failed`。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin config validate --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources list node --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get sync orders --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get snapshot DIGEST --json
```

核对 PostgreSQL 当前唯写主/复制/延迟、数据库账号与 TLS；S3 endpoint HTTPS、CA（`storage.objects.extra_ca_cert` 与插件 profile 双处）、凭证、bucket/prefix 与对象可达性；`storage.cache_dir` 磁盘/权限/容量；`storage.lifecycle`/`audit`/`sync_checkpoint_history` 是否所有节点一致；`resources get sync` 的 `lifecycle.usage/policy/warning`、`resources get snapshot` 的 `referenceCount/capacity`；Worker/Coordinator 日志的存储错误与 `lifecycle_sweep*` 事件；当前主/备用切换情况（见 §11.9）。
- **原因：** 主库只读/切换/连接中断、备库延迟或误连备库；对象服务不可达/权限/桶前缀错误/证书不受信；vault 主密钥或条目缺失、权限错误；缓存被误删或损坏；生命周期宽限/删除权限/配额；上传中断/空间不足；数据库锁等待（`snapshot_lock_timeout`）或临时卷满；schema 版本落后/过新；运行中改用不同集群的数据库/桶。详见 [P02b](p02b.md)、[P09](p09.md)、[P10](p10.md)。
- **处置（安全停写）：** 保留待确认决议、位点、句柄、账本与对象；先恢复基础设施（主库、对象、证书、vault），再按原位点/原句柄重试并逐键对账。**配额：** `staging_quota_exceeded`/`snapshot_quota_exceeded` 时核对用量、活动恢复点、GC 失败与存储余量，等待回收或扩容后按原位点重试；禁止删对象/账本。**缓存：** 确认共享副本完好后，可在停进程/受控窗口清空 `plugin-cache`/`storage-cache`/`checkpoint-cache`，或换新 `cache_dir` 重启重建；本地缓存不是备份。**schema：** 落后则停写→备份→单 Coordinator `migrate:true` 受控前进→改回 false；过新则停写，升级兼容运行时或恢复匹配备份。**对象在主库切换期间不可达：** 保留原决议并确认目标无新副作用，恢复对象与 Worker 后再按原决议追平。
- **禁止：** 删除 `storage` 配置回退 SQLite/本地目录继续写；双写或指向另一套元数据/桶；把密码/密钥写进配置来“修连接”；手改 schema 版本/备份文件；未确认共享副本就删除缓存并当作数据丢失；清空账本/对象/索引或按前缀清理对象；在对象不可用时推进位点/确认快照。
- **证据入口：** [P02b](p02b.md)（23 项、清缓存、`pg_dump` 主库恢复切换）、[P09](p09.md) §R19、[P10](p10.md)、[P12c](p12c.md)（[p03.json](evidence/p12c/p03.json)、[faults.json](evidence/p12c/faults.json)、[restore.json](evidence/p12c/restore.json)）。

### 11.9 Worker/Coordinator 失联与主节点切换

- **现象：** Worker 从节点列表消失或 `health.registered=false`；日志 `coordinator_lease_lost`（`deadline_before_renewal`/`renewal_timeout`/`fenced`/`storage_error`/`deadline_after_renewal`）；超过 30 秒无可用主、任期回退、出现多个写主；管理 API 返回 `service_unavailable`/超时；Studio 离线；客户端仍连旧主；Worker 报 `connect_failed`/`expired`。
- **检查：**

```bash
# 仅对当前主执行；备机未持租不监听，连接失败属预期
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin invoke process.health --json <<< '{}'
flowra --config /etc/flowra/worker-a/worker.json --identity admin resources list node --json
```

查看主节点 `process.health` 的 `leadership.role/epoch/leaseMs`、`workers`、`server.api`（`rejectedBusy`/`deadlineExceeded`/在途/扫描指标）；核对 PostgreSQL 唯写主、复制与连接、时钟、长事务、数据库等待；核对控制/管理证书与 `pki.json`、Worker `alternates` 与当前主地址、主机/网络/防火墙；核对旧主进程是否退出、是否有两个候选自认为主、`coordinator_standby`/`coordinator_elected` 日志时间线；客户端是否仍用旧主发现文件。
- **原因：** 主进程崩溃/被杀/失联、网络分区、数据库只读/切换/复制等待、租约续租超时或被栅栏拒绝、候选预检身份/凭证失败、同时启动两个可独立写入的 PostgreSQL 副本、客户端未切换发现文件、Worker 只配了单一旧主地址、时钟异常/进程冻结。
- **处置（安全停写）：** 不确定时先停新提交/派发，保留决议与目标账本。确认数据库只有一个可写主；异常时隔离写入口，等待候选按租约选出新主（候选每 400–599 ms 重试，接管目标 ≤30 秒）；核对新主 `epoch` 递增、Worker 全部重新注册、旧代次不再派发。**客户端/Studio/采集器**把配置与发现文件切到新主 TLS 入口；按原 `requestId` 核对切换中操作，不盲目重放。R19 主库切换后保留待确认决议，待对象恢复后按原决议追平并逐键核对；数据库冗余未恢复前无法抵御第二次存储损坏。出现多主/迟到旧主时立即停全部候选并隔离，核对租约、epoch 与目标账本后再恢复单主；禁止从落后副本强制提主。
- **禁止：** 删除租约行、清零/手改 epoch、跳过检查点、手工让 Worker 重连旧主；在旧主未退出时启动新主并行写；把客户端连接旧主失败当作仍需“重启全部节点”；清空待确认决议或账本“恢复服务”；用关闭 TLS/身份来加速主切换。
- **证据入口：** [P09](p09.md) §启动与配置、§演练与实测、§R19、§P09 滚动升级补验；[p09/docker-preflight.json](evidence/p09/docker-preflight.json)、[p09/storage-preflight.json](evidence/p09/storage-preflight.json)；[F14](f14.md) §3.1（9.183/10.8 秒接管、1.172 秒追平）；[P12c](p12c.md)（[storage.json](evidence/p12c/storage.json) 13.712/27.735 秒）。

### 11.10 背压与直传失败

- **现象：** 同步变慢/延迟增长；Worker `transfer` 的 `backpressure`、`failures` 增长，`publishedBytes` 增长但 `remoteHits` 停滞；`misses`/`evictions` 增长；直传任务失败或回退共享读取；Worker 启动报 `transfer bind failed`、`invalid transfer configuration`、`use a separate transfer identity`、`transfer requires native policy and shared storage`、`transfer requires plugins`。
- **检查：**

```bash
flowra --config /etc/flowra/worker-a/worker.json --identity admin invoke process.health --json <<< '{}'
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get job JOB_ID --json
```

读取各 Worker `process.health.transfer`（或 `resources get process` 的 `health.transfer`）：`publishedBytes`、`remoteBytes`、`remoteHits`、`localHits`、`misses`、`evictions`、`cacheBytes`、`inFlightBytes`、`peakInFlightBytes`、`backpressure`、`failures`。核对 `transfer` 文件（`node` 是否在 `peers`、每 peer 地址/`serverName`/trust、`cacheBytes`/`inFlightBytes`/`timeoutMs`/`ttlSeconds`）、数据证书与 `pki.json` 吊销、数据身份是否被误加入 `control.workers`、端口/防火墙/节点时钟、目标 Worker 响应、共享对象是否可读。0.2 候选用 Worker 自己的 `process.health` 读取 `transfer`；F17 的 `execution.transfer` 节点快照字段属 F15–F20 开发，不属 0.2。直传正常时只有本地命中或 `remoteBytes=0` 不足以证明跨节点生效，需看到 `remoteBytes`/`remoteHits` 增长。
- **原因：** 数据身份证书/CA/吊销/时钟不匹配；端口未开放；消费端慢或回执超时；缓存满或淘汰；在途额度/块大小/网络带宽饱和；`timeoutMs` 过短；路由提示缺失或发布方不在当前分配；播放源与目标数据身份配置不一致；共享对象也不可达时同步直接失败（不是直传问题）。
- **处置：** 先查慢节点/网络/目标锁与配额，再核对数据证书/吊销/端口/时钟；按预算调整 `cacheBytes`/`inFlightBytes`/`timeoutMs` 需滚动重启 Worker，不要超过 64 MiB/16 MiB 的已验证夹具预算而无评估。直传失败会自动回退已校验共享对象（缓存丢失/断线/身份/协议/摘要错误均回退）；若共享回读也失败，保留原决议与目标事务，恢复后再继续。若需临时停用直传：暂停并排空相关同步后，移除各 Worker 的 `control.transfer` 并重启，确认仍能从共享对象恢复；保留 `cache` 指标与证据。不要从任务/表单传入证书、私钥、端点或宿主变量。
- **禁止：** 关闭双向 TLS/身份验证、放宽数据 peer 信任、把 `data-*` 加入控制 Worker 允许列表；为追性能忽略 `failures` 或清空账本/对象；把直传命中当作共享存储完整性或备份验证成功；在任务参数里注入 `FLOWRA_TRANSFER_*`；用旧 F04 `exchange` 指标误认 P07 直传。
- **证据入口：** [p07-transfer.md](p07-transfer.md) §读取和提交边界、§协议/健康指标；[F14](f14.md) §3.1–3.2（在途峰值、背压/失败 0）；[P12c](p12c.md)（在途峰值 253,002 字节）；[P07](p07.md)。

### 11.11 Windows 磁盘配额拒绝与磁盘/暂存故障

- **现象：** 原生作业失败/启动被拒：`disk_quota_required`（生产策略缺 `disk`）、`isolation_unavailable`（非 Linux 或 `bytesPerSecond=0`/不支持设备）、`native_staging_failed`（临时目录/磁盘写入失败，可能为 ENOSPC）；`staging_quota_exceeded`、`snapshot_quota_exceeded`；`snapshot_lock_timeout`（源端锁等待）；Worker 附近出现卷满/I/O 错误。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get job JOB_ID --json
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin resources get sync orders --json
```

核对部署平台（签名原生生产 Worker 应为 Linux）、策略 `disk` 是否存在且为正速率、设备 `major:minor` 是否为数据目录所在**整盘**（`lsblk`/`findmnt -T <数据目录>`；分区号会被内核拒绝）；核对 Worker 的 `FLOWRA_CGROUP_ROOT` 是否指向已委派 cgroup v2 子树、`cgroup.subtree_control` 是否含 `+cpu +memory +io`、Worker 是否位于叶组、Worker 是否在共享根与其他服务混跑；检查数据目录/临时目录剩余空间与 inode、内核日志/磁盘错误。`snapshot_lock_timeout` 单独核对源 MySQL 活跃 SELECT/长事务与 `SELECT` 状态，不要与磁盘满混淆。
- **原因：** 生产策略遗漏 `disk` 或速率为 0；在 Windows 上运行带磁盘配额的签名原生插件；设备填成分区/伪设备；未委派 cgroup v2 或缺 `io` 控制器；Worker 不在叶组；Worker 临时目录/磁盘满（P12c 用真实 ENOSPC 验证 4.615 秒恢复）；源端旧查询/全局读锁等待（MySQL 1205）。
- **处置：** 修复为 Linux 委派 cgroup v2 + 真实整盘设备 + 正速率，逐台重载/重启 Worker 后重新注册；不要绕过 `disk`。磁盘满时先保全决议/账本，释放非 Flowra 占用的空间或扩容后按原位点/原批次重试（`native_staging_failed` 不发布半成品）；对象/元数据卷满同时按 §11.8 处理。`snapshot_lock_timeout` 保留 5 秒读锁上限，等待旧查询/锁释放后重试并逐键核对，不强杀无关会话、不放宽断言。**Windows 节点不得用于宣称磁盘配额达标**；Windows 仅可用于 Studio/CLI/开发或已验证的非磁盘宿主场景。
- **禁止：** 删除策略 `disk` 字段、把速率设为 0、在 Windows 上无配额运行；改设备为分区或伪设备；在共享 cgroup 根直接运行 Worker；磁盘满时删除账本/对象/快照；把 `snapshot_lock_timeout` 当磁盘故障重试掩盖；改内核参数/断言“让它过”。
- **证据入口：** [P01](p01.md) §运行与信任边界、§证据/限制/回退；[P09](p09.md) §R22；[P10](p10.md) §操作与故障处理；[faults.json](evidence/p12c/faults.json)（`diskFull`：`native_staging_failed`、4.615 秒恢复、外部更新 1 次、差异 0）。

### 11.12 审计与监控缺失

- **现象：** 页面/Prometheus 无指标、告警未触发或未解除、`FlowraScrapeLost`/`FlowraNotReady`；`process.observe` 返回权限错误/无用数据；`audit_capacity_exhausted`；`events list` 看不到预期事件或归档；`flowra_audit_*` 指标缺失或容量接近上限；外部 webhook 未收到；Grafana 无面板。
- **检查：**

```bash
flowra --config /etc/flowra/coord-a/coordinator.json --identity monitor invoke process.observe --json <<< '{}'
flowra --config /etc/flowra/coord-a/coordinator.json --identity monitor invoke security.status --json <<< '{}'
flowra --config /etc/flowra/coord-a/coordinator.json --identity admin events list --limit 20 --json
```

核对监控身份在 `capabilities` 中可用（`process.observe`/`process.health`/`security.status` 及 node/process/security/algorithm 只读；同步/作业/事件需 admin）；采集器 `FLOWRA_CONFIG`/`FLOWRA_IDENTITY` 与证书/CA；是否指向当前主（备机不监听）；`ops/collect.sh` 的 textfile 目录权限、原子替换、并发/超时/轮转与每节点文件名；Prometheus 抓取目标/`up` 与 `flowra_sample_timestamp_seconds`；`promtool check rules` / `test rules`；`storage.audit` 是否在所有共享存储节点一致、是否仍 `dry_run:true`、`hot_events`/`max_events` 与已用容量；`audit_result_unknown`、`audit_sweep_failed` 日志；归档对象/索引读取是否失败；Alertmanager/外部 webhook 是否真正配置与可达（仓库不提供路由/值班配置）。
- **原因：** 用 admin 之外的受限身份读事件/同步；采集身份/证书错误或指向备机；textfile 目录不可写/被清理/多个采集器写同名序列；规则/仪表盘未加载；审计策略未配置（省略即无归档/容量限制）或 `dry_run` 未关闭；容量到 80%/上限（`audit_capacity_exhausted` 会拒绝新请求，包括监测与写入）；归档对象缺失/索引损坏；Grafana 未装、Alertmanager 未配、webhook 接收端不可达；仅监控组件故障。
- **处置：** 用独立 `monitor` 身份、当前主入口与正确 CA 恢复采集；修复 textfile 权限/并发/文件名/每节点独立文件；加载当前规则与仪表盘并验证 `firing`/`resolved`；按 [部署手册 §0.11](deployment.md#production) 与 [P12b §R24](p12b.md) 启用审计：先 `dry_run:true` 核对容量，备份元数据/对象/账本后统一改 `false` 并滚动重启；容量告警先扩容，达上限前恢复，**禁止重置序号**；归档损坏/对象缺失时从一致备份恢复并核对最早事件、跨段游标与目标账本；`audit_result_unknown` 先核对操作结果与外部副作用再决定重试。**监控停机不影响数据正确性**：P11/P12c 已验证监控停止期间写入仍追平；不要因告警未到而忽略数据面安全停写，也不把 `live/ready` 当写入授权或自动提升依据。
- **禁止：** 为省事把 admin 令牌给采集器或浏览器；修改/删除审计记录、重置序号、跳过容量上限；删除归档对象或索引“修读数”；关闭采集/规则后假装告警解除；把 `FlowraCapacity` 测试 webhook 当作生产值班通知已交付；把 `process.observe` 的 `live/ready` 当写权。
- **证据入口：** [P11](p11.md) §采集和探针、§指标口径、§实测与交接；[P12b](p12b.md) §R24；[P12c](p12c.md)（[restore.json](evidence/p12c/restore.json)：`capacityWebhook:["firing","resolved"]`、审计归档 1、首条一致）；[ops/flowra.rules.yml](../ops/flowra.rules.yml)、[ops/collect.sh](../ops/collect.sh)；[部署手册 §0.11](deployment.md#production)。
