# AI 对 Flowra 全部功能的查看与操作

[K01 / K02](kafka-export.md) 通过插件资源的 `form.fields[].options` 发现格式，`syncs.save` 提交 `target.config.format`，`syncs.test` 检查 `sink.destination` 和 `sink.format`。托管源与目标只能由同步调度写出。独立镜像用 `jobs.submit` 执行 `snapshot` 和 `apply`，从作业资源读取 `snapshot.handle` 和 `sink.nextOffset`。沿用原身份、修订校验、确认和审计。三条事件流的 `syncs.save/test/start/pause/resume/diagnose` 与镜像 `jobs.submit` 已通过 1 Coordinator + 2 Workers 生产拓扑 CLI 走查（见 [Kafka 记录](kafka-export.md#托管整链与浏览器cli-走查2026-12-29production-拓扑release-构建)）；未做全量 AI 覆盖复核，未验收。

[UI-02](ui02.md) 增加 `drafts.delete`，输入 id、expectedRevision 和独立请求号。通过 capabilities 查询角色、可用操作和 limits.maxWorkerPlugins，按 nextCursor 遍历节点。Studio 会话按证书和账号绑定，CLI 继续使用独立管理凭证。离线生成与登录入口见[覆盖清单](ai-coverage.json)。

[T03](v02/records/T03.md) 固化全站展示字典与兼容别名（词表见 [T03 展示字典](v02/design/glossary.md)），机器 ID、`plugin.toml` 清单、版本/摘要、API 字段与协议不变。CLI `flowra --help` 增补英文 Terminology：`sync`（单表或多表同步组）、`output pending`（输出待确认，只按原决议重试同一批，未确认前禁止校准/停止/移入回收站）、`pause`（不再拉新批，但在途批次仍先完成目标提交）、`drain / stop`（无在途批次且无输出待确认时的排空并停止，不提交新批次，保留目标数据、去重账本、栅栏、检查点与审计）、共享暂存（跨主机持久暂存，不是可丢缓存）与目标账本（记录已应用批次/键用于去重，按保留策略清理）、Kafka 三条链路：写入 Kafka（数据库变更 → Kafka 主题，`org.flowra.kafka.sink`）、读取 Kafka 变更（Kafka 分区 → 共享批次，`org.flowra.kafka.source`）、Kafka mirror（Kafka 专用镜像表：Kafka Flowra JSON v1 → 按主键写入只保留最新值的专用表，不是任意表复制或完整审计日志，`org.flowra.kafka.mirror`）。`capabilities describe`/资源说明同步“排空并停止”“移入回收站”“输出待确认”“共享暂存/目标账本”语义；错误响应继续保留原始 `error.code`（Studio 显示对象/影响/下一步并可复制原错误码），JSON 中的说明与插件文本始终按不可信数据处理。

[T04](v02/records/T04.md) 为集群列表进入独立 Worker 页面补齐只读查询：`flowra resources get node <id>` 返回身份、在线/心跳/租约、首次观察与在线时长、调度容量（容量/已占/余量）、有界宿主采样（CPU/内存/磁盘/网络，缺失保持 `null`）、注册目录与活动作业引用的区别、任务摘要、生命周期与管理员审计事件、脱敏配置和只读维护占位；`resources list node` 默认仍只列在线 Worker，`--filter includeOffline=true` 追加最近离线目录；`resources list job --filter worker=<id> --filter scope=current|history|all` 支持 `--filter page=N` 或 `--cursor` 分页（有界扫描）；`events list --filter resourceType=node --filter resourceId=<id>` 返回以节点为目标的审计事件。权限沿用既有角色：viewer/designer/operator 可读节点，任务需作业读取权，审计仅管理员，受限 Viewer 仅节点/安全/算法/进程；无新增写操作（排空/恢复归 T08）。页面与 CLI 共用同一接口，覆盖映射见 [ai-coverage.json](ai-coverage.json) 的 `node.worker-detail`、`node.tasks`、`node.events` 与 `t04.worker.read`；真实浏览器回归见 [t04-worker.mjs](../studio-e2e/t04-worker.mjs) 与 [T04 记录](v02/records/T04.md)。

[T05](v02/records/T05.md) 为作业/同步任务详情补齐统一只读追溯：`flowra resources get job <jobId|runId>`、`flowra runs status --run-id` 与 `GET /api/v1/jobs/{id}` 在原作业事件上附加 `trace`（`flowra.job-trace@1`），包含关联同步/同步组、尝试代次、计划与实际节点（拓扑）、每表进度、延迟分项（缺失保持 `null`，时钟异常单独标记）、检查点与待确认输出、失败与恢复路径、尝试列表、时间线、写类操作审计与操作前提/影响；旧代次/旧尝试只读且写操作被拒。`resources list job` 新增服务端 `--filter status|sync|group|worker|from|to|q` 与 `--filter page=N`，按入队时间倒序、最多扫描 4096 条并报告 `scanLimited`；`GET /api/v1/jobs?…` 与 Studio `#/job` 使用同一过滤/分页。`syncs.pause/resume/stop` 与 `jobs.cancel` 在页面上显示前提、影响并确认；结果未知先 GET 核对当前状态，不自动重发，旧尝试只读。权限沿用既有门禁：Designer 读作业但不返回同步/检查点/审计，Viewer 只读、写操作 403；共享存储后端的 `resourceType`/`resourceId` 审计过滤与本地后端一致。覆盖映射见 `job.trace`、`job.runs-list` 及 `ai-coverage.json` 的 T05 动作项；真实浏览器回归为 [t05-detail.mjs](../studio-e2e/t05-detail.mjs)，证据见 [T05 记录](v02/records/T05.md)。

[T06](v02/records/T06.md) 新增可复用数据连接与受控凭证引用：`flowra resources list connection --filter side=source|sink --filter q=…`、`flowra resources get connection <id>`，以及 `connections.save`、`connections.test`、`connections.rotate`、`connections.delete` 四个操作；对应 `GET/POST /api/v1/connections`、`GET/PUT /api/v1/connections/{id}`、`POST /api/v1/connections/{id}/test|rotate|delete`（先 `--dry-run` 再 `--confirm`）与 Studio `#/connections`、`#/connection?id=…`。连接记录只含名称、方向、插件 `id@version`、连接器类别、非敏感配置与受控凭证引用元数据：`vault` 把密钥写入既有 `management.vault` AES-256-GCM 密钥库（未配置密钥库则拒绝），`worker-alias` 只保存 Worker 私有别名，`none` 不带密钥；连接配置中的密码/令牌/密钥/连接串字段或值被拒绝（`sensitive_field_rejected`/`sensitive_value_rejected`）。`connections.test` 只在真实的在线合格 Worker 上提交只读探针（source=`discover`、sink=`test`），`lastTest` 记录真实 `workerId`/`testedAtMs`/耗时/有界结果或结构化错误；没有合格 Worker 返回 `no_eligible_worker`，不伪造节点或时间。更新/轮换/删除要求 `expectedRevision`；`connections.rotate` 与 `connections.delete` 需要 dry-run 确认令牌并仅管理员可调用；删除在用连接返回 `connection_in_use`，空闲连接删除同时移除 vault 条目。`syncs.save` 新增可选 `connections.{source,target}`：引用连接并固定保存时修订，非敏感连接配置合并入端点（显式端点配置覆盖），任务与同步详情可查连接引用；密钥不进入任务、审计、日志或 API 返回。权限：`connection` 对 admin/designer/operator 可读、Viewer 与受限 Viewer 不可枚举或直链读取（403），admin/operator 可保存与测试，仅 admin 可轮换/删除；AI CLI 与页面、管理 API 使用同一服务端门禁。覆盖映射见 `connection.record`、`connection.references`、`sync.connections`、`connection.test-result` 及 `ai-coverage.json` 的 T06 动作项；真实浏览器回归为 [t06-connections.mjs](../studio-e2e/t06-connections.mjs)，Rust 集成覆盖见 `control::t06::connections_lifecycle_real_probe_secret_boundaries_and_permissions`，证据与边界见 [T06 记录](v02/records/T06.md)。示例：

```sh
flowra resources list connection --json
flowra resources get connection conn-1a2b3c4d --json
flowra invoke connections.save --request-id conn-save-1 --json <<< '{"name":"orders-source","side":"source","plugin":{"id":"org.flowra.example.native-source","version":"0.1.0"},"config":{"rows":4},"credential":{"mode":"vault","secret":"<从 stdin 读取，不回显>"}}'
flowra invoke connections.test --request-id conn-test-1 --json <<< '{"id":"conn-1a2b3c4d"}'
flowra invoke connections.rotate --dry-run --json <<< '{"id":"conn-1a2b3c4d","expectedRevision":1,"secret":"<新密钥>"}'
flowra invoke connections.rotate --request-id conn-rotate-1 --confirm '<token>' --json <<< '{"id":"conn-1a2b3c4d","expectedRevision":1,"secret":"<新密钥>"}'
flowra invoke connections.delete --dry-run --json <<< '{"id":"conn-1a2b3c4d","expectedRevision":2}'
flowra invoke syncs.save --request-id sync-conn-1 --json <<< '{"syncId":"orders","name":"订单同步","workerId":"worker-a","connections":{"source":"conn-1a2b3c4d"}}'
```

[T07](v02/records/T07.md) 为画布编辑补齐机器入口：新增只读 `plans.diagnose`（`flowra invoke plans.diagnose --json <<< '{"draftId":"…"}'`，或内联 `taskId` + `nodes` + `edges`），一次返回全部可定位问题：`issues[].code/path/message/suggestion` 与 `nodeId/nodeIndex/edgeIndex/edge/port/field/cycle/edgeIndexes`，覆盖环路、悬空输入/输入过多、缺插件/停用插件、方向不兼容、必填/未知字段、重复/未知连线与写入目标暂不进入逻辑计划（`unsupported_plugin_kind`，T24/T29 范围）。`valid=true` 当且仅当 `issues` 为空且 `plan` 与 `plans.validate/publish` 使用同一编译器结果（仅有效时返回规范化 `plan` 预览）；诊断不发布版本、不占资源、不执行插件、不改写草稿。`plugin` 资源新增 `io` 元数据（`inputs/outputs/inputDescription/outputDescription/previewable/planNode/requiresUpstream/acceptsChanges/producesChanges/compatibility/fields`，仅来自静态清单与表单），Studio 节点库/右侧属性面板与 CLI 同源。Studio 代理新增 `POST /api/v1/plans/diagnose`、`GET /api/v1/plans?taskId=…`、`GET /api/v1/plans/{planId}`；草稿保存仍用 `drafts.save + expectedRevision`，409 `draft_conflict` 由页面展示本机与服务器修订及逐字段差异，不覆盖服务器较新修订。流程预览由 Studio 逐个节点复用既有 `jobs.preview`（独立 Worker 有界 dry-run，读取记录传给下游 transform），写入目标不提交作业、目标端零写入；未新增预览执行操作。权限：`plans.diagnose` 对 Designer 与 Admin 可用，Operator 与受限身份沿用 `plans.validate` 门禁；`plans.publish` 仍仅 Admin。覆盖映射新增 `plugin.io`、`plan.diagnosis`、`draft.conflict-compare` 与 `plans.diagnose` 动作（T07 交付时为 16 类资源、42 个操作、86 个可读项与 59 条动作映射；T08 后见下条）；真实浏览器回归为 [t07-canvas.mjs](../studio-e2e/t07-canvas.mjs)，Rust 集成覆盖见 `control::t07::canvas_diagnostics_and_publish_are_authoritative`，证据与边界见 [T07 记录](v02/records/T07.md)。

[T08](v02/records/T08.md) 为运维补齐统一 AI/CLI 入口与真实维护动作：新增只读 `workbench.overview`（`flowra invoke workbench.overview --json`，输入可选 `from`/`to` Unix 毫秒；返回 `attention/alerts/tasks/nodes/syncs/events/links/permissions`，全部由真实节点目录/宿主采样、调度作业、同步记录、共享暂存与审计推导，某源不可读仅 `available=false`）、`alerts.list`（kind/severity/objectType/objectId/from/to/page/limit）与 `events.search`（identity/operation/outcome/resourceType/resourceId/requestId/from/to/page/limit；`flowra events search --filter key=value … [--page N] [--limit N] --json`；按 seq 倒序、返回 `retention/scanned/scanLimited`）。新增 `nodes.drain` 与 `nodes.resume`（`flowra invoke nodes.drain --dry-run --json` 取得一次性确认令牌后 `--confirm TOKEN --request-id …`；输入 `{nodeId, reason?}`；仅管理员与运维可写，Viewer/Designer 403；重复/越权/请求号幂等、操作记录与 `resourceType=node` 审计均与页面同源）。Studio 代理新增 `GET /api/v1/workbench`、`GET /api/v1/alerts`、`GET /api/v1/events`、`GET /api/v1/events/{seq}`、`POST /api/v1/nodes/{id}/drain|resume`；`resources.get node` 返回真实 `maintenance/draining`（不再是只读占位），`resources.list node` 每项带 `draining`。权限：工作台/告警对读取者按资源权限裁剪（Designer 无同步/审计、Operator 无审计、受限 Viewer 仅节点/安全/算法/进程）；`events.search` 仅管理员与未受限只读身份；`nodes.*` 仅管理员/运维且需 Coordinator 调度与控制面。覆盖映射新增 `t08.workbench`、`t08.alerts`、`t08.events.search`、`t08.node.maintenance` 与 `t08.*` 动作（现为 16 类资源、47 个操作、90 个可读项与 65 条动作映射）；真实浏览器回归为 [t08-ops.mjs](../studio-e2e/t08-ops.mjs)，Rust 覆盖见 `management::workbench::tests`、`management::store` 与 `control::t08::maintenance_drain_resume_audit_and_workbench_alerts`，证据与边界见 [T08 记录](v02/records/T08.md)。

[T10](v02/records/T10.md) 为插件中心补齐机器可读的只读职责目录与版本详情：新增 `plugins.catalog` 操作（`flowra invoke plugins.catalog --json`，或 `GET /api/v1/plugins/catalog?q=…&type=…&capability=…&status=…&family=…&page=…&pageSize=…`），返回 `schema/generatedAtMs/catalogRevision/pluginsAvailable/summary/families/items/page/pageSize/total/hasMore/nextCursor/filters/registry/boundaries`；支持关键词、方向/类型、能力（`read`/`write_events`/`mirror`/`source`/`cdc`/`sink`/`stream`/`transform`）、状态（`installed`/`enabled`/`registered`/`not_installed`/`disabled`）与家族筛选及分页。`resources list/get plugin` 与 `plugins.enable/disable` 输出新增职责字段：`family/capability/capabilityLabel/direction/inputs/outputs/formats/eventSemantics/delivery/boundary/entry/deprecation/compatibility`；`resources get plugin ID@VERSION` 还返回 `known/status/runtime/installSource/signature/actions/links/references`。`references` 由真实记录汇总：Worker 注册快照（在线/最近离线）、调度作业固定插件与摘要（有界最近 512 扫描、带 `truncated`）、同步来源/目标、连接插件、已发布计划节点；按调用者资源权限裁剪，不可读返回 `available=false` 且不返回对象 ID；不编造引用或摘要。**权限与审计**：`plugins.catalog` 对 admin 与未受限 viewer 可读；Designer/Operator 作为只读操作可用；受限 viewer 仍拒绝；`resources get plugin` 沿用插件可读权限。每次发现/详情调用都走既有操作记录/审计（`resourceType=plugin`、`plugins.catalog` 或 `resources.get`），不提交作业、不启停版本、不执行插件代码，因而不会创建作业或改写已发布任务固定摘要。Kafka 家族独立聚合 `read`/`write_events`/`mirror`；事件写 Kafka 与“消费后写数据库”分别展示并明确不是同一能力。MySQL 旧 Python 源/目标（`org.flowra.mysql.snapshot@0.3.0`、`org.flowra.mysql.sink@0.2.0`）标记历史/弃用，迁移策略为新建任务显式选择 Rust `org.flowra.mysql.source@1.3.1` / `org.flowra.mysql.sink@1.3.0`，不静默升级旧任务。T11 离线导入与 T12 按任务运行时加载/卸载仍是未交付边界，`runtime.available=false`、`owner=T12`，详情页不提前宣称。覆盖映射新增 `plugin.responsibility`、`plugin.registry-overview`、`plugin.version-detail`、`plugins.catalog` 动作，并为 `plugins.enable/disable` 增补 T10 页面/权限回归映射（现为 16 类资源、48 个操作、93 条可读项与 66 条动作映射；由清单双向校验）；真实浏览器回归为 [t10-plugins.mjs](../studio-e2e/t10-plugins.mjs)，Rust 覆盖见 `plugin::responsibility::tests`、`management::plugin_catalog::tests`、`control::t10::plugin_catalog_references_digest_invariance_and_role_gates`，证据与边界见 [T10 记录](v02/records/T10.md)。

[T11](v02/records/T11.md) 为插件中心补齐离线导入与版本管理：新增管理员操作 `plugins.import.begin/chunk/status/preview/commit/abort`、`plugins.uninstall`、`plugins.switch`（`flowra invoke … --json`；Studio 同源代理 `POST /api/v1/plugins/import/{begin,chunk,preview,commit,abort}`、`GET /api/v1/plugins/import/status?uploadId=…`、`POST /api/v1/plugins/version/switch`、`POST /api/v1/plugins/{id@version}/uninstall`；Studio `#/plugin-import` 与版本详情面板）。分块上传（十六进制，服务端 4 KiB–128 KiB/块，默认 128 KiB，≤512 块；归档 ≤36 MiB、64 条目；8 活动会话/128 MiB 暂存/30 分钟 TTL）→ 静态预览（清单/摘要/信任/离线依赖/冲突/阻塞）→ 按预览摘要复核后原子登记；同版同摘要幂等（含并发/丢响应重试）、同版异摘要 `version_conflict`、缺依赖 `dependency_missing`/`dependency_disabled`、zip/gzip/越界/符号链接/重复或未知条目/安装脚本/超限/未受信历史 Python 包拒绝且无半安装。`plugins.uninstall` 在作业/计划/同步/连接/依赖引用检查后拒绝并列出 `error.details.references`/`dependents`，空闲版本仅移出可调度目录（`uninstalled=true`），历史记录/固定摘要/制品保留，同版同摘要重新导入恢复；`plugins.switch` 校验 semver 方向与活动版本后启用目标并停用同 id 其它已启用版本，旧版保留、已发布任务 pin 不变。`plugins.import.*`（含只读 status/preview）与 uninstall/switch 仅管理员；幂等 requestId/审计/操作记录沿用通用管线。CLI stdin 上限 64 KiB，大分块需显式 `chunkSize`（≤16 KiB）；浏览器/管理通道默认 128 KiB。覆盖清单新增 6 条可读项与 8 条动作映射（99/74；16 类资源/56 操作）；真实浏览器回归见 [t11-plugin-import.mjs](../studio-e2e/t11-plugin-import.mjs) 与 [T11 记录](v02/records/T11.md)。

[文档中心](README.md) · [发现与调用](#发现调用和验证) · [覆盖清单](ai-coverage.json) · [排期](development-plan.md) · [架构](architecture.md) · [插件契约](plugins.md) · [Studio](studio.md)

<details>
<summary>按版本查阅实现变化与兼容性说明</summary>

[流作业与维表回查](stream-worker.md)通过插件元数据、jobs.validate、jobs.submit、resources get job、runs status 和 jobs.cancel 暴露。snapshot 的 action 和 session_mode 与 Studio 配置相同，continuous-v1 正常结束可核对 result.sessionRounds。只读节点资源的 execution.transfer 可供诊断。镜像修复是数据库维护操作，需同一数据库身份复核摘要和确认值。

[P12c](p12c.md) 起，TLS 管理入口的 viewer 仅能读取 node、process、security、algorithm，调用 `process.health`、`process.observe`、`security.status`。先用 `flowra --identity NAME capabilities --json` 核对身份、资源和可用操作。浏览器证书映射到相同身份后使用同一权限。轮换令牌后重新预演，遇到旧请求冲突先查原操作，禁止直接换 ID 重发。下文更宽的 viewer 示例限开发模式。

单表和多表 `syncs.save` 的 `pollIntervalMs` 接受 50–60000 的整数，单位为毫秒。新建省略取 50，修改草稿省略保留原值。越界返回 `invalid_poll_interval`，位置为 `/pollIntervalMs`。可用 `resources get sync` 复核任务保存值与 `progress.source.nextPollAtMs`。该间隔只影响增量轮询。

[P11b](p12b.md) 启用共享审计策略时，`process.observe` 的 Prometheus 输出增加 `flowra_audit_` 指标。归档沿用 `events list` 和事件详情原权限与游标。预留失败阻止操作，容量用尽返回 `audit_capacity_exhausted`，查目标准入前先核对事件和原请求结果。

[P11](p11.md) 新增 viewer 可用的 `flowra invoke process.observe`。输入 `{"syncIds":["orders.t0"]}`，节点采集可传 `{}`。输出 `live`、`ready`、`nodeId`、`sampledAtMs`、`prometheus` 和 `traces`。按 `nodeId`、`syncId`、`revision`、`runId`、`jobId` 和 `checkpointId` 回查，不缓存确认令牌。采样写审计，不留操作结果副本。同步详情 `progress.lag` 增加源时间、确认耗时、位点差和时钟异常。T07 交付时清单为 16 类资源、42 个操作、86 个可读项与 59 条动作映射；T08 后为 47 个操作、90 个可读项与 65 条动作映射。

[P10](p10.md) 通过 `resources get sync ID` 读取 `lifecycle`、`members[].lifecycle`、`retirement`、`scopeDigest`。`resources get snapshot DIGEST` 返回共享快照引用计数和 `capacity`。排空后向 `syncs.stop`、`syncs.delete` 或 `syncs.takeover` 传 `syncId` 与最新 `scopeDigest`，先 `--dry-run` 核对 `affected`，再以同一输入 `--confirm TOKEN`。响应丢失时按原请求 ID 重试，修订冲突须重新预览。接管保留原写者身份，另行调用 `syncs.resume` 恢复。见[自动化核对](../scripts/test_p10_cluster.py)。

## P07–P09 覆盖清单

通过 `capabilities describe` 和既有身份查询下列操作。Studio 与 CLI 共用管理接口、授权、修订冲突检查和审计。

| 入口 | 字段与核对方法 |
| --- | --- |
| 多表向导与整库发现 | `syncs.save` 传 `tables`、`rangeShards`、`autoIncludeTables`、`scheduling`。整库传 `["*"]`，执行 `syncs.test` 后等待 `group.discovering=false`。检查 `checks.source.error`，拒绝截断结果。再次测试成员，读取 `members[].wizard`，按 `expectedRevision` 确认映射后启动。 |
| 群组和成员进度 | `resources list sync` 返回父项，`resources get sync ID` 或 `syncs.diagnose` 查看 `group.tables`、`members` 和成员的 `progress.ranges`、`progress.checkpoint`。通过 `resources get job ID` 核对分片作业分配。 |
| 操作和恢复 | 对父项调用 `syncs.start/pause/resume`。自动新增表只允许空目标和匹配映射。先修正结构或权限再恢复，禁止删除已有数据来绕过保护。校准针对单个成员，仍需预览与确认，待确认输出先重试。 |
| Worker 和管理服务 | 在对应 Worker 调用 `process.health` 检查 `transfer` 的命中、在途字节和背压。版本响应 `server.api` 提供并发、队满、时限与控制器指标。网络超时后先按原请求核对状态。 |
| [P09 主协调者](p09.md) | 按候选配置调用 `process.health`，检查 `leadership.role/epoch/leaseMs` 和 `workers`。备用不监听，连接失败不证明其它节点持租。沿用管理员 `process.shutdown` 的预览、确认和审计流程主动让主，再核对新主代次递增、Worker 重连和待确认输出。禁止向其它候选盲重放变更。见 [CLI 故障测试](../scripts/test_p09_cluster.py)。 |

见 [Docker CLI 验证](../scripts/p07_scenarios.py)、[浏览器验证](../studio-e2e/p06.mjs) 与 [P08 时限回归](p08-deadlines.md)。

[P01a](p01.md) 增加 `plugin.native` 可读项与动作映射（合计 63/40）。用 `resources get plugin` 查权限、版本与摘要，`jobs.validate` 试算，`jobs.submit` 提交，`runs status` 或 `resources get job` 查看分页记录、目标结果或拒绝原因。沿用原有身份、权限和审计。Worker 私有授权由部署方设置，不能通过插件包或作业自授权。

</details>

**同一身份、同一版本、同一环境下，人能在 Flowra 查看什么，AI 就能读取什么。人能完成什么操作，AI 就能完成什么操作，并核对结果。** 这条要求适用于整个产品及后续扩展，覆盖 Studio、管理 API、本地控制台、部署运维工具和插件暴露的能力。**F05a 已交付本机管理 API、统一能力目录与非交互 `flowra` JSON CLI，并补齐 F01–F05 已有能力**（[F05a 实现与取证](f05a.md)、[机器可读覆盖清单](ai-coverage.json)）；现有 `--console` 继续作为开发调试入口。**F06 已把本地 Studio 的插件目录、动态表单、草稿保存/重开、受限只读预览和集群节点列表接入同一管理服务**（[F06 实现与取证](f06.md)），新增 `draft` 资源与 `drafts.save`、`jobs.preview` 操作；[F06a](f06a.md) 加入草稿运行策略、调度试算和队列。**F07 已在全新隔离环境按同一清单逐项实测 AI 读写覆盖、viewer 权限、真实效果与 Studio 双向一致性**（[F07 验收](f07.md)）：39/39 可读项、19/19 动作映射、8/8 资源、13/13 操作。**F08 已交付计划校验、不可变任务版本、内置流算子契约与确定性分片**（[F08](f08.md)）：新增 `plan`、`operator` 资源与 `plans.validate`、`plans.publish`、`plans.shards` 操作，清单扩展为 47 条可读项与 22 条动作映射（10 资源类型、16 操作），viewer 可校验/试算、仅管理员可发布。**F09 已交付检查点协议层**（[F09](f09.md)）：新增 `checkpointRun`、`checkpoint`、`snapshot` 资源与 `checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput` 七个管理员写操作，清单扩展为 **53 条可读项与 29 条动作映射**（13 资源类型、23 操作）；viewer 可读取运行/检查点/共享快照，全部写操作与快照字节仅在当前执行代次被接受，Worker 返回 `coordinator_only`。[F10](f10.md) 沿用插件目录、作业、运行与审计入口。新增 1 条可读映射与 1 条动作映射（合计 54/30）。管理员可通过 `jobs.preview` 和 `jobs.submit` 调用源的 `discover/read`，仅正式提交支持 `snapshot`。通过 `resources get job` 读取预检结果、快照摘要或错误，`jobs.cancel` 取消。viewer 仍可读取作业中的有界预览内容，不能提交或取消。

[F11](f11.md) 增加 `source.cdc` 可读与动作映射各一条（55/31）。用 `resources get plugin org.flowra.mysql.snapshot@0.3.0`（F12 起；F11 原为 0.2.0）读取配置和说明。指定表与句柄后通过 `jobs.preview` 的 `discover` 核对 `result.preflight.resume`。通过 `jobs.submit` 的 `snapshot` 建立或续读，在 `resources get job` 核对 `result.snapshot.base`、`start`、`position`、`transactions`、`changes` 与 `handle`。权限、审计、幂等键和取消入口沿用 F10。

[F12](f12.md) 增加 `output.sink` 可读与动作映射各一条，并在 `plugin.catalog` 增加可选 `outputLevel` 字段（56/32）。用 `resources get plugin org.flowra.mysql.sink@0.2.0`（F12 原验收版本为 0.1.0，F13 新增只读 `test` 与校准 `rebase` 后升版）发现 `type=sink`、`placement=outputs`、`permissions=["python-sink-v1"]`、`outputLevel` 与 `profile/schema_policy` 表单。`jobs.preview` 只允许 `inspect` 与只读 `test`：核对 `result.sink.schemaStatus`、`schemaClassification`、`batchStatus`、`ledger`（或 `connected/tableExists/columns/hasExistingRows`）且不创建账本表；`apply`、`rebase` 与 `snapshot` 一样在预览返回 `unsupported_operation`。`jobs.submit` 的 `apply` 要求 `required` 单 Worker 与 `input.batch`，结果字段见 `result.sink.*`（含 `applied/alreadyApplied/seq/schemaVersion/output.level`）；viewer 提交被拒绝，目标结构与错误由作业 `error` 呈现。权限、审计、幂等键与取消入口沿用 F10。

[F13](f13.md) 接管本机单表同步的五步向导、执行与诊断，新增 `sync` 资源与 `syncs.save/test/start/pause/resume/calibrate/diagnose` 七个操作，覆盖清单扩为 **62 条可读项与 39 条动作映射**（14 资源、30 操作）。`resources get sync <id>` 返回 `wizard`（5 步、阻塞与字段路径）、`checks`（源/目标只读预览状态与结果）、`mapping`（自动列匹配、类型收窄、目标已有数据/账本阻塞）、`progress`（全量提交后精确行数/分片、目标 seq、累计写入/删除、增量事务/变更、源位置与延迟）、`diagnostics`、`history`、`calibrations`。目标插件当前版本升为 `org.flowra.mysql.sink@0.2.0`，只读 `test` 可经 `jobs.preview` 预览，`apply`/`rebase` 禁止预览。viewer 可读取列表/详情并调用只读 `syncs.diagnose`，全部写操作需要管理员；Coordinator 执行控制，Worker 返回 `coordinator_only`。见下方 F13 节与 [F13 实现与取证](f13.md)。

[P03](p03.md) 新增只读 `security` 资源与 `security.status` 操作，并交付离线 `flowra security` 子命令，覆盖清单扩为 **65 条可读项与 43 条动作映射**（15 资源、31 操作）。`resources get security <node>` 或 `invoke security.status` 返回 `nodeId`、`deploymentMode`、`loopbackAllowed`、`controlMutualTls`、`managementTls`、`vaultConfigured`、`secretBackedIdentities`；只读且不返回令牌、密码、私钥或证书原文。PKI 签发/轮换/吊销与 vault 写入/导出是离线运维命令（不经过在线管理 API，避免私钥进入响应/操作记录/审计）；秘密只从有界 stdin 输入，输出仅元数据，导出只写新建 0600 文件。部署、轮换与回退步骤见 [P03](p03.md) 与[部署手册](deployment.md)。

AI 应能从一个入口自行找到资源、字段含义、关联对象和可用动作，获取当前值与历史，规划修改、执行、观察进度、处理失败、验证效果。不能要求 AI 预先知道资源 ID、解析界面文案、模拟点击、直接改库或依赖某款模型。Studio 仍是面向人的主要入口。

## 覆盖范围

下表列出需要核对的代表性路径。完整范围以各版本实际提供的所有信息和动作取并集，表中没有列出的能力也要覆盖。

| 领域 | 可查看 | 可操作 |
| --- | --- | --- |
| 部署、集群和节点 | 环境、版本、配置、健康、证书状态、会话、租约、拓扑、资源和网络 | 初始化、启动、停止、注册、配置、排空、扩缩容、升级、回退 |
| 调度与数据通道 | 池、标签、约束、优先级、候选排除原因、分配、在途字节、背压和错误 | 设置策略、试算、提交、取消、重调度、执行诊断 |
| 插件、连接与数据 | 目录、字段模式、版本和摘要、连接、库表、列、映射和有权查看的数据 | 安装、启停、升级、卸载、创建连接、测试、发现、选表、预览和校验 |
| Studio、同步、画布和 SQL | 页面中的字段、选项、默认值、草稿、布局、节点、连线、计划、版本和差异 | 新建、编辑、移动、连线、保存、导入导出、验证、发布、回滚和删除 |
| 运行、CDC 与状态 | 分片、吞吐、延迟、位点、水位线、快照、提交、对账和恢复历史 | 启动、暂停、恢复、停止、重试、保存点、重放、重新校准和修复 |
| 观测与故障 | 日志、事件、告警、指标原值与时间序列、追踪、错误位置、诊断和报告 | 筛选、分页、订阅、导出、配置告警、确认、静默和排障 |
| 系统管理与安全 | 全局设置、用户、角色、授权、配额、凭证引用、审计和备份 | 管理配置、成员、权限、凭证轮换、备份、还原和其他管理操作 |

图表提供原始数值、单位、时间范围和维度。画布提供可读写的结构与布局。向导提供各步依赖、动态选项、校验结果和可继续的步骤。下载、上传、批量操作和长任务要有等价的机器接口。界面所显示的禁用原因、空状态和修复入口同样可查询。写入后可以重新读取实际状态，并能在 Studio 中打开同一个对象。

## 放在 F05 与 F06 之间（F05a 已实现）

F05a 已交付统一能力目录、回环管理接口和非交互 `flowra` JSON CLI，补齐 F01 到 F05 已有功能，包括无控制连接开发模式、各进程健康与确认关闭、校验/提交/取消/状态、直传指标及插件管理。实现采用本地令牌身份（`admin`/`viewer`）、持久幂等索引/操作记录/审计事件流与能力 schema。F06 在此基础上增加草稿资源、草稿幂等保存与受限预览作业操作，浏览器 Studio 通过本机回环 HTTP 代理调用同一管理 API；`docs/ai-coverage.json` 扩展为 **39 条可读项、19 条动作映射**，覆盖 F01–F06a，双向对照目录（8/8 资源类型、13/13 操作）并通过字段 schema 校验。F06 起每项功能随实现同步交付 AI 入口和测试。F07 不增加产品能力或映射：在真实新集群通过 `flowra`、Studio HTTP 与 Chromium 逐项复核同一清单、权限与实际结果，并把验收脚本保留为回归入口（[F07](f07.md)）。未来功能在对应里程碑落地，不能提前声明支持。CLI 先行，可按需要增加 MCP 适配器，共用目录、权限、执行路径和验收用例。无需绑定特定模型。

## 发现、调用和验证

1. 从 `capabilities` 读取接口版本、资源类型、操作 ID、说明、输入输出模式、权限范围、影响、确认要求和支持的过滤条件。区分未实现、无权限、暂不可用与当前状态不允许，避免泄露无权查看的对象。
2. 通过通用资源接口列举、搜索和读取详情。返回稳定 ID、版本、关联对象、可执行动作及不可用原因。支持按需枚举嵌套字段、翻页、时间范围、事件游标和断线续读。大文件和长日志分块传输，有界响应不静默截断。
3. 通过通用调用接口执行目录声明的任意操作。专用子命令可简化常见操作。新增模块、插件及其自定义动作只注册一次，兼容的现有 CLI 即可发现和调用。权限、状态和版本在执行时重新校验。
4. 写操作可先取得影响范围和差异。对产品要求确认的动作，返回具体目标、版本、影响和确认流程。AI 可提交经授权的确认并继续执行。目标、范围或版本改变时重新核对。支持与人工相同的取消、恢复和回退能力，并明确不可逆后果。
5. 长任务返回独立的执行 ID，支持查进度、等待、订阅事件、查询最终状态和逐项结果。响应丢失时可定位原操作。失败时提供机器可读原因、是否可重试、修复动作和受影响对象。

## 一次调用的约定

以下命令与字段现已由 `flowra` 实现；同步任务的暂停/恢复与校准已由 F13 交付，普通插件作业的逐作业暂停恢复仍未提供，不会被伪装成成功。F06 已交付受限数据预览（`jobs.preview`），只接受已启用的 source/transform 插件，`transform` 输入最多 100 条，经调度在匹配 Worker 上执行，受 32 KiB 结果与燃料上限约束，不实例化写入端，详见 [f06.md](f06.md)。在线操作使用共享管理服务。初始化、服务尚未启动和离线诊断通过受权的本地配置校验/发现流程完成，受相同的配置校验与约束；业务执行和数据预览始终由调度选中的独立 Worker 完成。F05a 的具体传输、身份、确认与幂等约定见 [f05a.md](f05a.md)。

```sh
flowra capabilities --json
flowra capabilities describe OPERATION_ID --json
flowra resources list RESOURCE_TYPE --json
flowra resources get RESOURCE_TYPE RESOURCE_ID --json
flowra invoke OPERATION_ID --json --dry-run < input.json
flowra invoke OPERATION_ID --json --request-id change-01 < input.json
flowra operations status EXECUTION_ID --json
flowra events list --cursor CURSOR --json
flowra events search --filter operation=nodes.drain --filter requestId=t08-drain-1 --page 1 --limit 20 --json
flowra invoke workbench.overview --json <<< '{"from":1798640000000,"to":1798643600000}'
flowra invoke alerts.list --json <<< '{"kind":"node_slow","severity":"warning","limit":20}'
flowra invoke nodes.drain --dry-run --json <<< '{"nodeId":"worker-a","reason":"maintenance window"}'
flowra invoke nodes.drain --request-id drain-worker-a-01 --confirm TOKEN --json <<< '{"nodeId":"worker-a","reason":"maintenance window"}'
flowra invoke nodes.resume --dry-run --json <<< '{"nodeId":"worker-a"}'
flowra plugins list --json
flowra jobs validate --json < job.json
flowra jobs submit --json --request-id demo-01 < job.json
flowra runs status --json --run-id RUN_ID
flowra runs cancel --json --run-id RUN_ID --request-id demo-stop-01
flowra invoke jobs.preview --json --request-id preview-01 < preview.json
flowra invoke drafts.save --json --request-id draft-save-01 < draft.json
flowra resources list draft --json
```

### F06a 运行设置与试算

从 `capabilities` 获取 `schedulingDefaults`、`algorithms`、`priorities` 和调用身份。结合 `resources list node` 读取资源池与 Worker。通过 `drafts.save` 保存完整 `scheduling`，用 `resources get draft` 核对。将策略字段展开到作业顶层后执行 `jobs validate`，按 `snapshotAtMs`、`candidates`、`assignments`、`blocked` 核对试算。用 `invoke jobs.queue` 查询实际等待队列。写操作仍需管理员身份。见 [F06a 示例](f06a.md)。

### F06 新增的 AI 入口

- `resources list draft` / `resources get draft <id>`：列表返回摘要，详情返回稳定节点 ID、固定插件 `id@version`、原始配置（包括显式空串、`0`、`false` 与未知字段）、位置、边和修订号。可与 Studio 草稿列表/节点编辑互相核对。
- `invoke drafts.save --request-id …`：写入草稿；用当前 `expectedRevision` 防止并发覆盖，冲突错误为 `draft_conflict`。相同 requestId/内容重放返回原响应；同键不同内容为 `request_conflict`。保存只做结构校验，不执行插件、不丢弃缺插件草稿的原始配置。
- `invoke jobs.preview --request-id …`：提交有界预览作业，输出为普通 job 事件（`job_id` 以 `preview-*` 开头，含 `run_id`、`state`、等待原因/分配与结果）。用 `resources get job <job_id>` 或 `runs.status` 轮询；Worker 未注册插件版本时为 `Pending / plugin_unavailable`，Worker 执行 `process.reload`（CLI `invoke process.reload` 在 Worker 上）后作业可继续。预览作业对 Coordinator 而言是真实作业记录与审计，不是直改 Worker。
- 页面与 AI 共享同一 `drafts.save` / `jobs.preview` 操作和校验路径；浏览器中显示的身份、禁用原因、错误字段、等待指引与 API 错误码对应。F06 的 HTTP/CLI 集成测试和真实浏览器 E2E 的结果见 [f06.md](f06.md)。

### F08 计划、版本与分片

`capabilities` 新增 `streamOperators`（内置算子的版本、接受的输入/输出变更模式、是否有状态与输入边数量；F08 为 6 个，F19 新增区间连接与维表连接后共 8 个，见 [f19](f19.md)）与 `planningDefaults`（状态 schema/编码/身份版本、键编码版本、默认分片与上限）。`resources list operator` / `resources get operator <id@version>` 读取只读契约，不执行算子。计划操作只在 Coordinator 可用；Worker 返回 `coordinator_only`。viewer 可以调用只读的 `plans.validate`、`plans.shards`，但不能发布。

```sh
flowra resources list operator --json
flowra resources list operator --limit 2 --cursor 2 --json
flowra resources get operator flowra.keyed-sum@1 --json
flowra invoke plans.validate --json < plan.json
flowra invoke plans.publish --request-id publish-01 --dry-run --json < plan.json
flowra invoke plans.publish --request-id publish-01 --json < plan.json
flowra invoke plans.publish --request-id publish-draft-01 --json <<< '{"draftId":"orders-draft"}'
flowra resources list plan --filter taskId=orders-pipeline --limit 2 --json
flowra resources get plan orders-pipeline@1 --json
flowra invoke plans.shards --json <<< '{"keys":[{"order_id":1},{"order_id":10}],"sharding":{"keyGroups":64,"units":4}}'
```

- `plans.validate` 返回 `valid:true` 与规范化计划预览（`taskId`、`name`、`digest`、`stateIdentity`、`stateIdentityVersion`、`stateSchemaVersion`、`stateEncoding`、`sharding`、`scheduling`、`nodes`、`edges`、`outputs`），不创建版本、不占资源、不执行插件。节点配置按插件表单补全默认值或按内置算子规则归一化，插件版本固定到 `{id, version, digest}`，节点排序规范化，`position` 等布局数据不进入结果。错误带请求内 JSON Pointer：如环路 `cycle_detected /edges`、自环 `/edges/0`、缺字段 `required_field /nodes/1/config/column`、不兼容变更模式 `unsupported_change_mode /edges/1`、插件禁用/缺失 `/nodes/0/plugin`（`kind:"failed"`，退出码 1）、非法分片 `/sharding/units`。
- `plans.diagnose` 返回 `{valid, issues[], summary:{nodes,edges,errors,warnings}, plan?}`。与 `plans.validate` 只报首个错误不同，它一次列出全部可定位问题（同一问题不静默丢弃），每项含 `severity/code/path/message/suggestion`，按需附 `nodeId/nodeIndex/edgeIndex/edge/port/field/cycle/edgeIndexes`；`port` 取值 `in|out|config|plugin|operator|node|edge|scheduling`。无结构问题时运行同一编译器，`valid` 与 `plans.validate`/`plans.publish` 一致，并在有效时返回 `plan` 预览；不写草稿、不发布、不占资源、不执行插件。示例：`flowra invoke plans.diagnose --json <<< '{"draftId":"orders-draft"}'`。
- `plans.publish` 需要管理员与 `requestId`。返回存储的任务版本加 `created`：语义内容相同的发布（包括只改位置、顺序、显示名称或默认值写法）幂等返回原版本 `created:false`，语义变化创建 `taskId@2`… 等不可变新版本；同一 `requestId` 同内容重放返回原响应并带 `replayed:true`，不同内容返回 `request_conflict`。`--dry-run` 只返回 `{dryRun:true, preview:{existing, planId, version, plan}}` 且不写库。草稿发布用 `{"draftId":"…"}`，读取草稿的节点、连线、`scheduling` 与名称；可附 `taskId`、`sharding`。节点 `stateId` 为 `{taskId}/{nodeId}`，拖动布局或修改配置不会改变它；`stateIdentity` 只随任务 ID 或节点集合变化。完整字段与限制见 [F08](f08.md)。
- `plans.shards` 返回规范化 `sharding` 与 `assignments:[{index,keyGroup,unit}]`；只接受 null、布尔、i64、字符串、数组与字符串键对象，拒绝浮点/超出 i64 的整数（`invalid_key /keys/{i}`）。相同键、键组数、并行度在任何进程返回相同结果；不读不写状态。
- `resources list plan` 摘要含 `planId`、`taskId`、`version`、`name`、`digest`、`stateIdentity`、`stateSchemaVersion`、`sharding`、`nodeCount`、`publishedAtMs`、`publishedBy`，按任务 ID 升序、任务内版本降序分页，可按 `taskId` 过滤；`resources get plan <taskId>@<version>` 返回完整不可变版本（列表/详情无 `created`）。不存在的版本为 `resource_not_found`，缺少 `@` 为 `invalid_resource_id`。计划版本保存在 Coordinator 管理库（schema v3），重启后仍可读取。状态引擎、定时器与内置算子参考执行是 Rust 库能力，不经管理 API 执行，详见 [F08](f08.md)。

### F09 检查点、共享快照与恢复

`capabilities` 新增 `checkpointDefaults`（`format="flowra-checkpoint@1"`、`stateEncoding="flowra-state@1"`、共享目录内的 `checkpoints.sqlite`/`snapshots` 与参与者、快照、位点、输出句柄、清单上限）。新增资源 `checkpointRun`（列表/`get <runId>`）、`checkpoint`（列表可按 `runId` 与派生 `state` 过滤，`get <runId>@<checkpointId>`）和 `snapshot`（列表摘要、`get <digest>` 返回经 SHA-256 校验的完整状态）。新增管理员操作 `checkpoints.open/start/snapshot/prepare/resolve/recover/migrate/ackOutput`，全部要求在 Coordinator、不支持 `--dry-run` 且需要 `requestId`；Worker 返回 `coordinator_only`，viewer 只读资源、写操作被拒。

```sh
flowra invoke checkpoints.open --request-id open-1 --json <<< '{"runId":"orders-run","planId":"orders-summary@1","participants":[{"id":"src","kind":"source"},{"id":"agg","kind":"operator"},{"id":"out","kind":"sink"}]}'
flowra invoke checkpoints.start --request-id start-1 --json <<< '{"runId":"orders-run","generation":1}'
flowra invoke checkpoints.snapshot --request-id snap-1 --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","state":{"encoding":"flowra-state@1","scope":null,"watermark":100,"nextTimerSeq":0,"keyedValues":[],"keyedLists":[],"keyedMaps":[],"operatorLists":[],"timers":[]}}'
flowra invoke checkpoints.prepare --request-id prep-src-1 --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"src","position":{"pos":1234}}'
flowra invoke checkpoints.prepare --request-id prep-agg-1 --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","snapshotDigest":"<快照摘要>"}'
flowra invoke checkpoints.prepare --request-id prep-out-1 --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"out","outputHandle":{"txn":"txn-01"}}'
flowra invoke checkpoints.resolve --request-id resolve-1 --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1}'
flowra invoke checkpoints.ackOutput --request-id ack-1 --json <<< '{"runId":"orders-run","generation":1,"handleId":"orders-run:1:out","outcome":"committed"}'
flowra invoke checkpoints.recover --request-id recover-1 --json <<< '{"runId":"orders-run"}'
flowra resources get checkpoint orders-run@1 --json
flowra resources get snapshot <digest> --json
```

- `checkpoints.open` 只接受已发布 `planId`，固定计划的 `digest`、`stateIdentity`、`stateEncoding`、`sharding` 与参与者；相同内容重复打开 `created=false`，不同内容 `run_conflict`。`checkpoints.start` 在当前代次创建下一个 `checkpointId`；未决检查点存在返回 `checkpoint_in_progress`，`commit_pending` 句柄未确认返回 `outputs_pending`。`checkpoints.snapshot` 仅 operator 可上传严格 `flowra-state@1` 文档（≤256 KiB），内容寻址共享、相同内容重试幂等、不同内容 `snapshot_conflict`；`checkpoints.prepare` 按参与者类型只接受 `position`、`snapshotDigest` 或 `outputHandle` 之一，重复相同内容 `alreadyPrepared=true`，不同内容 `prepare_conflict`。`checkpoints.resolve` 在全部准备且快照经长度/SHA-256 校验后原子写入 `commit` 决议、清单与 `commit_pending` 句柄，重复调用 `created=false`。`checkpoints.ackOutput` 仅接受已有提交决议的句柄，幂等返回 `alreadyAcknowledged`。`checkpoints.recover` 在事务中递增代次，未提交检查点回滚到最后已提交位点/快照并中止其句柄（`action=rollback`），已有提交决议时返回 `action=commit_pending` 与 `pendingOutputs`，不回滚。`checkpoints.migrate` 在共享存储中把已静默运行的计划指针迁到兼容的新版本（`incompatible_savepoint`/`migration_blocked`/`savepoint_mismatch` 时保持原指针与代次）。旧代次对五条写路径（start/snapshot/prepare/resolve/ackOutput）一律 `stale_generation`（`kind=conflict`、`retryable=false`）；完整字段、错误码与边界见 [F09](f09.md)。多输入屏障对齐器是 Rust 库能力 `flowra::plan::barrier`，未接入 Worker 流任务执行。

### F13 同步向导、进度、延迟、暂停恢复、校准与诊断

新增资源 `sync`（`resources list sync` 可用 `filter=status=…` / `mode=…`，列表返回摘要；`resources get sync <id>` 返回完整记录，`status` 为 `draft/running/pausing/paused/completed/failed` 之一）。

```sh
flowra resources list sync --filter status=running --json
flowra resources get sync orders-sync --json
flowra invoke syncs.save --request-id save-1 --json < sync-save.json
flowra invoke syncs.test --request-id test-1 --json <<< '{"syncId":"orders-sync"}'
flowra invoke syncs.start --request-id start-1 --json <<< '{"syncId":"orders-sync"}'
flowra invoke syncs.pause --request-id pause-1 --json <<< '{"syncId":"orders-sync"}'
flowra invoke syncs.resume --request-id resume-1 --json <<< '{"syncId":"orders-sync"}'
flowra invoke syncs.calibrate --dry-run --json <<< '{"syncId":"orders-sync"}'
flowra invoke syncs.calibrate --request-id calibrate-1 --confirm <token> --json <<< '{"syncId":"orders-sync"}'
flowra invoke syncs.diagnose --request-id diag-1 --json <<< '{"syncId":"orders-sync"}'
```

- `syncs.save`：`syncId`（≤32 字符标识符）、可选 `name`、`expectedRevision`、`workerId`、`source`/`target`（`{plugin:{id,version},config:{…}}`）、`table`、`mode`（默认 `full_and_incremental`，可选 `snapshot_only`）、`mapping:{confirmed}`、`scheduling`、`pollIntervalMs`。新建时 `expectedRevision` 省略或为 0；更新必须精确匹配当前 revision，否则 `sync_revision_conflict`；启动后的任务拒绝编辑 `sync_not_editable`。连接相关字段或方式变化会清除检查，表变化保留连接检查但要求重新核对表范围；重新测试会清除映射确认。
- `syncs.test`：只接受草稿，返回更新后的同步记录，`checks.source/target` 初始为 `pending`，管理线程轮询 Worker 上的只读预览子作业后写为 `ok` 或 `error`（含 `code/path/message`）；`checks.generation` 递增，旧子作业结果不会写入新代次。源 `discover` 带表时 `checks.source.result.schema/preflight` 给出字段与日志预检；不带表时 `tables` 列出最多 20 张表并缓存 `checks.tablesCache`（此时源配置的 `cdc` 为空，不向原生源请求游标，使页面的连接测试可先发现表）。目标 `test` 返回 `checks.target.result.sink.{connected,serverVersion,database,table,tableExists,columns,hasExistingRows,ledger}`。不创建目标表或账本。
- `syncs.start`：验证 `wizard.readyToStart=true`，否则返回首个阻塞码及字段路径（如 `connection_test_required /checks`、`table_required /table`、`table_check_required /checks`、`incremental_not_ready /mode`、`target_table_missing /target/config/profile`、`target_extra_columns`、`target_column_missing`、`target_column_narrowed`、`mapping_unconfirmed /mapping/confirmed`、`target_ledger_exists`）；通过后固定源/目标插件 `version/digest` 并返回已提交首批源作业的任务记录。重复启动（即使新 `requestId`）返回 `sync_already_started`。Coordinator 负责编排，数据作业全部经调度在指定 Worker 执行；`syncs.test/start/pause/resume/calibrate` 对 Worker 返回 `coordinator_only`，未注册调度时为 `dispatch_unavailable`；普通插件作业没有暂停/恢复语义。
- `syncs.pause`/`syncs.resume`：`pause` 从 `running` 进入 `pausing`（无在途或待写批次时可立即 `paused`）；等待当前批次在目标提交完成且不再提交下一批后为 `paused`。`resume` 接受 `paused` 或 `pausing`，恢复 `running` 并从 `runtime.source_handle` 续读；已完成返回 `sync_completed`，失败返回 `sync_failed`，草稿返回 `sync_not_started`。
- `syncs.calibrate`：`dryRun=true` 是只读预览，返回 `preview.scope`（`action=rebuild_baseline`、`affectedTable`、`source.readsAllRows/newSnapshotId`、`target.overwritesMatchingKeys/deletesExtraTargetRows/destructive`、`lineage.previousGeneration/previousSourceHandle/previousAppliedSeq/previousAppliedHead/oldHandlesRemainStale`、`notAffected`）并在 `confirmation` 返回一次性 `token/expiresAtMs`；`preview.lastValid` 与 `preview.diagnostics` 同资源字段。实际执行必须提供 `requestId` 与 `--confirm TOKEN`，否则 `confirmation_required`、`confirmation_invalid/expired`。只有 `paused/failed` 可校准；`running`→`sync_running`，`pausing`→`sync_pausing`（可重试），`draft`→`sync_not_started`，`completed`→`sync_completed`。确认后生成新 `generation`/`snapshotId`，源重读全量快照，目标 `rebase` 在对账事务内覆盖源键并删除多余目标键；成功记录 `calibrations`，旧代次句柄继续失效并继续增量轮询。危险结构变化仍阻止为 `schema_change_blocked`。
- 进度与延迟：`progress.phase=draft|snapshot|apply|reconcile|incremental|idle|paused|pausing|completed|failed`，`base.{state,rowsRead,shards,transactions,mergedChanges,completedAtMs,estimated=false,progressKind="measured-after-batch"}`，`incremental.{state,batches,transactions,changes,emptyBatches,lastBatchChanges,lastBatchTransactions,lastBatchAtMs}`，`applied.{seq,batches,rows,written,deleted,transactions,schemaVersion,lastHandle,lastCommitAtMs}`，`source.{snapshotId,handle,position,finishedAtMs,pollIntervalMs,nextPollAtMs}`；`progress.lag.{state,backlogBatches,backlogChanges,endToEndLagMs,lastEndToEndLagMs,measuredAtMs,method}`。`state=idle` 表示最近一个空批次已提交，`backlog*=0`、当前 `endToEndLagMs=null`，`lastEndToEndLagMs` 保留最近一次含新事件批次的耗时；不会把空闲轮询时间当延迟或积压。
- `syncs.diagnose`（只读，viewer 可用）返回 `{syncId,generatedAtMs,status,summary,issues,live,lastValid,recentHistory}`。`issues[].code` 为具体机器码（如 `binlog_gap`、`schema_change_blocked`、`plugin_unavailable`/`worker_unavailable`、`insufficient_resources`、`queue_full`、`paused`、`pausing`、`check_running`、`table_not_found`、`incremental_not_ready`、`target_ledger_exists`），并给出 `severity/message/path/actions`；`live` 引用等待中的子作业与等待原因；`lastValid` 保留最后已应用句柄/序号/模式版本与最后有效源句柄/位点。资源详情中的 `history` 最多 64 条转换/批次事件；`calibrations` 最多 16 条校准记录。
- F13 的本地证据为 `scripts/test_mysql_sync.py`（真实两个隔离 MySQL 8.0、Coordinator、Worker、CLI、Studio 与可选 Chromium `studio-e2e/f13.mjs`），覆盖向导阻塞与字段定位、全量/增量、延迟空闲语义、暂停恢复、日志断档诊断、校准预览/确认与仅快照；详见 [F13](f13.md)。
- [P06a](p06.md) 已通过本地开发范围验收，复用相同权限与操作。Rust 同步要求两端均为原生插件并启用共享存储。`progress.checkpoint` 返回 `runId/checkpointId/planDigest/manifestDigest/pendingOutput`，通过 `resources get checkpoint <runId>@<checkpointId>` 核对决议与输出。失败后修复再调用 `syncs.resume`，未确认输出只重试原批次，校准返回 `outputs_pending`。禁止手工推进托管检查点。
- [P06b](p06b.md) 通过本地开发范围验收：`jobs.submit`/`scheduling`/`syncs.save` 的 `timeoutMs`（1000–86400000 毫秒，默认 60000）随任务固定、经 `StartPlugin` 订单到 Worker 原生宿主，替换硬编码 60 秒；作业事件回显 `timeoutMs`，非法值返回 `invalid_timeout`（`/scheduling/timeoutMs`）。超时以 `source_timeout`/`sink_timeout` 失败并释放槽位，已存在的待确认检查点保留，修复后用 `syncs.resume` 重试原批次。`PLUGIN_PROTOCOL` 升为 7，新旧组件不可混用。
- [P06c](p06c.md) 通过本地开发范围验收：`resources list sync` 摘要新增 `checkpointId` 与 `pendingOutput`；`resources get sync` 的 `progress.checkpoint` 在 Studio 展示运行 ID、检查点编号、计划/结果清单摘要与待确认状态。Studio 五步向导按原生权限配对 `rust-source-v1`/`rust-sink-v1` 或历史 `python-*` 插件族（默认首选可成对的原生插件），动态渲染原生表单，缺共享存储时定位 `storage.metadata`/`storage.objects`；待确认失败时只显示“按原决议重试”，隐藏并拒绝校准。`FLOWRA_P06_BROWSER=yes scripts/test_p06_sync.py` 在真实双 MySQL TLS + PostgreSQL/RustFS + Chromium 上核对。
- [P06d](p06d.md) 复用 `syncs.diagnose` 的 `issues[].code` 与 `progress.lastError.code`。`stale_assignment` 表示分配不再匹配，`stale_sync_assignment` 表示同步任务已变化。检查节点会话、共享作业和检查点，确认旧执行已停止，按原权限调用 `syncs.resume`。有待确认输出时核对重试前后的 `manifestDigest`，禁止校准。
- [P06e](p06e.md) 目标 MySQL 事务内校验 `(generation, attempt)` 栅栏。`syncs.diagnose`/`progress.lastError.code` 的 `stale_generation` 表示旧代次或旧尝试已被更新栅栏拒绝（目标行与账本不变），`sink_fence_owner_mismatch` 表示不同同步 ID 试图接管同一目标表。核对 `resources get sync` 的代次、`progress.applied.lastHandle`、目标 `_flowra_sink_fences` 与账本；确认旧执行停止后按原权限用 `syncs.resume`/`syncs.calibrate` 处理，禁止删除栅栏或跳过待确认输出。托管同步目标插件当前为 `org.flowra.mysql.sink@1.0.2`（P06f 将 `ledger_retention_batches` 纳入动态表单；1.0.1 为 P06e 验收版本历史摘要）。

当前 `flowra` 默认读取 `run/cluster/coordinator.json`（可用 `--config PATH` 或 `FLOWRA_CONFIG` 覆盖），默认身份 `admin`（`--identity NAME`，或 `FLOWRA_IDENTITY`）；有效身份与令牌文件在进程配置的 `management` 中定义。`--json` 可出现在任意位置，标准输出始终为一个 JSON 对象，日志走标准错误；`capabilities`、`capabilities describe`、`resources list/get`、`invoke`、`operations status`、`events list`、`plugins list/show`、`jobs validate/submit`、`runs status/cancel`、`config validate` 均已提供。`--dry-run` 对写操作只返回预览；需要确认的 `process.shutdown` 与 `syncs.calibrate` 还返回一次性 `confirmation.token` 和 `expiresAtMs`，真正执行时用 `--confirm TOKEN`，令牌绑定身份、操作、输入指纹和过期时间。实现响应在 `apiVersion/requestId/ok/result` 或 `error` 之外，invoke 还带 `executionId`，幂等重放带 `replayed: true`。

- 发现接口按调用者权限返回支持的操作、参数模式、资源池、Worker 和算法版本。插件列表返回授权可见的版本、摘要和字段约束，读取描述不执行代码。新增插件不要求修改 CLI。
- `validate` 只校验配置、引用和调度约束，不占用资源、不启动作业、不写目标。提交再次校验权限与版本。0.1 只开放已实现的任务类型。F13 已交付同步任务的暂停/恢复（`syncs.pause/resume`），普通插件作业仍只有取消，不声明逐作业暂停恢复；受限数据预览的边界见 [f06.md](f06.md)。
- `--json` 在标准输出写一个有大小上限的 JSON 对象，日志走标准错误。响应含接口版本、请求标识、成功标志和结果或错误；错误对象含 `code`、`kind`、`retryable`、可选 `message/path/details`。列表按光标分页且 `hasMore` 明确，调用有超时（默认 10 秒，`--timeout-ms` 可调）。成功退出码为 0，输入错误为 2，拒绝访问为 3，暂时不可用为 4，其他失败为 1。查询成功且作业处于 `Pending` 时返回 0 和等待原因。F05a 的实际响应形状、边界和离线/超时错误以 [f05a.md](f05a.md) 为准。
- 写操作显式指定目标与请求标识。相同主体、操作、请求标识与内容重试返回原结果，同键不同内容返回冲突。响应丢失后可用原键重试，再按返回的运行 ID 查询。取消仅作用于指定运行。读权限不能写入，服务端记录调用者、请求、目标和结果。
- 凭证通过受控引用和专用密钥管理流程处理。参数、标准输出、日志和审计不含明文密钥。插件说明、数据、日志和错误详情按不可信文本处理，不能触发命令或赋予权限。删除、覆盖、授权和恢复等操作沿用产品自身的权限与确认机制。

错误示例采用插件描述中的字段键，Agent 可直接定位并修正输入。

```json
{
  "apiVersion": "v1",
  "requestId": "demo-check-01",
  "ok": false,
  "error": {
    "code": "required_field",
    "kind": "invalid",
    "path": "/nodes/0/config/column",
    "retryable": false
  }
}
```

## 验收

**每个版本都要提供完整覆盖清单。** 独立盘点页面、控制台、管理接口、运维工具和插件的所有可读内容与动作，逐项映射到资源类型、操作 ID、输入输出模式、权限、确认要求和自动化用例。对照清单与能力目录做双向检查，避免只用目录验证自身。分别计算可读项和可执行项的覆盖率，二者均须达到 100%。缺少映射、字段、实际调用或结果核对时不得验收。新增、变更、废弃操作同步更新清单与兼容性测试。[覆盖清单](ai-coverage.json) 当前覆盖 F01–F06a、F08 至 F13、P01a、P03、P06a–P06d 的 **66 条可读项与 43 条动作映射**（目录侧 15/15 资源类型、31/31 操作，字段根与 schema 双向核对）；删除任一映射或翻转确认标志会使 `management::tests::coverage_manifest_matches_catalog_both_ways_and_deletion_fails` 失败。F05a 的原始 29/16 条目与说明见 [f05a.md](f05a.md)；F06 的草稿、受限预览、Studio 表单/节点与错误定位条目及证据见 [f06.md](f06.md)。**F07 已用真实环境验收脚本逐项标记其范围内 39/19 全部清单 ID、8/8 资源与 13/13 操作并核对运行时响应字段、权限和实际效果**（F07 脚本按 F01–F07 条目范围计数，后续里程碑新增目录项不改变 0.1 验收结论）；F08 新增的 8 条可读映射与 3 条动作映射由 `control::plan::*` 六个跨进程测试调用真实 Coordinator 与 CLI 核对，范围与已知限制见 [F08](f08.md)；F09 新增的 6 条可读映射与 7 条动作映射由 `control::checkpoint::*` 五个跨进程测试（含真实 Coordinator 进程终止/重启）调用 CLI 核对，范围与已知限制见 [F09](f09.md)。F10/F11/F12 的 MySQL 条目分别由 `scripts/test_mysql_source.py` 与 `scripts/test_mysql_sink.py` 在真实隔离 MySQL 8.0、Coordinator/Worker/CLI 上核对；F13 的同步向导、进度/延迟、暂停恢复、校准与诊断条目由 `scripts/test_mysql_sync.py`（两个隔离 MySQL 8.0、真实浏览器 `studio-e2e/f13.mjs`）核对。

在隔离环境中用脚本从能力发现开始，逐次启动 CLI，解析退出码和 JSON，核对服务端与实际 Worker 状态。**F07 已用 `npm --prefix studio-e2e run f07` 完成 0.1 的双向对照**（同一 admin/viewer 身份经 CLI、Studio HTTP 与真实 Chromium 页面核对草稿、目录、队列、预览与权限，见 [F07](f07.md)）；后续里程碑继续沿用该方式。以下用例之外，每个模块都要覆盖自己的正常、边界、错误和恢复路径。

| 输入或故障 | 可核对结果 |
| --- | --- |
| 新增资源类型、插件自定义动作或页面字段 | 不改客户端即可发现模式、读值、执行并验证。刻意删去一项映射时覆盖检查失败 |
| 在网页编辑画布、设置策略，AI 查询和修改后重开网页 | 节点、连线、布局、版本和策略一致，并发旧版本写入明确冲突 |
| 服务离线、日志跨页、事件订阅中断、长任务响应丢失 | 可查离线状态，按游标继续读取，按执行 ID 核对结果，不静默遗漏 |
| 管理员和只读身份分别查看、调整权限和执行需确认的操作 | 与人工路径的作用域、确认和审计一致，授权且确认后可完成，越权和过期确认被拒 |
| 注册新示例插件，再查询目录 | 可读字段、约束和固定版本，无权条目不可见，空目录返回空列表 |
| 缺字段、未知算法或无权访问凭证 | 错误码和路径稳定，未创建任务，日志和输出无敏感值 |
| 修复配置，限定 A，A 离线 | 校验不占槽，提交后等待，B 空闲也不运行，A 恢复后能查询实际分配 |
| 提交响应丢失后重试，再用同键改变参数 | 相同请求只产生一个运行，改变参数明确冲突 |
| 只读身份取消、授权身份重复取消 | 前者被拒，后者只释放一次资源，审计记录可核对 |
| 服务超时、接口版本不支持、描述中夹带指令 | 有界退出，明确能否重试，不降级或执行描述中的指令 |

## T12 运行时清单的机器可读入口

T12 不新增操作或资源类型，复用既有只读入口并扩展返回字段，避免第二套查询路径：

- `flowra resources get node <id> --json` / `GET /api/v1/nodes/{id}`：`plugins.runtime` 与心跳 `execution.runtime` 同源，包含 `state`、`loadedArtifacts`/`releasingArtifacts`/`residentArtifacts`、`activeReferences`、`activeInstances`、`activeProcesses`、`artifacts[]`、`modules[]`、`instances[]`、`processes[]`、`releases[]`、`events[]`、`limits`、`workerRssBytes`；离线时 `stale=true` 且当前计数为 0，最后上报在 `lastReported`。
- `flowra resources get plugin <id@version> --json`：`runtime`/`status.runtime` 聚合在线 Worker 的加载与释放；`references.workers.online[].runtimeLoaded/runtimeState/runtimeJobIds` 区分注册与运行时加载。`flowra invoke plugins.catalog` / `GET /api/v1/plugins/catalog` 顶层 `runtime` 给出目录级加载清单，`boundaries.runtimeLoading` 同步为真实投影。
- `flowra --config <worker.json> invoke process.health --json`（Worker）：`lease.execution.runtime` 可直接核对本机注册表；`flush`/`reload` 后引用与实例归零。
- 触发真实加载/释放仍走 `jobs.preview`/`jobs.submit`（现有操作）；`process.reload` 会清空运行时清单并重新扫描目录。所有新字段沿用既有身份、作用域与脱敏：不包含凭证、配置值、连接串、路径或载荷；Worker 离线不计为已加载。

覆盖清单新增 `plugin.runtime-node`、`plugin.runtime-detail`、`plugin.runtime-catalog`、`plugin.runtime-ui` 四条可读映射与 `t12.jobs.preview`、`t12.process.reload` 两条动作映射；双向校验通过（103 条可读项 / 76 条动作映射）。证据：[T12 记录](v02/records/T12.md)、`studio-e2e/t12-plugin-runtime.mjs`、`crates/flowra/src/plugin/runtime_registry.rs` 单测。
