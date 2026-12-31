# Coordinator 与 Worker 通信设计

Worker 注册最多 256 个插件版本的身份摘要。配置 `control.plugin_versions` 可按节点限定精确版本。启动与重连不读代码，派发后按固定摘要取件。升级、超限与故障行为见 [UI-02e](ui02.md)。

[文档中心](README.md) · [注册与派发](#注册与批量派发) · [流作业](stream-worker.md) · [系统架构](architecture.md) · [检查点与恢复](streaming-cdc.md)

## 全双工控制协议 v10（T20-A）

**2026-12-30 起控制协议统一为 v10。** Worker 仍主动建立 TLS/mTLS 长连接，但同一条连接改为全双工：双方各有独立读、写任务，Coordinator 主动推送 `Dispatch`，Worker 主动回报 `Result`、`Progress` 与独立 `Heartbeat`。v1–v9 轮询/长轮询路径已删除；旧 Worker 的注册在 `incompatible_version` 明确拒绝，不降级、不派单。`PLUGIN_PROTOCOL=8` 仅表示插件订单格式版本，不再用于推导连接握手版本。

- **注册与恢复**：`Register{node_id,instance,min_version,max_version,resources,resume?}` → `Registered{version,session,conn,lease_ms,heartbeat_ms,resumed,server_seq,worker_seq,result_seq,pending?}`。`session` 是会话代次，`conn` 是当前连接令牌；断线重连可在同一实例证明后携带 `resume{previous session}` 接管仍有效的租约，旧连接被停止且不能再续租/写入。恢复时 Coordinator 重发未确认的同一指令（建议携带 `pending`），Worker 先查结果缓存并重放回执，不重复执行。
- **派发**：`Dispatch{session,conn,instruction{instructionId,seq,orders,urgent,sentAtNs}}`。每个连接最多一个未确认指令（`MAX_INFLIGHT=1`），`seq` 单调递增；`Cancel` 订单在批次内优先并带 `urgent`。Worker 应用订单后以 `Result{session,conn,seq,instruction_id,receipts,received_at_ns,applied_at_ns}` 回报；Coordinator 以 `ResultAck{instruction_id,server_seq}` 确认，并立即计算/推送下一批。结果序号与指令序号乱序、未知指令或回执不匹配会明确拒绝并关闭会话。
- **独立心跳与租约**：Worker 每 `500 ms` 发送 `Heartbeat{session,conn,seq,execution,transfer?}`（与业务帧独立），Coordinator 回 `HeartbeatAck` 并续 `3 s` 租约；心跳序号必须连续。`execution` 持续携带资源、任务与直传计数快照，替代原 v9 `Poll.transfer`。`LEASE` 到期、旧连接帧、错误会话/连接令牌都会使会话失效；原生插件执行仍受租约栅栏约束。
- **有界背压**：控制帧（心跳确认/结果确认/拒绝）与派发帧使用独立有界队列（控制 64 帧、派发 1 帧、每个方向 128 KiB 帧上限）。慢读节点的控制队列满时只以 `backpressure` 关闭该会话，不阻塞其他 Worker 或调度线程；Worker 出站队列同样有界，心跳无法入队即重连；结果在收到 `ResultAck` 前保存在至多 64 条的有界重放缓存中。
- **幂等**：指令 ID 在重连/重放中保持不变；Worker 对已应用指令直接重放缓存回执，`Executor` 对重复 `Reserve/Start/StartPlugin` 仍按槽位与代次幂等处理；重复指令不会重复启动插件（`starts/pluginRuns` 可核对）。持久 `PluginFence`/`SyncFence` 与目标账本仍是跨进程的最终权威。
- **派单唤醒**：提交/取消/回执/插件完成/租约变化会唤醒相关连接立即取单；空闲时没有业务轮询帧。维护 tick 仅兜底超时/重排，不代替事件推送。
- **可观测**：`process.health` 的 `control` 字段给出 `businessPolls`（v10 恒 0）、心跳/派发/结果计数与 `dispatch`（发出→应用）、`report`（应用→收到结果）、`transport` 的微秒/纳秒环形分位；`process.observe` 同时输出控制器唤醒/定时指标。延迟样本为同主机墙钟纳秒，跨主机测量需按 T32 校准时钟。

## Worker 详情目录与宿主采样（T04）

T04 不修改 v10 控制帧结构、租约栅栏、调度约束或插件订单；Worker 在既有心跳/结果携带的 `execution` JSON 中附加可选 `agent` 与 `host` 字段，旧字段（`starts`、`pluginRuns`、`tasks`、`capacity`、`reserved`、`free`、`transfer`）保持兼容：

- **`agent`**：`name`、`version`（Worker 二进制版本）、`protocol`、`role`、`hostMetrics` 以及不含主机名/用户名的平台标签（`os`、`osVersion`、`kernelVersion`）。Coordinator 仅做有界解析，未知/超长文本丢弃。
- **`host`**：Worker 启用 `control.host_metrics`（默认 `true`；显式 `false` 时不采样）时，每 2 秒采样一次并随心跳上报，字段固定为 `sampledAtMs`、`cpuPercent`、`memoryUsedBytes`/`memoryTotalBytes`、`diskUsedBytes`/`diskTotalBytes`、`networkRxBytesTotal`/`networkTxBytesTotal`、`networkRxBytesPerSec`/`networkTxBytesPerSec`。数据来自 Worker 宿主 OS（`sysinfo`；Windows/Linux），网络包含全部可见接口（含环回），磁盘为可见分区合计；这是宿主实测量，不是 cgroup/Job Object 配额或调度预留账本。缺失指标为 `null`，Worker 不会用 0 或调度账本补齐；采样不可用/关闭时页面显示“暂无数据”。
- **Coordinator 有界目录**：在内存中保留最近见过的 Worker 身份（实例、会话、协议范围、版本）、首次观察/在线起点/最后心跳/最后结果/离线时间、租约尾期估计、最后一次注册资源与执行快照、最近 120 个宿主样本、最近 32 条生命周期事件（注册/恢复/断开），总记录上限 128；超限优先淘汰最久未见的离线记录。该目录只用于列表与详情投影，不参与调度、租约或栅栏判定；在线状态仍以控制面实时租约为准，离线节点保留最后上报状态与最后更新时间。目录不持久化，Coordinator 重启或淘汰后旧记录不可查询（返回可恢复的 `resource_not_found`）。
- **查询接口与权限**：`resources.get node <id>`（Coordinator）返回详情；`resources.list node` 默认只列在线 Worker（保持既有契约），`--filter includeOffline=true` 追加离线目录记录；`resources.list job --filter worker=<id> --filter scope=current|history|all --filter page=N` 或 `--cursor` 返回某 Worker 的活动分配与已结束历史（`history` 排除活动作业，页码分页每次扫描最多 4096 条持久记录，游标为存储偏移）；`events.list` 新增 `resourceType`/`resourceId` 过滤，用于管理员读取以该节点为目标的审计事件。读取仍遵循既有角色：viewer/designer/operator 可读节点；任务需要作业读取权；审计事件仅管理员；`restricted()` Viewer 只能读节点/安全/算法/进程，详情中的任务、审计与活动插件引用降级为 `available=false` 且不返回内容。所有新增接口只读，没有隐藏的维护写操作。
- **脱敏与维护边界**：详情配置只投影注册/会话元数据，明确列出来源与不返回项（密钥、令牌、连接串、私钥、本地配置文件、管理令牌）；Coordinator 不读取 Worker 本地配置，也不在任何输出中回显秘密。维护区由 T08 提供真实排空/恢复（见下节）；无维护权限时 `maintenance.available=false`、`readOnly=true`、动作禁用并说明原因。
- **边界与未验证**：样本是单机宿主读数，未与 cgroup v2/Job Object 或独立物理机时钟校准；跨主机时间与网络叠加需在 T32/T39 复测。目录为非持久观测数据，混合版本 Worker 的 `agent` 缺失时版本显示“未上报”，跨版本协商归 T36/T37。注册目录仍只表示“可调度资格”，运行时加载/实例化清单由 T12 实现，当前页面明确标为“暂无数据”。真实浏览器回归与桌面实拍见 [T04 记录](v02/records/T04.md)。

## Worker 维护状态与接口（T08）

T08 不修改 v10 控制帧、租约、会话、结果序号或插件/同步订单；维护状态由 Coordinator 的调度投影与控制面内存集合共同表达，Worker 无需新增协议能力：

- **状态**：每个节点维护状态为 `active` 或 `draining`（`resources.get node` 新增 `draining`，`resources.list node` 每项带 `draining`；`maintenance` 给出 `state/sinceMs/updatedAtMs/reasonText/actor/requestId/operationId/confirmed/lastOperation/history/actions/activeAllocations`）。`status`/`online` 仍只表示租约在线，排空节点仍为 `online`，但新分配不再选择它；离线且排空的节点重新上线后仍保持 `draining`，直到管理员/运维恢复。
- **接口**：`nodes.drain` 与 `nodes.resume`（CLI `flowra invoke nodes.drain --dry-run --json` → 带 `--confirm TOKEN --request-id ...`；Studio `POST /api/v1/nodes/{id}/drain|resume`）。dry-run 返回节点、当前/目标状态、`effect`、`impact`（当前分配列表与数量、严格指定且不可迁移的等待作业、可改派作业及替代节点、其他等待作业、受影响作业 ID、其他节点容量）与 `warnings`；执行结果含 `action/nodeId/state/previousState/changed/actor/requestId/operationId/atMs/confirmed/revision/impact/effect/dispatchRefreshed/node`。需要管理员或运维（operator）；Viewer/Designer 403。确认令牌绑定身份、操作与输入；相同请求号重放返回 `replayed=true`，冲突请求号返回 `request_conflict`；重复排空 `node_already_draining`，未排空恢复 `node_not_draining`。结果未知不自动重发。
- **持久化与重启**：维护记录存于管理存储（本地 `node_maintenance` 表，schema v6；共享后端 `management.maintenance` scope），`save_maintenance_record` 以修订 CAS 防止并发覆盖；Coordinator 启动时读取 `state=draining` 记录并装入控制面后才接受 Worker 轮询，因此重启不会对新派发恢复已排空节点。目录/采样本身仍不持久（T04 边界）；多 Coordinator 运行中的共享同步留待 T34/T37。
- **调度与安全不变量**：排空仅把节点从新分配候选中移除（含 exchange 对端、preferred 回退），不取消/迁移运行中分配，不修改租约或栅栏；严格指定该节点的等待作业以 `node_draining` 等待，恢复后由原 placement/优先级/算法重新调度；`validate_submit`/`jobs.preview` 对排空候选报 `draining`。同步任务的输出待确认、检查点、目标账本与退役规则完全不受维护操作影响（维护不是同步停止/排空）。
- **审计与记录**：每次执行写入 `operations`（`nodes.drain`/`nodes.resume`，含结果）、维护记录历史与审计事件（`resourceType=node`、`resourceId=<id>`、操作人、请求号、`ok/error/denied/replayed` 结果与错误码）；dry-run 记 `dry_run`。`events.search` 可按请求号/对象/操作人/结果检索。工作台/告警只读投影会显示 `node_draining`、`drain_pinned_waiting` 等真实状态，告警服务不可用不影响提交与派发。
- **验证与边界**：`dispatch::scheduler::tests::draining_*`、`control::t08::maintenance_drain_resume_audit_and_workbench_alerts`、`studio-e2e/t08-ops.mjs` 与 `studio-e2e/t04-worker.mjs`（维护页真实动作）覆盖；未实现跨 Coordinator 维护状态实时传播、节点自动排空/自动恢复、维护窗口调度或强制迁移（不强行迁移是刻意约束）。详见 [T08 记录](v02/records/T08.md)。

<details>
<summary>按版本查阅实现变化与兼容性说明</summary>

以下为 F02–P09 的历史演进记录；其中 Poll/v1–v9 轮询与 v9 `Poll.transfer` 均已被上面的 v10 全双工协议取代，仅作历史与冻结候选说明，不是当前兼容路径。

[Rust 流作业](stream-worker.md)复用 native-v1 与分片作业，流代次和调度代次分别校验。直传节点需配置独立数据身份并注册插件后协商 v9。未上报的样本不得当成零背压。原生流作业可选择[同进程续跑](plugins.md)，单轮超时不变，续跑不重复分配资源。

Worker 将本地执行器的初始槽位及资源快照与会话同时登记。注册后即使尚未收到第一批订单，本机健康查询也能看到可用容量。无执行器的心跳会话不报告执行状态。协调端继续按原注册协议校验资源和租约。

[P01b](p01b.md) 对插件预留和完成回执提前发起下一次 Poll。执行线程结束最多唤醒一次，实际结果仍由 InspectPlugin 读取，取消、重复分配、顺序号和租约校验不变。最短发送间隔 5 ms，未收到插件进展时仍按 200 ms 轮询，不增加连接或并行请求。无执行器的节点仍按租约的三分之一心跳。协议版本与消息结构不变。

[P11](p11.md) 通过各 Worker 独立管理端的 `process.observe` 读取当前注册就绪、直传和资源预留。失租事件带节点、代次、原因、续租耗时与时限。租约与写入栅栏判定保持不变。

[P09](p09.md) 允许 Worker 在原 `control.address/server_name/server_id` 后配置最多四个 `alternates`。连接失败或会话结束后顺序轮换，每次重新验证服务名、证书节点 ID、角色和吊销状态。一次仅维持一个会话。主节点剩余租期不足一次 Worker 租期时停止响应注册与轮询。订单、控制协议和插件协议版本不变。

[P07](p07-transfer.md) 为托管原生插件增加独立的 FRT1 数据块通道。通过 `control.transfer` 指定本节点数据身份、对端信任和缓存、在途、超时配额。未命中、超时或身份校验失败时仅允许从共享存储按摘要复核。分片计划与句柄沿用控制协议 v8，Worker 对作业、分配代次和计划槽位分别验证。F14–F20 开发中，具备直传 `Metrics` 的 Worker 注册时把可协商版本上限提高到 v9（`TRANSFER_POLL=9`），协商到 v9 后在 `Poll` 帧中附带固定宽度 `transfer` 计数（`inFlightBytes`、`peakInFlightBytes`、`remoteBytes`、`backpressure`、`failures`，不含身份或记录数据），Coordinator 写入节点 `execution.transfer`；未协商到 v9 或旧版连接仍发送不带该字段的旧格式（开发版，见 [F17](f17.md)）。

</details>

**每个 Worker 独立运行，主动建立控制连接。** Coordinator 管理分配、租约与恢复，业务记录直接在 Worker 间交换。没有匹配节点时任务等待资源，协调端不接管计算。

[F02](f02.md) 采用回环地址上的 TLS 1.3 长连接，提供认证、注册、心跳和重连。[F03](f03.md) 的协议 v2 在同一连接上传送槽位、能力、批量指令和逐项结果；[F03a](f03a.md) 的 v3 加入资源池、标签、CPU 和内存的预留账本。[F04](f04.md) 的 v4 为交换任务传递对端和临时端口，独立的数据协议 v1 传输有序合成记录，按消费进度归还字节额度。[F05](f05.md) 的 v5 在注册中加入 Worker 已启用插件的摘要列表，增加 `start_plugin` 指令和 `completed`/`plugin_failed` 逐项结果，控制帧上限从 4 KiB 调整为 128 KiB；每次轮询最多启动一个插件，请求和结果各限制为 32 KiB，Worker 的 `reload` 通过结束当前会话并重连来刷新目录快照。[F05a](f05a.md) 增加的是每个进程独立的回环令牌管理 API，用于本机 JSON CLI 查询/控制与审计，不修改上述 TLS 控制协议或数据通道，也不承载业务记录。[F10](f10.md) 将携带非空插件列表的控制协议升级到 v6。注册时两端必须匹配，旧 v5 握手返回 `incompatible_version`，不降级。WASM 仍可立即返回结果。异步源的 `start_plugin` 可返回 `running`，随后按原分配发送 `inspect_plugin`，直到 `completed` 或 `plugin_failed`。例如同一分配依次收到 `"running"` 和 `{"completed":{"result":{"snapshot":{"rowCount":0}}}}`。交换通道的 `inspect` 不接受插件结果。每轮最多一个 32 KiB 启动请求，独立进程响应各 ≤8 KiB，最多八个槽。取消或会话结束释放槽并关闭子进程。数据通道协议不变。

下图为目标流程，当前先整组预留，再启动接收端和发送端。分区复用、屏障、操作系统级资源隔离与 gRPC 选型仍是目标设计。

## 原生插件订单 v8

[P06d](p06d.md) 将非空插件目录的 `PLUGIN_PROTOCOL` 从 7 升到 8，旧版握手返回 `incompatible_version`。在 `action.start_plugin` 中增加必填 `job_id` 和仅托管同步使用的 `sync_id`，沿用 `allocation.run_id/generation/unit` 与 `timeout_ms`。节点与会话取自已认证连接，不接受订单指定的身份。F14–F20 开发中只把带直传计数的控制连接上限提高到 v9（`Poll.transfer` 可选，固定宽度计数；插件订单与 `PLUGIN_PROTOCOL` 仍为 v8，v9 不属 0.2），未携带直传指标的 Worker 仍只协商到 v8。省略作业 ID 的旧帧不能解码，非法 ID 在修改槽位前整批拒绝。

同一会话按运行与单元记录已释放的最高代次。达到 4096 个历史键后换会话，不淘汰单个键。跨会话由共享作业和托管决议复核实际启动权。租约到期或会话结束会终止原生子进程，已经送达外部系统的提交仍需对账。

P06e 在共享记录核验通过后，对托管同步的目标步骤读取其持久 `generation` 与递增 `attempt`，由 Worker 原生宿主经 `FLOWRA_NATIVE_SYNC_FENCE` 只注入目标插件子进程（不写入 `native-v1` 帧、`PluginRun` 或任务配置）。目标插件在 MySQL 事务内依据该令牌拒写旧代次；Worker 不会为该上下文或目标栅栏另行授予权限，也不改变 `PLUGIN_PROTOCOL` 8。详见 [P06e](p06e.md)。

## 注册与批量派发

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Worker A
    participant B as Worker B
    A->>C: 认证、注册、资源与插件摘要
    C-->>A: 建立会话并授予租约
    B->>C: 认证、注册、资源与插件摘要
    C-->>B: 建立会话并授予租约
    C->>B: 批量预留下游分片资源
    B-->>C: 逐项返回接收状态与通道信息
    C->>A: 批量预留源分片资源
    A-->>C: 确认接收
    C->>B: 整组就绪，启动下游
    C->>A: 启动源分片并提供下游地址
    A->>B: 直接发送数据批次及有序屏障
    B-->>A: 归还可用接收字节额度
    A-->>C: 合并心跳与资源变化
    B-->>C: 上报快照位置和检查点确认
```

注册时只交换身份、资源、标签、协议版本和已启用插件摘要。F05 的插件目录是共享本地 SQLite/文件目录：Coordinator 与 Worker 在 `control.plugins` 指向同一目录，Worker 启动或 `reload` 时扫描启用产物并写入 `resources.plugins`（历史版本最多 16 个，UI-02 起最多 256 个），并不在心跳中重复上传。插件作业启动时携带完整的固定运行快照；Worker 执行前再次核对目录、启用状态、摘要与文件。连接中断后恢复派发时按同一约束重新选择，旧会话和旧代次不能确认新任务。未来 Hub 的远端同步与按需补齐仍是目标设计。

以两个可用资源槽为例，两个符合条件的分片可以在同一个请求中派发。若第一个成功、第二个因资源变化被拒，协调端只重新安排第二个，首个预留在截止时间内保持有效。整组就绪前不执行，超时释放整组预留。确认丢失时使用原分配标识核对结果，避免重复启动第一个分片。

## 协议草案

控制面优先评估基于 HTTP/2 的双向 gRPC 流和 Protobuf 编码，每个 Worker 复用经过双向认证的连接。大体积插件、快照和业务数据走独立通道。正式选型以相同负载下的延迟、CPU、内存及故障隔离表现为准。

| 消息 | 关键字段 | 处理约束 |
| --- | --- | --- |
| 注册与恢复 | 节点 ID、实例 ID、协议范围、上个会话、插件摘要 | 拒绝不支持的协议或已撤销身份 |
| 资源心跳 | 会话代次、序号、可用槽位、CPU 和内存差量、预留版本 | 忽略过期序号，发现差量缺口后请求完整状态 |
| 批量预留 | 请求与分配 ID、任务版本、分片、尝试代次、资源规格、资源版本、截止时间 | 按分配 ID 幂等，逐项报告已预留或拒绝原因 |
| 启动或释放 | 分配 ID、会话与尝试代次、决议 ID | 核对预留归属和有效期，重复消息不重复启动或扣减 |
| 取消和排空 | 目标分配、代次、宽限期 | 预留发送额度，重复取消返回相同结果 |
| 检查点确认 | 运行 ID、尝试代次、检查点 ID、状态引用、输出句柄 | 持久化决议后再通知提交，拒绝旧代次确认 |

连接级别设置帧长度、待发字节和并发请求上限。控制消息的发送顺序独立于作业优先级，依次考虑租约和取消、检查点、任务分配、观测指标，并为低优先级队列保留进度。控制消息以条数、总字节或最大等待时间任一达限触发发送。超时重试使用退避和抖动，重连期间不无限囤积消息。

## 通信性能设计

| 链路 | 载荷 | 调度与流控目标 |
| --- | --- | --- |
| Worker ↔ Coordinator | 注册、租约、资源增量、任务指令、检查点确认 | 每节点保持可重连会话，异步处理不同节点。心跳与取消指令使用预留额度，进度指标合并后再报送 |
| Worker ↔ Worker | 记录批次、分区、水位线、屏障 | 按节点对复用连接，按分区通道授予字节额度。每通道有序，调度时公平轮转，慢分区不能独占队列 |
| Worker ↔ 共享存储 | 状态块、插件产物 | 直接传输，协调端只接收定位信息、摘要和决议。快照并发设限，避免抢占控制带宽 |

常驻协议需要会话代次、请求 ID、超时、重试幂等和接收端限额。独立的控制连接避免大批数据阻塞心跳。控制队列按消息类型和总字节数限流，指标可合并，提交决议不可丢。小批次达到字节阈值或等待上限任一条件即发送。网络拥塞时减少在途字节，反压逐级传至源端。

压测时固定硬件和载荷，分别测 1、10、100 个 Worker，改变网络往返时延、并行分区和检查点频率。对比逐条请求与批量请求的握手次数、控制字节数、每秒任务数、P99 派发延迟、CPU 和内存。注入慢读节点、业务传输饱和及快照上传，验证健康节点心跳和取消请求仍可及时送达。[F04 的实测](f04.md)覆盖两台本机 Worker 的逐条与批量传输、持续慢读和取消。其他规模、检查点和快照场景仍在计划中。

## 常驻集群设计

1. **注册与授权**。管理页签发限时入网凭据。建立受保护的双向认证连接后协商协议版本、节点标识、实例代次、资源槽、可达地址、插件摘要和租户范围。过期凭据不能重新入网。
2. **选择节点**。按[作业调度策略](scheduling.md)确定排队顺序，过滤执行范围、权限、插件和资源后，使用作业指定的算法选择节点。分配携带运行 ID、分片 ID、尝试代次、租约与截止时间。任务被接受前不计为运行中。
3. **心跳与隔离**。心跳上报资源、运行分片、进度和检查点。租约到期后停止写入和派发，隔离旧代次，确认输出提交状态后再从共享快照恢复。若输出无法隔离过期写入则暂停并要求核查。
4. **数据交换**。同一 Worker 内可合并算子。跨 Worker 以分区通道传输批次、屏障和水位线，使用有界缓冲及背压，业务记录不绕行协调端。
5. **排空与升级**。管理页先禁止新增分配，等待或触发恢复点，迁移任务并核对状态，再允许节点退出。丢失本地缓存时能从共享存储和固定摘要重建。

集群验收需要多个并行节点、进程终止、连接中断、旧代次迟到回报、容量不足、产物不匹配和恢复前后数据对账。

## 按任务运行时注册表与释放（T12）

Worker 进程内新增有界运行时注册表（`plugin::runtime_registry`），由 `PluginStore` 持有并被 `Executor` 读取快照；它不是目录、不是注册快照，也不持久化。仅在 `StartPlugin` 实际开始执行时取得任务引用：

- **WASM**：同一 Worker、同一固定制品（id/version/digest）在有效期间复用不可变 `CompiledModule`（编译与静态校验只做一次，记录 `loadDurationMs`/`moduleId`/`moduleUses`）；每次调用仍实例化独立 wasmi store 并记录独立实例、实例启动耗时、Worker 进程 RSS 增量与释放。不同制品不共享模块。
- **原生**：每次调用启动独立受控进程（Job Object / cgroup v2），注册 `pid`、隔离方式、加载耗时、运行状态与退出时峰值 RSS；进程不跨任务复用，环境/凭证/配额/状态由既有 P06 路径按分配注入，不进入注册表。
- **释放**：最后一个引用正常释放后进入 `releasing`，`releaseGraceMs`（默认 1500 ms）到期后模块/实例归零并记录释放；失败、中止、撤权或取消立即清理；Worker 重载/新会话先取消旧执行再调用 `runtime.reset`，重连不继承旧代码或引用。
- **上限**：`control.runtime = { maxArtifacts, maxModuleBytes, maxInstances, releaseGraceMs }`，默认 32 / 64 MiB / 64 / 1500 ms；活动条目不可淘汰，容量不足在加载前拒绝（`runtime_cache_capacity_exceeded`/`runtime_instance_limit_exceeded`）。
- **上报**：`Executor::health()` 增加 `runtime`，随既有 v10 `Heartbeat.execution.runtime` 上报（不改协议版本、租约与栅栏）；Worker 本地 `process.health` 的 `lease.execution.runtime` 可直接核对，Coordinator 通过 `resources get node` 的 `plugins.runtime`、`plugins.catalog().runtime` 与插件详情 `runtime` 展示。Worker 离线后 `node_plugins` 将当前驻留/引用/实例归零并标记 `stale=true`，最后上报仅放 `lastReported`。
- **取消一致性**：`Executor` 的完成等待任务被中止（取消、租约丢失、会话重置）时显式中止内层插件任务，避免原生进程在引用释放后继续存活；`cancel` 任务必须在规定时间内使 `activeReferences/activeInstances/activeProcesses` 归零，磁盘制品仍保留。

证据与边界见 [T12 记录](v02/records/T12.md)。真实 Kafka/MySQL/PostgreSQL 外部服务执行、T13 容量/签名轮换/邻居隔离与 F24 长稳不在本卡范围。
