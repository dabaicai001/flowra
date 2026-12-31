use serde_json::{Value, json};

pub(crate) const API_VERSION: &str = "v1";
pub(crate) const DEFAULT_LIMIT: usize = 50;
pub(crate) const MAX_LIMIT: usize = 200;
pub(crate) const MAX_REQUEST_ID_LEN: usize = 128;

pub(crate) struct ResourceSpec {
    pub kind: &'static str,
    pub title: &'static str,
    pub description: &'static str,
    pub filters: &'static [&'static str],
    pub schema: fn() -> Value,
}

pub(crate) struct OperationSpec {
    pub id: &'static str,
    pub title: &'static str,
    pub description: &'static str,
    pub mutating: bool,
    pub confirmation_required: bool,
    pub dry_run: bool,
    pub input: fn() -> Value,
    pub output: fn() -> Value,
}

pub(crate) const RESOURCES: &[ResourceSpec] = &[
    ResourceSpec {
        kind: "process",
        title: "当前进程",
        description: "当前 Coordinator 或 Worker 进程的标识、配置摘要与健康快照。",
        filters: &[],
        schema: process_schema,
    },
    ResourceSpec {
        kind: "node",
        title: "节点与租约",
        description: "在线 Worker 的注册、租约、资源及执行快照；resources.get 返回 T04 Worker 详情（身份、在线/心跳/租约、容量、宿主采样、插件注册与引用、任务摘要、事件、脱敏配置与 T08 真实维护状态：排空中/正常、最近维护操作与可用动作）。列表默认只含在线 Worker，--filter includeOffline=true 追加最近离线的有界目录记录；每项含 draining 标记。维护写操作使用 nodes.drain/nodes.resume（先 dry-run 预览再确认）。Worker 上只列出自身注册状态。",
        filters: &["includeOffline"],
        schema: node_schema,
    },
    ResourceSpec {
        kind: "job",
        title: "调度作业",
        description: "Coordinator 持久保存的作业、等待原因、分配、插件固定摘要与最终结果；resources.get job 附 T05 trace（关联同步、计划/实际节点、每表进度、延迟分项、检查点、待确认输出、失败时间线、尝试列表与操作记录，旧代次/旧尝试只读）。--filter worker=<id> 按 Worker 查询（--filter scope=current|history|all，默认 all；history 仅含已结束作业）；作业运行记录支持服务端 --filter status=<状态|active|terminal>、worker、sync、group、from、to、q 与 page，按入队时间倒序分页，单次最多扫描 4096 条。",
        filters: &[
            "worker", "scope", "page", "status", "sync", "group", "from", "to", "q",
        ],
        schema: job_schema,
    },
    ResourceSpec {
        kind: "plugin",
        title: "插件目录条目",
        description: "已安装插件的版本、摘要、启用状态、placement 与动态表单 schema。",
        filters: &["id", "type", "enabled"],
        schema: plugin_schema,
    },
    ResourceSpec {
        kind: "operation",
        title: "操作执行记录",
        description: "invoke 的独立执行记录；列表返回摘要，详情包含最终结果或错误。",
        filters: &["operation", "identity", "status"],
        schema: operation_schema,
    },
    ResourceSpec {
        kind: "event",
        title: "审计事件",
        description: "按递增序号记录所有管理 API 调用、身份、目标、结果与错误码。events list 保持按序号升序游标分页（节点事件等既有入口）；events.search 提供按人/操作/结果/对象/请求号/时间筛选、按最新优先分页与保留范围。",
        filters: &[
            "identity",
            "operation",
            "outcome",
            "resourceType",
            "resourceId",
        ],
        schema: event_schema,
    },
    ResourceSpec {
        kind: "algorithm",
        title: "内置分配算法",
        description: "作业可选的分配算法、版本及默认标记。",
        filters: &[],
        schema: algorithm_schema,
    },
    ResourceSpec {
        kind: "draft",
        title: "Studio 草稿",
        description: "Studio 保存的节点草稿：稳定节点 ID、固定插件版本、原始配置、位置与连线。列表返回摘要，get 返回完整节点与原始配置；未知字段不被静默改写。",
        filters: &[],
        schema: draft_schema,
    },
    ResourceSpec {
        kind: "operator",
        title: "内置流算子",
        description: "F08 流计算内核内置算子的版本、输入输出变更模式、是否有状态及配置语义。只读契约，阅读不执行算子；资源 id 为 id@version。",
        filters: &[],
        schema: operator_schema,
    },
    ResourceSpec {
        kind: "plan",
        title: "已发布任务版本",
        description: "不可变任务版本：逻辑图、固定插件版本与摘要、规范化配置、变更模式、状态身份、分片与调度快照。列表返回摘要，get 返回完整计划；planId 为 taskId@version。",
        filters: &["taskId"],
        schema: plan_schema,
    },
    ResourceSpec {
        kind: "checkpointRun",
        title: "检查点运行",
        description: "F09 检查点协议中的流运行：固定到已发布任务版本与摘要，声明源、算子和输出端参与者，记录当前执行代次、活动检查点与最近提交的检查点。列表返回摘要，get 返回完整状态；只在 Coordinator 可读。",
        filters: &[],
        schema: checkpoint_run_schema,
    },
    ResourceSpec {
        kind: "checkpoint",
        title: "检查点与提交决议",
        description: "一次屏障检查点的准备报告、共享快照、输出句柄与持久提交决议。id 为 runId@checkpointId；列表可按 runId 与派生 state 过滤，get 返回完整准备报告与清单。只在 Coordinator 可读。",
        filters: &["runId", "state"],
        schema: checkpoint_schema,
    },
    ResourceSpec {
        kind: "snapshot",
        title: "共享状态快照",
        description: "共享检查点目录中按 SHA-256 内容寻址的严格 flowra-state@1 状态快照。列表返回摘要与引用计数，get 返回经过摘要校验的完整状态；资源 id 为 64 位十六进制摘要。只在 Coordinator 可读。",
        filters: &[],
        schema: snapshot_schema,
    },
    ResourceSpec {
        kind: "sync",
        title: "同步任务",
        description: "单表同步或多表同步（同步组）：五步向导状态、连接与表检查、来源/写入目标插件固定版本与摘要、阶段进度、增量延迟、已应用批次、暂停/排空并停止/移入回收站/接管、校准范围与诊断；目标账本（用于幂等去重）与共享暂存均有配额和保留策略，输出待确认时只允许按原决议重试。列表返回摘要，get 返回完整向导/进度/诊断/历史。只在 Coordinator 可读。",
        filters: &["status", "mode"],
        schema: sync_schema,
    },
    ResourceSpec {
        kind: "security",
        title: "安全与部署状态",
        description: "只读的安全配置摘要：显式部署模式、控制面 mTLS、管理 API TLS、加密密钥库与凭据来源；不返回到期材料、令牌、密码或证书私钥。离线签发/轮换/吊销与密钥库管理使用 flowra security 本地命令。",
        filters: &[],
        schema: security_schema,
    },
    ResourceSpec {
        kind: "connection",
        title: "数据连接",
        description: "可复用数据连接：名称、方向（source/sink）、固定插件引用、连接器类别、非敏感配置与受控凭证引用（vault/worker-alias/none）。密钥值只存在于管理加密密钥库或 Worker 私有存储，不返回、不入连接记录、同步任务、审计或日志。详情包含真实 Worker 探针测试结果（lastTest.workerId/testedAtMs/状态）、被哪些同步任务引用、相关 Worker 与合格 Worker；列表支持 side/q 过滤。",
        filters: &["side", "q"],
        schema: connection_schema,
    },
];

pub(crate) const OPERATIONS: &[OperationSpec] = &[
    OperationSpec {
        id: "process.observe",
        title: "采集运行指标与就绪状态",
        description: "返回 Prometheus 文本、进程健康与就绪状态。协调者可指定最多 16 个单表或成员同步 ID。独立采集各 Worker 可获得直传指标。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: || {
            object(
                json!({"syncIds":{"type":"array","maxItems":16,"uniqueItems":true,
            "items":{"type":"string","pattern":"^[a-zA-Z0-9_.-]{1,64}$"}}}),
                &[],
            )
        },
        output: || {
            object(
                json!({"live":{"type":"boolean"},"ready":{"type":"boolean"},
            "nodeId":{"type":"string"},"sampledAtMs":{"type":"integer"},"prometheus":{"type":"string"},
            "traces":{"type":"array","items":{"type":"object"}}}),
                &[
                    "live",
                    "ready",
                    "nodeId",
                    "sampledAtMs",
                    "prometheus",
                    "traces",
                ],
            )
        },
    },
    OperationSpec {
        id: "process.health",
        title: "读取进程健康",
        description: "返回进程健康、租约或在线 Worker 与作业队列。PostgreSQL 主协调者提供 leadership 代次和租期。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: empty_object,
        output: health_schema,
    },
    OperationSpec {
        id: "jobs.queue",
        title: "查询调度队列",
        description: "按提级后的实际尝试顺序返回等待作业，每页最多 25 项。用 nextCursor 翻页。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: || object(json!({"cursor":{"type":["string","null"]}}), &[]),
        output: || {
            object(
                json!({
                    "items":{"type":"array","items":queue_item_schema()},
                    "total":{"type":"integer"},
                    "nextCursor":{"type":["string","null"]},
                    "snapshotAtMs":{"type":"integer"}
                }),
                &["items", "total", "nextCursor", "snapshotAtMs"],
            )
        },
    },
    OperationSpec {
        id: "jobs.validate",
        title: "校验作业配置",
        description: "校验字段、插件固定版本与当前调度约束；不占槽、不建作业、不写目标。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: job_spec_schema,
        output: validate_schema,
    },
    OperationSpec {
        id: "runs.status",
        title: "查询运行状态",
        description: "按 runId 查询作业当前状态、等待或阻塞原因、分配与结果。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: run_id_schema,
        output: job_schema,
    },
    OperationSpec {
        id: "jobs.submit",
        title: "提交作业",
        description: "创建或幂等重放一个作业；提交时固定资源、策略、算法与插件版本摘要。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: job_spec_schema,
        output: job_schema,
    },
    OperationSpec {
        id: "jobs.cancel",
        title: "取消运行",
        description: "仅取消指定 runId；重复取消幂等，释放其槽位并保留作业记录。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: run_id_schema,
        output: job_schema,
    },
    OperationSpec {
        id: "jobs.preview",
        title: "运行受限预览",
        description: "为 Studio 提交一个有界预览作业，只在匹配的独立 Worker 上执行已启用插件，不实例化写入端、不写目标；返回可轮询的作业。transform 样本最多 100 条，WASM 结果最多 32 KiB，独立进程源最多 8 KiB。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: job_preview_schema,
        output: job_schema,
    },
    OperationSpec {
        id: "drafts.delete",
        title: "删除工作流草稿",
        description: "按当前修订号删除草稿，保留已发布计划和运行记录。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: || {
            json!({"type":"object","required":["id","expectedRevision"],"additionalProperties":false,
            "properties":{"id":{"type":"string","maxLength":64},"expectedRevision":{"type":"integer","minimum":1}}})
        },
        output: || json!({"type":"object","required":["id","deleted"],"properties":{"id":{"type":"string"},"deleted":{"type":"boolean"}}}),
    },
    OperationSpec {
        id: "drafts.save",
        title: "保存 Studio 草稿",
        description: "创建或按 expectedRevision 乐观并发更新草稿；保存原始配置、未知字段、节点 ID、插件版本与边，不做插件表单校验，缺失插件也可继续读取。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: draft_save_schema,
        output: draft_schema,
    },
    OperationSpec {
        id: "plugins.catalog",
        title: "读取插件职责目录与版本状态",
        description: "只读聚合插件职责清单、已安装版本、启用状态、Worker 注册快照与 T12 运行时清单（真实 WASM 模块/实例、原生进程、引用计数与释放），可按关键词、方向/类型、能力、状态与连接器家族筛选并分页。发现只读取静态清单/表单、目录记录与 Worker 心跳快照，不执行插件代码、不启停版本、不提交作业、不改变已发布任务摘要。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: plugin_catalog_input_schema,
        output: plugin_catalog_output_schema,
    },
    OperationSpec {
        id: "plugins.install",
        title: "安装插件包",
        description: "校验目录或 tar 包、静态检查 WASM 与权限，再保存不可变版本和摘要。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: plugin_install_schema,
        output: plugin_install_output_schema,
    },
    OperationSpec {
        id: "plugins.enable",
        title: "启用插件版本",
        description: "按 id 与 version 启用目录条目；新作业可重新选用，Worker 需 reload 更新注册快照。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: plugin_enable_schema,
        output: plugin_schema,
    },
    OperationSpec {
        id: "plugins.disable",
        title: "停用插件版本",
        description: "按 id 与 version 停用目录条目；阻止新作业准备和执行前复核，不删除历史。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: plugin_enable_schema,
        output: plugin_schema,
    },
    OperationSpec {
        id: "plugins.import.begin",
        title: "开始离线导入分阶段上传",
        description: "管理员创建有界上传会话（默认 128 KiB/块，最大 36 MiB、512 块；同时最多 8 个活动会话、暂存总量 128 MiB，30 分钟过期）。只登记会话元数据；不上传字节、不写目录/制品、不执行插件代码、不联网。客户端随后逐块调用 plugins.import.chunk，可用 plugins.import.status 断点续传，再 preview/commit；不再需要时 abort。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: plugin_import_begin_schema,
        output: plugin_import_begin_output_schema,
    },
    OperationSpec {
        id: "plugins.import.chunk",
        title: "上传离线导入分块",
        description: "上传一个十六进制编码的块（默认 128 KiB，可由 begin 的 chunkSize 指定 4 KiB–128 KiB）。同一索引同一字节幂等返回；同一索引不同字节返回 upload_chunk_conflict。块与会话已收列表在同一原子批次提交；不会登记插件版本。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: plugin_import_chunk_schema,
        output: plugin_import_chunk_output_schema,
    },
    OperationSpec {
        id: "plugins.import.status",
        title: "查询离线导入断点续传状态",
        description: "只读返回已收到/缺失的块索引、完成状态与过期时间，用于断传续传；不解析包、不写目录、不执行代码。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: plugin_upload_input_schema,
        output: plugin_import_status_output_schema,
    },
    OperationSpec {
        id: "plugins.import.preview",
        title: "静态预览离线导入包",
        description: "拼装并校验已上传块，静态解析未压缩 tar（仅根目录 plugin.toml/schema.json/plugin.wasm 或 plugin.bin；拒绝 zip/gzip、路径越界、符号链接、重复/未知条目与安装脚本、超限、历史 Python 进程包），离线解析依赖、检测同版异摘要冲突并给出信任状态。不写目录、不写制品对象、不执行插件代码、不联网。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: plugin_upload_input_schema,
        output: plugin_import_preview_output_schema,
    },
    OperationSpec {
        id: "plugins.import.commit",
        title: "确认并原子登记离线导入包",
        description: "用预览得到的产物摘要与归档摘要核对暂存字节（不一致返回 preview_mismatch），重新解析/校验依赖与冲突后调用既有原子安装路径登记不可变 (id,version,digest) 并写内容寻址制品对象；同版同摘要幂等，同版异摘要返回 version_conflict，已卸载同版同摘要恢复为已启用。成功后清理暂存；失败/中断不产生可见目录记录。不执行插件代码、不联网，Worker 需重载目录后注册。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: plugin_import_commit_schema,
        output: plugin_import_commit_output_schema,
    },
    OperationSpec {
        id: "plugins.import.abort",
        title: "中止离线导入上传",
        description: "删除暂存会话与块（幂等）；不登记、不删除任何插件记录或历史制品。过期会话也会在后续 begin 时清理。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: plugin_upload_input_schema,
        output: plugin_import_abort_output_schema,
    },
    OperationSpec {
        id: "plugins.uninstall",
        title: "卸载插件版本（引用检查）",
        description: "管理员卸载一个固定版本：先有界扫描调度作业、已发布计划、同步任务、数据连接，并检查其他已安装插件的依赖声明；任何引用或依赖存在、或扫描截断无法证明空闲时，返回 plugin_in_use/plugin_references_incomplete 并列出引用对象（details.references/dependents）。无引用时仅把记录标记为已卸载/停用（移出可调度目录）；历史记录、固定摘要与制品对象永不删除，resources get 仍可解析；同版同摘要重新导入可恢复。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: plugin_enable_schema,
        output: plugin_uninstall_output_schema,
    },
    OperationSpec {
        id: "plugins.switch",
        title: "升级或回退插件可调度版本",
        description: "管理员在已安装版本之间切换可调度版本：direction=upgrade 要求 toVersion > fromVersion，rollback 要求 toVersion < fromVersion；fromVersion 必须当前已启用，目标版本必须已安装、未卸载且其依赖（离线解析）已满足并启用。一次目录修订内启用目标并停用同一 id 的其它已启用版本；全部旧版记录、制品与固定摘要保留，已发布任务不变。既有 plugins.enable/disable 语义保持可多版本启用，不被本操作改变。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: plugin_switch_schema,
        output: plugin_switch_output_schema,
    },
    OperationSpec {
        id: "process.reload",
        title: "重载 Worker 目录快照",
        description: "Worker 在约 200 ms 内重连并重新扫描插件目录；Coordinator 不支持。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: empty_object,
        output: reload_schema,
    },
    OperationSpec {
        id: "process.shutdown",
        title: "关闭当前进程",
        description: "结束当前进程；需要管理员身份与一次未过期的 dry-run 确认令牌。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: empty_object,
        output: shutdown_schema,
    },
    OperationSpec {
        id: "plans.validate",
        title: "校验逻辑计划",
        description: "在 Coordinator 上校验逻辑图、节点输入、环路、插件引用与固定摘要、表单/算子配置、变更模式兼容、分片与调度，并返回规范化计划预览。忽略节点布局；不发布版本、不占资源、不执行插件。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: plan_request_schema,
        output: plan_validate_schema,
    },
    OperationSpec {
        id: "plans.diagnose",
        title: "诊断逻辑图",
        description: "一次返回全部可定位问题（环路、悬空输入/输入过多、缺插件/停用插件、不兼容连线方向、必填/未知字段、配置与调度、写入目标暂不进入逻辑计划等），每个问题含 code/path/message/修复建议与 nodeId/edge/port/field；不编译时不发布、不占资源、不执行插件、不改写草稿。valid 为 true 当且仅当 issues 为空且与 plans.validate/publish 的编译结果一致（仅当无结构问题时附带规范化计划预览 plan）。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: plan_request_schema,
        output: plan_diagnose_schema,
    },
    OperationSpec {
        id: "plans.publish",
        title: "发布不可变任务版本",
        description: "校验并发布任务版本。同一任务与最新版本语义一致（含规范化配置、插件摘要、调度、分片）时幂等返回已有版本且 created=false；节点位置等布局变化不产生新版本；语义变化分配下一个不可变版本。支持 --dry-run 预览而不写入。",
        mutating: true,
        confirmation_required: false,
        dry_run: true,
        input: plan_request_schema,
        output: plan_schema,
    },
    OperationSpec {
        id: "plans.shards",
        title: "预览按键分片",
        description: "按 flowra-keygroup@1 把一组键确定性地映射到键组和并行单元：键字节编码 → SHA-256 前 8 字节取模 keyGroups，单元拥有连续键组区间。相同键、键组数与并行度总是得到相同结果；不读取或写入状态。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: shards_schema,
        output: shards_output_schema,
    },
    OperationSpec {
        id: "checkpoints.open",
        title: "打开检查点运行",
        description: "把 runId 固定到一个已发布的不可变任务版本（planId）及参与者列表（source/operator/sink）。相同 runId 与相同计划/参与者重复调用返回现有运行 created=false；不同则 run_conflict。不会执行连接器或算子。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_open_schema,
        output: checkpoint_run_schema,
    },
    OperationSpec {
        id: "checkpoints.start",
        title: "开始检查点屏障",
        description: "为运行在当前代次开始下一个检查点（准备阶段）。同一运行已有未决检查点返回 checkpoint_in_progress；已有未确认的提交输出句柄返回 outputs_pending；旧代次返回 stale_generation。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_start_schema,
        output: checkpoint_schema,
    },
    OperationSpec {
        id: "checkpoints.snapshot",
        title: "上传算子状态快照",
        description: "为准备中的检查点原子写入一个严格 flowra-state@1 状态快照到共享目录（内容寻址 SHA-256，先临时文件+同步+重命名，再写元数据）。相同参与者/检查点重复上传相同内容幂等，不同内容 snapshot_conflict；旧代次 stale_generation。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_snapshot_schema,
        output: snapshot_schema,
    },
    OperationSpec {
        id: "checkpoints.prepare",
        title: "上报检查点准备",
        description: "参与者持久化准备证据：source 上报不超过上限的位点位置，operator 引用已上传快照摘要，sink 注册绑定运行的输出句柄。重复相同内容幂等（alreadyPrepared=true），不同内容 prepare_conflict；检查点关闭或代次失效被拒。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_prepare_schema,
        output: checkpoint_schema,
    },
    OperationSpec {
        id: "checkpoints.resolve",
        title: "记录提交决议",
        description: "仅在全部声明参与者都已准备、每个算子快照文件经 SHA-256 校验且清单未超限后，于单个 SQLite 事务中原子记录 commit 决议、清单摘要并把输出句柄置为 commit_pending。缺参与者 checkpoint_incomplete；重复调用幂等 created=false。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_resolve_schema,
        output: checkpoint_schema,
    },
    OperationSpec {
        id: "checkpoints.recover",
        title: "隔离旧代次并恢复检查点运行",
        description: "在单个事务中把执行代次加一并隔离所有旧代次写入，中止未提交检查点及其已准备的输出句柄。无提交决议时回滚到最后已提交检查点（或初始空状态）；已有提交决议时永不回滚，返回必须幂等完成的 pendingOutputs。返回恢复点位置、快照摘要、输出句柄与清理的临时文件数。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_recover_schema,
        output: checkpoint_recovery_schema,
    },
    OperationSpec {
        id: "checkpoints.migrate",
        title: "迁移保存点到兼容的计划版本",
        description: "仅在共享存储、当前计划与输入代次一致、没有进行中的检查点或未确认输出，且待恢复清单摘要与已提交检查点一致时，把运行的计划指针迁移到兼容的新版本。源、状态身份与编码、分片、连线与输出必须保持不变；仅允许无下游的无状态插件节点变更版本或配置。检查失败时计划指针与代次均不变，旧代次写入继续被拒绝。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_migrate_schema,
        output: checkpoint_recovery_schema,
    },
    OperationSpec {
        id: "checkpoints.ackOutput",
        title: "确认输出句柄已提交",
        description: "输出端在当前执行代次确认某个绑定输出句柄已提交；仅对已有持久 commit 决议的检查点有效，重复确认幂等（alreadyAcknowledged=true）。未决/已中止句柄 handle_not_committable；旧代次 stale_generation。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: checkpoint_ack_schema,
        output: output_handle_schema,
    },
    OperationSpec {
        id: "syncs.save",
        title: "保存同步向导配置",
        description: "创建或按 expectedRevision 更新同步草稿的 Worker、来源/写入目标插件与配置、表、方式、映射确认、调度与轮询间隔；结构变化会重置不再适用的连接检查与映射确认。不会启动作业。启动后的同步配置只读。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: sync_save_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.test",
        title: "测试同步连接与表结构",
        description: "为同步草稿在同一指定 Worker 上提交两个只读预览子作业：来源插件 discover（带表时返回字段与预检）与写入目标插件 test（只读连接、目标表、列、是否已有数据与账本摘要）。结果异步写入 sync.checks；不写目标表，不建立基线。失败时保留原错误码、路径与对象/影响/下一步说明。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: sync_id_input_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.start",
        title: "启动同步",
        description: "预检通过后固定插件版本和摘要，由指定 Worker 执行单表同步。Rust 来源与写入目标必须配对且使用共享存储，先持久化检查点决议再派发目标批次。重复启动返回 sync_already_started。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: sync_id_input_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.pause",
        title: "暂停同步",
        description: "请求在安全批次边界暂停：不再读取新批次；已经读取并在途的源批次仍会先完成目标端提交与确认，然后状态变为 paused。不会丢弃已生成的源句柄或跳过变更；暂停期间不再轮询来源。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: sync_id_input_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.resume",
        title: "恢复同步",
        description: "恢复已暂停或正在暂停的同步。Rust 同步失败后可在修复后恢复；输出待确认时先按原决议（原批次、原句柄与目标账本）重试同一批，禁止越过待确认输出进行校准、停止或移入回收站。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: sync_id_input_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.stop",
        title: "排空并停止同步",
        description: "仅在任务已暂停、已完成或失败且无在途批次、无输出待确认时可用；排空并停止不会提交新批次，只停止写入并保留目标数据、目标账本（用于幂等去重，不可按时间猜测清理）、写入栅栏、检查点和审计记录。先读取任务 scopeDigest，预览并确认。组任务按全体成员原子处理。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: sync_scope_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.delete",
        title: "移入回收站（同步）",
        description: "把已停止任务移入回收站（软删除）并从活跃清单隐藏，保留目标数据、目标账本、恢复点与审计。先读取任务 scopeDigest，预览并确认。组任务按全体成员原子处理。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: sync_scope_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.takeover",
        title: "接管同步",
        description: "按原同步 ID 接管已停止或位于回收站的任务，保留代次与目标栅栏，接管后仍需手动恢复。先读取任务 scopeDigest，预览并确认。组任务按全体成员原子处理。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: sync_scope_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.calibrate",
        title: "重新校准同步",
        description: "校准：仅对暂停或失败的同步可用，输出待确认时禁止。必须先用 --dry-run 预览破坏性范围并取得确认令牌。确认后在单代次内重建源基线并由目标端 rebase 对账：覆盖全部源键、删除目标多余行、旧源句柄保持失效。日志断档或危险结构变化仍被阻止。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: sync_id_input_schema,
        output: sync_schema,
    },
    OperationSpec {
        id: "syncs.diagnose",
        title: "诊断同步任务",
        description: "只读返回同步当前诊断：总体状态、带严重级别与路径的问题/修复动作、等待中的子作业与等待原因、最后有效源句柄/位点/已应用序号/模式版本，以及最近历史。viewer 可调用。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: sync_id_input_schema,
        output: sync_diagnostic_schema,
    },
    OperationSpec {
        id: "security.status",
        title: "读取安全配置状态",
        description: "只读返回当前进程的显式部署模式、监听地址策略、控制面 mTLS、管理 API TLS、加密密钥库与身份凭据来源摘要。不读取或返回任何秘密值；直接读取也需要同一管理 API 权限与审计。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: empty_object,
        output: security_schema,
    },
    OperationSpec {
        id: "connections.save",
        title: "保存数据连接",
        description: "创建或按 expectedRevision 更新数据连接：名称、方向、插件引用、非敏感配置与受控凭证引用。配置中的密码/令牌/密钥字段与疑似凭证明文会被拒绝；vault 模式把密钥写入既有管理加密密钥库（未配置密钥库时拒绝），worker-alias 只保存 Worker 私有别名，none 不带密钥。测试结果在配置或密钥变化后失效；不提交任务。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: connection_save_schema,
        output: connection_schema,
    },
    OperationSpec {
        id: "connections.test",
        title: "测试数据连接",
        description: "在合格的真实在线 Worker 上提交只读插件探针（source=discover，sink=test）：先持久化 pending 与所选 Worker，再按真实作业结果写入 lastTest（workerId/testedAtMs/状态/有界结果/错误码）。没有合格 Worker 时返回 no_eligible_worker，不伪造 Worker 或时间；插件失败保留结构化错误。结果可能先返回 pending，随后通过 resources.get connection 读取终态。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: connection_test_schema,
        output: connection_schema,
    },
    OperationSpec {
        id: "connections.rotate",
        title: "轮换数据连接密钥",
        description: "仅管理员。对 vault 受控密钥引用执行轮换：先 --dry-run 预览受影响连接与版本（不回显旧/新密钥）并取得一次性确认令牌；成功时原子替换密钥库条目并递增连接修订、清除旧测试结果，失败或修订冲突保持旧密钥与旧记录。worker-alias/none 模式拒绝。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: connection_rotate_schema,
        output: connection_schema,
    },
    OperationSpec {
        id: "connections.delete",
        title: "删除数据连接",
        description: "仅管理员且需 dry-run 预览确认。删除前检查全部同步任务（含群组成员与已退役记录）的连接引用；仍被引用时拒绝 connection_in_use 并保持连接与任务。成功删除连接记录并移除 vault 密钥条目，已保存任务固定的配置副本与历史数据不受影响。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: connection_delete_input_schema,
        output: connection_delete_output_schema,
    },
    OperationSpec {
        id: "workbench.overview",
        title: "运维工作台总览",
        description: "首页/工作台只读投影：优先呈现需处理的异常（慢节点、离线/租约异常、排空、容量/背压等待、失败作业/同步、待确认输出、延迟积压、暂存容量）、任务与节点摘要、时间窗内事件和保留范围，并给出时间范围/对象下钻链接。告警在读取时由真实数据进行有界推导，不持久化、不参与提交或派发路径；某一数据源不可读时仅该分区降级为 available=false。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: workbench_input_schema,
        output: workbench_overview_schema,
    },
    OperationSpec {
        id: "alerts.list",
        title: "告警与异常列表",
        description: "只读返回由真实节点目录/宿主采样、调度作业、同步记录、共享暂存与审计推导的告警/异常（critical/warning/info），支持 kind/severity/objectType/objectId 与时间窗筛选、分页。状态类告警反映当前问题；失败作业按时间窗筛选。不存在持久化告警服务，告警读取失败不影响作业提交与派发。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: alerts_input_schema,
        output: alerts_list_schema,
    },
    OperationSpec {
        id: "events.search",
        title: "检索审计事件",
        description: "按人（identity）、操作、结果、对象类型/ID、请求号与时间范围检索管理审计事件，按最新优先分页，并返回当前可检索的保留范围与共享审计归档/热区统计。仅管理员与未受限只读身份可读；Designer/Operator/受限身份拒绝。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: events_search_input_schema,
        output: events_search_schema,
    },
    OperationSpec {
        id: "nodes.drain",
        title: "排空 Worker（停止接收新任务）",
        description: "仅管理员/运维（operator）。先 --dry-run 预览该节点当前分配、受影响等待作业、严格指定该节点而不可迁移的作业与替代节点容量，再凭一次性确认令牌提交。成功后节点进入 draining 状态：停止新派发；已有分配保持原绑定并安全结束；严格指定该节点的等待作业在恢复调度前不派发；不修改租约、不强制迁移。操作人、请求号、确认与结果写入维护记录、操作记录与审计；重复排空返回 node_already_draining 或按请求号幂等重放。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: node_maintenance_input_schema,
        output: node_maintenance_output_schema,
    },
    OperationSpec {
        id: "nodes.resume",
        title: "恢复 Worker 调度",
        description: "仅管理员/运维（operator），需先 --dry-run 预览再确认。清除节点 draining 状态后按原调度规则重新评估等待作业（含严格指定该节点的作业）；不强制迁移运行中的分配。若节点未排空返回 node_not_draining；恢复后节点重新参与原算法候选。操作记录、确认与审计同 nodes.drain。",
        mutating: true,
        confirmation_required: true,
        dry_run: true,
        input: node_maintenance_input_schema,
        output: node_maintenance_output_schema,
    },
];

pub(crate) fn operation(id: &str) -> Option<&'static OperationSpec> {
    OPERATIONS.iter().find(|operation| operation.id == id)
}

pub(crate) fn resource(kind: &str) -> Option<&'static ResourceSpec> {
    RESOURCES.iter().find(|resource| resource.kind == kind)
}

pub(crate) fn algorithm_values() -> Value {
    json!([
        {
            "id": "balanced",
            "version": "1",
            "name": "负载均衡",
            "default": true,
            "description": "选放入后 CPU、内存、槽位三项占用率最大值最低的合格节点。",
            "rule": "min(max((used+request)/capacity))"
        },
        {
            "id": "spread",
            "version": "1",
            "name": "分散部署",
            "default": false,
            "description": "优先当前作业单元最少的节点，再按负载均衡排序。",
            "rule": "min(jobUnitsOnWorker), then balanced"
        },
        {
            "id": "pack",
            "version": "1",
            "name": "集中部署",
            "default": false,
            "description": "优先已有本作业单元的节点，再选放入后三项剩余比例之和最小者。",
            "rule": "max(jobUnitsOnWorker), then min(sum(remaining/capacity))"
        },
        {
            "id": "round_robin",
            "version": "1",
            "name": "轮询",
            "default": false,
            "description": "按稳定 Worker ID 有序轮转，按运行实例保存上次成功分配的游标。",
            "rule": "next stable worker id after saved cursor"
        }
    ])
}

pub(crate) fn priority_values() -> Value {
    json!([
        {"id":"low","description":"最低排队优先级，每等待 30 分钟提升一档。"},
        {"id":"normal","description":"默认优先级，每等待 30 分钟提升一档。"},
        {"id":"high","description":"高优先级；等待提级的最高档，不会被抢占。"},
        {"id":"critical","description":"紧急；仅由提交者明确指定，等待不会提级到该档。"}
    ])
}

fn object(properties: Value, required: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": false
    })
}

fn empty_object() -> Value {
    object(json!({}), &[])
}

fn string_property(description: &str) -> Value {
    json!({"type":"string","description":description})
}

fn run_id_schema() -> Value {
    object(
        json!({"runId": string_property("作业运行实例的稳定 run_id。")}),
        &["runId"],
    )
}

fn job_spec_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["jobId"],
        "description": "普通作业使用 jobId 与 capability；插件作业使用 plugin/operation/config/input，capability 固定为 plugin 且 units 必须为 1。",
        "properties": {
            "jobId": {"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$","description":"作业稳定 ID；同一 ID 不同内容返回 job_conflict。"},
            "units": {"type":"integer","minimum":1,"maximum":8,"default":1},
            "capability": {"type":"string","default":"probe","description":"普通作业能力；exchange 需要 2 个单元。"},
            "plugin": {
                "type":"object","additionalProperties":false,"required":["id","version"],
                "properties":{"id":{"type":"string"},"version":{"type":"string","description":"语义化版本；提交时固定为精确摘要。"}}
            },
            "operation": {"type":"string","enum":["transform","discover","read","snapshot","apply","inspect"],"description":"transform 可省略。source 需要 discover 或 read；受信 rust-source-v1 或开发版 python-source-v1 可用 snapshot，input 只含 snapshotId（稳定 ID）。受信 rust-sink-v1 或开发版 python-sink-v1 可用 apply（批写）或 inspect（只读核对），input 只含 batch（源句柄）。snapshot/apply/inspect 的 placement 必须为 required 单 Worker；snapshot 与 apply 禁止预览。"},
            "config": {"type":"object","description":"按插件 form schema 校验并补全默认值。"},
            "input": {"type":"object","description":"transform 为 {records:[...]}；source 为插件分页参数或省略，rust-source-v1 read 可用 pageSize 和 limit（各 1–100）在一次分配内连续分页；sink 为 {batch: 源暂存句柄}。"},
            "pool": {"type":"string","default":"default"},
            "placement": {
                "type":"object","additionalProperties":false,
                "properties":{
                    "mode":{"type":"string","enum":["auto","required","preferred"],"default":"auto"},
                    "workerIds":{"type":"array","items":{"type":"string"},"maxItems":64},
                    "labels":{"type":"object","additionalProperties":{"type":"string"}}
                }
            },
            "perUnit": {
                "type":"object","additionalProperties":false,"required":["slots","cpuMillis","memoryMiB"],
                "properties":{"slots":{"type":"integer","minimum":1,"maximum":8},"cpuMillis":{"type":"integer","minimum":1,"maximum":crate::dispatch::MAX_CPU_MILLIS},"memoryMiB":{"type":"integer","minimum":1,"maximum":crate::dispatch::MAX_MEMORY_MIB}}
            },
            "priority": {"type":"string","enum":["low","normal","high","critical"],"default":"normal"},
            "algorithm": {
                "type":"object","additionalProperties":false,"required":["id","version"],
                "properties":{"id":{"type":"string","enum":["balanced","spread","pack","round_robin"]},"version":{"type":"string","const":"1"}}
            },
            "timeoutMs": {"type":"integer","minimum":crate::dispatch::MIN_PLUGIN_TIMEOUT_MS,"maximum":crate::dispatch::MAX_PLUGIN_TIMEOUT_MS,"default":crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS,"description":"插件单次调用（一次分配）的执行时限，毫秒；随任务规格固定并下发到 Worker，仅作用于插件作业。默认 60000。"}
        }
    })
}

fn queue_item_schema() -> Value {
    let mut schema = job_schema();
    schema["properties"]["position"] = json!({"type":"integer","minimum":1});
    schema
}

fn scheduling_schema() -> Value {
    let fields = [
        "pool",
        "placement",
        "perUnit",
        "priority",
        "algorithm",
        "timeoutMs",
    ];
    let mut spec = job_spec_schema();
    spec["properties"]
        .as_object_mut()
        .unwrap()
        .retain(|key, _| fields.contains(&key.as_str()));
    spec["required"] = json!(fields);
    spec["description"] =
        json!("整份草稿共享的运行设置。新建时缺省使用 schedulingDefaults，更新时省略保留原策略。");
    spec
}

fn job_preview_schema() -> Value {
    let mut schema = job_spec_schema();
    if let Some(properties) = schema["properties"].as_object_mut() {
        properties.remove("jobId");
    }
    schema["required"] = json!([]);
    schema["properties"]["operation"] =
        json!({"type":"string","enum":["transform","discover","read"]});
    schema["description"] = json!(
        "受限预览规格：必须选择已启用插件（plugin 对象、config、input）；服务端分配 preview-* jobId，transform 的 input.records 最多 100 条；不支持 jobId 字段。"
    );
    schema
}

fn validate_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["valid","wouldStart"],
        "properties":{
            "valid":{"type":"boolean"},
            "wouldStart":{"type":"boolean","description":"当前在线候选快照下是否可立即完整放置；不预留资源。"},
            "waitReason":{"type":["string","null"],"description":"无法立即启动时的稳定等待原因。"},
            "blocked":{"type":["object","null"],"description":"与调度等待原因对应的缺口诊断。"},
            "snapshotAtMs":{"type":"integer"},
            "candidates":{"type":"array","items":object(json!({
                "worker":{"type":"string"}, "free":{"type":["object","null"]},
                "reason":{"type":["string","null"],"description":"首个排除原因，合格时为空。"}
            }), &["worker","free","reason"])},
            "assignments":{"type":"array","description":"预计分配，含 unit、worker 与 fallback。"},
            "existing":{"type":"boolean","description":"相同 jobId 与内容已存在时为 true。"},
            "state":{"type":"string","description":"已存在作业的当前状态。"},
            "jobId":{"type":"string","description":"请求中的作业 ID。"},
            "normalized":{"type":"object","description":"校验后补全默认值并固定的作业规格摘要，包含插件摘要。"}
        }
    })
}

fn health_schema() -> Value {
    json!({
        "type":"object","additionalProperties":true,
        "properties":{"leadership":{
            "type":"object","required":["role","epoch","leaseMs"],
            "properties":{
                "role":{"const":"leader"},
                "epoch":{"type":"integer","minimum":1},
                "leaseMs":{"type":"integer","minimum":6000,"maximum":15000}
            }
        }}
    })
}

fn process_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","role","apiVersion","pid","config","health"],
        "properties":{
            "id":{"type":"string","description":"当前进程 node_id。"},
            "role":{"type":"string","enum":["coordinator","worker"]},
            "apiVersion":{"type":"string","const":"v1"},
            "implementation":{"type":"string","const":"flowra"},
            "version":{"type":"string"},
            "pid":{"type":"integer"},
            "config":{"type":"object","description":"脱敏配置摘要；不包含令牌。"},
            "health":health_schema()
        }
    })
}

fn node_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","instance","session","seq","resources","execution"],
        "properties":{
            "id":{"type":"string","description":"Worker 的稳定 node_id。"},
            "instance":{"type":"string"},
            "session":{"type":"string"},
            "seq":{"type":"integer","description":"最近确认的心跳序号。"},
            "resources":{"type":["object","null"],"additionalProperties":true,"description":"池、capabilities、exchangePeers、plugins、labels、slots、cpuMillis、memoryMiB。"},
            "execution":{"type":["object","null"],"additionalProperties":true,"description":"最近一次上报的执行快照：starts、pluginRuns、tasks、capacity、reserved、free；v10 Worker 还会附带 agent（版本/协议/平台）与每 2 秒采样的 host 样本（缺失字段为 null）。离线节点保留最后一次上报值。"},
            "online":{"type":"boolean","description":"Coordinator 当前是否存在有效租约。"},
            "status":{"type":"string","enum":["online","offline"],"description":"列表/详情在线状态。"},
            "draining":{"type":"boolean","description":"维护排空状态：true 时停止新派发，已有分配安全结束，严格指定该节点的等待作业在恢复前不派发；在线状态仍为 online。"},
            "firstSeenAtMs":{"type":"integer","description":"本次 Coordinator 进程首次观察到该 Worker 的墙钟时间；目录有界，重启后重新计数。"},
            "onlineSinceAtMs":{"type":"integer","description":"当前连续在线区间的开始时间。"},
            "lastSeenAtMs":{"type":"integer","description":"最后一次注册、心跳或结果帧的墙钟时间；离线后即为最后更新时间。"},
            "lastHeartbeatAtMs":{"type":"integer"},
            "lastOfflineAtMs":{"type":["integer","null"],"description":"最近一次连接结束/租约失效的时间；在线时为 null。"},
            "leaseExpiresAtMs":{"type":"integer","description":"按最近心跳/结果估算的租约到期墙钟时间；调度仍使用单调租约。"},
            "leaseRemainingMs":{"type":["integer","null"],"description":"在线时剩余租约毫秒；离线为 null。"},
            "onlineForMs":{"type":["integer","null"],"description":"当前连续在线毫秒；离线为 null。"},
            "leaseMs":{"type":"integer","description":"租约长度（毫秒）。"},
            "protocolMin":{"type":"integer"},"protocolMax":{"type":"integer"},
            "workerVersion":{"type":["string","null"],"description":"Worker 自报的实现版本；旧 Worker 或未上报时为 null。"},
            "hostMetrics":{"type":["boolean","null"],"description":"Worker 是否启用宿主采样；null 表示未上报。"},
            "sessionCount":{"type":"integer"},"resumeCount":{"type":"integer"},"disconnectCount":{"type":"integer"},
            "role":{"type":"string","description":"详情中的节点角色（worker）。"},
            "protocolVersion":{"type":"integer","description":"协商的控制协议版本。"},
            "capacity":{"type":"object","description":"调度预留账本：capacity（容量）、used（已占）、free（余量），来源为 execution 或注册容量；与宿主 OS 实测区分。"},
            "samples":{"type":"object","description":"有界宿主采样环：items[]、count、latestAtMs、intervalMs、retention、available；缺采样时 items 为空且 available=false，reason 说明 sampling_disabled/no_samples_yet/not_reported。"},
            "plugins":{"type":"object","description":"registered[] 为注册目录（可调度资格，非已加载）；runtime 为 T12 运行时清单（来自 Worker 心跳，含 workspace/模块/实例/进程/引用计数/释放记录与缓存上限；离线时 stale=true 不计为已加载）；usage.referencedByActiveTasks 为当前活动作业引用（受作业读取权限限制）。"},
            "tasks":{"type":"object","description":"当前分配摘要（available/currentCount/current 至多 8 条）；历史作业通过 resources.list job --filter worker=… --filter scope=history 分页；viewer 等受限身份 available=false。"},
            "events":{"type":"object","description":"lifecycle[] 为有界节点生命周期事件；audit 为最近审计事件（仅管理员可用）；受限身份 available=false 且不返回 audit。"},
            "config":{"type":"object","description":"脱敏后的注册/会话元数据（池、标签、能力、资源、协议、心跳、平台），omitted 列明未收集的密钥/令牌/连接串/私钥/本地配置。"},
            "maintenance":{"type":"object","description":"T08 真实维护状态：state=draining|active、draining、sinceMs/updatedAtMs、reasonText、actor、requestId、operationId、confirmed、lastOperation、history、actions（drain/resume 的 enabled/reason/requiresConfirmation/dryRun/operation/impact）、activeAllocations、readOnly/available（无维护权限时为 true/false）。"},
            "links":{"type":"object","description":"任务/插件深链：T05 任务详情与 T10–T12 插件中心/运行时清单已交付，可互跳。"}
        }
    })
}

fn security_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["nodeId","deploymentMode","loopbackAllowed","controlMutualTls","managementTls","vaultConfigured","secretBackedIdentities"],
        "properties":{
            "nodeId":{"type":"string","description":"当前进程 node_id。"},
            "deploymentMode":{"type":"string","enum":["development","production"],"description":"配置中显式声明的部署模式；未配置默认为 production。"},
            "loopbackAllowed":{"type":"boolean","description":"仅显式 development 模式为 true。"},
            "controlMutualTls":{"type":"boolean","description":"控制面是否以 CA + 节点证书双向校验启动。"},
            "managementTls":{"type":"boolean","description":"管理 API 是否服务 TLS 1.3。"},
            "vaultConfigured":{"type":"boolean","description":"是否配置了 AES-256-GCM 加密密钥库。"},
            "secretBackedIdentities":{"type":"integer","minimum":0,"maximum":8,"description":"使用密钥库 tokenSecret 的管理身份数量；不返回身份令牌。"}
        }
    })
}

fn job_schema() -> Value {
    json!({
        "type":"object","additionalProperties":true,
        "required":["job_id","run_id","state"],
        "properties":{
            "event":{"type":"string","const":"job"},
            "job_id":{"type":"string"},
            "run_id":{"type":["string","null"]},
            "generation":{"type":"integer"},
            "state":{"type":"string","enum":["Pending","Reserving","Starting","Running","Recovering","Cancelling","Cancelled","Completed","Failed"]},
            "capability":{"type":"string"},
            "units":{"type":"integer"},
            "pool":{"type":"string"},
            "placement":{"type":"object"},
            "perUnit":{"type":"object"},
            "priority":{"type":"string"},
            "effectivePriority":{"type":"string"},
            "timeoutMs":{"type":"integer","description":"插件单次调用的墙钟执行时限，毫秒；缺省 60000。"},
            "enqueuedAtMs":{"type":"integer"},
            "waitedMs":{"type":"integer"},
            "algorithm":{"type":"object"},
            "cursor":{"type":["string","null"],"description":"round_robin 等算法的持久游标。"},
            "assignments":{"type":"array"},
            "previous":{"type":"array"},
            "rejected":{"type":"array"},
            "reason":{"type":"string","description":"等待原因。"},
            "blocked":{"type":"object","description":"缺口诊断。"},
            "plugin":{"type":"object","description":"固定插件的 id、version、digest。"},
            "operation":{"type":"string"},
            "sync_id":{"type":["string","null"],"description":"托管同步任务 ID；预览、探测与独立插件作业为 null 或省略。"},
            "sync":{"type":["object","null"],"description":"仅作业运行记录列表返回：关联同步/同步组摘要；当前身份不能读取同步时为 null。"},
            "attempt":{"type":["object","null"],"description":"仅作业运行记录列表返回：从作业 ID 解析的代次、尝试序号、步骤与是否旧代次/旧尝试。"},
            "trace":{"type":"object","description":"仅 resources get job / runs.status 返回的 T05 只读追溯：schema、attempt、sync/group、topology(preplanned/actual)、tables、latency、checkpoint、pendingOutput、failure、attempts、timeline、operations、actions、links。"},
            "result":{"type":"object","description":"插件作业成功结果。"},
            "error":{"type":"object","description":"插件作业失败的稳定错误。"}
        }
    })
}

fn plugin_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","version","name","type","category","description","digest","sdkVersion","permissions","placement","enabled","installedAtMs"],
        "properties":{
            "id":{"type":"string"},
            "version":{"type":"string"},
            "name":{"type":"string"},
            "type":{"type":"string","enum":["source","transform","sink"]},
            "category":{"type":"string"},
            "description":{"type":"string","description":"不可信文本，只作数据展示。"},
            "digest":{"type":"string","pattern":"^[0-9a-f]{64}$"},
            "sdkVersion":{"type":"integer","const":1},
            "permissions":{"type":"array","items":{"type":"string"}},
            "placement":{"type":"string","enum":["connections","operators","outputs"]},
            "outputLevel":{"type":"string","enum":["at_least_once","per_key_eventual","end_to_end_exactly_once"],"description":"仅 sink 声明；多输出取最低等级。"},
            "enabled":{"type":"boolean"},
            "uninstalled":{"type":"boolean","description":"T11：该固定版本已从可调度目录移除；历史记录、固定摘要与制品对象保留，resources get 仍可解析。"},
            "uninstalledAtMs":{"type":["integer","null"],"description":"T11：卸载时间（毫秒）；未卸载或旧记录为 null。"},
            "installedAtMs":{"type":"integer"},
            "io":{"type":"object","description":"T07 节点库元数据（仅来自静态清单与表单，不执行插件）：inputs/outputs 端口类型、中英文输入输出说明、previewable（是否可由受限 Worker 预览）、planNode（是否可作为逻辑计划节点；写入目标当前为 false，T24/T29 范围）、requiresUpstream、acceptsChanges/producesChanges、compatibility 兼容/连线提示与 fields 配置字段摘要。"},
            "family":{"type":"object","description":"T10 连接器家族聚合：id/name/summary/boundary/policy，按读写能力组织同连接器版本；不执行插件。"},
            "capability":{"type":"string","description":"T10 能力：read/write_events/mirror/source/cdc/sink/stream/transform 或已安装扩展的类型能力。"},
            "capabilityLabel":{"type":"string","description":"T10 能力的人类可读名称。"},
            "direction":{"type":"string","description":"T10 方向提示：in/out/in-out（或已安装扩展的 source/transform/sink）。"},
            "inputs":{"type":"array","items":{"type":"string"},"description":"T10 静态输入说明。"},
            "outputs":{"type":"array","items":{"type":"string"},"description":"T10 静态输出说明。"},
            "formats":{"type":"array","items":{"type":"string"},"description":"T10 格式/事件语义摘要。"},
            "eventSemantics":{"type":"string","description":"T10 事件语义、顺序与限制；不执行插件。"},
            "delivery":{"type":"string","description":"T10 交付保证说明；不声明生产就绪。"},
            "boundary":{"type":"string","description":"T10 能力边界与不能混淆的相近能力。"},
            "entry":{"type":"object","description":"T10 安装/入口信息：package/execution/operations/permissions/installChannel/note。"},
            "deprecation":{"type":"object","description":"T10 替代/弃用策略：deprecated/replacement/note。"},
            "compatibility":{"type":"object","description":"T10 依赖与兼容性：sdkVersion/controlProtocol/execution/permissions/requiresNativePolicy/productionEligible/note。"},
            "revision":{"type":"integer","description":"仅 plugins.enable/disable 等目录变更结果返回的新修订号。"},
            "form":{"type":"object","description":"仅 resources get plugin 返回；fields 保持声明顺序。"},
            "versions":{"type":"array","items":{"type":"object","additionalProperties":true},"description":"仅 resources get plugin 返回：同一 id 的全部已安装版本（含已卸载历史）及 enabled/uninstalled/digest/依赖摘要。"},
            "dependencies":{"type":"array","items":{"type":"object","additionalProperties":true},"description":"仅 resources get plugin 返回：声明的离线依赖与解析结果（satisfied/missing/disabled/uninstalled、解析版本、requiredBy）。"},
            "dependents":{"type":"array","items":{"type":"object","additionalProperties":true},"description":"仅 resources get plugin 返回：依赖本版本的其它已安装插件。"},
            "known":{"type":"boolean","description":"仅 resources get plugin 返回：是否登记在内置职责目录。"},
            "status":{"type":"object","description":"仅 resources get plugin 返回（或目录条目内）：installed/enabled/registered/schedulable/registeredWorkerIds/runtime。"},
            "runtime":{"type":"object","description":"T12 运行时投影：available/state/loadedWorkerCount/loadedArtifactCount/activeReferences/activeInstances/activeProcesses/artifacts[]/workers[]/releases[]；数据仅来自在线 Worker 的真实心跳快照，离线 Worker 为 stale 且不计入已加载。"},
            "runtimeBoundary":{"type":"object","description":"与 runtime 相同的 T12 运行时投影，用于兼容既有字段名。"},
            "references":{"type":"object","description":"仅 resources get plugin 返回的真实引用：workers/jobs/syncs/connections/plans，各自带 available/count/truncated/note 与条目；不包含凭证或伪造对象。"},
            "signature":{"type":"object","description":"仅 resources get plugin 返回：摘要算法/摘要/范围与签名可用性；目录不伪造独立签名。"},
            "installSource":{"type":"object","description":"仅 resources get plugin 返回：已记录的本地安装渠道（directory/archive）、安装时间与来源路径不落盘说明。"},
            "actions":{"type":"object","description":"仅 resources get plugin 返回：enable/disable/uninstall/upgrade-rollback switch/离线导入的当前权限、原因与确认要求。"},
            "links":{"type":"object","description":"仅 resources get plugin 返回：插件中心、本版本、离线导入入口与运行时清单入口。"}
        }
    })
}

fn plugin_catalog_input_schema() -> Value {
    object(
        json!({
            "q":{"type":"string","maxLength":80,"description":"按 ID、名称、能力、格式、职责说明与包入口搜索。"},
            "type":{"type":"string","enum":["source","transform","sink"],"description":"方向/类型筛选。"},
            "capability":{"type":"string","enum":["read","write_events","mirror","source","cdc","sink","stream","transform"],"description":"读写/处理能力筛选；Kafka 的读取、事件写入与镜像分别对应 read/write_events/mirror。"},
            "status":{"type":"string","enum":["all","installed","enabled","registered","not_installed","disabled","uninstalled"],"description":"安装/启用/Worker 注册/已卸载状态筛选；registered 仅表示注册快照，不代表运行时已加载。"},
            "family":{"type":"string","maxLength":96,"description":"连接器家族 ID（如 kafka、mysql、postgres）。"},
            "page":{"type":"integer","minimum":1,"maximum":1000,"description":"从 1 开始的结果页。"},
            "pageSize":{"type":"integer","minimum":1,"maximum":200,"description":"每页条目数，默认 50，最大 200。"}
        }),
        &[],
    )
}

fn plugin_catalog_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["schema","generatedAtMs","catalogRevision","pluginsAvailable","summary","families","items","page","pageSize","total","hasMore","nextCursor","filters","registry","runtime","boundaries"],
        "properties":{
            "schema":{"type":"string","const":"flowra.plugin-catalog@1"},
            "generatedAtMs":{"type":"integer"},
            "catalogRevision":{"type":"integer"},
            "pluginsAvailable":{"type":"boolean"},
            "summary":{"type":"object","description":"known/inventory/installed/enabled/registered/families/matched/notInstalledKnown 计数。","additionalProperties":true},
            "families":{"type":"array","items":{"type":"object","additionalProperties":true},"description":"按连接器家族聚合；每个家族含 id/name/summary/boundary/policy/capabilityGroups/entryIds/itemCount 与安装/启用/注册计数。"},
            "items":{"type":"array","items":{"type":"object","additionalProperties":true},"description":"职责条目（已知内置包 + 已安装扩展），含 id/version/type/capability/family/formats/eventSemantics/delivery/boundary/entry/deprecation/compatibility 与 installed/enabled/registered/schedulable/statusLabel/runtime。"},
            "page":{"type":"integer"},
            "pageSize":{"type":"integer"},
            "total":{"type":"integer"},
            "hasMore":{"type":"boolean"},
            "nextCursor":{"type":["string","null"]},
            "filters":{"type":"object","additionalProperties":true,"description":"已规范化的筛选条件回显。"},
            "registry":{"type":"object","additionalProperties":true,"description":"Worker 注册快照可用性与来源说明。"},
            "runtime":{"type":"object","additionalProperties":true,"description":"T12 运行时投影（聚合在线/离线 Worker 心跳）：available/state/loadedWorkerCount/loadedArtifactCount/releasingArtifactCount/activeReferences/activeInstances/activeProcesses/artifacts[]/workers[]/releases[]；离线 Worker 不计入已加载。"},
            "boundaries":{"type":"object","additionalProperties":true,"description":"只读发现不执行代码、T11 离线导入、T12 运行时加载与固定版本说明。"}
        }
    })
}

fn algorithm_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","version","name","description","default"],
        "properties":{
            "id":{"type":"string","enum":["balanced","spread","pack","round_robin"]},
            "version":{"type":"string","const":"1"},
            "name":{"type":"string"},
            "description":{"type":"string"},
            "default":{"type":"boolean"},
            "rule":{"type":"string"}
        }
    })
}

fn operation_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","operation","identity","status","createdAtMs"],
        "properties":{
            "id":{"type":"string","description":"operations status 使用的 executionId。"},
            "operation":{"type":"string"},
            "identity":{"type":"string"},
            "requestId":{"type":["string","null"]},
            "status":{"type":"string","enum":["completed","failed","dry_run"]},
            "createdAtMs":{"type":"integer"},
            "finishedAtMs":{"type":["integer","null"]},
            "result":{"type":["object","null"],"description":"仅详情返回；成功结果。"},
            "error":{"type":["object","null"],"description":"仅详情返回；失败错误。"}
        }
    })
}

fn event_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["seq","timestampMs","identity","operation","outcome","dryRun"],
        "properties":{
            "seq":{"type":"integer","description":"递增事件序号，用作 events list 的 cursor。"},
            "timestampMs":{"type":"integer"},
            "identity":{"type":"string"},
            "operation":{"type":"string"},
            "requestId":{"type":["string","null"]},
            "resourceType":{"type":["string","null"]},
            "resourceId":{"type":["string","null"]},
            "outcome":{"type":"string","description":"ok、replayed、denied、error 或 dry_run。"},
            "detail":{"type":["string","null"],"description":"只含稳定错误码或原因，不含输入正文或令牌。"},
            "dryRun":{"type":"boolean"}
        }
    })
}

fn workbench_input_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "properties":{
            "from":{"type":"integer","minimum":0,"description":"时间窗起点（Unix 毫秒，含）；省略时默认最近 24 小时，0 表示不限起点。"},
            "to":{"type":"integer","minimum":0,"description":"时间窗终点（Unix 毫秒，含）；省略或超过当前时间时以当前时间为准。"}
        }
    })
}

fn window_schema() -> Value {
    json!({"type":"object","properties":{
        "fromMs":{"type":"integer"},"toMs":{"type":"integer"},"defaulted":{"type":"boolean"},"basis":{"type":"string"}
    }})
}

fn workbench_overview_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["schema","generatedAtMs","window","permissions","attention","alerts","tasks","nodes","syncs","events","links"],
        "properties":{
            "schema":{"type":"string","const":"flowra.workbench@1"},
            "generatedAtMs":{"type":"integer"},
            "window":window_schema(),
            "permissions":{"type":"object","description":"audit/jobs/sync/nodes 读取权限、maintenance 写权限与角色。"},
            "attention":{"type":"object","description":"优先处理列表：total/critical/warning/info/items（已按严重度与发生时间排序，最多 8 条）/truncated。"},
            "alerts":{"type":"object","description":"告警可用性、计数、items 与 sources（各来源 available/reason）。"},
            "tasks":{"type":"object","description":"pending/failed/running 任务摘要（各最多 6 条）、failedTotal、scanned、scanLimited；不可读时 available=false。"},
            "nodes":{"type":"object","description":"summary（total/online/offline/draining/slow/samplingUnavailable）与 items（最多 12 个节点，需处理优先，含 cpu/memory/disk 百分比、free/capacity、runningJobs、strains）。"},
            "syncs":{"type":"object","description":"同步摘要：available/reason/total/failed/pendingOutput/running/items（失败、待确认输出、积压优先）。"},
            "events":{"type":"object","description":"时间窗内事件摘要：available/reason/total/errors/denied/items（错误与拒绝优先，最多 8 条）/retention/scanLimited。"},
            "links":{"type":"object","description":"时间范围与筛选下钻链接：alerts/events/queue/nodes/refresh。"},
            "notes":{"type":"array","items":{"type":"string"}},
            "note":{"type":"string"}
        }
    })
}

fn alerts_input_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "properties":{
            "from":{"type":"integer","minimum":0,"description":"时间窗起点（Unix 毫秒）；失败作业按发生时间筛选，状态类告警不隐藏。"},
            "to":{"type":"integer","minimum":0},
            "kind":{"type":"string","enum":["node_offline","node_slow","node_draining","capacity_pressure","drain_pinned_waiting","job_failed","sync_failed","pending_output","sync_lag","sync_staging_capacity"]},
            "severity":{"type":"string","enum":["critical","warning","info"]},
            "objectType":{"type":"string","enum":["node","job","sync","cluster"]},
            "objectId":{"type":"string","maxLength":128},
            "page":{"type":"integer","minimum":1,"maximum":1000,"default":1},
            "limit":{"type":"integer","minimum":1,"maximum":100,"default":20}
        }
    })
}

fn alerts_list_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["schema","generatedAtMs","window","available","items","page","pageSize","total","hasMore"],
        "properties":{
            "schema":{"type":"string","const":"flowra.alerts@1"},
            "generatedAtMs":{"type":"integer"},
            "window":window_schema(),
            "available":{"type":"boolean"},
            "reason":{"type":["string","null"]},
            "filters":{"type":"object","description":"kind/severity/objectType/objectId 回显。"},
            "sources":{"type":"object","description":"各真实来源可用性：nodes/jobs/syncs/audit/stagingCapacity。"},
            "counts":{"type":"object","description":"筛选前的 critical/warning/info 计数。"},
            "items":{"type":"array","items":{"type":"object","description":"告警：id/kind/severity/title/message/objectType/objectId/related/occurredAtMs/observedAtMs/evidence/actionHint/source/state。"}},
            "page":{"type":"integer"},"pageSize":{"type":"integer"},"total":{"type":"integer"},
            "hasMore":{"type":"boolean"},"nextCursor":{"type":["string","null"]},
            "notes":{"type":"array","items":{"type":"string"}},"note":{"type":"string"}
        }
    })
}

fn events_search_input_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "properties":{
            "identity":{"type":"string","maxLength":128,"description":"操作人身份。"},
            "operation":{"type":"string","maxLength":128,"description":"操作 ID，如 nodes.drain、syncs.start、resources.get。"},
            "outcome":{"type":"string","maxLength":32,"description":"ok/error/denied/replayed/dry_run。"},
            "resourceType":{"type":"string","maxLength":64},
            "resourceId":{"type":"string","maxLength":128},
            "requestId":{"type":"string","maxLength":128,"description":"请求号（安全 ASCII）。"},
            "from":{"type":"integer","minimum":0,"description":"事件时间下界（Unix 毫秒，含）。"},
            "to":{"type":"integer","minimum":0,"description":"事件时间上界（Unix 毫秒，含）。"},
            "page":{"type":"integer","minimum":1,"maximum":1000,"default":1},
            "limit":{"type":"integer","minimum":1,"maximum":100,"default":20}
        }
    })
}

fn events_search_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["schema","generatedAtMs","filters","items","page","pageSize","total","hasMore","scanned","scanLimited","retention"],
        "properties":{
            "schema":{"type":"string","const":"flowra.events@1"},
            "generatedAtMs":{"type":"integer"},
            "filters":{"type":"object","description":"回显 identity/operation/outcome/resourceType/resourceId/requestId/from/to。"},
            "items":{"type":"array","items":event_schema()},
            "page":{"type":"integer"},"pageSize":{"type":"integer"},
            "total":{"type":["integer","null"],"description":"匹配总数；共享审计扫描达到上限时为 null。"},
            "hasMore":{"type":"boolean"},"nextCursor":{"type":["string","null"]},
            "scanned":{"type":"integer","description":"本次实际检查的事件数。"},
            "scanLimited":{"type":"boolean","description":"共享审计回溯达到 20000 条上限。"},
            "retention":{"type":"object","description":"当前可检索保留范围：available/events/archived/hot/capacity/warning/oldestAtMs/newestAtMs/source/note。"},
            "note":{"type":"string"}
        }
    })
}

fn node_maintenance_input_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["nodeId"],
        "properties":{
            "nodeId":{"type":"string","description":"目标 Worker 稳定 node_id。"},
            "reason":{"type":"string","maxLength":240,"description":"可选维护原因（不含密钥/凭证）；写入维护记录与审计详情。"}
        }
    })
}

fn node_maintenance_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":true,
        "required":["action","nodeId","state","changed","actor","requestId","operationId","atMs","confirmed"],
        "properties":{
            "action":{"type":"string","enum":["drain","resume"]},
            "nodeId":{"type":"string"},
            "state":{"type":"string","enum":["draining","active"]},
            "previousState":{"type":"string"},
            "changed":{"type":"boolean"},
            "actor":{"type":"string"},"requestId":{"type":"string"},"operationId":{"type":"string"},
            "atMs":{"type":"integer"},"confirmed":{"type":"boolean"},"revision":{"type":"integer"},
            "reason":{"type":["string","null"]},
            "impact":{"type":"object","description":"currentAssignments/currentJobs/pendingJobs/strictPinnedWaiting/reroutable/otherWaiting/affectedJobIds/availableOtherWorkers。"},
            "effect":{"type":"object","description":"stopsNewDispatches/existingAssignments/migratesRunningJobs/strictPinned/leases。"},
            "warnings":{"type":"array","items":{"type":"string"}},
            "node":{"type":"object","description":"操作后的节点快照（id/online/status/draining/leaseRemainingMs/lastSeenAtMs）。"},
            "dispatchRefreshed":{"type":"boolean","description":"是否已同步触发调度重算；false 时下一轮维护循环或 Worker 轮询会应用同一约束。"},
            "dryRun":{"type":"boolean","description":"仅 --dry-run 结果：true。"},
            "preview":{"type":"object","description":"仅 --dry-run 结果：action/nodeId/node/currentState/nextState/effect/impact/warnings。"},
            "note":{"type":"string"}
        }
    })
}

fn reload_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["reloadScheduled"],
        "properties":{"reloadScheduled":{"type":"boolean"}}
    })
}

fn shutdown_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["shutdownScheduled"],
        "properties":{"shutdownScheduled":{"type":"boolean"},"confirmation":{"type":"object"}}
    })
}

fn plugin_install_schema() -> Value {
    object(
        json!({"path": {"type":"string","description":"Coordinator 可读的目录或 .tar 插件包本地路径。"}}),
        &["path"],
    )
}

fn plugin_install_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["created","revision","plugin"],
        "properties":{
            "created":{"type":"boolean"},
            "revision":{"type":"integer"},
            "plugin": plugin_schema(),
            "form":{"type":"object"}
        }
    })
}

fn plugin_enable_schema() -> Value {
    object(
        json!({
            "id":{"type":"string"},
            "version":{"type":"string"}
        }),
        &["id", "version"],
    )
}

fn plugin_import_begin_schema() -> Value {
    object(
        json!({
            "fileName":{"type":"string","maxLength":128,"description":"仅用于展示的原始文件名；不持久化本机路径。"},
            "size":{"type":"integer","minimum":1,"maximum":37748736,"description":"归档字节数（未压缩 tar），上限 36 MiB。"},
            "chunkSize":{"type":"integer","minimum":4096,"maximum":131072,"description":"可选分块大小，默认 131072；块数上限 512。"},
            "sha256":{"type":"string","minLength":64,"maxLength":64,"pattern":"^[0-9a-f]{64}$","description":"可选的客户端声明归档 SHA-256；拼装时核对。"}
        }),
        &["size"],
    )
}

fn plugin_upload_input_schema() -> Value {
    object(
        json!({"uploadId":{"type":"string","minLength":32,"maxLength":32,"pattern":"^[0-9a-f]{32}$"}}),
        &["uploadId"],
    )
}

fn plugin_import_chunk_schema() -> Value {
    object(
        json!({
            "uploadId":{"type":"string","minLength":32,"maxLength":32,"pattern":"^[0-9a-f]{32}$"},
            "index":{"type":"integer","minimum":0,"maximum":511},
            "data":{"type":"string","description":"块的十六进制编码字节；长度必须等于该索引的预期块大小。","maxLength":262144},
            "sha256":{"type":"string","minLength":64,"maxLength":64,"pattern":"^[0-9a-f]{64}$","description":"可选的本块 SHA-256；给出时核对。"}
        }),
        &["uploadId", "index", "data"],
    )
}

fn plugin_import_commit_schema() -> Value {
    object(
        json!({
            "uploadId":{"type":"string","minLength":32,"maxLength":32,"pattern":"^[0-9a-f]{32}$"},
            "expectedDigest":{"type":"string","minLength":64,"maxLength":64,"pattern":"^[0-9a-f]{64}$","description":"预览返回的产物摘要。"},
            "expectedArchiveSha256":{"type":"string","minLength":64,"maxLength":64,"pattern":"^[0-9a-f]{64}$","description":"预览返回的归档 SHA-256；暂存字节被改写时拒绝。"}
        }),
        &["uploadId", "expectedDigest", "expectedArchiveSha256"],
    )
}

fn plugin_switch_schema() -> Value {
    object(
        json!({
            "id":{"type":"string"},
            "fromVersion":{"type":"string","description":"当前已启用版本；必须 enabled 且未卸载。"},
            "toVersion":{"type":"string","description":"目标版本；upgrade 时必须大于 fromVersion，rollback 时必须小于。"},
            "direction":{"type":"string","enum":["upgrade","rollback"]}
        }),
        &["id", "fromVersion", "toVersion", "direction"],
    )
}

fn plugin_import_begin_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["uploadId","chunkSize","chunkCount","size","missing","expiresAtMs"],
        "properties":{
            "uploadId":{"type":"string"},
            "chunkSize":{"type":"integer"},
            "chunkCount":{"type":"integer"},
            "size":{"type":"integer"},
            "received":{"type":"array","items":{"type":"integer"}},
            "missing":{"type":"array","items":{"type":"integer"}},
            "complete":{"type":"boolean"},
            "status":{"type":"string"},
            "createdAtMs":{"type":"integer"},
            "expiresAtMs":{"type":"integer"},
            "implicitPreview":{"type":"boolean"},
            "note":{"type":"string"}
        }
    })
}

fn plugin_import_chunk_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["uploadId","index","sha256","replayed","receivedCount","chunkCount","complete"],
        "properties":{
            "uploadId":{"type":"string"},
            "index":{"type":"integer"},
            "sha256":{"type":"string"},
            "replayed":{"type":"boolean"},
            "receivedCount":{"type":"integer"},
            "chunkCount":{"type":"integer"},
            "complete":{"type":"boolean"}
        }
    })
}

fn plugin_import_status_output_schema() -> Value {
    json!({
        "type":"object",
        "required":["uploadId","size","chunkSize","chunkCount","received","missing","complete","expiresAtMs"],
        "properties":{
            "uploadId":{"type":"string"},
            "fileName":{"type":["string","null"]},
            "size":{"type":"integer"},
            "chunkSize":{"type":"integer"},
            "chunkCount":{"type":"integer"},
            "declaredSha256":{"type":["string","null"]},
            "owner":{"type":"string"},
            "receivedCount":{"type":"integer"},
            "received":{"type":"array","items":{"type":"integer"}},
            "missing":{"type":"array","items":{"type":"integer"}},
            "complete":{"type":"boolean"},
            "status":{"type":"string"},
            "createdAtMs":{"type":"integer"},
            "expiresAtMs":{"type":"integer"},
            "canResume":{"type":"boolean"},
            "note":{"type":"string"}
        }
    })
}

fn plugin_import_preview_output_schema() -> Value {
    json!({
        "type":"object",
        "required":["id","version","digest","archiveSha256","conflict","dependencies","blocking","warnings","canCommit","trust"],
        "properties":{
            "id":{"type":"string"},"name":{"type":"string"},"version":{"type":"string"},
            "digest":{"type":"string"},"archiveSha256":{"type":"string"},"archiveBytes":{"type":"integer"},
            "type":{"type":"string"},"category":{"type":"string"},"description":{"type":"string"},
            "sdkVersion":{"type":"integer"},"permissions":{"type":"array","items":{"type":"string"}},
            "execution":{"type":"string"},"manifest":{"type":"object"},"form":{"type":"object"},
            "trust":{"type":"object"},"signature":{"type":"object"},
            "conflict":{"type":"object"},"dependencies":{"type":"array","items":{"type":"object"}},
            "blocking":{"type":"array","items":{"type":"object"}},"warnings":{"type":"array","items":{"type":"object"}},
            "canCommit":{"type":"boolean"},"requiresConfirmation":{"type":"boolean"},
            "requiresNativePolicy":{"type":"boolean"},
            "catalogRevision":{"type":"integer"},"source":{"type":"object"},
            "dependenciesDeclared":{"type":"integer"},
            "upload":{"type":"object"},"next":{"type":"string"},
            "previewedAtMs":{"type":"integer"},"note":{"type":"string"}
        }
    })
}

fn plugin_import_commit_output_schema() -> Value {
    json!({
        "type":"object",
        "required":["uploadId","created","restored","idempotent","revision","digest","plugin"],
        "properties":{
            "uploadId":{"type":"string"},"created":{"type":"boolean"},"restored":{"type":"boolean"},
            "idempotent":{"type":"boolean"},"revision":{"type":"integer"},
            "archiveSha256":{"type":"string"},"digest":{"type":"string"},
            "manifest":{"type":"object"},"form":{"type":"object"},"plugin":{"type":"object"},
            "note":{"type":"string"}
        }
    })
}

fn plugin_import_abort_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["uploadId","aborted","idempotent"],
        "properties":{
            "uploadId":{"type":"string"},"aborted":{"type":"boolean"},
            "idempotent":{"type":"boolean"},"note":{"type":"string"}
        }
    })
}

fn plugin_uninstall_output_schema() -> Value {
    json!({
        "type":"object",
        "required":["id","version","uninstalled","schedulable"],
        "properties":{
            "id":{"type":"string"},"version":{"type":"string"},
            "uninstalled":{"type":"boolean"},"alreadyUninstalled":{"type":"boolean"},
            "revision":{"type":"integer"},"uninstalledAtMs":{"type":["integer","null"]},
            "plugin":{"type":"object"},"schedulable":{"type":"boolean"},"note":{"type":"string"}
        }
    })
}

fn plugin_switch_output_schema() -> Value {
    json!({
        "type":"object",
        "required":["id","fromVersion","toVersion","direction","activeVersion","revision","versions"],
        "properties":{
            "id":{"type":"string"},"fromVersion":{"type":"string"},"toVersion":{"type":"string"},
            "direction":{"type":"string"},"activeVersion":{"type":"string"},
            "revision":{"type":"integer"},
            "versions":{"type":"array","items":{"type":"object"}},
            "plugin":{"type":"object"},"note":{"type":"string"}
        }
    })
}

fn draft_node_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["id","plugin","config"],
        "properties":{
            "id":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$"},
            "plugin":{
                "type":"object","additionalProperties":false,"required":["id","version"],
                "properties":{"id":{"type":"string"},"version":{"type":"string"}}
            },
            "config":{"type":"object","description":"原始配置对象；未知字段和显式空串、0、false 原样保留，仅在预览/校验时按表单 schema 校验。"},
            "position":{"type":"object","additionalProperties":false,"required":["x","y"],"properties":{"x":{"type":"number"},"y":{"type":"number"}}}
        }
    })
}

fn draft_edge_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["from","to"],
        "properties":{"from":{"type":"string"},"to":{"type":"string"}}
    })
}

fn draft_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","revision","name","updatedAtMs"],
        "description":"列表返回 id/revision/name/nodeCount/updatedAtMs/createdAtMs 摘要；resources get draft 返回完整 nodes/edges 与原始配置。",
        "properties":{
            "id":{"type":"string"},
            "revision":{"type":"integer","minimum":1,"description":"每次保存递增；写入必须使用 expectedRevision 防止覆盖并发修改。"},
            "name":{"type":"string"},
            "createdAtMs":{"type":"integer"},
            "updatedAtMs":{"type":"integer"},
            "nodeCount":{"type":"integer","description":"列表摘要中的节点数。"},
            "scheduling":scheduling_schema(),
            "nodes":{"type":"array","items":draft_node_schema()},
            "edges":{"type":"array","items":draft_edge_schema()}
        }
    })
}

fn draft_save_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","name","nodes"],
        "properties":{
            "id":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$"},
            "name":{"type":"string","minLength":1,"maxLength":120},
            "scheduling":scheduling_schema(),
            "nodes":{"type":"array","maxItems":32,"items":draft_node_schema()},
            "edges":{"type":"array","maxItems":64,"default":[],"items":draft_edge_schema()},
            "expectedRevision":{"type":"integer","minimum":0,"description":"更新时必须是当前 revision；缺失或为 0 可创建新草稿。"}
        }
    })
}

fn operator_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","version","resourceId","title","description","accepts","produces","stateful","inputs"],
        "properties":{
            "id":{"type":"string","description":"内置流算子 ID；资源 id 形如 id@version。"},
            "version":{"type":"integer","minimum":1},
            "resourceId":{"type":"string","description":"resources get operator 使用的稳定 ID，如 flowra.keyed-sum@1。"},
            "title":{"type":"string"},
            "description":{"type":"string","description":"算子契约与语义说明，只作数据展示。"},
            "accepts":{"type":"array","items":{"type":"string","enum":["append","upsert","retract"]},"description":"接受的输入变更模式。"},
            "produces":{"type":["string","null"],"enum":["append","upsert","retract",null],"description":"产出的变更模式；输出端为 null。"},
            "stateful":{"type":"boolean","description":"是否使用键控状态或事件时间定时器。"},
            "inputs":{"type":"integer","enum":[0,1],"description":"可接输入边数量：0 为逻辑输入，1 为算子或输出端。"}
        }
    })
}

fn sharding_property_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "description":"键组布局；缺省 algorithm=flowra-keygroup、version=1、keyGroups=128、units=1。",
        "properties":{
            "algorithm":{"type":"string","const":"flowra-keygroup","default":"flowra-keygroup"},
            "version":{"type":"integer","const":1,"default":1},
            "keyGroups":{"type":"integer","minimum":1,"maximum":1024,"default":128},
            "units":{"type":"integer","minimum":1,"maximum":8,"default":1}
        }
    })
}

fn sharding_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["algorithm","version","keyGroups","units"],
        "properties":{
            "algorithm":{"type":"string","const":"flowra-keygroup"},
            "version":{"type":"integer","const":1},
            "keyGroups":{"type":"integer","minimum":1,"maximum":1024},
            "units":{"type":"integer","minimum":1,"maximum":8}
        }
    })
}

fn plan_node_input_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["id"],
        "description":"逻辑节点：plugin 与 operator 必须恰好给出一个。",
        "properties":{
            "id":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$","description":"稳定节点 ID；状态身份由它推导。"},
            "plugin":{
                "type":"object","additionalProperties":false,"required":["id","version"],
                "properties":{
                    "id":{"type":"string","description":"已安装且启用的 source/transform 插件 ID。"},
                    "version":{"type":"string","description":"精确语义化版本；校验时解析并固定产物摘要。"},
                    "digest":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"可选固定摘要；与目录不一致时返回 plugin_digest_mismatch。"}
                }
            },
            "operator":{
                "type":"object","additionalProperties":false,"required":["id","version"],
                "properties":{"id":{"type":"string","description":"内置流算子 ID，如 flowra.keyed-sum。"},"version":{"type":"integer","minimum":1}}
            },
            "config":{"type":"object","description":"插件按 form schema 校验并补全默认值；内置算子不接受未知字段。"},
            "position":{"description":"画布布局数据，可为任意形状；校验与摘要忽略它。"}
        }
    })
}

fn compiled_node_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","kind","stateId","plugin","operator","config","accepts","produces","stateful"],
        "properties":{
            "id":{"type":"string"},
            "kind":{"type":"string","enum":["plugin","builtin"]},
            "stateId":{"type":"string","description":"稳定状态身份 {taskId}/{nodeId}；与布局、版本号和配置无关。"},
            "plugin":{"type":["object","null"],"description":"固定插件产物 {id, version, digest}；内置算子为 null。"},
            "operator":{"type":["object","null"],"description":"内置算子 {id, version}；插件节点为 null。"},
            "config":{"type":"object","description":"规范化配置：插件默认值已补全，算子配置已归一化。"},
            "accepts":{"type":"array","items":{"type":"string","enum":["append","upsert","retract"]},"description":"该节点接受的输入变更模式。"},
            "produces":{"type":["string","null"],"enum":["append","upsert","retract",null],"description":"该节点产出的变更模式；输出端为 null。"},
            "stateful":{"type":"boolean","description":"是否使用键控状态或事件时间定时器。"}
        }
    })
}

fn plan_scheduling_schema() -> Value {
    let mut spec = scheduling_schema();
    spec["required"] = json!([]);
    spec["description"] = json!(
        "发布版本固定的调度快照；省略使用默认值，给出的字段按调度规则校验。algorithm.version 若给出 algorithm 则必须显式。"
    );
    spec
}

fn plan_request_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "description":"提供 draftId、taskId + nodes + edges 或 taskId + sql 三者之一。布局不进入摘要、版本或状态身份。",
        "properties":{
            "sql":{"type":"string","maxLength":4096,"description":"受限 SQL 降级为逻辑图（不连库、不执行查询）：聚合 SELECT region, SUM(amount) FROM orders GROUP BY region [ , TUMBLE(ts, 60000) ]；区间连接 SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND s.ts BETWEEN o.ts - 60000 AND o.ts + 60000 [ALLOWED LATENESS ms]；维表连接 SELECT o.*, c.name FROM orders o LEFT JOIN LOOKUP [UPSERT|RETRACT] regions c ON o.region = c.id [TTL ms TIME col] [FETCH PROFILE alias]。仅读取 Worker 授权的维表，详见 docs/f19.md。"},
            "sqlKey":{"type":"string","maxLength":64,"description":"非窗口聚合的撤回流主键字段，省略表示 append；SQL JOIN 不可与 sqlKey 同用。"},
            "taskId":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$","description":"任务稳定 ID；使用 draftId 时可省略并默认取草稿 ID。"},
            "name":{"type":"string","maxLength":120,"description":"显示名称，不进入语义摘要；使用 draftId 时由草稿提供。"},
            "draftId":{"type":"string","description":"已保存草稿 ID；不能与 nodes/edges/scheduling/name 同用。"},
            "nodes":{"type":"array","maxItems":64,"items":plan_node_input_schema()},
            "edges":{"type":"array","maxItems":128,"default":[],"items":draft_edge_schema()},
            "sharding":sharding_property_schema(),
            "scheduling":plan_scheduling_schema(),
            "stateSchemaVersion":{"type":"integer","const":1,"default":1}
        }
    })
}

fn plan_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "description":"已发布任务版本。digest 覆盖任务 ID、规范化节点与连线、插件摘要、配置、分片、调度与状态 schema 版本；planId 为 taskId@version。publish 实际响应额外带 created。",
        "required":[
            "planId","taskId","version","name","digest","stateIdentity","stateIdentityVersion",
            "stateSchemaVersion","stateEncoding","sharding","scheduling","nodes","edges",
            "outputs","publishedAtMs","publishedBy"
        ],
        "properties":{
            "planId":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}@[1-9][0-9]*$"},
            "taskId":{"type":"string"},
            "version":{"type":"integer","minimum":1,"description":"同一任务内只增不减的不可变版本号。"},
            "name":{"type":"string"},
            "digest":{"type":"string","pattern":"^[0-9a-f]{64}$"},
            "stateIdentity":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"状态身份摘要，只由任务 ID 与稳定节点 ID/stateId 推导；拖动画布或修改配置不改变它。"},
            "stateIdentityVersion":{"type":"integer","const":1},
            "stateSchemaVersion":{"type":"integer","const":1},
            "stateEncoding":{"type":"string","const":"flowra-state@1"},
            "sharding":sharding_schema(),
            "scheduling":scheduling_schema(),
            "nodes":{"type":"array","items":compiled_node_schema()},
            "edges":{"type":"array","items":draft_edge_schema()},
            "outputs":{"type":"array","items":object(json!({
                "node":{"type":"string","description":"末端节点 ID。"},
                "mode":{"type":"string","enum":["append","upsert","retract"],"description":"该末端节点产出的变更模式。"}
            }), &["node","mode"])},
            "publishedAtMs":{"type":"integer"},
            "publishedBy":{"type":"string","description":"发布者身份。"},
            "created":{"type":"boolean","description":"仅 plans.publish 实际响应：true 为新版本，false 为幂等返回已有版本。"}
        }
    })
}

fn plan_validate_schema() -> Value {
    let mut schema = plan_schema();
    let keep = [
        "taskId",
        "name",
        "digest",
        "stateIdentity",
        "stateIdentityVersion",
        "stateSchemaVersion",
        "stateEncoding",
        "sharding",
        "scheduling",
        "nodes",
        "edges",
        "outputs",
    ];
    if let Some(properties) = schema["properties"].as_object_mut() {
        properties.retain(|key, _| keep.contains(&key.as_str()));
        properties.insert("valid".into(), json!({"type":"boolean","const":true}));
    }
    let mut required = vec!["valid"];
    required.extend(keep);
    schema["required"] = json!(required);
    schema["description"] =
        json!("plans.validate 的结果：规范化计划预览与摘要；不发布版本、不占资源、不写目标。");
    schema
}

fn plan_diagnose_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["valid","issues","summary"],
        "properties":{
            "valid":{"type":"boolean","description":"为 true 当且仅当 issues 为空且逻辑图可编译；与 plans.validate / plans.publish 使用同一编译器，不会把无效图报成可发布。"},
            "issues":{
                "type":"array","maxItems":256,
                "description":"按节点、边、悬空输入、环路、编译器的稳定顺序返回；同一问题不会静默丢弃。",
                "items":{
                    "type":"object","additionalProperties":false,
                    "required":["severity","code","path","message","suggestion"],
                    "properties":{
                        "severity":{"type":"string","enum":["error"]},
                        "code":{"type":"string","description":"与校验/编译错误码一致，例如 plugin_not_found、plugin_disabled、missing_input、too_many_inputs、cycle_detected、invalid_edge、required_field、unknown_field、unsupported_plugin_kind。"},
                        "path":{"type":"string","description":"JSON Pointer 到请求中的节点/边/配置字段，例如 /nodes/1/config/column 或 /edges/2/from。"},
                        "message":{"type":"string","description":"问题事实与涉及对象。"},
                        "suggestion":{"type":"string","description":"可直接执行的修复建议。"},
                        "nodeId":{"type":"string","description":"涉及的节点稳定 ID。"},
                        "nodeIndex":{"type":"integer","description":"节点在请求 nodes 数组中的下标。"},
                        "edgeIndex":{"type":"integer","description":"涉及的连线在 edges 数组中的下标。"},
                        "edge":{"type":"object","additionalProperties":false,"properties":{"from":{"type":"string"},"to":{"type":"string"}}},
                        "port":{"type":"string","enum":["in","out","config","plugin","operator","node","edge","scheduling"],"description":"问题端口/位置类别。"},
                        "field":{"type":"string","description":"配置字段 key（当 path 位于 /config 下）。"},
                        "cycle":{"type":"array","items":{"type":"string"},"description":"环路经过的节点 ID（按回路顺序，不重复起点）。"},
                        "edgeIndexes":{"type":"array","items":{"type":"integer"},"description":"构成环路的连线下标。"}
                    }
                }
            },
            "summary":{
                "type":"object","additionalProperties":false,
                "required":["nodes","edges","errors","warnings"],
                "properties":{
                    "nodes":{"type":"integer"},
                    "edges":{"type":"integer"},
                    "errors":{"type":"integer"},
                    "warnings":{"type":"integer"}
                }
            },
            "plan":{"description":"仅 valid=true 时返回：与 plans.validate 相同的规范化计划预览（不发布、不占资源）。"}
        }
    })
}

fn shards_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["keys"],
        "properties":{
            "keys":{
                "type":"array","minItems":1,"maxItems":256,
                "description":"键值数组：null、布尔、64 位整数、字符串、数组或字符串键对象；浮点与非字符串键被拒。键按值规范化，不按文本相等。",
                "items":{}
            },
            "sharding":sharding_property_schema()
        }
    })
}

fn shards_output_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,"required":["sharding","assignments"],
        "properties":{
            "sharding":sharding_schema(),
            "assignments":{"type":"array","items":object(json!({
                "index":{"type":"integer","minimum":0,"description":"对应输入 keys 的下标。"},
                "keyGroup":{"type":"integer","minimum":0,"maximum":1023},
                "unit":{"type":"integer","minimum":0,"maximum":7}
            }), &["index","keyGroup","unit"])}
        }
    })
}

fn checkpoint_participant_schema() -> Value {
    object(
        json!({
            "id": string_property("参与者稳定 ID，1-64 位 ASCII 字母、数字、'.'、'_' 或 '-'。"),
            "kind": {"type":"string","enum":["source","operator","sink"],"description":"source 准备位点；operator 准备状态快照；sink 注册输出事务句柄。"}
        }),
        &["id", "kind"],
    )
}

fn output_handle_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["handleId","participantId","checkpointId","generation","state","descriptor","updatedAtMs"],
        "properties":{
            "handleId":{"type":"string","description":"稳定句柄 ID：{runId}:{checkpointId}:{participantId}。"},
            "participantId":{"type":"string"},
            "checkpointId":{"type":"integer","minimum":1},
            "generation":{"type":"integer","minimum":1,"description":"句柄所属检查点的执行代次。"},
            "state":{"type":"string","enum":["prepared","commit_pending","committed","aborted"],"description":"prepared 尚无决议；commit_pending 决议已提交待确认；committed 已确认；aborted 由恢复中止。"},
            "descriptor":{"type":"object","additionalProperties":true,"description":"sink 上报的有界输出事务句柄描述，最多 2048 字节 JSON。"},
            "updatedAtMs":{"type":"integer"},
            "alreadyAcknowledged":{"type":"boolean","description":"仅 checkpoints.ackOutput：true 表示幂等重放。"},
            "acknowledgedByGeneration":{"type":"integer","description":"仅 checkpoints.ackOutput：执行确认的当前代次；恢复后的新代次可确认旧代次未决句柄。"}
        }
    })
}

fn sync_scope_schema() -> Value {
    object(
        json!({"syncId":{"type":"string","maxLength":32},"scopeDigest":{"type":"string","description":"从 sync 详情读取的当前任务与成员范围摘要。","minLength":64,"maxLength":64}}),
        &["syncId", "scopeDigest"],
    )
}
fn sync_id_input_schema() -> Value {
    object(
        json!({
            "syncId": {"type":"string","minLength":1,"maxLength":32,"description":"同步任务 ID。"}
        }),
        &["syncId"],
    )
}

fn sync_endpoint_schema() -> Value {
    json!({
        "type":"object",
        "additionalProperties":false,
        "properties":{
            "plugin":{
                "type":"object","additionalProperties":false,
                "properties":{"id":{"type":"string"},"version":{"type":"string"}},
                "required":["id","version"]
            },
            "config":{"type":"object","description":"插件表单配置；密码只保存在 Worker 私有别名文件中。"}
        },
        "required":["plugin","config"]
    })
}

fn sync_save_schema() -> Value {
    object(
        json!({
            "syncId":{"type":"string","minLength":1,"maxLength":32},
            "name":{"type":"string","maxLength":120},
            "expectedRevision":{"type":"integer","minimum":0,"description":"更新草稿必须等于当前 revision；新建可省略或传 0。"},
            "workerId":{"type":"string","description":"单表同步固定承载源与目标可信进程插件的 Worker；多表任务省略并由调度按 placement 选择。"},
            "source":sync_endpoint_schema(),
            "target":sync_endpoint_schema(),
            "connections":{
                "type":"object",
                "additionalProperties":false,
                "properties":{
                    "source":{"type":["string","null"],"maxLength":32,"description":"可选：来源连接 ID；保存时固定连接的非敏感配置与修订，密钥仍由受控引用持有。"},
                    "target":{"type":["string","null"],"maxLength":32,"description":"可选：写入目标连接 ID。"}
                },
                "description":"引用已保存的数据连接。提供时省略的端点由连接插件与非敏感配置填充，显式端点配置逐键覆盖连接配置；旧任务固定保存时修订，不回显密钥。"
            },
            "table":{"type":"string","description":"单表名（ASCII 标识符）；空串清空选择。"},
            "rangeShards":{"type":"integer","minimum":1,"maximum":16,"default":1,"description":"多表任务每张表的快照主键范围并发数。"},
            "autoIncludeTables":{"type":"boolean","default":false,"description":"仅整库持续同步。自动纳入结构匹配、无账本的空目标表。"},
            "tables":{"type":"array","minItems":1,"maxItems":32,"uniqueItems":true,"items":{"type":"string"},"description":"P07 多表同步：每表一个独立提交单元（独立检查点与目标账本），省略则保持单表模式；表集合保存后不可变。传 [\"*\"] 表示由 syncs.test 先提交整库发现作业，发现后把当前基础表（最多 32 张、排除 _flowra_sink_*）物化为显式成员；autoIncludeTables 可显式开启后续发现。"},
            "mode":{"type":"string","enum":["snapshot_only","full_and_incremental"],"description":"默认 full_and_incremental：先建立全量基线再持续按批次追增量；snapshot_only 写完基线后完成。"},
            "mapping":{"type":"object","additionalProperties":false,"properties":{"confirmed":{"type":"boolean"}},"required":["confirmed"],"description":"确认字段映射；表或连接变化及重新测试会清除确认。"},
            "scheduling":{"type":"object","description":"复用作业调度字段 pool/perUnit/priority/algorithm/timeoutMs；单表传 workerId 时 placement 固定为 required，多表任务按 placement（pool/节点名单/标签）动态选点与接管。"},
            "pollIntervalMs":{"type":"integer","minimum":super::sync::MIN_POLL_INTERVAL_MS,
                "maximum":super::sync::MAX_POLL_INTERVAL_MS,"default":super::sync::DEFAULT_POLL_INTERVAL_MS,
                "description":"增量批次确认或空闲后到下一次轮询的最短等待毫秒数。更新草稿时省略则保留原值。"}
        }),
        &["syncId"],
    )
}

fn sync_schema() -> Value {
    object(
        json!({
            "id":{"type":"string"},
            "name":{"type":"string"},
            "revision":{"type":"integer","minimum":1},
            "createdAtMs":{"type":"integer"},
            "updatedAtMs":{"type":"integer"},
            "createdBy":{"type":"string"},
            "status":{"type":"string","enum":["draft","running","pausing","paused","completed","failed"]},
            "retirement":{"type":["string","null"],"enum":["stopped","deleted",null]},
            "lifecycle":{"type":["object","null"]},
            "scopeDigest":{"type":"string"},
            "mode":{"type":"string","enum":["snapshot_only","full_and_incremental"]},
            "workerId":{"type":["string","null"]},
            "source":{"type":["object","null"],"description":"源插件固定引用与配置（不含密码）。"},
            "target":{"type":["object","null"],"description":"目标插件固定引用与配置（不含密码）。"},
            "connections":{
                "type":["object","null"],
                "description":"固定引用的数据连接及保存时修订；连接后续更新不静默改写已保存任务，引用查询会标记 stale。",
                "properties":{
                    "source":{"type":["object","null"]},
                    "target":{"type":["object","null"]}
                }
            },
            "table":{"type":["string","null"]},
            "groupTables":{"type":["array","null"],"items":{"type":"string"}},
            "groupParent":{"type":["string","null"]},
            "autoPlacement":{"type":"boolean"},
            "autoIncludeTables":{"type":"boolean"},
            "rangeShards":{"type":"integer","minimum":1,"maximum":16},
            "ranges":{"type":"object"},
            "requireEmpty":{"type":"boolean"},
            "group":{"type":"object","description":"多表任务聚合：各状态计数与表成员摘要。"},
            "members":{"type":"array","items":{"type":"object"},"description":"多表任务的成员同步视图（独立进度、检查点与诊断）。"},
            "mapping":{
                "type":"object",
                "description":"自动同名列映射分析、类型收窄/缺失/多余目标列阻塞与确认标记。",
                "properties":{
                    "confirmed":{"type":"boolean"},
                    "status":{"type":"string","enum":["unknown","matched","mismatch"]},
                    "columns":{"type":"array","items":{"type":"object"}},
                    "extraTargetColumns":{"type":"array","items":{"type":"string"}},
                    "hasExistingRows":{"type":"boolean"},
                    "ledgerExists":{"type":"boolean"},
                    "targetTableExists":{"type":"boolean"},
                    "plannedDdl":{"type":"array","items":{"type":"string"}}
                }
            },
            "scheduling":{"type":"object","description":"生效调度策略：pool/perUnit/priority/algorithm/timeoutMs 与固定 required placement。"},
            "pollIntervalMs":{"type":"integer"},
            "checks":{
                "type":"object",
                "description":"最近一次连接测试的两个只读预览子作业状态与结果：source(result.schema/preflight/tables)、target(result.sink)。",
                "properties":{
                    "generation":{"type":"integer"},
                    "connectionKey":{"type":["string","null"]},
                    "configKey":{"type":["string","null"]},
                    "source":{"type":["object","null"]},
                    "target":{"type":["object","null"]},
                    "tablesCache":{"type":["array","null"],"description":"最近一次列出成功时缓存的表名，供选表与重新进入向导时回显。"}
                }
            },
            "wizard":{
                "type":"object",
                "description":"五步向导（connections/tables/mode/mapping/confirm）进度、当前步骤与逐项阻塞/字段路径。",
                "properties":{
                    "currentStep":{"type":"integer","minimum":1,"maximum":5},
                    "readyToStart":{"type":"boolean"},
                    "steps":{"type":"array","items":{"type":"object"}},
                    "blockers":{"type":"array","items":{"type":"object"}},
                    "checksCurrent":{"type":"boolean"},
                    "scopeCurrent":{"type":"boolean"}
                }
            },
            "progress":{
                "type":"object",
                "description":"阶段、当前子作业与步骤、全量行数/分片（提交后精确可核对）、增量事务/变更、已应用目标 seq/written/deleted、源位点与延迟。",
                "properties":{
                    "phase":{"type":"string","enum":["draft","snapshot","apply","reconcile","incremental","idle","paused","pausing","completed","failed"]},
                    "activeStep":{"type":["string","null"]},
                    "activeJobId":{"type":["string","null"]},
                    "checkpoint":{"type":["object","null"],"description":"Rust 单表同步检查点。checkpointId 从 1 起，0 表示尚无决议。pendingOutput 为 true 时必须先完成目标确认。","properties":{
                        "runId":{"type":"string"},"checkpointId":{"type":"integer","minimum":0},
                        "planDigest":{"type":"string"},"manifestDigest":{"type":["string","null"]},
                        "pendingOutput":{"type":"boolean"}
                    }},
                    "generation":{"type":"integer"},
                    "base":{"type":"object"},
                    "incremental":{"type":"object"},
                    "applied":{"type":"object"},
                    "source":{"type":"object"},
                    "lag":{
                        "type":"object",
                        "properties":{
                            "state":{"type":"string","enum":["unknown","rebaselining","catching_up","idle","healthy","disabled"]},
                            "backlogBatches":{"type":"integer"},
                            "backlogChanges":{"type":"integer"},
                            "sourceCommitMs":{"type":["integer","null"],"description":"本批最后一笔相关事务的源提交时间。"},
                            "sourceToAckMs":{"type":["integer","null"],"description":"源提交至协调者确认目标提交，缺时间戳或时钟倒退为 null。"},
                            "sourceGapBytes":{"type":["integer","null"],"description":"采样时日志头与已确认位点间的日志字节，包含其它表。"},
                            "afterAckGapBytes":{"type":["integer","null"]},
                            "clockInvalid":{"type":"boolean"},
                            "endToEndLagMs":{"type":["integer","null"]},
                            "lastEndToEndLagMs":{"type":["integer","null"],"description":"最近一次包含新事件的增量批次从源批次完成到目标提交的耗时；空闲轮询不会刷新它。"},
                            "measuredAtMs":{"type":["integer","null"]},
                            "method":{"type":"string"}
                        }
                    },
                    "pauseRequested":{"type":"boolean"},
                    "lastError":{"type":["object","null"]},
                    "calibrationCount":{"type":"integer"}
                }
            },
            "diagnostics":{"type":"object","description":"总体诊断状态、问题列表、修复动作、等待子作业、最后有效位点/句柄/序号。"},
            "history":{"type":"array","items":{"type":"object"},"description":"最近最多 64 条状态转换与批次事件，带递增序号与时间。"},
            "calibrations":{"type":"array","items":{"type":"object"},"description":"最近校准代次及确认人/范围。"}
        }),
        &[
            "id",
            "name",
            "revision",
            "status",
            "mode",
            "mapping",
            "scheduling",
            "checks",
            "wizard",
            "progress",
            "diagnostics",
            "history",
        ],
    )
}

fn sync_diagnostic_schema() -> Value {
    object(
        json!({
            "syncId":{"type":"string"},
            "generatedAtMs":{"type":"integer"},
            "status":{"type":"string","enum":["ok","waiting","pausing","paused","incomplete","error","stopped","deleted"]},
            "summary":{"type":"string"},
            "issues":{"type":"array","items":{"type":"object"},"description":"每项含 code/severity/message/path/actions；错误带受影响表与修复动作。"},
            "live":{"type":["object","null"],"description":"当前子作业的 jobId/state/wait reason/waitedMs/assignments。"},
            "lastValid":{"type":"object","description":"最后已提交句柄、源句柄/位点、已应用 seq 与模式版本。"},
            "recentHistory":{"type":"array","items":{"type":"object"}}
        }),
        &[
            "syncId",
            "generatedAtMs",
            "status",
            "summary",
            "issues",
            "live",
            "lastValid",
            "recentHistory",
        ],
    )
}

fn connection_plugin_schema() -> Value {
    json!({
        "type":"object",
        "additionalProperties":false,
        "properties":{
            "id":{"type":"string","minLength":1,"maxLength":96},
            "version":{"type":"string","minLength":1,"maxLength":32}
        },
        "required":["id","version"]
    })
}

fn connection_credential_input_schema() -> Value {
    json!({
        "type":"object",
        "additionalProperties":false,
        "properties":{
            "mode":{"type":"string","enum":["none","vault","worker-alias"],"description":"受控凭证引用模式：vault=管理加密密钥库条目；worker-alias=Worker 私有别名（Coordinator 不保存密钥）；none=无凭证。"},
            "alias":{"type":"string","maxLength":64,"description":"worker-alias 模式的 Worker 私有别名（非密钥值）。"},
            "secret":{"type":"string","maxLength":65536,"description":"vault 模式要写入管理加密密钥库的密钥值；只写不回显，不进入连接记录、任务、审计或日志。"}
        },
        "required":["mode"]
    })
}

fn connection_save_schema() -> Value {
    object(
        json!({
            "id":{"type":"string","maxLength":32,"description":"可选：新建时指定稳定连接 ID；省略由服务端生成 conn-xxxxxxxx。"},
            "name":{"type":"string","maxLength":80,"description":"连接名称；同一 Coordinator 内不重名。"},
            "side":{"type":"string","enum":["source","sink"],"description":"连接方向；保存后不可更改。"},
            "plugin":connection_plugin_schema(),
            "config":{"type":"object","description":"非敏感配置（主机、端口、库名、TLS 校验开关等）。密码/令牌/密钥/连接串字段会被拒绝；敏感值必须走 credential 受控引用。"},
            "credential":connection_credential_input_schema(),
            "expectedRevision":{"type":"integer","minimum":0,"description":"更新必须等于当前 revision；新建省略或传 0。"}
        }),
        &[],
    )
}

fn connection_test_schema() -> Value {
    object(
        json!({
            "id":{"type":"string","minLength":1,"maxLength":32,"description":"连接 ID。"},
            "workerId":{"type":"string","description":"可选：指定合格在线 Worker；省略时从合格 Worker 中选首个。未注册/未授权该插件的 Worker 被拒绝。"}
        }),
        &["id"],
    )
}

fn connection_rotate_schema() -> Value {
    object(
        json!({
            "id":{"type":"string","minLength":1,"maxLength":32},
            "expectedRevision":{"type":"integer","minimum":1,"description":"必须等于当前连接 revision。"},
            "secret":{"type":"string","maxLength":65536,"description":"新密钥值；只写不回显，失败时保留旧密钥。"}
        }),
        &["id", "expectedRevision", "secret"],
    )
}

fn connection_delete_input_schema() -> Value {
    object(
        json!({
            "id":{"type":"string","minLength":1,"maxLength":32},
            "expectedRevision":{"type":"integer","minimum":1,"description":"必须等于当前连接 revision。"}
        }),
        &["id", "expectedRevision"],
    )
}

fn connection_delete_output_schema() -> Value {
    object(
        json!({
            "id":{"type":"string"},
            "deleted":{"type":"boolean"},
            "credentialRemoved":{"type":"boolean","description":"是否移除了 vault 密钥条目。"},
            "references":{"type":"array","items":{"type":"object"},"description":"删除前核对的引用；删除成功时为空。"}
        }),
        &["id", "deleted"],
    )
}

fn connection_schema() -> Value {
    object(
        json!({
            "id":{"type":"string"},
            "name":{"type":"string"},
            "side":{"type":"string","enum":["source","sink"]},
            "plugin":connection_plugin_schema(),
            "category":{"type":"string","description":"保存时读取的连接器类别（展示用，不参与路由）。"},
            "config":{"type":"object","description":"非敏感配置；不含任何密钥或凭证明文。"},
            "credential":{
                "type":"object",
                "description":"受控凭证引用元数据；从不包含密钥值。",
                "properties":{
                    "mode":{"type":"string","enum":["none","vault","worker-alias"]},
                    "ref":{"type":"string","description":"vault 条目名（connection.<id>）或 Worker 私有别名；不是密钥值。"},
                    "version":{"type":"integer","minimum":0},
                    "rotatedAtMs":{"type":["integer","null"]}
                }
            },
            "revision":{"type":"integer","minimum":1,"description":"乐观并发修订；更新/轮换/删除必须携带最新值。"},
            "createdAtMs":{"type":"integer"},
            "updatedAtMs":{"type":"integer"},
            "createdBy":{"type":"string"},
            "updatedBy":{"type":"string"},
            "lastTest":{
                "type":["object","null"],
                "description":"最近一次真实 Worker 探针结果；pending 时通过读取详情补齐终态；失败含 code/path/message。",
                "properties":{
                    "state":{"type":"string","enum":["pending","ok","error"]},
                    "jobId":{"type":"string"},
                    "workerId":{"type":["string","null"]},
                    "startedAtMs":{"type":"integer"},
                    "testedAtMs":{"type":["integer","null"]},
                    "durationMs":{"type":["integer","null"]},
                    "operation":{"type":"string","enum":["discover","test"]},
                    "plugin":connection_plugin_schema(),
                    "summary":{"type":["string","null"]},
                    "result":{"type":["object","null"],"description":"有界结果摘要：schemaCount/columns/tables/preflight 或 sink.connected/tableExists/columnCount/output；不含密钥。"},
                    "error":{"type":["object","null"],"properties":{"code":{"type":"string"},"path":{"type":["string","null"]},"message":{"type":["string","null"]}}}
                }
            },
            "testGeneration":{"type":"integer","minimum":0},
            "vaultConfigured":{"type":"boolean","description":"Coordinator 是否配置了管理加密密钥库；false 时 vault 模式不可用。"},
            "actions":{"type":"object","description":"当前 caller 可执行动作（仅展示，服务端仍独立校验）。","properties":{"save":{"type":"boolean"},"test":{"type":"boolean"},"rotate":{"type":"boolean"},"delete":{"type":"boolean"}}},
            "referenceCount":{"type":"integer","minimum":0},
            "references":{"type":"array","items":{"type":"object"},"description":"引用该连接的同步任务条目：syncId/name/status/role/plugin/table/group/workerId/connectionRevision/currentRevision/stale/lastJobId/updatedAtMs。"},
            "referencesTruncated":{"type":"boolean"},
            "eligibleWorkers":{"type":"array","items":{"type":"object"},"description":"当前在线且注册并获授权运行该连接插件的 Worker（来自 T04 节点目录）；为空时测试被拒绝且不伪造结果。"},
            "relatedWorkers":{"type":"array","items":{"type":"object"},"description":"相关 Worker 汇总：id/eligible/lastTest/taskCount。"}
        }),
        &[
            "id",
            "name",
            "side",
            "plugin",
            "credential",
            "revision",
            "vaultConfigured",
            "referenceCount",
        ],
    )
}

fn checkpoint_run_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "description":"已固定到任务版本与参与者的检查点运行。列表返回摘要；get 额外返回 participants、activeCheckpoint 与 pendingOutputHandles；open 额外返回 created。",
        "required":[
            "runId","taskId","planId","planDigest","stateIdentity","stateEncoding","sharding",
            "currentGeneration","lastCommittedCheckpoint","state","checkpointCount","createdAtMs","updatedAtMs"
        ],
        "properties":{
            "runId":{"type":"string"},
            "taskId":{"type":"string"},
            "planId":{"type":"string"},
            "planDigest":{"type":"string","pattern":"^[0-9a-f]{64}$"},
            "stateIdentity":{"type":"string","pattern":"^[0-9a-f]{64}$"},
            "stateEncoding":{"type":"string","const":"flowra-state@1"},
            "sharding":sharding_schema(),
            "currentGeneration":{"type":"integer","minimum":1,"description":"仅当前代次可写；recover 使其递增并隔离旧代次。"},
            "lastCommittedCheckpoint":{"type":["integer","null"],"description":"最近有持久 commit 决议的检查点编号；尚无则为 null。"},
            "state":{"type":"string","enum":["Ready","Preparing","Prepared","Committing"],"description":"派生状态：活动检查点准备中/全部准备完成，或有 commit_pending 输出句柄待确认，否则 Ready。"},
            "checkpointCount":{"type":"integer","minimum":0},
            "createdAtMs":{"type":"integer"},
            "updatedAtMs":{"type":"integer"},
            "participants":{"type":"array","items":checkpoint_participant_schema(),"description":"仅详情：按 ID 排序的声明参与者。"},
            "activeCheckpoint":{"type":["integer","null"],"description":"仅详情：正在准备的最新检查点编号。"},
            "pendingOutputHandles":{"type":"integer","minimum":0,"description":"仅详情：状态为 commit_pending 的输出句柄数。"},
            "created":{"type":"boolean","description":"仅 checkpoints.open：true 为新建，false 为幂等返回已有运行。"}
        }
    })
}

fn checkpoint_report_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["participantId","kind","preparedAtMs"],
        "properties":{
            "participantId":{"type":"string"},
            "kind":{"type":"string","enum":["source","operator","sink"]},
            "preparedAtMs":{"type":"integer"},
            "position":{"description":"source 准备报告持久化的有界 JSON 位点（最多 2048 字节）。"},
            "snapshotDigest":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"operator 准备报告引用的共享快照摘要。"},
            "handleId":{"type":"string","description":"sink 准备报告绑定的输出句柄 ID。"},
            "outputHandle":{"type":"object","additionalProperties":true,"description":"sink 注册的有界输出事务句柄描述。"}
        }
    })
}

fn checkpoint_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "description":"检查点准备与提交决议。列表返回摘要；get 返回 reports、manifest 与 outputHandles。start/prepare/resolve 返回同样字段并附带 created 或 alreadyPrepared。",
        "required":[
            "runId","checkpointId","generation","state","preparedParticipants","totalParticipants",
            "pendingParticipants","decision","manifestDigest","createdAtMs","decidedAtMs"
        ],
        "properties":{
            "runId":{"type":"string"},
            "checkpointId":{"type":"integer","minimum":1},
            "generation":{"type":"integer","minimum":1},
            "state":{"type":"string","enum":["preparing","prepared","committed","aborted"],"description":"prepared 派生自 preparing 且全部参与者已有报告；committed 表示持久提交决议已记录。"},
            "decision":{"type":["string","null"],"enum":["commit","abort",null],"description":"持久提交决议：提交或恢复中止；尚未决议为 null。"},
            "preparedParticipants":{"type":"integer","minimum":0},
            "totalParticipants":{"type":"integer","minimum":1},
            "pendingParticipants":{"type":"array","items":{"type":"string"},"description":"尚未上报准备的参与者 ID，按声明顺序。"},
            "manifestDigest":{"type":["string","null"],"pattern":"^[0-9a-f]{64}$","description":"已提交清单规范化 JSON 的 SHA-256；未提交为 null。"},
            "createdAtMs":{"type":"integer"},
            "decidedAtMs":{"type":["integer","null"]},
            "participants":{"type":"array","items":object(json!({
                "id":{"type":"string"},
                "kind":{"type":"string","enum":["source","operator","sink"]},
                "status":{"type":"string","enum":["pending","prepared"]}
            }), &["id","kind","status"]),"description":"仅详情：全部声明参与者及准备状态。"},
            "reports":{"type":"array","items":checkpoint_report_schema(),"description":"仅详情：已持久化的准备报告。"},
            "manifest":{"type":["object","null"],"additionalProperties":true,"description":"仅详情：持久提交清单，含任务版本、代次、位点、快照摘要与输出句柄；未提交为 null。"},
            "outputHandles":{"type":"array","items":output_handle_schema(),"description":"仅详情：本检查点的输出句柄及状态。"},
            "created":{"type":"boolean","description":"仅 checkpoints.resolve：true 为本次记录决议，false 为返回已持久化决议。"},
            "alreadyPrepared":{"type":"boolean","description":"仅 checkpoints.prepare：true 为重复相同准备报告，未改变状态。"}
        }
    })
}

fn snapshot_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["snapshotId","digest","sizeBytes","stateEncoding","createdAtMs","referenceCount"],
        "description":"共享目录中按 SHA-256 内容寻址的算子状态快照元数据；resources get snapshot 额外返回经过摘要校验的 state。checkpoints.snapshot 额外返回 created（是否新增上传关联）。列表项可能不含 state/created。",
        "properties":{
            "snapshotId":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"内容摘要，同时是 snapshot 资源 ID。"},
            "digest":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"规范化 flowra-state@1 快照字节的 SHA-256。"},
            "sizeBytes":{"type":"integer","minimum":0,"description":"快照 JSON 字节数，最大 262144。"},
            "stateEncoding":{"type":"string","const":"flowra-state@1"},
            "createdAtMs":{"type":"integer"},
            "referenceCount":{"type":"integer","minimum":0,"description":"引用该内容寻址快照的上传关联数（跨运行/检查点共享）。"},
            "capacity":{"type":"object","description":"共享快照详情中的全库用量、上限和 80% 预警，含待回收对象。"},
            "state":{"type":"object","additionalProperties":true,"description":"仅 resources get snapshot：严格校验后的完整状态快照（键控/算子状态、水位线与定时器）。"},
            "created":{"type":"boolean","description":"仅 checkpoints.snapshot：true 表示本次写入了新的上传关联，false 为幂等重放。"}
        }
    })
}

fn checkpoint_open_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$","description":"检查点运行稳定 ID；相同内容重复打开幂等，不同固定信息返回 run_conflict。"},
            "planId":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}@[1-9][0-9]*$","description":"已发布不可变任务版本，如 orders@1；固定其摘要、状态身份、编码与分片。"},
            "participants":{"type":"array","minItems":1,"maxItems":16,"items":checkpoint_participant_schema(),"description":"声明的参与者，ID 不得重复；按 source/operator/sink 分别准备不同证据。"}
        }),
        &["runId", "planId", "participants"],
    )
}

fn checkpoint_generation_property() -> Value {
    json!({"type":"integer","minimum":1,"description":"必须是当前执行代次；旧代次返回 stale_generation，未来代次返回 generation_mismatch。"})
}

fn checkpoint_start_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string"},
            "generation":checkpoint_generation_property()
        }),
        &["runId", "generation"],
    )
}

fn checkpoint_snapshot_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string"},
            "generation":checkpoint_generation_property(),
            "checkpointId":{"type":"integer","minimum":1,"description":"进行中的检查点编号。"},
            "participantId":{"type":"string","description":"声明为 operator 的参与者 ID。"},
            "state":{"type":"object","additionalProperties":true,"description":"严格 flowra-state@1 状态快照，含 encoding/scope/watermark/nextTimerSeq 及键控/算子状态和定时器；序列化后不超过 262144 字节。"}
        }),
        &[
            "runId",
            "generation",
            "checkpointId",
            "participantId",
            "state",
        ],
    )
}

fn checkpoint_prepare_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string"},
            "generation":checkpoint_generation_property(),
            "checkpointId":{"type":"integer","minimum":1},
            "participantId":{"type":"string","description":"声明参与者 ID。"},
            "position":{"description":"source 必填且仅 source 可给：非 null、最多 2048 字节 JSON 的可重放源位置。"},
            "snapshotDigest":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"operator 必填且仅 operator 可给：本检查点已上传快照摘要。"},
            "outputHandle":{"type":"object","additionalProperties":true,"description":"sink 必填且仅 sink 可给：非空描述对象，最多 2048 字节 JSON。"}
        }),
        &["runId", "generation", "checkpointId", "participantId"],
    )
}

fn checkpoint_resolve_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string"},
            "generation":checkpoint_generation_property(),
            "checkpointId":{"type":"integer","minimum":1,"description":"准备中的检查点编号；全部参与者已准备后才能提交决议。"}
        }),
        &["runId", "generation", "checkpointId"],
    )
}

fn checkpoint_recover_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string","description":"要隔离并恢复的检查点运行。"}
        }),
        &["runId"],
    )
}

fn checkpoint_migrate_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string","description":"要迁移保存点的检查点运行。"},
            "migration":object(
                json!({
                    "fromPlanId":{"type":"string","description":"运行当前固定的计划版本，如 orders@1。"},
                    "toPlanId":{"type":"string","description":"要切换到的新计划版本，必须是已发布且兼容的不可变版本。"},
                    "targetDigest":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"新计划版本摘要；必须等于 toPlanId 的摘要。"},
                    "generation":{"type":"integer","minimum":1,"description":"当前执行代次；与运行不一致时拒绝迁移。"},
                    "manifestDigest":{"type":"string","pattern":"^[0-9a-f]{64}$","description":"迁移前已提交检查点清单摘要；变化时拒绝。"}
                }),
                &["fromPlanId", "toPlanId", "targetDigest", "generation", "manifestDigest"],
            )
        }),
        &["runId", "migration"],
    )
}

fn checkpoint_ack_schema() -> Value {
    object(
        json!({
            "runId":{"type":"string"},
            "generation":{"type":"integer","minimum":1,"description":"当前执行代次；旧代次即使持有效句柄也无法确认。"},
            "handleId":{"type":"string","description":"checkpoint 详情或恢复计划的 outputHandles/pendingOutputs 中的 handleId。"},
            "outcome":{"type":"string","enum":["committed"],"description":"仅确认已提交；未提交写入由 recover 中止。"}
        }),
        &["runId", "generation", "handleId", "outcome"],
    )
}

fn checkpoint_recovery_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":[
            "runId","previousGeneration","generation","action","abortedCheckpointId",
            "restore","pendingOutputs","abortedHandles","orphanTempFilesRemoved"
        ],
        "description":"checkpoints.recover 的结果。action=commit_pending 表示已有提交决议、必须幂等完成 pendingOutputs；rollback 表示中止未提交检查点并恢复上一已提交检查点；clean 表示无待恢复决议。",
        "properties":{
            "runId":{"type":"string"},
            "previousGeneration":{"type":"integer","minimum":1},
            "generation":{"type":"integer","minimum":1,"description":"新代次；旧代次的所有写入从此被拒。"},
            "action":{"type":"string","enum":["rollback","commit_pending","clean"]},
            "abortedCheckpointId":{"type":["integer","null"],"description":"本次恢复中止的未提交检查点；无则为 null。"},
            "restore":object(json!({
                "checkpointId":{"type":"integer","minimum":0,"description":"恢复点检查点编号；0 表示无已提交检查点的初始空状态。"},
                "manifestDigest":{"type":["string","null"],"pattern":"^[0-9a-f]{64}$"},
                "positions":{"type":"array","items":object(json!({"participantId":{"type":"string"},"position":{}}), &["participantId","position"]),"description":"恢复点清单中的源位点。"},
                "snapshots":{"type":"array","items":object(json!({"participantId":{"type":"string"},"digest":{"type":"string","pattern":"^[0-9a-f]{64}$"},"sizeBytes":{"type":"integer","minimum":0}}), &["participantId","digest","sizeBytes"]),"description":"恢复点清单中的算子快照摘要；字节已校验存在且匹配摘要，完整状态用 resources get snapshot 读取。"},
                "outputHandles":{"type":"array","items":output_handle_schema(),"description":"恢复点检查点的输出句柄及当前状态。"},
                "manifest":{"type":["object","null"],"additionalProperties":true,"description":"已验证的恢复清单完整内容。"}
            }), &["checkpointId","manifestDigest","positions","snapshots","outputHandles","manifest"]),
            "pendingOutputs":{"type":"array","items":output_handle_schema(),"description":"尚未确认的 commit_pending 输出句柄；必须由当前或更新代次幂等提交并 ackOutput，不能回滚。"},
            "abortedHandles":{"type":"array","items":output_handle_schema(),"description":"本次恢复中止的 prepared 输出句柄。"},
            "orphanTempFilesRemoved":{"type":"integer","minimum":0,"description":"清理的中断快照上传临时文件数。"}
        }
    })
}
