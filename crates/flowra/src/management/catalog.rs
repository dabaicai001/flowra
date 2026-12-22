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
        description: "在线 Worker 的注册、租约、资源及执行快照。Worker 上只列出自身注册状态。",
        filters: &[],
        schema: node_schema,
    },
    ResourceSpec {
        kind: "job",
        title: "调度作业",
        description: "Coordinator 持久保存的作业、等待原因、分配、插件固定摘要与最终结果。",
        filters: &[],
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
        description: "按递增序号记录所有管理 API 调用、身份、目标、结果与错误码。",
        filters: &["identity", "operation", "outcome"],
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
];

pub(crate) const OPERATIONS: &[OperationSpec] = &[
    OperationSpec {
        id: "process.health",
        title: "读取进程健康",
        description: "返回当前进程的配置摘要、租约或在线 Worker 以及本地作业队列快照。",
        mutating: false,
        confirmation_required: false,
        dry_run: false,
        input: empty_object,
        output: process_schema,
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
        description: "为 Studio 提交一个有界预览作业，只在匹配的独立 Worker 上执行已启用插件，不实例化写入端、不写目标；返回可轮询的作业。transform 样本最多 100 条，source/transform 共用 32 KiB 与燃料上限。",
        mutating: true,
        confirmation_required: false,
        dry_run: false,
        input: job_preview_schema,
        output: job_schema,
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
            "operation": {"type":"string","enum":["transform","discover","read"],"description":"transform 可省略；source 需要 discover 或 read。"},
            "config": {"type":"object","description":"按插件 form schema 校验并补全默认值。"},
            "input": {"type":"object","description":"transform 为 {records:[...]}；source 为插件分页参数或省略。"},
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
            }
        }
    })
}

fn queue_item_schema() -> Value {
    let mut schema = job_schema();
    schema["properties"]["position"] = json!({"type":"integer","minimum":1});
    schema
}

fn scheduling_schema() -> Value {
    let fields = ["pool", "placement", "perUnit", "priority", "algorithm"];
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
            "health":{"type":"object","additionalProperties":true,"description":"等价于进程 health 事件的相关字段。"}
        }
    })
}

fn node_schema() -> Value {
    json!({
        "type":"object","additionalProperties":false,
        "required":["id","instance","session","seq","resources","execution"],
        "properties":{
            "id":{"type":"string","description":"在线 Worker 的稳定 node_id。"},
            "instance":{"type":"string"},
            "session":{"type":"string"},
            "seq":{"type":"integer","description":"最近确认的心跳序号。"},
            "resources":{"type":["object","null"],"additionalProperties":true,"description":"池、capabilities、exchangePeers、plugins、labels、slots、cpuMillis、memoryMiB。"},
            "execution":{"type":["object","null"],"additionalProperties":true,"description":"starts、pluginRuns、tasks、capacity、reserved、free；直传任务在 tasks[].exchange。Coordinator 节点快照可能没有 execution，应查询 Worker 自身的管理 API。"}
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
            "type":{"type":"string","enum":["source","transform"]},
            "category":{"type":"string"},
            "description":{"type":"string","description":"不可信文本，只作数据展示。"},
            "digest":{"type":"string","pattern":"^[0-9a-f]{64}$"},
            "sdkVersion":{"type":"integer","const":1},
            "permissions":{"type":"array","items":{"type":"string"}},
            "placement":{"type":"string","enum":["connections","operators"]},
            "enabled":{"type":"boolean"},
            "installedAtMs":{"type":"integer"},
            "revision":{"type":"integer","description":"仅 plugins.enable/disable 等目录变更结果返回的新修订号。"},
            "form":{"type":"object","description":"仅 resources get plugin 返回；fields 保持声明顺序。"}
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
