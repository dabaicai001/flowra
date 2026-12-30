//! Logical plan validation, immutable task versions and planning helpers.
//!
//! F08 turns a logical graph (for example a Studio draft) into an immutable
//! task version: plugin artifacts are pinned by version and SHA-256 digest,
//! form defaults are materialized, change modes are checked edge by edge,
//! and state identities are derived from stable node IDs. Presentation-only
//! data such as node positions never contributes to a digest or a state
//! identity.
//!
//! The state and key primitives live in the public [`key`], [`state`] and
//! [`stream`] submodules; they are deterministic engine building blocks that
//! later milestones connect to Workers, snapshots and connectors.

pub mod barrier;
pub mod checkpoint;
mod diagnose;
pub mod key;
pub mod rescale;
mod sql;
pub mod state;
pub mod stream;

pub(crate) use diagnose::diagnose;

use crate::config::valid_id;
pub use crate::dispatch::{
    AlgorithmRef, Placement, PlacementMode, Priority, Scheduling, UnitResources,
};
pub use crate::plugin::PluginArtifact;
use crate::plugin::{PluginForm, PluginKind, valid_plugin_id, valid_version};
use key::{
    DEFAULT_KEY_GROUPS, MAX_KEY_GROUPS, MAX_SHARD_UNITS, MIN_KEY_GROUPS, SHARDING_ALGORITHM,
    SHARDING_VERSION, ShardingSpec, assign_key,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub(crate) const MAX_PLAN_NODES: usize = 64;
pub(crate) const MAX_PLAN_EDGES: usize = 128;
pub(crate) const MAX_SHARD_KEYS: usize = 256;
pub(crate) const MAX_GROUP_FIELDS: usize = 8;
pub(crate) const MAX_FIELD_NAME_LEN: usize = 64;
pub(crate) const STATE_SCHEMA_VERSION: u32 = 1;
pub(crate) const STATE_IDENTITY_VERSION: u8 = 1;
pub(crate) const PLAN_FORMAT: &str = "flowra-plan@1";
const STATE_IDENTITY_DOMAIN: &str = "flowra-state-identity@1\n";
const MAX_WINDOW_SIZE_MS: i64 = 86_400_000;
/// Upper bound for join time bounds, allowed lateness and lookup TTLs.
pub(crate) const MAX_RETENTION_MS: i64 = 86_400_000;

/// Machine-readable error for the deterministic engine primitives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineError {
    pub code: &'static str,
    pub message: String,
}

impl EngineError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for EngineError {}

/// Structured plan validation error with a JSON Pointer into the request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PlanError {
    pub code: String,
    pub path: String,
    pub message: String,
}

impl PlanError {
    pub fn new(
        code: impl Into<String>,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            path: path.into(),
            message: message.into(),
        }
    }
}

/// Change semantics carried by one stream.
///
/// * `Append` — insert-only records; nothing is ever updated or deleted.
/// * `Upsert` — keyed insert/update/delete with an after image only; update
///   and delete changes carry no before image.
/// * `Retract` — keyed changes with before/after images: an update carries
///   both, a delete carries the before image, an insert carries the after
///   image. An update withdraws the old value before applying the new one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChangeMode {
    Append,
    Upsert,
    Retract,
}

impl ChangeMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Append => "append",
            Self::Upsert => "upsert",
            Self::Retract => "retract",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "append" => Some(Self::Append),
            "upsert" => Some(Self::Upsert),
            "retract" => Some(Self::Retract),
            _ => None,
        }
    }
}

pub(crate) struct BuiltinSpec {
    pub id: &'static str,
    pub version: u8,
    pub title: &'static str,
    pub description: &'static str,
    pub accepts: &'static [ChangeMode],
    pub produces: Option<ChangeMode>,
    pub stateful: bool,
    pub inputs: usize,
}

const ACCEPTS_APPEND: &[ChangeMode] = &[ChangeMode::Append];
const ACCEPTS_CHANGELOG: &[ChangeMode] = &[ChangeMode::Upsert, ChangeMode::Retract];
const ACCEPTS_SUM: &[ChangeMode] = &[ChangeMode::Append, ChangeMode::Retract];
/// A lookup join accepts append rows on its main input and changelog rows on
/// its lookup input; `compile_plan` enforces which side accepts which mode.
const ACCEPTS_LOOKUP: &[ChangeMode] =
    &[ChangeMode::Append, ChangeMode::Upsert, ChangeMode::Retract];
const ACCEPTS_NOTHING: &[ChangeMode] = &[];

/// Built-in streaming operators provided by the F08 engine. They are engine
/// primitives with explicit versioned contracts, not catalog plugins; real
/// connectors and plugin-provided aggregate/sink operators arrive in later
/// milestones and must satisfy the same contracts.
pub(crate) const BUILTINS: &[BuiltinSpec] = &[
    BuiltinSpec {
        id: "flowra.change-input",
        version: 1,
        title: "逻辑变更输入",
        description: "声明一个外部变更流的模式与键字段：append 只追加；upsert 为仅有 after 镜像的按键增删改；retract 为带前后镜像、可撤回的变更。仅描述逻辑输入，不代表已连接真实数据源。",
        accepts: ACCEPTS_NOTHING,
        produces: Some(ChangeMode::Append),
        stateful: false,
        inputs: 0,
    },
    BuiltinSpec {
        id: "flowra.keyed-sum",
        version: 1,
        title: "按键整数求和",
        description: "按 groupBy 字段分组维护整数 sum 键控状态。接受只追加或带前后镜像的撤回变更：插入加新值，更新先减旧值再加新值（可跨分组改键），删除减旧值；输出每组前后和值组成的撤回变更流。拒绝无前镜像的 upsert。",
        accepts: ACCEPTS_SUM,
        produces: Some(ChangeMode::Retract),
        stateful: true,
        inputs: 1,
    },
    BuiltinSpec {
        id: "flowra.tumbling-window",
        version: 1,
        title: "事件时间滚动窗口求和",
        description: "按 groupBy 字段与事件时间列把只追加的整数记录归入互不重叠的 [start, end) 窗口，在键控状态累计 sum 并按事件时间注册定时器。水位线到达 windowEnd + allowedLatenessMs 时触发一次结果；之后到达的迟到记录进入可观察的 late 侧输出，不静默丢弃。",
        accepts: ACCEPTS_APPEND,
        produces: Some(ChangeMode::Append),
        stateful: true,
        inputs: 1,
    },
    BuiltinSpec {
        id: "flowra.changelog-encode",
        version: 1,
        title: "变更为只追加编码",
        description: "把带键的 upsert 或 retract 变更显式编码为只追加记录，保留操作类型与可用镜像：retract 输出 op/before/after（insert、update、delete）；upsert 输出 op/key/after。供只接受 append 的算子或目标使用，避免丢弃更新和删除语义。",
        accepts: ACCEPTS_CHANGELOG,
        produces: Some(ChangeMode::Append),
        stateful: false,
        inputs: 1,
    },
    BuiltinSpec {
        id: "flowra.append-sink",
        version: 1,
        title: "只追加逻辑输出",
        description: "只接受 append 变更的逻辑输出端。无写入目标，仅声明下游目标只接受追加时的能力约束。",
        accepts: ACCEPTS_APPEND,
        produces: None,
        stateful: false,
        inputs: 1,
    },
    BuiltinSpec {
        id: "flowra.changelog-sink",
        version: 1,
        title: "变更日志逻辑输出",
        description: "接受 upsert 或 retract 变更的逻辑输出端，要求输入保留按键撤回语义。无写入目标，仅声明输出能力。",
        accepts: ACCEPTS_CHANGELOG,
        produces: None,
        stateful: false,
        inputs: 1,
    },
    BuiltinSpec {
        id: "flowra.interval-join",
        version: 1,
        title: "事件时间区间连接",
        description: "两个只追加输入按等值键（可多列）与事件时间区间 |left.time - right.time| <= boundMs 连接，输出 {\"left\":行,\"right\":行}。左右缓冲按事件时间保留：水位线超过记录事件时间 + boundMs + allowedLatenessMs 后清理，迟到记录进入可观察的 late 侧输出；每条新记录与对侧缓冲按到达顺序配对，结果确定且不重复。",
        accepts: ACCEPTS_APPEND,
        produces: Some(ChangeMode::Append),
        stateful: true,
        inputs: 2,
    },
    BuiltinSpec {
        id: "flowra.lookup-join",
        version: 1,
        title: "维表查找连接",
        description: "主输入（append）按等值键查找 upsert/retract 维表输入的当前状态，命中输出 {\"main\":主记录,\"lookup\":维表行}，未命中按 onMiss 配置 skip 或输出 lookup 为 null。维表条目按事件时间 TTL 过期，水位线推进时清理；维表删除或过期后新的主记录不再命中，已输出的连接结果不追改。",
        accepts: ACCEPTS_LOOKUP,
        produces: Some(ChangeMode::Append),
        stateful: true,
        inputs: 2,
    },
];

pub(crate) fn builtin_operator(id: &str, version: Option<u8>) -> Option<&'static BuiltinSpec> {
    let spec = BUILTINS.iter().find(|spec| spec.id == id)?;
    match version {
        Some(version) if spec.version == version => Some(spec),
        _ => None,
    }
}

fn builtin_value(spec: &BuiltinSpec) -> Value {
    json!({
        "id": spec.id,
        "version": spec.version,
        "resourceId": format!("{}@{}", spec.id, spec.version),
        "title": spec.title,
        "description": spec.description,
        "accepts": spec.accepts.iter().map(|mode| mode.as_str()).collect::<Vec<_>>(),
        "produces": spec.produces.map(ChangeMode::as_str),
        "stateful": spec.stateful,
        "inputs": spec.inputs,
    })
}

pub(crate) fn builtin_operator_values() -> Value {
    Value::Array(BUILTINS.iter().map(builtin_value).collect())
}

pub(crate) fn operator_resource(id: &str) -> Option<Value> {
    let (name, version) = id.split_once('@')?;
    let version: u8 = version.parse().ok()?;
    builtin_operator(name, Some(version)).map(builtin_value)
}

pub(crate) fn planning_defaults() -> Value {
    json!({
        "stateSchemaVersion": STATE_SCHEMA_VERSION,
        "stateEncoding": state::STATE_ENCODING,
        "stateIdentityVersion": STATE_IDENTITY_VERSION,
        "keyEncodingVersion": key::KEY_ENCODING_VERSION,
        "sharding": ShardingSpec::default_spec(),
        "limits": {
            "maxNodes": MAX_PLAN_NODES,
            "maxEdges": MAX_PLAN_EDGES,
            "maxKeyGroups": MAX_KEY_GROUPS,
            "maxUnits": MAX_SHARD_UNITS,
            "maxShardKeys": MAX_SHARD_KEYS,
            "maxStateEntries": state::MAX_STATE_ENTRIES,
            "maxStateTimers": state::MAX_STATE_TIMERS,
        },
    })
}

// ---------------------------------------------------------------------------
// Request parsing
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PluginRefInput {
    pub id: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BuiltinRefInput {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u8>,
}

/// One node of a logical graph. `position` (and any other layout data placed
/// there by a canvas) is accepted and ignored: it is never validated as part
/// of the plan nor included in any digest.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NodeInput {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin: Option<PluginRefInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<BuiltinRefInput>,
    #[serde(default = "empty_object")]
    pub config: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct EdgeInput {
    pub from: String,
    pub to: String,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawPlanRequest {
    #[serde(default)]
    task_id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    draft_id: Option<String>,
    #[serde(default)]
    nodes: Option<Vec<NodeInput>>,
    #[serde(default)]
    edges: Option<Vec<EdgeInput>>,
    #[serde(default)]
    sharding: Option<Value>,
    #[serde(default)]
    scheduling: Option<Value>,
    #[serde(default)]
    state_schema_version: Option<u32>,
}

/// Stored Studio draft as read back from the management store. The store adds
/// metadata fields (`id`, `revision`, timestamps) at the top level; node and
/// edge shapes themselves stay strict.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DraftRecord {
    name: String,
    scheduling: Scheduling,
    nodes: Vec<NodeInput>,
    #[serde(default)]
    edges: Vec<EdgeInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ShardingInput {
    #[serde(default)]
    algorithm: Option<String>,
    #[serde(default)]
    version: Option<u8>,
    #[serde(default)]
    key_groups: Option<u16>,
    #[serde(default)]
    units: Option<u8>,
}

/// Validated request fields after merging an optional Studio draft.
#[derive(Debug)]
pub(crate) struct PlanSpec {
    pub task_id: String,
    pub name: String,
    pub nodes: Vec<NodeInput>,
    pub edges: Vec<EdgeInput>,
    pub sharding: ShardingSpec,
    pub scheduling: Scheduling,
    pub state_schema_version: u32,
}

fn parse_sharding(input: Option<&Value>, base: &str) -> Result<ShardingSpec, PlanError> {
    let prefix = format!("{base}/sharding");
    let Some(input) = input else {
        return Ok(ShardingSpec::default_spec());
    };
    let raw: ShardingInput = serde_json::from_value(input.clone()).map_err(|_| {
        PlanError::new(
            "invalid_sharding",
            prefix.clone(),
            "sharding must be an object with optional algorithm, version, keyGroups and units",
        )
    })?;
    let algorithm = raw
        .algorithm
        .unwrap_or_else(|| SHARDING_ALGORITHM.to_owned());
    let version = raw.version.unwrap_or(SHARDING_VERSION);
    let key_groups = raw.key_groups.unwrap_or(DEFAULT_KEY_GROUPS);
    let units = raw.units.unwrap_or(1);
    if algorithm != SHARDING_ALGORITHM {
        return Err(PlanError::new(
            "unsupported_sharding_algorithm",
            format!("{prefix}/algorithm"),
            format!(
                "sharding algorithm '{algorithm}' is not supported; expected {SHARDING_ALGORITHM}"
            ),
        ));
    }
    if version != SHARDING_VERSION {
        return Err(PlanError::new(
            "unsupported_sharding_version",
            format!("{prefix}/version"),
            format!("sharding version {version} is not supported; expected {SHARDING_VERSION}"),
        ));
    }
    if !(MIN_KEY_GROUPS..=MAX_KEY_GROUPS).contains(&key_groups) {
        return Err(PlanError::new(
            "invalid_sharding",
            format!("{prefix}/keyGroups"),
            format!("keyGroups must be between {MIN_KEY_GROUPS} and {MAX_KEY_GROUPS}"),
        ));
    }
    if units == 0 || units > MAX_SHARD_UNITS {
        return Err(PlanError::new(
            "invalid_sharding",
            format!("{prefix}/units"),
            format!("units must be between 1 and {MAX_SHARD_UNITS}"),
        ));
    }
    if u16::from(units) > key_groups {
        return Err(PlanError::new(
            "invalid_sharding",
            format!("{prefix}/units"),
            "units must not exceed keyGroups",
        ));
    }
    let spec = ShardingSpec {
        algorithm,
        version,
        key_groups,
        units,
    };
    spec.check()
        .map_err(|error| PlanError::new(error.code, format!("{prefix}/units"), error.message))?;
    Ok(spec)
}

fn invalid_name(name: &str) -> bool {
    name.trim().is_empty() || name.chars().count() > 120 || name.chars().any(char::is_control)
}

fn validate_scheduling(scheduling: &Scheduling) -> Result<(), PlanError> {
    if !valid_id(&scheduling.pool) {
        return Err(PlanError::new(
            "invalid_pool",
            "/scheduling/pool",
            "pool must be 1-64 ASCII letters, digits, '.', '_' or '-'",
        ));
    }
    if !scheduling.placement.valid() {
        return Err(PlanError::new(
            "invalid_placement",
            "/scheduling/placement",
            "placement has an invalid mode, empty or duplicate worker list, or invalid labels",
        ));
    }
    if !scheduling.per_unit.valid() {
        return Err(PlanError::new(
            "invalid_resources",
            "/scheduling/perUnit",
            "perUnit resources are outside the supported slot, CPU and memory bounds",
        ));
    }
    if !scheduling.algorithm.valid() {
        return Err(PlanError::new(
            "unsupported_algorithm",
            "/scheduling/algorithm",
            "scheduling algorithm id or version is not supported",
        ));
    }
    if !crate::dispatch::valid_plugin_timeout(scheduling.timeout_ms) {
        return Err(PlanError::new(
            "invalid_timeout",
            "/scheduling/timeoutMs",
            "scheduling timeoutMs must be between 1000 and 86400000 milliseconds",
        ));
    }
    Ok(())
}

/// Parse a plan request, merging a Studio draft when `draftId` is present.
/// `draft_loader` returns the stored draft document or `None`.
pub(crate) fn parse_plan(
    input: &Value,
    draft_loader: &dyn Fn(&str) -> Result<Option<Value>, PlanError>,
) -> Result<PlanSpec, PlanError> {
    if !input.is_object() {
        return Err(PlanError::new(
            "invalid_input",
            "/",
            "plan request must be a JSON object",
        ));
    }
    let graph = if input.get("sql").is_some() {
        sql::lower(input)?
    } else {
        input.clone()
    };
    let raw: RawPlanRequest = serde_json::from_value(graph).map_err(|_| {
        PlanError::new(
            "invalid_input",
            "/",
            "plan request has an invalid shape or an unknown field",
        )
    })?;
    let (task_id, name, nodes, edges, scheduling, sharding, state_schema_version) =
        if let Some(draft_id) = raw.draft_id {
            for (field, present) in [
                ("name", raw.name.is_some()),
                ("nodes", raw.nodes.is_some()),
                ("edges", raw.edges.is_some()),
                ("scheduling", raw.scheduling.is_some()),
            ] {
                if present {
                    return Err(PlanError::new(
                        "invalid_plan",
                        format!("/{field}"),
                        format!("{field} cannot be combined with draftId"),
                    ));
                }
            }
            if draft_id.is_empty() || draft_id.len() > 128 {
                return Err(PlanError::new(
                    "invalid_draft_id",
                    "/draftId",
                    "draftId must be 1-128 characters",
                ));
            }
            let draft = draft_loader(&draft_id)?.ok_or_else(|| {
                PlanError::new(
                    "draft_not_found",
                    "/draftId",
                    format!("draft '{draft_id}' does not exist"),
                )
            })?;
            let record: DraftRecord = serde_json::from_value(draft).map_err(|_| {
                PlanError::new(
                    "invalid_draft_record",
                    "/draftId",
                    "stored draft cannot be compiled into a plan",
                )
            })?;
            let task_id = raw.task_id.unwrap_or(draft_id);
            let sharding = parse_sharding(raw.sharding.as_ref(), "")?;
            (
                task_id,
                record.name,
                record.nodes,
                record.edges,
                record.scheduling,
                sharding,
                raw.state_schema_version.unwrap_or(STATE_SCHEMA_VERSION),
            )
        } else {
            let task_id = raw.task_id.ok_or_else(|| {
                PlanError::new(
                    "required_field",
                    "/taskId",
                    "taskId is required when publishing or validating an inline graph",
                )
            })?;
            let Some(nodes) = raw.nodes else {
                return Err(PlanError::new(
                    "required_field",
                    "/nodes",
                    "provide nodes or a draftId",
                ));
            };
            let name = raw.name.unwrap_or_else(|| task_id.clone());
            let scheduling = match raw.scheduling {
                None => Scheduling::default(),
                Some(value) => {
                    if value.get("algorithm").is_some_and(|algorithm| {
                        algorithm.is_object() && algorithm.get("version").is_none()
                    }) {
                        return Err(PlanError::new(
                            "unsupported_algorithm",
                            "/scheduling/algorithm",
                            "scheduling.algorithm.version must be explicit",
                        ));
                    }
                    serde_json::from_value::<Scheduling>(value).map_err(|_| {
                        PlanError::new(
                            "invalid_input",
                            "/scheduling",
                            "scheduling has an invalid shape or an unknown field",
                        )
                    })?
                }
            };
            let sharding = parse_sharding(raw.sharding.as_ref(), "")?;
            (
                task_id,
                name,
                nodes,
                raw.edges.unwrap_or_default(),
                scheduling,
                sharding,
                raw.state_schema_version.unwrap_or(STATE_SCHEMA_VERSION),
            )
        };
    if !valid_id(&task_id) {
        return Err(PlanError::new(
            "invalid_task_id",
            "/taskId",
            "taskId must be 1-64 ASCII letters, digits, '.', '_' or '-'",
        ));
    }
    if invalid_name(&name) {
        return Err(PlanError::new(
            "invalid_name",
            "/name",
            "name must be non-blank, at most 120 characters and contain no control characters",
        ));
    }
    if state_schema_version != STATE_SCHEMA_VERSION {
        return Err(PlanError::new(
            "unsupported_state_schema_version",
            "/stateSchemaVersion",
            format!(
                "state schema version {state_schema_version} is not supported; expected {STATE_SCHEMA_VERSION}"
            ),
        ));
    }
    validate_scheduling(&scheduling)?;
    Ok(PlanSpec {
        task_id,
        name,
        nodes,
        edges,
        sharding,
        scheduling,
        state_schema_version,
    })
}

// ---------------------------------------------------------------------------
// Built-in operator configuration
// ---------------------------------------------------------------------------

fn allowed_fields(
    object: &Map<String, Value>,
    allowed: &[&str],
    base: &str,
) -> Result<(), PlanError> {
    for key in object.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(PlanError::new(
                "unknown_field",
                format!("{base}/{key}"),
                format!("field '{key}' is not part of this operator configuration"),
            ));
        }
    }
    Ok(())
}

fn valid_field_name(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= MAX_FIELD_NAME_LEN
        && !value.chars().any(char::is_control)
}

fn field_list(
    value: &Value,
    base: &str,
    key: &str,
    allow_empty: bool,
) -> Result<Vec<String>, PlanError> {
    let path = format!("{base}/{key}");
    let owned: Vec<Value> = match value {
        Value::String(text) => vec![Value::String(text.clone())],
        Value::Array(items) => items.clone(),
        _ => {
            return Err(PlanError::new(
                "invalid_type",
                path,
                "expected a field name or an array of field names",
            ));
        }
    };
    if owned.is_empty() && !allow_empty {
        return Err(PlanError::new(
            "invalid_config",
            path,
            "at least one field name is required",
        ));
    }
    if owned.len() > MAX_GROUP_FIELDS {
        return Err(PlanError::new(
            "invalid_config",
            path,
            format!("at most {MAX_GROUP_FIELDS} field names are allowed"),
        ));
    }
    let mut seen = BTreeSet::new();
    let mut result = Vec::with_capacity(owned.len());
    for item in owned {
        let Some(text) = item.as_str() else {
            return Err(PlanError::new(
                "invalid_type",
                path,
                "field names must be strings",
            ));
        };
        if !valid_field_name(text) {
            return Err(PlanError::new(
                "invalid_config",
                path,
                format!(
                    "field names must be 1-{MAX_FIELD_NAME_LEN} characters without control characters"
                ),
            ));
        }
        if !seen.insert(text.to_owned()) {
            return Err(PlanError::new(
                "invalid_config",
                path,
                format!("field '{text}' is listed more than once"),
            ));
        }
        result.push(text.to_owned());
    }
    Ok(result)
}

fn required_field<'a>(
    object: &'a Map<String, Value>,
    base: &str,
    key: &str,
) -> Result<&'a Value, PlanError> {
    match object.get(key) {
        None | Some(Value::Null) => Err(PlanError::new(
            "required_field",
            format!("{base}/{key}"),
            format!("field '{key}' is required"),
        )),
        Some(value) => Ok(value),
    }
}

fn required_string(
    object: &Map<String, Value>,
    base: &str,
    key: &str,
) -> Result<String, PlanError> {
    let value = required_field(object, base, key)?;
    let Some(text) = value.as_str() else {
        return Err(PlanError::new(
            "invalid_type",
            format!("{base}/{key}"),
            format!("field '{key}' must be a string"),
        ));
    };
    if !valid_field_name(text) {
        return Err(PlanError::new(
            "invalid_config",
            format!("{base}/{key}"),
            format!("field '{key}' must name a record field of 1-{MAX_FIELD_NAME_LEN} characters"),
        ));
    }
    Ok(text.to_owned())
}

fn required_node_ref(
    object: &Map<String, Value>,
    base: &str,
    key: &str,
) -> Result<String, PlanError> {
    let value = required_field(object, base, key)?;
    let Some(text) = value.as_str() else {
        return Err(PlanError::new(
            "invalid_type",
            format!("{base}/{key}"),
            format!("field '{key}' must be a node id string"),
        ));
    };
    if !valid_id(text) {
        return Err(PlanError::new(
            "invalid_config",
            format!("{base}/{key}"),
            format!(
                "field '{key}' must name a node using 1-64 ASCII letters, digits, '.', '_' or '-'"
            ),
        ));
    }
    Ok(text.to_owned())
}

fn integer_in_range(
    object: &Map<String, Value>,
    base: &str,
    key: &str,
    min: i64,
    max: i64,
    default: Option<i64>,
) -> Result<i64, PlanError> {
    let Some(value) = object.get(key) else {
        return match default {
            Some(value) => Ok(value),
            None => Err(PlanError::new(
                "required_field",
                format!("{base}/{key}"),
                format!("field '{key}' is required"),
            )),
        };
    };
    let value = if value.is_null() {
        return match default {
            Some(value) => Ok(value),
            None => Err(PlanError::new(
                "required_field",
                format!("{base}/{key}"),
                format!("field '{key}' is required"),
            )),
        };
    } else {
        value
    };
    let path = format!("{base}/{key}");
    let Some(number) = value.as_i64() else {
        return Err(PlanError::new(
            "invalid_type",
            path,
            format!("field '{key}' must be an integer"),
        ));
    };
    if !(min..=max).contains(&number) {
        return Err(PlanError::new(
            "invalid_config",
            path,
            format!("field '{key}' must be between {min} and {max}"),
        ));
    }
    Ok(number)
}

fn builtin_config(spec: &BuiltinSpec, config: &Value, index: usize) -> Result<Value, PlanError> {
    let base = format!("/nodes/{index}/config");
    let Some(object) = config.as_object() else {
        return Err(PlanError::new(
            "invalid_config",
            base,
            "operator configuration must be an object",
        ));
    };
    match spec.id {
        "flowra.change-input" => {
            allowed_fields(object, &["mode", "key"], &base)?;
            let mode_value = required_field(object, &base, "mode")?;
            let Some(mode_text) = mode_value.as_str() else {
                return Err(PlanError::new(
                    "invalid_type",
                    format!("{base}/mode"),
                    "mode must be a string",
                ));
            };
            let Some(mode) = ChangeMode::parse(mode_text) else {
                return Err(PlanError::new(
                    "unsupported_change_mode",
                    format!("{base}/mode"),
                    "mode must be one of append, upsert or retract",
                ));
            };
            let key = match object.get("key") {
                None | Some(Value::Null) => Vec::new(),
                Some(value) => field_list(value, &base, "key", true)?,
            };
            if matches!(mode, ChangeMode::Upsert | ChangeMode::Retract) && key.is_empty() {
                return Err(PlanError::new(
                    "missing_key",
                    format!("{base}/key"),
                    format!("{} inputs require at least one key field", mode.as_str()),
                ));
            }
            Ok(json!({"mode": mode, "key": key}))
        }
        "flowra.keyed-sum" => {
            allowed_fields(object, &["groupBy", "value"], &base)?;
            let group_value = required_field(object, &base, "groupBy")?;
            let group_by = field_list(group_value, &base, "groupBy", false)?;
            let value = required_string(object, &base, "value")?;
            if group_by.contains(&value) {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/value"),
                    "value field must differ from the groupBy fields",
                ));
            }
            Ok(json!({"groupBy": group_by, "value": value}))
        }
        "flowra.tumbling-window" => {
            allowed_fields(
                object,
                &["groupBy", "value", "time", "sizeMs", "allowedLatenessMs"],
                &base,
            )?;
            let group_value = required_field(object, &base, "groupBy")?;
            let group_by = field_list(group_value, &base, "groupBy", false)?;
            let value = required_string(object, &base, "value")?;
            let time = required_string(object, &base, "time")?;
            if group_by.contains(&value) {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/value"),
                    "value, time and groupBy fields must be distinct",
                ));
            }
            if time == value || group_by.contains(&time) {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/time"),
                    "value, time and groupBy fields must be distinct",
                ));
            }
            let size_ms = integer_in_range(object, &base, "sizeMs", 1, MAX_WINDOW_SIZE_MS, None)?;
            let allowed_lateness_ms = integer_in_range(
                object,
                &base,
                "allowedLatenessMs",
                0,
                MAX_WINDOW_SIZE_MS,
                Some(0),
            )?;
            Ok(json!({
                "allowedLatenessMs": allowed_lateness_ms,
                "groupBy": group_by,
                "sizeMs": size_ms,
                "time": time,
                "value": value,
            }))
        }
        "flowra.interval-join" => {
            allowed_fields(
                object,
                &[
                    "leftInput",
                    "rightInput",
                    "leftKey",
                    "rightKey",
                    "leftTime",
                    "rightTime",
                    "boundMs",
                    "allowedLatenessMs",
                ],
                &base,
            )?;
            let left_input = required_node_ref(object, &base, "leftInput")?;
            let right_input = required_node_ref(object, &base, "rightInput")?;
            if left_input == right_input {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/rightInput"),
                    "leftInput and rightInput must name two different input nodes",
                ));
            }
            let left_key = field_list(
                required_field(object, &base, "leftKey")?,
                &base,
                "leftKey",
                false,
            )?;
            let right_key = field_list(
                required_field(object, &base, "rightKey")?,
                &base,
                "rightKey",
                false,
            )?;
            if left_key.len() != right_key.len() {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/rightKey"),
                    "leftKey and rightKey must list the same number of fields",
                ));
            }
            let left_time = required_string(object, &base, "leftTime")?;
            let right_time = required_string(object, &base, "rightTime")?;
            let bound_ms = integer_in_range(object, &base, "boundMs", 0, MAX_RETENTION_MS, None)?;
            let allowed_lateness_ms = integer_in_range(
                object,
                &base,
                "allowedLatenessMs",
                0,
                MAX_RETENTION_MS,
                Some(0),
            )?;
            Ok(json!({
                "allowedLatenessMs": allowed_lateness_ms,
                "boundMs": bound_ms,
                "leftInput": left_input,
                "leftKey": left_key,
                "leftTime": left_time,
                "rightInput": right_input,
                "rightKey": right_key,
                "rightTime": right_time,
            }))
        }
        "flowra.lookup-join" => {
            allowed_fields(
                object,
                &[
                    "leftInput",
                    "rightInput",
                    "leftKey",
                    "rightKey",
                    "rightTime",
                    "ttlMs",
                    "onMiss",
                    "lookupProfile",
                    "leftFields",
                    "rightFields",
                ],
                &base,
            )?;
            let left_input = required_node_ref(object, &base, "leftInput")?;
            let right_input = required_node_ref(object, &base, "rightInput")?;
            if left_input == right_input {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/rightInput"),
                    "leftInput and rightInput must name two different input nodes",
                ));
            }
            let left_key = field_list(
                required_field(object, &base, "leftKey")?,
                &base,
                "leftKey",
                false,
            )?;
            let right_key = field_list(
                required_field(object, &base, "rightKey")?,
                &base,
                "rightKey",
                false,
            )?;
            if left_key.len() != right_key.len() {
                return Err(PlanError::new(
                    "invalid_config",
                    format!("{base}/rightKey"),
                    "leftKey and rightKey must list the same number of fields",
                ));
            }
            let ttl_ms = match object.get("ttlMs") {
                None | Some(Value::Null) => None,
                Some(_) => Some(integer_in_range(
                    object,
                    &base,
                    "ttlMs",
                    1,
                    MAX_RETENTION_MS,
                    None,
                )?),
            };
            let right_time = match object.get("rightTime") {
                None | Some(Value::Null) => None,
                Some(_) => Some(required_string(object, &base, "rightTime")?),
            };
            match (&ttl_ms, &right_time) {
                (None, Some(_)) => {
                    return Err(PlanError::new(
                        "invalid_config",
                        format!("{base}/rightTime"),
                        "rightTime requires ttlMs; omit both to keep lookup entries without TTL expiry",
                    ));
                }
                (Some(_), None) => {
                    return Err(PlanError::new(
                        "required_field",
                        format!("{base}/rightTime"),
                        "rightTime is required when ttlMs is set",
                    ));
                }
                _ => {}
            }
            let on_miss = match object.get("onMiss") {
                None | Some(Value::Null) => "skip".to_owned(),
                Some(Value::String(text)) if matches!(text.as_str(), "skip" | "null") => {
                    text.clone()
                }
                Some(Value::String(_)) => {
                    return Err(PlanError::new(
                        "invalid_config",
                        format!("{base}/onMiss"),
                        "onMiss must be 'skip' or 'null'",
                    ));
                }
                Some(_) => {
                    return Err(PlanError::new(
                        "invalid_type",
                        format!("{base}/onMiss"),
                        "onMiss must be a string: 'skip' or 'null'",
                    ));
                }
            };
            let left_fields = match object.get("leftFields") {
                None | Some(Value::Null) => None,
                Some(value) => Some(field_list(value, &base, "leftFields", false)?),
            };
            let right_fields = match object.get("rightFields") {
                None | Some(Value::Null) => None,
                Some(value) => Some(field_list(value, &base, "rightFields", false)?),
            };
            let mut config = json!({
                "leftInput": left_input,
                "leftKey": left_key,
                "onMiss": on_miss,
                "rightInput": right_input,
                "rightKey": right_key,
            });
            if object.contains_key("lookupProfile") {
                let profile = required_string(object, &base, "lookupProfile")?;
                if !sql::valid_sql_identifier(&profile) {
                    return Err(PlanError::new(
                        "invalid_config",
                        format!("{base}/lookupProfile"),
                        "expected a read-only lookup profile alias",
                    ));
                }
                config["lookupProfile"] = json!(profile);
            }
            if let Some(right_time) = right_time {
                config["rightTime"] = json!(right_time);
            }
            if let Some(ttl_ms) = ttl_ms {
                config["ttlMs"] = json!(ttl_ms);
            }
            if let Some(fields) = left_fields {
                config["leftFields"] = json!(fields);
            }
            if let Some(fields) = right_fields {
                config["rightFields"] = json!(fields);
            }
            Ok(config)
        }
        _ => {
            allowed_fields(object, &[], &base)?;
            Ok(json!({}))
        }
    }
}

// ---------------------------------------------------------------------------
// Compilation
// ---------------------------------------------------------------------------

pub(crate) struct ResolvedPlugin {
    pub digest: String,
    pub kind: PluginKind,
    pub form: PluginForm,
}

/// Resolve `id@version` in the installed plugin catalogue without executing
/// plugin code. Errors are reported at the node's `/plugin` pointer.
pub(crate) trait PluginResolver {
    fn resolve(&self, id: &str, version: &str) -> Result<ResolvedPlugin, PlanError>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BuiltinRef {
    pub id: String,
    pub version: u8,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledNode {
    pub id: String,
    pub kind: String,
    pub state_id: String,
    #[serde(default)]
    pub plugin: Option<PluginArtifact>,
    #[serde(default)]
    pub operator: Option<BuiltinRef>,
    pub config: Value,
    pub accepts: Vec<ChangeMode>,
    pub produces: Option<ChangeMode>,
    pub stateful: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PlanEdge {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PlanOutput {
    pub node: String,
    pub mode: ChangeMode,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompiledPlan {
    pub task_id: String,
    pub name: String,
    pub digest: String,
    pub state_identity: String,
    pub state_identity_version: u8,
    pub state_schema_version: u32,
    pub state_encoding: String,
    pub sharding: ShardingSpec,
    pub scheduling: Scheduling,
    pub nodes: Vec<CompiledNode>,
    pub edges: Vec<PlanEdge>,
    pub outputs: Vec<PlanOutput>,
}

impl CompiledPlan {
    /// Change mode delivered on the single incoming edge of `node_id`, if any.
    pub fn input_mode(&self, node_id: &str) -> Option<ChangeMode> {
        let edge = self.edges.iter().find(|edge| edge.to == node_id)?;
        self.nodes
            .iter()
            .find(|node| node.id == edge.from)
            .and_then(|node| node.produces)
    }
}

struct RawNode<'a> {
    id: &'a str,
    kind: &'static str,
    plugin: Option<PluginArtifact>,
    operator: Option<BuiltinRef>,
    config: Value,
    accepts: Vec<ChangeMode>,
    produces: Option<ChangeMode>,
    stateful: bool,
    inputs: usize,
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn compile_node(
    index: usize,
    node: &NodeInput,
    task_id: &str,
    resolver: &dyn PluginResolver,
) -> Result<(CompiledNode, usize), PlanError> {
    let base = format!("/nodes/{index}");
    if !valid_id(&node.id) {
        return Err(PlanError::new(
            "invalid_node_id",
            format!("{base}/id"),
            "node id must be 1-64 ASCII letters, digits, '.', '_' or '-'",
        ));
    }
    let raw = match (&node.plugin, &node.operator) {
        (Some(plugin), None) => {
            if !valid_plugin_id(&plugin.id) {
                return Err(PlanError::new(
                    "invalid_plugin_id",
                    format!("{base}/plugin/id"),
                    "plugin id is invalid",
                ));
            }
            if !valid_version(&plugin.version) {
                return Err(PlanError::new(
                    "invalid_version",
                    format!("{base}/plugin/version"),
                    "plugin version must be semantic version without build metadata",
                ));
            }
            if let Some(digest) = &plugin.digest
                && (digest.len() != 64
                    || !digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
            {
                return Err(PlanError::new(
                    "invalid_plugin_digest",
                    format!("{base}/plugin/digest"),
                    "plugin digest must be 64 lowercase hex characters",
                ));
            }
            let resolved = resolver
                .resolve(&plugin.id, &plugin.version)
                .map_err(|mut error| {
                    if error.path.is_empty() {
                        error.path = format!("{base}/plugin");
                    }
                    error
                })?;
            if let Some(expected) = &plugin.digest
                && expected != &resolved.digest
            {
                return Err(PlanError::new(
                    "plugin_digest_mismatch",
                    format!("{base}/plugin/digest"),
                    format!(
                        "plugin {}@{} is pinned to a different artifact digest",
                        plugin.id, plugin.version
                    ),
                ));
            }
            let config = resolved.form.validate(&node.config).map_err(|error| {
                let suffix = error
                    .path
                    .as_deref()
                    .and_then(|path| path.strip_prefix("/config"))
                    .unwrap_or("");
                PlanError::new(
                    error.code,
                    format!("{base}/config{suffix}"),
                    error
                        .message
                        .unwrap_or_else(|| "plugin configuration is invalid".to_owned()),
                )
            })?;
            let artifact = PluginArtifact {
                id: plugin.id.clone(),
                version: plugin.version.clone(),
                digest: resolved.digest,
            };
            let (accepts, produces, stateful, inputs) = match resolved.kind {
                PluginKind::Source => (Vec::new(), Some(ChangeMode::Append), false, 0),
                PluginKind::Transform => {
                    (vec![ChangeMode::Append], Some(ChangeMode::Append), false, 1)
                }
                PluginKind::Sink => {
                    return Err(PlanError::new(
                        "unsupported_plugin_kind",
                        format!("{base}/plugin"),
                        "sink plugins are executed as bounded jobs in 0.2 and are not logical plan nodes yet",
                    ));
                }
            };
            RawNode {
                id: &node.id,
                kind: "plugin",
                plugin: Some(artifact),
                operator: None,
                config,
                accepts,
                produces,
                stateful,
                inputs,
            }
        }
        (None, Some(operator)) => {
            let Some(spec) = BUILTINS.iter().find(|spec| spec.id == operator.id) else {
                return Err(PlanError::new(
                    "unknown_operator",
                    format!("{base}/operator/id"),
                    format!("built-in operator '{}' is not known", operator.id),
                ));
            };
            let Some(version) = operator.version else {
                return Err(PlanError::new(
                    "unsupported_operator_version",
                    format!("{base}/operator/version"),
                    format!(
                        "operator '{}' requires an explicit version; supported: {}",
                        operator.id, spec.version
                    ),
                ));
            };
            if version != spec.version {
                return Err(PlanError::new(
                    "unsupported_operator_version",
                    format!("{base}/operator/version"),
                    format!(
                        "operator '{}' has no version {version}; supported: {}",
                        operator.id, spec.version
                    ),
                ));
            }
            let config = builtin_config(spec, &node.config, index)?;
            // A logical input's output mode is part of its configuration.
            let produces = if spec.id == "flowra.change-input" {
                ChangeMode::parse(config["mode"].as_str().unwrap_or_default())
            } else {
                spec.produces
            };
            RawNode {
                id: &node.id,
                kind: "builtin",
                plugin: None,
                operator: Some(BuiltinRef {
                    id: spec.id.to_owned(),
                    version,
                }),
                config,
                accepts: spec.accepts.to_vec(),
                produces,
                stateful: spec.stateful,
                inputs: spec.inputs,
            }
        }
        (Some(_), Some(_)) => {
            return Err(PlanError::new(
                "invalid_node",
                base,
                "a node must reference exactly one of plugin or operator",
            ));
        }
        (None, None) => {
            return Err(PlanError::new(
                "invalid_node",
                base,
                "a node must reference exactly one of plugin or operator",
            ));
        }
    };
    let state_id = format!("{task_id}/{}", raw.id);
    let node = CompiledNode {
        id: raw.id.to_owned(),
        kind: raw.kind.to_owned(),
        state_id,
        plugin: raw.plugin,
        operator: raw.operator,
        config: raw.config,
        accepts: raw.accepts,
        produces: raw.produces,
        stateful: raw.stateful,
    };
    Ok((node, raw.inputs))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlanDigestBody<'a> {
    format: &'static str,
    task_id: &'a str,
    state_identity: &'a str,
    state_identity_version: u8,
    state_schema_version: u32,
    state_encoding: &'static str,
    sharding: &'a ShardingSpec,
    scheduling: &'a Scheduling,
    nodes: &'a [CompiledNode],
    edges: &'a [PlanEdge],
}

fn state_identity(task_id: &str, nodes: &[CompiledNode]) -> String {
    let mut payload = String::from(STATE_IDENTITY_DOMAIN);
    payload.push_str(task_id);
    payload.push('\n');
    for node in nodes {
        payload.push_str(&node.id);
        payload.push('\t');
        payload.push_str(&node.state_id);
        payload.push('\n');
    }
    sha256_hex(payload.as_bytes())
}

/// Validate and compile a plan specification into canonical form.
pub(crate) fn compile_plan(
    spec: &PlanSpec,
    resolver: &dyn PluginResolver,
) -> Result<CompiledPlan, PlanError> {
    if spec.nodes.is_empty() {
        return Err(PlanError::new(
            "empty_plan",
            "/nodes",
            "a logical plan requires at least one node",
        ));
    }
    if spec.nodes.len() > MAX_PLAN_NODES {
        return Err(PlanError::new(
            "too_many_nodes",
            "/nodes",
            format!("a logical plan allows at most {MAX_PLAN_NODES} nodes"),
        ));
    }
    let mut compiled_nodes = Vec::with_capacity(spec.nodes.len());
    let mut inputs = Vec::with_capacity(spec.nodes.len());
    let mut seen = BTreeSet::new();
    for (index, node) in spec.nodes.iter().enumerate() {
        if !seen.insert(node.id.as_str()) {
            return Err(PlanError::new(
                "duplicate_node_id",
                format!("/nodes/{index}/id"),
                format!("node id '{}' is used more than once", node.id),
            ));
        }
        let (compiled, input_count) = compile_node(index, node, &spec.task_id, resolver)?;
        compiled_nodes.push(compiled);
        inputs.push(input_count);
    }
    let index_of: BTreeMap<&str, usize> = compiled_nodes
        .iter()
        .enumerate()
        .map(|(index, node)| (node.id.as_str(), index))
        .collect();

    if spec.edges.len() > MAX_PLAN_EDGES {
        return Err(PlanError::new(
            "too_many_edges",
            "/edges",
            format!("a logical plan allows at most {MAX_PLAN_EDGES} edges"),
        ));
    }
    let mut incoming = vec![0_usize; compiled_nodes.len()];
    let mut outgoing = vec![0_usize; compiled_nodes.len()];
    let mut seen_edges = BTreeSet::new();
    let mut edge_indices = Vec::with_capacity(spec.edges.len());
    for (index, edge) in spec.edges.iter().enumerate() {
        let base = format!("/edges/{index}");
        let Some(&from) = index_of.get(edge.from.as_str()) else {
            return Err(PlanError::new(
                "unknown_node",
                format!("{base}/from"),
                format!("edge references unknown node '{}'", edge.from),
            ));
        };
        let Some(&to) = index_of.get(edge.to.as_str()) else {
            return Err(PlanError::new(
                "unknown_node",
                format!("{base}/to"),
                format!("edge references unknown node '{}'", edge.to),
            ));
        };
        if from == to {
            return Err(PlanError::new(
                "cycle_detected",
                base,
                format!("node '{}' cannot connect to itself", edge.from),
            ));
        }
        if !seen_edges.insert((edge.from.as_str(), edge.to.as_str())) {
            return Err(PlanError::new(
                "duplicate_edge",
                base,
                format!(
                    "edge {} -> {} is declared more than once",
                    edge.from, edge.to
                ),
            ));
        }
        if inputs[to] == 0 {
            return Err(PlanError::new(
                "invalid_edge",
                base,
                format!(
                    "node '{}' is a source and does not accept inputs",
                    compiled_nodes[to].id
                ),
            ));
        }
        incoming[to] += 1;
        outgoing[from] += 1;
        edge_indices.push((index, from, to));
    }
    for (index, node) in compiled_nodes.iter().enumerate() {
        let expected = inputs[index];
        if expected == 0 {
            continue;
        }
        if incoming[index] == 0 {
            return Err(PlanError::new(
                "missing_input",
                format!("/nodes/{index}"),
                format!("node '{}' has no input edge", node.id),
            ));
        }
        if incoming[index] > expected {
            return Err(PlanError::new(
                "too_many_inputs",
                format!("/nodes/{index}"),
                format!(
                    "node '{}' accepts {expected} input(s) but has {} incoming edges",
                    node.id, incoming[index]
                ),
            ));
        }
        if incoming[index] < expected {
            return Err(PlanError::new(
                "missing_input",
                format!("/nodes/{index}"),
                format!(
                    "node '{}' requires {expected} input edges but has {}",
                    node.id, incoming[index]
                ),
            ));
        }
    }

    // Kahn's algorithm over node IDs gives a stable cycle check.
    let mut order: Vec<usize> = (0..compiled_nodes.len()).collect();
    order.sort_by(|left, right| compiled_nodes[*left].id.cmp(&compiled_nodes[*right].id));
    let mut indegree = incoming.clone();
    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); compiled_nodes.len()];
    for &(_, from, to) in &edge_indices {
        adjacency[from].push(to);
    }
    for targets in &mut adjacency {
        targets.sort_by(|left, right| compiled_nodes[*left].id.cmp(&compiled_nodes[*right].id));
    }
    let mut queue: VecDeque<usize> = order
        .iter()
        .copied()
        .filter(|index| indegree[*index] == 0)
        .collect();
    let mut visited = 0_usize;
    while let Some(current) = queue.pop_front() {
        visited += 1;
        for &next in &adjacency[current] {
            indegree[next] -= 1;
            if indegree[next] == 0 {
                queue.push_back(next);
            }
        }
    }
    if visited != compiled_nodes.len() {
        return Err(PlanError::new(
            "cycle_detected",
            "/edges",
            "logical graph contains a cycle",
        ));
    }

    for &(index, from, to) in &edge_indices {
        let producer = &compiled_nodes[from];
        let consumer = &compiled_nodes[to];
        let Some(mode) = producer.produces else {
            return Err(PlanError::new(
                "invalid_edge",
                format!("/edges/{index}"),
                format!("node '{}' has no output stream", producer.id),
            ));
        };
        if !consumer.accepts.contains(&mode) {
            let accepts = if consumer.accepts.is_empty() {
                "none".to_owned()
            } else {
                consumer
                    .accepts
                    .iter()
                    .map(|mode| mode.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            return Err(PlanError::new(
                "unsupported_change_mode",
                format!("/edges/{index}"),
                format!(
                    "edge {} -> {}: '{}' produces '{}' changes but '{}' accepts [{}]. \
                     Updates and deletes cannot be dropped: route them through an operator that \
                     supports retractions, or encode them explicitly (for example flowra.changelog-encode) \
                     before an append-only consumer.",
                    producer.id,
                    consumer.id,
                    producer.id,
                    mode.as_str(),
                    consumer.id,
                    accepts
                ),
            ));
        }
    }

    // Two-input join operators bind their left/right edges by explicit node
    // IDs in configuration. Reject edges from undeclared nodes, missing
    // declared inputs and change modes on the wrong side of a lookup join.
    for (node_index, node) in compiled_nodes.iter().enumerate() {
        let Some(operator) = &node.operator else {
            continue;
        };
        let is_interval = operator.id == "flowra.interval-join";
        let is_lookup = operator.id == "flowra.lookup-join";
        if !is_interval && !is_lookup {
            continue;
        }
        let config = node.config.as_object().ok_or_else(|| {
            PlanError::new(
                "invalid_operator_config",
                format!("/nodes/{node_index}/config"),
                "join operator configuration must be an object",
            )
        })?;
        let left_input = config
            .get("leftInput")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let right_input = config
            .get("rightInput")
            .and_then(Value::as_str)
            .unwrap_or_default();
        for (key, input) in [("leftInput", left_input), ("rightInput", right_input)] {
            if !index_of.contains_key(input) {
                return Err(PlanError::new(
                    "unknown_node",
                    format!("/nodes/{node_index}/config/{key}"),
                    format!("{key} references unknown node '{input}'"),
                ));
            }
        }
        let mut seen_left = None;
        let mut seen_right = None;
        for &(edge_index, from, to) in &edge_indices {
            if to != node_index {
                continue;
            }
            let source = compiled_nodes[from].id.as_str();
            if source == left_input {
                seen_left = Some((edge_index, from));
            } else if source == right_input {
                seen_right = Some((edge_index, from));
            } else {
                return Err(PlanError::new(
                    "invalid_join_input",
                    format!("/edges/{edge_index}"),
                    format!(
                        "join node '{}' only accepts edges from its configured leftInput '{}' and rightInput '{}', not '{}'",
                        node.id, left_input, right_input, source
                    ),
                ));
            }
        }
        for (key, input, seen) in [
            ("leftInput", left_input, seen_left),
            ("rightInput", right_input, seen_right),
        ] {
            if seen.is_none() {
                return Err(PlanError::new(
                    "missing_input",
                    format!("/nodes/{node_index}/config/{key}"),
                    format!("{key} '{input}' has no edge to join node '{}'", node.id),
                ));
            }
        }
        if is_lookup {
            let (left_edge, left_from) = seen_left.expect("checked left input edge");
            let (right_edge, right_from) = seen_right.expect("checked right input edge");
            let left_mode = compiled_nodes[left_from].produces;
            if left_mode != Some(ChangeMode::Append) {
                return Err(PlanError::new(
                    "unsupported_change_mode",
                    format!("/edges/{left_edge}"),
                    format!(
                        "edge {} -> {}: lookup-join main input '{}' must produce 'append' changes but produces '{}'",
                        compiled_nodes[left_from].id,
                        node.id,
                        compiled_nodes[left_from].id,
                        left_mode.map(ChangeMode::as_str).unwrap_or("none")
                    ),
                ));
            }
            let right_mode = compiled_nodes[right_from].produces;
            if !matches!(right_mode, Some(ChangeMode::Upsert | ChangeMode::Retract)) {
                return Err(PlanError::new(
                    "unsupported_change_mode",
                    format!("/edges/{right_edge}"),
                    format!(
                        "edge {} -> {}: lookup-join lookup input '{}' must produce 'upsert' or 'retract' changes but produces '{}'",
                        compiled_nodes[right_from].id,
                        node.id,
                        compiled_nodes[right_from].id,
                        right_mode.map(ChangeMode::as_str).unwrap_or("none")
                    ),
                ));
            }
        }
    }

    compiled_nodes.sort_by(|left, right| left.id.cmp(&right.id));
    let mut compiled_edges: Vec<PlanEdge> = spec
        .edges
        .iter()
        .map(|edge| PlanEdge {
            from: edge.from.clone(),
            to: edge.to.clone(),
        })
        .collect();
    compiled_edges.sort_by(|left, right| (&left.from, &left.to).cmp(&(&right.from, &right.to)));
    let mut out_degree: BTreeMap<&str, usize> = BTreeMap::new();
    for edge in &compiled_edges {
        *out_degree.entry(edge.from.as_str()).or_default() += 1;
    }
    let outputs: Vec<PlanOutput> = compiled_nodes
        .iter()
        .filter(|node| out_degree.get(node.id.as_str()).copied().unwrap_or(0) == 0)
        .filter_map(|node| {
            node.produces.map(|mode| PlanOutput {
                node: node.id.clone(),
                mode,
            })
        })
        .collect();
    let identity = state_identity(&spec.task_id, &compiled_nodes);
    let body = PlanDigestBody {
        format: PLAN_FORMAT,
        task_id: &spec.task_id,
        state_identity: &identity,
        state_identity_version: STATE_IDENTITY_VERSION,
        state_schema_version: spec.state_schema_version,
        state_encoding: state::STATE_ENCODING,
        sharding: &spec.sharding,
        scheduling: &spec.scheduling,
        nodes: &compiled_nodes,
        edges: &compiled_edges,
    };
    let bytes = serde_json::to_vec(&body).expect("compiled plan digest body is JSON serializable");
    let digest = sha256_hex(&bytes);
    Ok(CompiledPlan {
        task_id: spec.task_id.clone(),
        name: spec.name.clone(),
        digest,
        state_identity: identity,
        state_identity_version: STATE_IDENTITY_VERSION,
        state_schema_version: spec.state_schema_version,
        state_encoding: state::STATE_ENCODING.to_owned(),
        sharding: spec.sharding.clone(),
        scheduling: spec.scheduling.clone(),
        nodes: compiled_nodes,
        edges: compiled_edges,
        outputs,
    })
}

/// Compile a self-contained built-in graph or SQL request on a trusted Worker.
/// Never resolve a draft, load plugins or trust a client-supplied compiled graph.
pub fn compile_builtin(input: &Value) -> Result<CompiledPlan, EngineError> {
    struct Builtins;
    impl PluginResolver for Builtins {
        fn resolve(&self, _: &str, _: &str) -> Result<ResolvedPlugin, PlanError> {
            Err(PlanError::new(
                "builtin_only",
                "/nodes",
                "external node in built-in plan",
            ))
        }
    }
    compile_request(input, &|_| Ok(None), &Builtins)
        .map(|(_, plan)| plan)
        .map_err(|e| EngineError::new("invalid_stream_plan", format!("{} at {}", e.code, e.path)))
}

/// Parse and compile one request in a single step. Used by validation,
/// dry-run previews and publishing so all three share identical rules.
pub(crate) fn compile_request(
    input: &Value,
    draft_loader: &dyn Fn(&str) -> Result<Option<Value>, PlanError>,
    resolver: &dyn PluginResolver,
) -> Result<(PlanSpec, CompiledPlan), PlanError> {
    let spec = parse_plan(input, draft_loader)?;
    let compiled = compile_plan(&spec, resolver)?;
    Ok((spec, compiled))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ShardsRequest {
    keys: Vec<Value>,
    #[serde(default)]
    sharding: Option<Value>,
}

/// Deterministically map keys to key groups and parallel units.
pub(crate) fn shard_preview(input: &Value) -> Result<Value, PlanError> {
    let request: ShardsRequest = serde_json::from_value(input.clone()).map_err(|_| {
        PlanError::new(
            "invalid_input",
            "/",
            "expected keys (array of keys) and optional sharding",
        )
    })?;
    if request.keys.is_empty() || request.keys.len() > MAX_SHARD_KEYS {
        return Err(PlanError::new(
            "invalid_input",
            "/keys",
            format!("provide between 1 and {MAX_SHARD_KEYS} keys"),
        ));
    }
    let sharding = parse_sharding(request.sharding.as_ref(), "")?;
    let mut assignments = Vec::with_capacity(request.keys.len());
    for (index, key) in request.keys.iter().enumerate() {
        let (key_group, unit) = assign_key(key, &sharding)
            .map_err(|error| PlanError::new(error.code, format!("/keys/{index}"), error.message))?;
        assignments.push(json!({
            "index": index,
            "keyGroup": key_group,
            "unit": unit,
        }));
    }
    Ok(json!({
        "sharding": sharding,
        "assignments": assignments,
    }))
}

#[cfg(test)]
mod tests;
