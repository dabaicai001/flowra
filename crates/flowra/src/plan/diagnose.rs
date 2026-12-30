//! Complete, non-short-circuiting graph diagnostics for Studio and AI.
//!
//! `plans.validate` returns the first compilation error because publishing
//! must be unambiguous. Editing needs the whole picture instead: a draft can
//! contain a cycle, a dangling transform, a missing plugin and a direction
//! error at the same time. `plans.diagnose` walks the requested graph once,
//! reports every structural, plugin, configuration, edge and scheduling
//! issue with a node/edge/port/field location and a concrete fix suggestion,
//! and only when nothing blocks does it run the authoritative compiler so
//! `valid` can never disagree with `plans.validate` / `plans.publish`.
//!
//! Built-in operator and SQL requests are accepted for shape compatibility;
//! their operator-specific rules stay in the compiler and are reported there
//! when no plugin-graph issue exists. Studio drafts use plugin nodes.

use super::*;
use crate::plugin::{PluginKind, valid_plugin_id, valid_version};
use std::collections::BTreeSet;

const MAX_ISSUES: usize = 256;

struct Issue {
    code: String,
    path: String,
    message: String,
    suggestion: String,
    node_id: Option<String>,
    node_index: Option<usize>,
    edge_index: Option<usize>,
    port: Option<&'static str>,
    field: Option<String>,
    edge_from: Option<String>,
    edge_to: Option<String>,
    cycle: Option<Vec<String>>,
    edge_indexes: Option<Vec<usize>>,
}

impl Issue {
    fn new(code: impl Into<String>, path: impl Into<String>, message: impl Into<String>) -> Self {
        let code = code.into();
        let suggestion = suggestion_for(&code).to_owned();
        Self {
            code,
            path: path.into(),
            message: message.into(),
            suggestion,
            node_id: None,
            node_index: None,
            edge_index: None,
            port: None,
            field: None,
            edge_from: None,
            edge_to: None,
            cycle: None,
            edge_indexes: None,
        }
    }

    fn suggestion(mut self, suggestion: impl Into<String>) -> Self {
        self.suggestion = suggestion.into();
        self
    }

    fn node(mut self, index: usize, id: &str) -> Self {
        self.node_index = Some(index);
        self.node_id = Some(id.to_owned());
        self
    }

    fn edge(mut self, index: usize, from: &str, to: &str) -> Self {
        self.edge_index = Some(index);
        self.edge_from = Some(from.to_owned());
        self.edge_to = Some(to.to_owned());
        self
    }

    fn port(mut self, port: &'static str) -> Self {
        self.port = Some(port);
        self
    }

    fn field(mut self, field: impl Into<String>) -> Self {
        self.field = Some(field.into());
        self
    }

    fn cycle(mut self, cycle: Vec<String>, edge_indexes: Vec<usize>) -> Self {
        self.cycle = Some(cycle);
        self.edge_indexes = Some(edge_indexes);
        self
    }

    fn to_value(&self) -> Value {
        let mut value = json!({
            "severity": "error",
            "code": self.code,
            "path": self.path,
            "message": self.message,
            "suggestion": self.suggestion,
        });
        let object = value.as_object_mut().expect("issue is an object");
        if let Some(node_id) = &self.node_id {
            object.insert("nodeId".into(), json!(node_id));
        }
        if let Some(node_index) = self.node_index {
            object.insert("nodeIndex".into(), json!(node_index));
        }
        if let Some(edge_index) = self.edge_index {
            object.insert("edgeIndex".into(), json!(edge_index));
            object.insert(
                "edge".into(),
                json!({"from": self.edge_from, "to": self.edge_to}),
            );
        }
        if let Some(port) = self.port {
            object.insert("port".into(), json!(port));
        }
        if let Some(field) = &self.field {
            object.insert("field".into(), json!(field));
        }
        if let Some(cycle) = &self.cycle {
            object.insert("cycle".into(), json!(cycle));
        }
        if let Some(indexes) = &self.edge_indexes {
            object.insert("edgeIndexes".into(), json!(indexes));
        }
        value
    }
}

fn suggestion_for(code: &str) -> &'static str {
    match code {
        "plugin_not_found" => {
            "在插件目录安装并启用该 id@version，或把节点切换到已安装版本后刷新目录；草稿保留原版本与配置，不会被静默替换。"
        }
        "plugin_disabled" => {
            "由管理员启用该插件版本，或切换到已启用版本；已停用版本不会被预览、调度或发布。"
        }
        "plugin_digest_mismatch" => {
            "清除节点上固定的旧摘要或重新安装对应版本；不要用不同产物替换已固定的版本。"
        }
        "required_field" => "在右侧面板填写该必填字段后重新校验；字段位置见 /config/<field>。",
        "unknown_field" => {
            "删除或重命名配置中未声明的字段；草稿会保留未知字段，但校验、预览与发布会报错。"
        }
        "unknown_column" => {
            "在右侧面板重新选择上游输出中实际存在的字段（核对拼写、大小写与上游输出），修正后重新预览。"
        }
        "invalid_value" | "invalid_type" | "invalid_config" | "invalid_operator_config" => {
            "在右侧面板按插件表单或算子说明修正该字段后重新校验。"
        }
        "invalid_plugin_id" | "invalid_version" | "invalid_plugin_digest" => {
            "恢复节点的插件 ID/版本/摘要格式：ID 为点分小写标识，版本为无构建元数据的语义化版本。"
        }
        "missing_input" => "从数据源或上游处理节点连一条输入到该节点的输入端口；或删除该节点。",
        "too_many_inputs" => "该节点只接受 1 路输入：删除多余连线，或拆分为多个节点。",
        "cycle_detected" => {
            "删除回路中的一条连线（建议删除指向已访问节点的那条），使流程成为有向无环图后再预览或发布。"
        }
        "invalid_edge" => {
            "删除该连线；数据源只能作为起点，写入目标只能作为终点，处理插件接收 1 路输入。"
        }
        "unknown_node" => "重新连接该端口到草稿中存在的节点；旧连线不会被静默丢弃或截断。",
        "duplicate_edge" => "删除重复的同一对节点连线，只保留一条。",
        "duplicate_node_id" => "重新生成重复节点的 ID 后保存，避免状态身份冲突。",
        "invalid_node_id" => "节点 ID 需为 1–64 位 ASCII 字母、数字、点、下划线或连字符。",
        "unsupported_plugin_kind" => {
            "写入目标暂不进入逻辑计划发布（T24/T29 范围）：先保存草稿，发布前移除写入目标节点；目标写入继续由同步任务或原生作业执行，预览会跳过写入目标以保证目标端零写入。"
        }
        "empty_plan" => "从左侧节点库添加至少一个节点（数据源或处理插件）后再校验或发布。",
        "too_many_nodes" => "单个计划最多 64 个节点；拆分为多个任务或删除不需要的节点。",
        "too_many_edges" => "单个计划最多 128 条连线；删除多余或重复连线。",
        "unsupported_change_mode" => {
            "上游产生的变更类型不被下游接受；在中间加入支持撤回的处理节点，或改为追加流后再连接。"
        }
        "unsupported_operator_version" | "unknown_operator" => {
            "选择已支持版本的内置算子，或改用已安装的插件节点。"
        }
        "invalid_plan" => "按字段提示修正后重新校验。",
        "invalid_scheduling"
        | "invalid_pool"
        | "invalid_resources"
        | "invalid_timeout"
        | "invalid_placement"
        | "unsupported_algorithm"
        | "invalid_input" => "在“运行设置”中修正资源池、执行范围、单元资源、算法或时限后重新校验。",
        "draft_not_found" => "确认草稿 ID 与当前修订；草稿可能已删除，返回草稿列表重新打开。",
        _ => "按错误路径与消息修正配置或连线后重新校验；草稿不会被自动改写。",
    }
}

fn port_for_path(path: &str) -> Option<&'static str> {
    if path.starts_with("/edges") {
        Some("edge")
    } else if path.contains("/config") {
        Some("config")
    } else if path.contains("/plugin") {
        Some("plugin")
    } else if path.contains("/operator") {
        Some("operator")
    } else if path.starts_with("/nodes/") {
        Some("in")
    } else {
        None
    }
}

fn issue_from_plan_error(spec: Option<&PlanSpec>, error: &PlanError) -> Issue {
    let path = error.path.clone();
    let mut issue = Issue::new(error.code.clone(), path.clone(), error.message.clone());
    let mut node_index = None;
    let mut edge_index = None;
    let mut field = None;
    if let Some(rest) = path.strip_prefix("/nodes/") {
        let mut parts = rest.split('/');
        if let Some(index) = parts.next().and_then(|part| part.parse::<usize>().ok()) {
            node_index = Some(index);
            let rest: Vec<&str> = parts.collect();
            if rest.first() == Some(&"config") && rest.len() > 1 {
                field = Some(decode_pointer(rest[1]));
            }
            if let Some(spec) = spec
                && let Some(node) = spec.nodes.get(index)
            {
                issue.node_id = Some(node.id.clone());
            }
        }
    } else if let Some(rest) = path.strip_prefix("/edges/")
        && let Some(index) = rest
            .split('/')
            .next()
            .and_then(|part| part.parse::<usize>().ok())
    {
        edge_index = Some(index);
        if let Some(spec) = spec
            && let Some(edge) = spec.edges.get(index)
        {
            issue.edge_from = Some(edge.from.clone());
            issue.edge_to = Some(edge.to.clone());
        }
    }
    issue.node_index = node_index;
    issue.edge_index = edge_index;
    issue.field = field;
    issue.port = port_for_path(&path);
    issue
}

fn decode_pointer(text: &str) -> String {
    text.replace("~1", "/").replace("~0", "~")
}

/// Tarjan's strongly connected components over a small adjacency list.
fn strong_components(adjacency: &[Vec<usize>]) -> Vec<Vec<usize>> {
    struct State<'a> {
        adjacency: &'a [Vec<usize>],
        index: Vec<Option<usize>>,
        low: Vec<usize>,
        on_stack: Vec<bool>,
        stack: Vec<usize>,
        next: usize,
        components: Vec<Vec<usize>>,
    }
    impl State<'_> {
        fn visit(&mut self, node: usize) {
            self.index[node] = Some(self.next);
            self.low[node] = self.next;
            self.next += 1;
            self.stack.push(node);
            self.on_stack[node] = true;
            for &target in &self.adjacency[node] {
                match self.index[target] {
                    None => {
                        self.visit(target);
                        self.low[node] = self.low[node].min(self.low[target]);
                    }
                    Some(target_index) if self.on_stack[target] => {
                        self.low[node] = self.low[node].min(target_index);
                    }
                    Some(_) => {}
                }
            }
            if self.low[node] == self.index[node].unwrap_or(usize::MAX) {
                let mut component = Vec::new();
                while let Some(member) = self.stack.pop() {
                    self.on_stack[member] = false;
                    component.push(member);
                    if member == node {
                        break;
                    }
                }
                self.components.push(component);
            }
        }
    }
    let mut state = State {
        adjacency,
        index: vec![None; adjacency.len()],
        low: vec![0; adjacency.len()],
        on_stack: vec![false; adjacency.len()],
        stack: Vec::new(),
        next: 0,
        components: Vec::new(),
    };
    for node in 0..adjacency.len() {
        if state.index[node].is_none() {
            state.visit(node);
        }
    }
    state.components
}

/// Find a concrete directed cycle through `start` inside one strongly
/// connected component, as a list of nodes ending with `start` again.
fn find_cycle(start: usize, component: &[usize], adjacency: &[Vec<usize>]) -> Vec<usize> {
    fn walk(
        current: usize,
        start: usize,
        members: &BTreeSet<usize>,
        adjacency: &[Vec<usize>],
        path: &mut Vec<usize>,
        on_path: &mut BTreeSet<usize>,
    ) -> bool {
        for &next in &adjacency[current] {
            if !members.contains(&next) {
                continue;
            }
            if next == start {
                path.push(start);
                return true;
            }
            if on_path.contains(&next) {
                continue;
            }
            path.push(next);
            on_path.insert(next);
            if walk(next, start, members, adjacency, path, on_path) {
                return true;
            }
            path.pop();
            on_path.remove(&next);
        }
        false
    }
    let members: BTreeSet<usize> = component.iter().copied().collect();
    let mut path = vec![start];
    let mut on_path = BTreeSet::from([start]);
    if walk(start, start, &members, adjacency, &mut path, &mut on_path) {
        path
    } else {
        Vec::new()
    }
}

fn report(mut issues: Vec<Issue>, nodes: usize, edges: usize, plan: Option<Value>) -> Value {
    if issues.len() > MAX_ISSUES {
        issues.truncate(MAX_ISSUES);
    }
    let values: Vec<Value> = issues.iter().map(Issue::to_value).collect();
    let valid = values.is_empty() && plan.is_some();
    let mut value = json!({
        "valid": valid,
        "issues": values,
        "summary": {
            "nodes": nodes,
            "edges": edges,
            "errors": values.len(),
            "warnings": 0,
        },
    });
    if let Some(plan) = plan {
        value["plan"] = plan;
    }
    value
}

/// Diagnose a plan request (draftId or inline nodes/edges) without publishing
/// or executing anything. Never mutates the draft, plugin catalogue or store.
pub(crate) fn diagnose(
    input: &Value,
    draft_loader: &dyn Fn(&str) -> Result<Option<Value>, PlanError>,
    resolver: &dyn PluginResolver,
) -> Value {
    let spec = match parse_plan(input, draft_loader) {
        Ok(spec) => spec,
        Err(error) => return report(vec![issue_from_plan_error(None, &error)], 0, 0, None),
    };
    let node_count = spec.nodes.len();
    let edge_count = spec.edges.len();
    let mut issues: Vec<Issue> = Vec::new();

    if node_count == 0 {
        issues.push(Issue::new(
            "empty_plan",
            "/nodes",
            "逻辑图至少需要 1 个节点；当前草稿没有节点",
        ));
    }
    if node_count > MAX_PLAN_NODES {
        issues.push(Issue::new(
            "too_many_nodes",
            "/nodes",
            format!("逻辑图最多 {MAX_PLAN_NODES} 个节点，当前 {node_count} 个"),
        ));
    }
    if edge_count > MAX_PLAN_EDGES {
        issues.push(Issue::new(
            "too_many_edges",
            "/edges",
            format!("逻辑图最多 {MAX_PLAN_EDGES} 条连线，当前 {edge_count} 条"),
        ));
    }
    if let Err(error) = validate_scheduling(&spec.scheduling) {
        let path = if error.path.is_empty() {
            "/scheduling".to_owned()
        } else {
            format!("/scheduling{}", error.path)
        };
        let mut issue = Issue::new(error.code, path, error.message);
        issue.port = Some("scheduling");
        issues.push(issue);
    }

    // Node identity, plugin resolution, form validation and kind analysis.
    let mut index_by_id: BTreeMap<&str, usize> = BTreeMap::new();
    let mut duplicate_index: Vec<bool> = vec![false; node_count];
    let mut kinds: Vec<Option<PluginKind>> = vec![None; node_count];
    let mut accepted: Vec<bool> = vec![false; node_count];
    for (index, node) in spec.nodes.iter().enumerate() {
        let base = format!("/nodes/{index}");
        let id_ok = valid_id(&node.id);
        if !id_ok {
            issues.push(
                Issue::new(
                    "invalid_node_id",
                    format!("{base}/id"),
                    format!(
                        "节点 ID '{}' 无效；需要 1–64 位 ASCII 字母、数字、点、下划线或连字符",
                        node.id
                    ),
                )
                .node(index, &node.id)
                .port("node"),
            );
        } else if index_by_id.contains_key(node.id.as_str()) {
            duplicate_index[index] = true;
            issues.push(
                Issue::new(
                    "duplicate_node_id",
                    format!("{base}/id"),
                    format!("节点 ID '{}' 被多个节点重复使用", node.id),
                )
                .node(index, &node.id)
                .port("node"),
            );
        } else {
            index_by_id.insert(node.id.as_str(), index);
        }
        match (&node.plugin, &node.operator) {
            (Some(plugin), None) => {
                let mut resolved_ok = true;
                if !valid_plugin_id(&plugin.id) {
                    resolved_ok = false;
                    issues.push(
                        Issue::new(
                            "invalid_plugin_id",
                            format!("{base}/plugin/id"),
                            format!("插件 ID '{}' 不是合法的点分小写标识", plugin.id),
                        )
                        .node(index, &node.id)
                        .port("plugin"),
                    );
                }
                if !valid_version(&plugin.version) {
                    resolved_ok = false;
                    issues.push(
                        Issue::new(
                            "invalid_version",
                            format!("{base}/plugin/version"),
                            format!("插件版本 '{}' 不是无构建元数据的语义化版本", plugin.version),
                        )
                        .node(index, &node.id)
                        .port("plugin"),
                    );
                }
                if let Some(digest) = &plugin.digest
                    && (digest.len() != 64
                        || !digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
                {
                    resolved_ok = false;
                    issues.push(
                        Issue::new(
                            "invalid_plugin_digest",
                            format!("{base}/plugin/digest"),
                            "固定摘要必须为 64 位小写十六进制 SHA-256",
                        )
                        .node(index, &node.id)
                        .port("plugin"),
                    );
                }
                if !resolved_ok {
                    continue;
                }
                match resolver.resolve(&plugin.id, &plugin.version) {
                    Err(error) => {
                        let code = error.code.clone();
                        let message = if error.message.is_empty() {
                            format!("插件 {}@{} 不可用：{code}", plugin.id, plugin.version)
                        } else {
                            error.message
                        };
                        issues.push(
                            Issue::new(code, format!("{base}/plugin"), message)
                                .node(index, &node.id)
                                .port("plugin"),
                        );
                    }
                    Ok(resolved) => {
                        accepted[index] = true;
                        kinds[index] = Some(resolved.kind);
                        if let Some(expected) = &plugin.digest
                            && expected != &resolved.digest
                        {
                            issues.push(
                                Issue::new(
                                    "plugin_digest_mismatch",
                                    format!("{base}/plugin/digest"),
                                    format!(
                                        "节点固定了 {}@{} 的旧摘要，但当前目录产物摘要不同",
                                        plugin.id, plugin.version
                                    ),
                                )
                                .node(index, &node.id)
                                .port("plugin"),
                            );
                        }
                        if let Err(error) = resolved.form.validate(&node.config) {
                            let suffix = error
                                .path
                                .as_deref()
                                .and_then(|path| path.strip_prefix("/config"))
                                .unwrap_or("");
                            let path = format!("{base}/config{suffix}");
                            let field = suffix
                                .trim_start_matches('/')
                                .split('/')
                                .next()
                                .filter(|key| !key.is_empty())
                                .map(decode_pointer);
                            let message = error.message.unwrap_or_else(|| {
                                format!("配置未通过插件表单校验：{}", error.code)
                            });
                            let mut issue = Issue::new(error.code, path, message)
                                .node(index, &node.id)
                                .port("config");
                            if let Some(field) = field {
                                issue = issue.field(field);
                            }
                            issues.push(issue);
                        }
                        if resolved.kind == PluginKind::Sink {
                            issues.push(
                                Issue::new(
                                    "unsupported_plugin_kind",
                                    format!("{base}/plugin"),
                                    format!(
                                        "写入目标节点 '{}'（{}@{}）暂不进入逻辑计划发布",
                                        node.id, plugin.id, plugin.version
                                    ),
                                )
                                .node(index, &node.id)
                                .port("out"),
                            );
                        }
                    }
                }
            }
            (None, Some(operator)) => {
                // Built-in operators and SQL-lowered graphs keep their
                // operator semantics in the compiler; mark them plausible so
                // structural plugin-graph checks do not invent false errors.
                accepted[index] = true;
                let is_input = operator.id == "flowra.change-input";
                kinds[index] = if is_input {
                    Some(PluginKind::Source)
                } else {
                    Some(PluginKind::Transform)
                };
            }
            _ => {
                issues.push(
                    Issue::new(
                        "invalid_node",
                        base,
                        "节点必须且只能引用 plugin 或 operator 之一",
                    )
                    .node(index, &node.id)
                    .port("node"),
                );
            }
        }
    }

    // Edge endpoints, direction, duplicates and incoming counts.
    let mut incoming = vec![0_usize; node_count];
    let mut seen_edges: BTreeSet<(&str, &str)> = BTreeSet::new();
    for (index, edge) in spec.edges.iter().enumerate() {
        let base = format!("/edges/{index}");
        let from_index = index_by_id.get(edge.from.as_str()).copied();
        let to_index = index_by_id.get(edge.to.as_str()).copied();
        if from_index.is_none() {
            issues.push(
                Issue::new(
                    "unknown_node",
                    format!("{base}/from"),
                    format!("连线起点 '{}' 不在当前草稿的节点中", edge.from),
                )
                .edge(index, &edge.from, &edge.to)
                .port("out"),
            );
        }
        if to_index.is_none() {
            issues.push(
                Issue::new(
                    "unknown_node",
                    format!("{base}/to"),
                    format!("连线终点 '{}' 不在当前草稿的节点中", edge.to),
                )
                .edge(index, &edge.from, &edge.to)
                .port("in"),
            );
        }
        if edge.from == edge.to {
            issues.push(
                Issue::new(
                    "cycle_detected",
                    base.clone(),
                    format!("节点 '{}' 不能连接到自身", edge.from),
                )
                .edge(index, &edge.from, &edge.to)
                .port("edge")
                .cycle(vec![edge.from.clone()], vec![index])
                .suggestion("删除这条自环连线；节点不能既是自己的上游又是下游。"),
            );
        } else if !seen_edges.insert((edge.from.as_str(), edge.to.as_str())) {
            issues.push(
                Issue::new(
                    "duplicate_edge",
                    base.clone(),
                    format!("连线 {} → {} 被重复声明", edge.from, edge.to),
                )
                .edge(index, &edge.from, &edge.to)
                .port("edge"),
            );
        }
        if let (Some(from), Some(to)) = (from_index, to_index) {
            if kinds[from] == Some(PluginKind::Sink) {
                issues.push(
                    Issue::new(
                        "invalid_edge",
                        format!("{base}/from"),
                        format!("写入目标 '{}' 没有输出流，不能作为连线起点", edge.from),
                    )
                    .node(from, &edge.from)
                    .edge(index, &edge.from, &edge.to)
                    .port("out")
                    .suggestion("删除这条连线；写入目标只能作为流程终点接收输入。"),
                );
            }
            if kinds[to] == Some(PluginKind::Source) {
                issues.push(
                    Issue::new(
                        "invalid_edge",
                        format!("{base}/to"),
                        format!("数据源 '{}' 不接受输入，不能作为连线终点", edge.to),
                    )
                    .node(to, &edge.to)
                    .edge(index, &edge.from, &edge.to)
                    .port("in")
                    .suggestion("删除这条连线；数据源只能作为流程起点输出记录。"),
                );
            }
            incoming[to] += 1;
        }
    }

    // Dangling inputs and over-connected consumers.
    for (index, node) in spec.nodes.iter().enumerate() {
        if !accepted[index] || duplicate_index[index] {
            continue;
        }
        let kind = kinds[index];
        let expected = match kind {
            Some(PluginKind::Source) => 0,
            Some(PluginKind::Transform) | Some(PluginKind::Sink) => 1,
            None => continue,
        };
        if expected == 0 {
            continue;
        }
        if incoming[index] == 0 {
            issues.push(
                Issue::new(
                    "missing_input",
                    format!("/nodes/{index}"),
                    format!(
                        "节点 '{}' 需要 {expected} 路输入，但当前没有任何上游连线（悬空输入）",
                        node.id
                    ),
                )
                .node(index, &node.id)
                .port("in"),
            );
        } else if incoming[index] > expected {
            issues.push(
                Issue::new(
                    "too_many_inputs",
                    format!("/nodes/{index}"),
                    format!(
                        "节点 '{}' 只接受 {expected} 路输入，当前有 {} 条上游连线",
                        node.id, incoming[index]
                    ),
                )
                .node(index, &node.id)
                .port("in"),
            );
        }
    }

    // Cycles: Tarjan SCCs over known nodes; every SCC with more than one node
    // yields one issue naming a concrete cycle and its edges.
    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    let mut seen_adjacency: BTreeSet<(usize, usize)> = BTreeSet::new();
    for edge in &spec.edges {
        let (Some(from), Some(to)) = (
            index_by_id.get(edge.from.as_str()).copied(),
            index_by_id.get(edge.to.as_str()).copied(),
        ) else {
            continue;
        };
        if from == to || !seen_adjacency.insert((from, to)) {
            continue;
        }
        adjacency[from].push(to);
    }
    for targets in &mut adjacency {
        targets.sort_unstable();
        targets.dedup();
    }
    let mut reported_cycle_nodes: BTreeSet<usize> = BTreeSet::new();
    for component in strong_components(&adjacency) {
        if component.len() <= 1 {
            continue;
        }
        let start = *component.iter().min().unwrap_or(&0);
        let path = find_cycle(start, &component, &adjacency);
        if path.len() < 2 {
            continue;
        }
        let cycle_nodes: Vec<usize> = path[..path.len() - 1].to_vec();
        if cycle_nodes
            .iter()
            .any(|node| reported_cycle_nodes.contains(node))
        {
            continue;
        }
        for node in &cycle_nodes {
            reported_cycle_nodes.insert(*node);
        }
        let cycle_ids: Vec<String> = cycle_nodes
            .iter()
            .map(|index| spec.nodes[*index].id.clone())
            .collect();
        let mut edge_indexes = Vec::new();
        for pair in path.windows(2) {
            let (from, to) = (pair[0], pair[1]);
            if let Some(index) = spec.edges.iter().position(|edge| {
                index_by_id.get(edge.from.as_str()) == Some(&from)
                    && index_by_id.get(edge.to.as_str()) == Some(&to)
            }) {
                edge_indexes.push(index);
            }
        }
        let first = cycle_ids.first().cloned().unwrap_or_default();
        let message = format!("逻辑图存在环路：{} → {first}", cycle_ids.join(" → "));
        let suggestion = if cycle_ids.len() >= 2 {
            format!(
                "删除回路中的一条连线（例如 {} → {}），使流程成为有向无环图后再预览或发布。",
                cycle_ids.last().cloned().unwrap_or_default(),
                first
            )
        } else {
            suggestion_for("cycle_detected").to_owned()
        };
        let issue = Issue::new("cycle_detected", "/edges", message)
            .node(start, &first)
            .port("edge")
            .cycle(cycle_ids, edge_indexes)
            .suggestion(suggestion);
        issues.push(issue);
    }

    // Nothing structural blocks: run the authoritative compiler so `valid`
    // can never disagree with plans.validate / plans.publish. Any residual
    // compiler rule (built-in operators, change modes, join bindings, SQL
    // lowering) gets one located issue.
    if issues.is_empty() {
        match compile_plan(&spec, resolver) {
            Ok(compiled) => {
                let plan = serde_json::to_value(&compiled).unwrap_or_else(|_| json!({}));
                return report(issues, node_count, edge_count, Some(plan));
            }
            Err(error) => issues.push(issue_from_plan_error(Some(&spec), &error)),
        }
    }
    report(issues, node_count, edge_count, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::PluginForm;

    struct Fake;

    fn form(required_column: bool) -> PluginForm {
        serde_json::from_value(json!({
            "fields": [
                {"key": "column", "label": "输入字段", "component": "column-select", "required": required_column},
                {"key": "output", "label": "输出字段", "component": "text", "required": false, "default": "clean_name"}
            ]
        }))
        .expect("test form is valid")
    }

    impl PluginResolver for Fake {
        fn resolve(&self, id: &str, version: &str) -> Result<ResolvedPlugin, PlanError> {
            let kind = match id {
                "org.flowra.test.source" => PluginKind::Source,
                "org.flowra.test.sink" => PluginKind::Sink,
                "org.flowra.test.transform" => PluginKind::Transform,
                "org.flowra.test.disabled" => {
                    return Err(PlanError::new(
                        "plugin_disabled",
                        "",
                        "plugin is disabled; enable that version before publishing",
                    ));
                }
                _ => {
                    return Err(PlanError::new(
                        "plugin_not_found",
                        "",
                        format!("plugin {id}@{version} is not installed"),
                    ));
                }
            };
            Ok(ResolvedPlugin {
                digest: "a".repeat(64),
                kind,
                form: form(kind == PluginKind::Transform),
            })
        }
    }

    fn diagnose_inline(nodes: Value, edges: Value) -> Value {
        diagnose(
            &json!({
                "taskId": "t07-diagnose",
                "name": "T07 diagnosis",
                "nodes": nodes,
                "edges": edges,
            }),
            &|_| Ok(None),
            &Fake,
        )
    }

    fn codes(value: &Value) -> Vec<String> {
        value["issues"]
            .as_array()
            .unwrap()
            .iter()
            .map(|issue| issue["code"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn valid_graph_reports_no_issues_and_includes_compiled_digest() {
        let value = diagnose_inline(
            json!([
                {"id": "src", "plugin": {"id": "org.flowra.test.source", "version": "0.1.0"}, "config": {}},
                {"id": "map", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name"}}
            ]),
            json!([{"from": "src", "to": "map"}]),
        );
        assert_eq!(value["valid"], true, "{value}");
        assert!(value["issues"].as_array().unwrap().is_empty());
        assert_eq!(value["summary"]["nodes"], 2);
        assert_eq!(value["summary"]["edges"], 1);
        assert_eq!(value["plan"]["taskId"], "t07-diagnose");
        assert_eq!(value["plan"]["digest"].as_str().unwrap().len(), 64);
        assert_eq!(value["plan"]["nodes"][0]["kind"], "plugin");
        assert_eq!(
            value["plan"]["nodes"][0]["plugin"]["digest"],
            "a".repeat(64)
        );
    }

    #[test]
    fn cycle_is_reported_with_concrete_nodes_edges_and_fix() {
        let value = diagnose_inline(
            json!([
                {"id": "a", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name"}},
                {"id": "b", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name"}}
            ]),
            json!([{"from": "a", "to": "b"}, {"from": "b", "to": "a"}]),
        );
        assert_eq!(value["valid"], false);
        let issues = value["issues"].as_array().unwrap();
        let cycle = issues
            .iter()
            .find(|issue| issue["code"] == "cycle_detected")
            .expect("cycle issue");
        assert_eq!(cycle["nodeId"], "a");
        assert_eq!(cycle["cycle"], json!(["a", "b"]));
        assert_eq!(cycle["edgeIndexes"], json!([0, 1]));
        assert_eq!(cycle["port"], "edge");
        assert!(
            cycle["suggestion"]
                .as_str()
                .unwrap()
                .contains("删除回路中的一条连线")
        );
        assert!(cycle["message"].as_str().unwrap().contains("a → b → a"));
    }

    #[test]
    fn dangling_transform_and_missing_plugin_are_both_reported() {
        let value = diagnose_inline(
            json!([
                {"id": "lonely", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name"}},
                {"id": "ghost", "plugin": {"id": "org.flowra.custom.missing", "version": "9.9.9"}, "config": {}}
            ]),
            json!([]),
        );
        assert_eq!(value["valid"], false);
        let issues = value["issues"].as_array().unwrap();
        let missing = issues
            .iter()
            .find(|issue| issue["code"] == "missing_input")
            .expect("missing input issue");
        assert_eq!(missing["nodeId"], "lonely");
        assert_eq!(missing["nodeIndex"], 0);
        assert_eq!(missing["port"], "in");
        assert!(
            missing["suggestion"]
                .as_str()
                .unwrap()
                .contains("连一条输入")
        );
        let plugin = issues
            .iter()
            .find(|issue| issue["code"] == "plugin_not_found")
            .expect("missing plugin issue");
        assert_eq!(plugin["nodeId"], "ghost");
        assert_eq!(plugin["path"], "/nodes/1/plugin");
        assert!(plugin["message"].as_str().unwrap().contains("9.9.9"));
        assert!(
            plugin["suggestion"]
                .as_str()
                .unwrap()
                .contains("安装并启用")
        );
    }

    #[test]
    fn direction_errors_point_at_the_edge_endpoint_and_port() {
        let value = diagnose_inline(
            json!([
                {"id": "src", "plugin": {"id": "org.flowra.test.source", "version": "0.1.0"}, "config": {}},
                {"id": "map", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name"}},
                {"id": "out", "plugin": {"id": "org.flowra.test.sink", "version": "0.1.0"}, "config": {}}
            ]),
            json!([
                {"from": "map", "to": "src"},
                {"from": "out", "to": "map"}
            ]),
        );
        assert_eq!(value["valid"], false);
        let issues = value["issues"].as_array().unwrap();
        let into_source = issues
            .iter()
            .find(|issue| issue["path"] == "/edges/0/to")
            .expect("source input direction error");
        assert_eq!(into_source["code"], "invalid_edge");
        assert_eq!(into_source["nodeId"], "src");
        assert_eq!(into_source["port"], "in");
        assert_eq!(into_source["edge"], json!({"from": "map", "to": "src"}));
        let from_sink = issues
            .iter()
            .find(|issue| issue["path"] == "/edges/1/from")
            .expect("sink output direction error");
        assert_eq!(from_sink["code"], "invalid_edge");
        assert_eq!(from_sink["nodeId"], "out");
        assert_eq!(from_sink["port"], "out");
        // The sink itself is still a publish blocker and is named.
        assert!(issues.iter().any(|issue| {
            issue["code"] == "unsupported_plugin_kind" && issue["nodeId"] == "out"
        }));
    }

    #[test]
    fn config_field_errors_are_located_and_suggest_fixes() {
        let value = diagnose_inline(
            json!([
                {"id": "src", "plugin": {"id": "org.flowra.test.source", "version": "0.1.0"}, "config": {}},
                {"id": "map", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"output": "clean"}},
                {"id": "other", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name", "bogus": 1}}
            ]),
            json!([{"from": "src", "to": "map"}, {"from": "src", "to": "other"}]),
        );
        assert_eq!(value["valid"], false);
        let issues = value["issues"].as_array().unwrap();
        let required = issues
            .iter()
            .find(|issue| issue["code"] == "required_field")
            .expect("required field issue");
        assert_eq!(required["path"], "/nodes/1/config/column");
        assert_eq!(required["nodeId"], "map");
        assert_eq!(required["field"], "column");
        assert_eq!(required["port"], "config");
        assert!(
            required["suggestion"]
                .as_str()
                .unwrap()
                .contains("右侧面板")
        );
        let unknown = issues
            .iter()
            .find(|issue| issue["code"] == "unknown_field")
            .expect("unknown field issue");
        assert_eq!(unknown["field"], "bogus");
        assert_eq!(unknown["path"], "/nodes/2/config/bogus");
    }

    #[test]
    fn unknown_and_duplicate_edges_are_reported_without_dropping_the_draft() {
        let value = diagnose_inline(
            json!([
                {"id": "src", "plugin": {"id": "org.flowra.test.source", "version": "0.1.0"}, "config": {}},
                {"id": "map", "plugin": {"id": "org.flowra.test.transform", "version": "0.1.0"}, "config": {"column": "name"}}
            ]),
            json!([
                {"from": "src", "to": "map"},
                {"from": "src", "to": "map"},
                {"from": "ghost", "to": "map"},
                {"from": "map", "to": "ghost"}
            ]),
        );
        assert_eq!(value["valid"], false);
        let issues = value["issues"].as_array().unwrap();
        assert!(
            issues
                .iter()
                .any(|issue| issue["code"] == "duplicate_edge" && issue["path"] == "/edges/1")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue["code"] == "unknown_node" && issue["path"] == "/edges/2/from")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue["code"] == "unknown_node" && issue["path"] == "/edges/3/to")
        );
        let too_many = issues
            .iter()
            .find(|issue| issue["code"] == "too_many_inputs")
            .expect("duplicate incoming edges");
        assert_eq!(too_many["nodeId"], "map");
        assert_eq!(too_many["port"], "in");
    }

    #[test]
    fn sink_is_a_publish_blocker_with_explicit_scope_note() {
        let value = diagnose_inline(
            json!([
                {"id": "src", "plugin": {"id": "org.flowra.test.source", "version": "0.1.0"}, "config": {}},
                {"id": "out", "plugin": {"id": "org.flowra.test.sink", "version": "0.1.0"}, "config": {}}
            ]),
            json!([{"from": "src", "to": "out"}]),
        );
        assert_eq!(value["valid"], false);
        let issues = value["issues"].as_array().unwrap();
        assert_eq!(issues.len(), 1, "{value}");
        assert_eq!(issues[0]["code"], "unsupported_plugin_kind");
        assert_eq!(issues[0]["nodeId"], "out");
        assert!(
            issues[0]["suggestion"]
                .as_str()
                .unwrap()
                .contains("T24/T29")
        );
        assert!(
            issues[0]["suggestion"]
                .as_str()
                .unwrap()
                .contains("目标端零写入")
        );
    }

    #[test]
    fn disabled_plugin_and_empty_plan_are_diagnosed() {
        let empty = diagnose_inline(json!([]), json!([]));
        assert_eq!(empty["valid"], false);
        assert_eq!(codes(&empty), vec!["empty_plan"]);

        let disabled = diagnose_inline(
            json!([
                {"id": "src", "plugin": {"id": "org.flowra.test.source", "version": "0.1.0"}, "config": {}},
                {"id": "old", "plugin": {"id": "org.flowra.test.disabled", "version": "0.1.0"}, "config": {"column": "name"}}
            ]),
            json!([{"from": "src", "to": "old"}]),
        );
        assert_eq!(codes(&disabled), vec!["plugin_disabled"]);
        let disabled_issue = &disabled["issues"][0];
        assert_eq!(disabled_issue["nodeId"], "old");
        assert!(
            disabled_issue["suggestion"]
                .as_str()
                .unwrap()
                .contains("启用")
        );
    }

    #[test]
    fn request_shape_errors_become_one_located_issue() {
        let missing_draft = diagnose(&json!({"draftId": "absent"}), &|_| Ok(None), &Fake);
        assert_eq!(missing_draft["valid"], false);
        assert_eq!(codes(&missing_draft), vec!["draft_not_found"]);
        assert_eq!(missing_draft["issues"][0]["path"], "/draftId");
        assert!(
            missing_draft["issues"][0]["suggestion"]
                .as_str()
                .unwrap()
                .contains("草稿")
        );
    }
}
