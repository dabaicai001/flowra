//! T10 read-only responsibility catalogue for plugin families.
//!
//! This module contains only static documentation derived from the checked-in
//! manifests and connector contracts. It never loads or executes plugin code.
//! The live installation state, digests, Worker registration and object
//! references are joined by the management layer from the shared plugin
//! catalogue and scheduling/management stores.

use crate::plugin::PluginRecord;
use serde_json::{Map, Value, json};

pub(crate) struct KnownPlugin {
    pub id: &'static str,
    pub version: &'static str,
    pub name: &'static str,
    pub kind: &'static str,
    pub category: &'static str,
    pub family: &'static str,
    pub capability: &'static str,
    pub capability_label: &'static str,
    pub direction: &'static str,
    pub inputs: &'static [&'static str],
    pub outputs: &'static [&'static str],
    pub formats: &'static [&'static str],
    pub event_semantics: &'static str,
    pub delivery: &'static str,
    pub output_level: Option<&'static str>,
    pub boundary: &'static str,
    pub package: &'static str,
    pub execution: &'static str,
    pub operations: &'static [&'static str],
    pub permissions: &'static [&'static str],
    pub sdk_version: u32,
    pub production_eligible: bool,
    pub deprecated: bool,
    pub replacement: Option<&'static str>,
    pub replacement_note: Option<&'static str>,
    pub requires_native_policy: bool,
}

pub(crate) struct CapabilityGroup {
    pub capability: &'static str,
    pub label: &'static str,
    pub description: &'static str,
}

pub(crate) struct Family {
    pub id: &'static str,
    pub name: &'static str,
    pub summary: &'static str,
    pub boundary: &'static str,
    pub policy: &'static str,
    pub groups: &'static [CapabilityGroup],
}

pub(crate) const FAMILIES: &[Family] = &[
    Family {
        id: "kafka",
        name: "Kafka 变更流",
        summary: "同一 Kafka 连接器按读写能力聚合：读取 Kafka 暂存批次、把数据库变更写成 Kafka 事件、消费 Kafka 后按键镜像到专用数据库表。三种能力不可互相替代。",
        boundary: "事件写 Kafka 与消费后写数据库是两种不同能力：前者由 org.flowra.kafka.sink 把数据库变更发送到 Kafka；后者由 org.flowra.kafka.mirror 读取 Kafka 的 Flowra JSON 批次并写 MySQL/PostgreSQL 专用镜像表。",
        policy: "旧 Kafka 镜像任务保留固定版本与摘要；新任务必须按读写方向显式选择插件，不能用镜像表替代事件输出，也不能用事件输出替代镜像。",
        groups: &[
            CapabilityGroup {
                capability: "read",
                label: "读取 Kafka（暂存批次）",
                description: "按显式 offset 读取单个主题/分区并写入共享批次；不是数据库源，不推进消费组位点。",
            },
            CapabilityGroup {
                capability: "write_events",
                label: "写入 Kafka（数据库变更 → 事件）",
                description: "把 MySQL/PostgreSQL 变更编码成 Flowra、Canal 或 Debezium JSON 事件；至少一次，不是数据库目标表写入。",
            },
            CapabilityGroup {
                capability: "mirror",
                label: "消费 Kafka 后写数据库（专用镜像表）",
                description: "消费 Kafka Flowra JSON 批次并按主键合并为每键最新值，写入 MySQL/PostgreSQL 专用镜像表；不是事件写 Kafka，也不是通用 Sink。",
            },
        ],
    },
    Family {
        id: "mysql",
        name: "MySQL 8 数据库连接器",
        summary: "MySQL 源连接器读取快照与 binlog，目标连接器以幂等账本和事务栅栏批量写入。历史 Python 源/目标保留为迁移说明，生产路径不再启用。",
        boundary: "源与目标成对使用 Rust 原生连接器；旧 Python 同步的已发布作业固定原版本与摘要，可继续解析，但不得作为新任务或生产回退路径。",
        policy: "旧 MySQL 同步（org.flowra.mysql.snapshot@0.3.0、org.flowra.mysql.sink@0.2.0）不静默升级；新同步使用 org.flowra.mysql.source@1.3.1 与 org.flowra.mysql.sink@1.3.0。升级必须新建任务并显式固定新版本，旧任务与目标账本保持原样。",
        groups: &[
            CapabilityGroup {
                capability: "source",
                label: "读取 MySQL（源）",
                description: "Rust 源读取一致快照与 binlog 事务并写入共享对象；历史 Python 快照仅保留旧任务兼容与迁移提示。",
            },
            CapabilityGroup {
                capability: "sink",
                label: "写入 MySQL（目标）",
                description: "Rust 目标以共享批次幂等写入、同事务账本、结构门禁和重代次栅栏；历史 Python 目标仅保留旧任务兼容与迁移提示。",
            },
        ],
    },
    Family {
        id: "postgres",
        name: "PostgreSQL 连接器",
        summary: "PostgreSQL 来源分为按显式序号读取普通表/有序 feed 与单表触发器 CDC；两者捕获机制与预检不同，不能互换。",
        boundary: "普通分区读取不是 CDC；触发器 CDC 需要预置专用 schema 与权限，并搭配事件输出目标。",
        policy: "按来源表结构与捕获需求选择；已发布同步固定原版本与摘要，切换来源需要新任务与显式版本选择。",
        groups: &[
            CapabilityGroup {
                capability: "source",
                label: "读取 PostgreSQL（显式序号）",
                description: "按显式序号读取有序事件/变更页，用于明确起点与共享批次；不是触发器 CDC。",
            },
            CapabilityGroup {
                capability: "cdc",
                label: "捕获 PostgreSQL 触发器 CDC",
                description: "单表触发器 CDC，使用共享页与持久化序号，搭配事件输出目标；需要预置触发器对象。",
            },
        ],
    },
    Family {
        id: "doris",
        name: "Doris 输出",
        summary: "按共享批次句柄向独立 Doris 日志表写入，结果不明时停止确认。",
        boundary: "仅独立作业，未接入托管同步；不是通用数据库目标表写入，也不包含自动确认与回收。",
        policy: "保留旧任务固定版本；不把 Doris 批次输出宣称为通用 Sink 或托管同步目标。",
        groups: &[CapabilityGroup {
            capability: "sink",
            label: "写入 Doris 日志表",
            description: "按共享句柄批量写入独立日志表；至少一次，结果不明停止确认。",
        }],
    },
    Family {
        id: "stream",
        name: "流计算",
        summary: "常驻流作业入口与有界预览算子分别交付：前者处理共享检查点与输出确认，后者只在单次预览中计算。",
        boundary: "org.flowra.stream.sum 仅用于单次有界预览，缺少跨预览状态、常驻会话与检查点；不能替代 org.flowra.stream.worker 的常驻流作业。",
        policy: "已发布流作业固定版本与摘要；预览算子与常驻流作业不互相替换，状态迁移与输出确认仍按既有流作业规则执行。",
        groups: &[
            CapabilityGroup {
                capability: "stream",
                label: "常驻流作业（共享检查点）",
                description: "按授权执行 SQL，分片状态与输出批次一起提交，支持连续运行、接管、扩缩容和排空。",
            },
            CapabilityGroup {
                capability: "transform",
                label: "有界预览算子",
                description: "按事件时间窗口/撤回做单次预览计算，预览结束时关闭窗口；不持久化状态。",
            },
        ],
    },
    Family {
        id: "examples",
        name: "示例插件",
        summary: "WASM 示例源与转换算子，用于验证 SDK、动态表单、预览和目录安装链路。",
        boundary: "示例插件不是生产连接器，不声明数据库或端到端交付保证。",
        policy: "同 ID 的 normalize@0.2.0 是 0.1.0 的后续版本；旧作业固定原版本与摘要，不自动升级。",
        groups: &[
            CapabilityGroup {
                capability: "source",
                label: "示例数据源",
                description: "确定性合成行，用于发现模式与分页读取验证。",
            },
            CapabilityGroup {
                capability: "transform",
                label: "示例转换算子",
                description: "对单批记录做纯计算；同 ID 多版本可用，按摘要固定。",
            },
        ],
    },
    Family {
        id: "examples-native",
        name: "Rust 原生示例",
        summary: "P01 原生运行时、资源隔离与性能验证示例，不作为生产连接器。",
        boundary: "原生示例仅用于运行时验收与故障模式验证；不写真实数据库，不声明生产交付保证。",
        policy: "仅作为运行时验证夹具保留；生产连接器应选择对应数据库/流连接器及其固定版本。",
        groups: &[
            CapabilityGroup {
                capability: "source",
                label: "原生示例源",
                description: "discover/read/snapshot 与运行时验收故障模式；仅示例。",
            },
            CapabilityGroup {
                capability: "sink",
                label: "原生示例目标",
                description: "apply/inspect/test/rebase 与故障模式；不写入真实目标。",
            },
        ],
    },
];

const KAFKA_SOURCE_OPS: &[&str] = &["discover", "read", "snapshot"];
const KAFKA_SINK_OPS: &[&str] = &["test", "inspect", "apply"];
const KAFKA_MIRROR_OPS: &[&str] = &["inspect", "apply"];
const MYSQL_SOURCE_OPS: &[&str] = &["discover", "read", "snapshot"];
const MYSQL_SINK_OPS: &[&str] = &["test", "inspect", "apply", "rebase"];
const PYTHON_SOURCE_OPS: &[&str] = &["discover", "read", "snapshot"];
const PYTHON_SINK_OPS: &[&str] = &["test", "inspect", "apply", "rebase"];
const STREAM_SUM_OPS: &[&str] = &["transform"];
const WARM_OPS: &[&str] = &["test", "inspect", "apply", "rebase"];

pub(crate) const KNOWN: &[KnownPlugin] = &[
    KnownPlugin {
        id: "org.flowra.kafka.source",
        version: "0.1.0",
        name: "Kafka 分区变更读取",
        kind: "source",
        category: "变更流",
        family: "kafka",
        capability: "read",
        capability_label: "读取 Kafka（暂存批次）",
        direction: "in",
        inputs: &["Kafka 主题/分区消息（按显式 offset）"],
        outputs: &["共享批次句柄（Flowra JSON v1）"],
        formats: &["Kafka 消息（Flowra JSON v1）→ 共享批次"],
        event_semantics: "按显式 offset 顺序读取单个主题/分区，消息写入共享批次；仅独立作业，未接入托管同步，不是常驻消费组，也不推进消费组位点。",
        delivery: "读取与暂存；不单独声明端到端交付等级",
        output_level: None,
        boundary: "读取 Kafka 并暂存，不等于把数据库变更写入 Kafka（Kafka CDC 批量写入），也不等于消费后按键写数据库镜像（按键镜像）。",
        package: "connectors/kafka-source-rust",
        execution: "native",
        operations: KAFKA_SOURCE_OPS,
        permissions: &["rust-source-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.kafka.sink",
        version: "0.1.0",
        name: "Kafka CDC 批量写入",
        kind: "sink",
        category: "变更流",
        family: "kafka",
        capability: "write_events",
        capability_label: "写入 Kafka（数据库变更 → 事件）",
        direction: "out",
        inputs: &["源连接器的共享变更批次（MySQL/PostgreSQL 变更事件）"],
        outputs: &["Kafka 事件消息（Flowra JSON / Canal JSON / Debezium JSON）"],
        formats: &["Flowra JSON v1（默认）", "Canal JSON", "Debezium JSON"],
        event_semantics: "把 MySQL/PostgreSQL 变更写成 Kafka 事件：快照为 r、新增/更新为 c/u、删除为 d；主键更新先发旧键 d 再发新键 c，两条事件 ID 不同；同一重试保持事件 ID、顺序与镜像稳定。",
        delivery: "至少一次；Kafka 已确认但共享账本未确认时可重复，下游必须按事件 ID 去重，不能声明端到端精确一次",
        output_level: Some("at_least_once"),
        boundary: "事件写 Kafka，消息离开 Flowra 后不可撤回或校准；与“消费 Kafka 后写数据库”（org.flowra.kafka.mirror）不是同一能力，也不是通用数据库 Sink（T29 范围）。",
        package: "connectors/kafka-sink-rust",
        execution: "native",
        operations: KAFKA_SINK_OPS,
        permissions: &["rust-sink-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: Some(
            "不得用按键镜像 org.flowra.kafka.mirror 替代事件写入；新任务显式按方向选择。",
        ),
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.kafka.mirror",
        version: "0.1.0",
        name: "Kafka → MySQL / PostgreSQL 按键镜像",
        kind: "sink",
        category: "变更流",
        family: "kafka",
        capability: "mirror",
        capability_label: "消费 Kafka 后写数据库（专用镜像表）",
        direction: "out",
        inputs: &["Kafka 读取插件产出的 Flowra JSON v1 共享批次句柄"],
        outputs: &["MySQL/PostgreSQL 专用镜像表 + 镜像游标"],
        formats: &["仅 Flowra JSON v1（不直接消费 Canal/Debezium）"],
        event_semantics: "独立批次作业：消费 Kafka source 的共享批次，批内按主键合并为每键最新状态后写入专用镜像表；只保留最新值，不是完整审计日志，不走托管同步栅栏。",
        delivery: "至少一次；按 Flowra 事件 ID 与批次游标幂等，镜像只保留最新键值",
        output_level: Some("at_least_once"),
        boundary: "这是“消费 Kafka 后写数据库”，不是“事件写 Kafka”；不是任意业务表逐行复制，不能替代 org.flowra.kafka.sink，也不是通用数据库目标。",
        package: "connectors/kafka-mirror-rust",
        execution: "native",
        operations: KAFKA_MIRROR_OPS,
        permissions: &["rust-sink-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: Some(
            "旧镜像任务保持固定版本与摘要；不得以事件输出目标替代镜像，也不得把镜像表当作事件源。",
        ),
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.mysql.source",
        version: "1.3.1",
        name: "MySQL 8 Rust 源连接器",
        kind: "source",
        category: "数据库",
        family: "mysql",
        capability: "source",
        capability_label: "读取 MySQL（Rust 源）",
        direction: "in",
        inputs: &["MySQL 8.0 源表（ROW/FULL 行元数据、CRC32、binlog 保留期与源权限）"],
        outputs: &["共享快照/日志对象与 32 位句柄"],
        formats: &["MySQL 行镜像 + binlog 事务批次（共享对象）"],
        event_semantics: "原生快照与 binlog 逐事务重组，保留事务边界、位点、GTID 与变更前后镜像；DDL、日志断档与压缩事务显式失败。",
        delivery: "源读取与暂存；端到端交付等级由目标/任务决定（托管 Rust 目标声明单表批次精确一次）",
        output_level: None,
        boundary: "只读源，不写目标；新任务使用此 Rust 源与 org.flowra.mysql.sink@1.3.0 成对运行，历史 Python 快照不静默替换。",
        package: "connectors/mysql-source-rust",
        execution: "native",
        operations: MYSQL_SOURCE_OPS,
        permissions: &["rust-source-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: Some("org.flowra.mysql.snapshot@0.3.0"),
        replacement_note: Some(
            "替代历史 Python 快照用于新任务；新 ID 不同，旧任务不静默升级，必须在新建任务中显式选择。",
        ),
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.mysql.sink",
        version: "1.3.0",
        name: "MySQL 8 Rust 幂等批写",
        kind: "sink",
        category: "数据库",
        family: "mysql",
        capability: "sink",
        capability_label: "写入 MySQL（Rust 目标）",
        direction: "out",
        inputs: &["源连接器共享批次句柄"],
        outputs: &["MySQL 目标表 + 同事务幂等账本、结构契约与写入栅栏"],
        formats: &["Flowra 共享批次（快照块/日志变更）"],
        event_semantics: "按源事务应用增删改；同事务写幂等账本，重复句柄返回 alreadyApplied，旧句柄/乱序分支/危险 DDL 显式拒绝；校准 rebase 需显式确认。",
        delivery: "端到端精确一次（声明的单表批次范围，需 Rust 配对源与 Worker 同步栅栏）",
        output_level: Some("end_to_end_exactly_once"),
        boundary: "必须与 Rust 源和同步控制器配对；历史 Python 目标仅保留旧任务兼容，不作为新任务或生产回退路径。",
        package: "connectors/mysql-sink-rust",
        execution: "native",
        operations: MYSQL_SINK_OPS,
        permissions: &["rust-sink-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: Some("org.flowra.mysql.sink@0.2.0"),
        replacement_note: Some(
            "同 ID 下 1.3.0 替代历史 0.2.0 用于新任务；旧作业保持原摘要，必须在新建任务中显式选新版本。",
        ),
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.mysql.snapshot",
        version: "0.3.0",
        name: "MySQL 一致快照",
        kind: "source",
        category: "数据库",
        family: "mysql",
        capability: "source",
        capability_label: "读取 MySQL（历史 Python 源）",
        direction: "in",
        inputs: &["MySQL 8.0 源表（FULL 行元数据、CRC32）"],
        outputs: &["本地快照/日志文件与同步句柄（历史原型）"],
        formats: &["历史受信 Python 进程 JSON 信封（本地 SQLite/文件暂存）"],
        event_semantics: "F10–F13 本地开发原型的快照与增量批；使用本地 SQLite/文件暂存与 Python 进程，不属于生产路径。",
        delivery: "仅历史本地开发原型；不声明生产交付，生产模式拒绝",
        output_level: None,
        boundary: "仅本地开发/F10–F13 历史原型，不得作为新任务、生产回退或生产验收路径；由 org.flowra.mysql.source@1.3.1 替代。",
        package: "connectors/mysql-source",
        execution: "python",
        operations: PYTHON_SOURCE_OPS,
        permissions: &["python-source-v1"],
        sdk_version: 1,
        production_eligible: false,
        deprecated: true,
        replacement: Some("org.flowra.mysql.source@1.3.1"),
        replacement_note: Some(
            "不静默升级旧同步：保留旧 ID/版本/摘要供审计和本地历史解析；生产环境不得再启动旧包，迁移须新建任务并显式固定 Rust 源与目标。",
        ),
        requires_native_policy: false,
    },
    KnownPlugin {
        id: "org.flowra.mysql.sink",
        version: "0.2.0",
        name: "MySQL 幂等批写",
        kind: "sink",
        category: "数据库",
        family: "mysql",
        capability: "sink",
        capability_label: "写入 MySQL（历史 Python 目标）",
        direction: "out",
        inputs: &["历史 Python 源暂存批次"],
        outputs: &["MySQL 目标表 + 同事务账本（历史原型）"],
        formats: &["历史受信 Python 进程 JSON 信封（本地 SQLite/文件暂存）"],
        event_semantics: "F10–F13 本地开发原型的单表幂等批写；依赖本地 SQLite/文件与 Python 进程，不属于生产路径。",
        delivery: "清单声明 end_to_end_exactly_once，但仅限历史本地开发原型；不是生产保证",
        output_level: Some("end_to_end_exactly_once"),
        boundary: "仅历史本地原型；不得作为新任务、生产回退或生产验收路径；由 org.flowra.mysql.sink@1.3.0 替代。",
        package: "connectors/mysql-sink",
        execution: "python",
        operations: PYTHON_SINK_OPS,
        permissions: &["python-sink-v1"],
        sdk_version: 1,
        production_eligible: false,
        deprecated: true,
        replacement: Some("org.flowra.mysql.sink@1.3.0"),
        replacement_note: Some(
            "旧同步保持已发布版本与摘要；新任务使用 1.3.0，需重新固定摘要并核对目标账本/栅栏。",
        ),
        requires_native_policy: false,
    },
    KnownPlugin {
        id: "org.flowra.postgres.source",
        version: "0.1.0",
        name: "Postgres 分区变更读取",
        kind: "source",
        category: "变更流",
        family: "postgres",
        capability: "source",
        capability_label: "读取 PostgreSQL（显式序号）",
        direction: "in",
        inputs: &["PostgreSQL 有序事件/变更页（按显式序号）"],
        outputs: &["共享批次（有限批次）与显式序号"],
        formats: &["Flowra JSON 事件行 → 共享批次"],
        event_semantics: "按显式序号读取有序 feed 页并写入共享 PostgreSQL 批次；仅独立作业，未接入托管同步，不推进触发器序号。",
        delivery: "读取与暂存；不单独声明端到端交付等级",
        output_level: None,
        boundary: "普通表/有序 feed 读取，不等同触发器 CDC；两者捕获机制、权限和预检不同。",
        package: "connectors/postgres-source-rust",
        execution: "native",
        operations: KAFKA_SOURCE_OPS,
        permissions: &["rust-source-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.postgres.cdc",
        version: "0.1.0",
        name: "PostgreSQL 托管变更流",
        kind: "source",
        category: "变更流",
        family: "postgres",
        capability: "cdc",
        capability_label: "捕获 PostgreSQL 触发器 CDC",
        direction: "in",
        inputs: &["PostgreSQL 源表的触发器 CDC 变更（需预置专用 schema）"],
        outputs: &["共享 CDC 页、持久化序号与预检代次"],
        formats: &["触发器 CDC 页 + 持久化序号（Flowra JSON）"],
        event_semantics: "单表触发器 CDC，使用共享页与持久化序号；托管同步中与事件输出目标配对，快照/增量边界由预检与共同进度确定。",
        delivery: "源捕获与暂存；事件输出端由目标声明至少一次，不声明跨目标精确一次",
        output_level: None,
        boundary: "需要预置触发器 schema、维护权限与事件输出目标；不是普通表分区读取，不能与 org.flowra.postgres.source 混用。",
        package: "connectors/postgres-cdc-rust",
        execution: "native",
        operations: &["discover", "snapshot"],
        permissions: &["rust-source-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.doris.sink",
        version: "0.1.0",
        name: "Doris 变更日志写入",
        kind: "sink",
        category: "变更流",
        family: "doris",
        capability: "sink",
        capability_label: "写入 Doris 日志表",
        direction: "out",
        inputs: &["共享批次句柄"],
        outputs: &["Doris 独立日志表"],
        formats: &["Flowra 共享批次（日志表）"],
        event_semantics: "按共享句柄向独立 Doris 日志表批量写入；仅独立作业，未接入托管同步。",
        delivery: "至少一次；结果未知时停止确认，不自动确认或回收",
        output_level: Some("at_least_once"),
        boundary: "不是通用数据库目标表写入，也不包含自动确认与回收；输出确认由独立维护流程按严格规则执行。",
        package: "connectors/doris-sink-rust",
        execution: "native",
        operations: &["apply", "inspect"],
        permissions: &["rust-sink-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.stream.worker",
        version: "0.1.1",
        name: "流式计算与共享检查点",
        kind: "source",
        category: "变更流",
        family: "stream",
        capability: "stream",
        capability_label: "常驻流作业（共享检查点）",
        direction: "in",
        inputs: &["授权的 Kafka/PostgreSQL 等变更流（snapshotId 绑定共享流名）"],
        outputs: &["共享状态、输出批次与流检查点（由独立输出/确认流程消费）"],
        formats: &["Flowra 流输入信封 + 水位/变更事件"],
        event_semantics: "常驻流式计算：按授权执行 SQL，分片状态与输出批次一起提交；快照操作按会话处理 run/continuous-v1/standby/status/rescale/drain/resume/abort/rollback。",
        delivery: "至少一次；输出确认与回收由独立治理规则执行，不声明端到端精确一次",
        output_level: None,
        boundary: "type=source 但属于流作业入口，不是数据库连接器；不能当作普通源接入同步向导，也不与预览算子 org.flowra.stream.sum 互换。",
        package: "connectors/stream-worker-rust",
        execution: "native",
        operations: &["snapshot"],
        permissions: &["rust-source-v1"],
        sdk_version: 1,
        production_eligible: true,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.stream.sum",
        version: "0.1.0",
        name: "事件时间聚合",
        kind: "transform",
        category: "流计算",
        family: "stream",
        capability: "transform",
        capability_label: "有界预览算子",
        direction: "in-out",
        inputs: &["变更事件 before/after、分区水位与空闲标记"],
        outputs: &["撤回对或分组求和窗口结果；迟到变更标记"],
        formats: &["JSON records（变更事件信封）"],
        event_semantics: "按键撤回和求和；changes 模式输出 before/after 撤回对，窗口模式输出分组和；仅单次有界预览，预览结束关闭剩余窗口。",
        delivery: "不适用（纯计算预览算子，无端到端交付承诺）",
        output_level: None,
        boundary: "缺少跨预览状态、常驻会话、检查点和恢复接线，不能宣称生产常驻聚合；内置流算子见 resources list operator。",
        package: "connectors/stream-sum",
        execution: "wasm",
        operations: STREAM_SUM_OPS,
        permissions: &[],
        sdk_version: 1,
        production_eligible: false,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: false,
    },
    KnownPlugin {
        id: "org.flowra.example.normalize",
        version: "0.1.0",
        name: "规范字段",
        kind: "transform",
        category: "数据清洗",
        family: "examples",
        capability: "transform",
        capability_label: "示例转换算子",
        direction: "in-out",
        inputs: &["1 路记录流（column-select 指定字段）"],
        outputs: &["写入 clean 输出字段的记录流"],
        formats: &["JSON records（append）"],
        event_semantics: "去掉所选字段首尾空白；单批最多 1024 条，纯函数、无状态、无跨批持久化。",
        delivery: "不适用（纯计算）",
        output_level: None,
        boundary: "示例/模板，不是生产连接器；旧作业固定 0.1.0 摘要，不自动升级到 0.2.0。",
        package: "examples/plugins/normalize",
        execution: "wasm",
        operations: &["transform"],
        permissions: &[],
        sdk_version: 1,
        production_eligible: false,
        deprecated: false,
        replacement: None,
        replacement_note: Some(
            "同 ID 新版本 0.2.0 可显式选择；不会静默替换已发布任务（org.flowra.example.normalize@0.2.0）。",
        ),
        requires_native_policy: false,
    },
    KnownPlugin {
        id: "org.flowra.example.normalize",
        version: "0.2.0",
        name: "规范字段",
        kind: "transform",
        category: "数据清洗",
        family: "examples",
        capability: "transform",
        capability_label: "示例转换算子",
        direction: "in-out",
        inputs: &["1 路记录流（column-select 指定字段）"],
        outputs: &["写入 clean 输出字段的记录流"],
        formats: &["JSON records（append）"],
        event_semantics: "去掉首尾空白并将连续空白合并为一个空格，写入输出字段；单批最多 1024 条，纯函数、无状态。",
        delivery: "不适用（纯计算）",
        output_level: None,
        boundary: "示例/模板；与 0.1.0 同 ID 不同版本，按摘要固定，旧任务不自动升级。",
        package: "examples/plugins/normalize-v2",
        execution: "wasm",
        operations: &["transform"],
        permissions: &[],
        sdk_version: 1,
        production_eligible: false,
        deprecated: false,
        replacement: Some("org.flowra.example.normalize@0.1.0"),
        replacement_note: Some("0.2.0 为同 ID 后续版本；新任务可显式选 0.2.0，旧任务保持 0.1.0。"),
        requires_native_policy: false,
    },
    KnownPlugin {
        id: "org.flowra.example.synthetic",
        version: "0.1.0",
        name: "合成行数据源",
        kind: "source",
        category: "示例数据",
        family: "examples",
        capability: "source",
        capability_label: "示例数据源",
        direction: "in",
        inputs: &["无（按 count/prefix 配置生成）"],
        outputs: &["id/name 确定性合成行与分页游标"],
        formats: &["JSON records（discover/read）"],
        event_semantics: "按配置生成确定性合成行，discover 返回 id/name 模式，read 分页返回；用于验证 SDK 与预览。",
        delivery: "不适用（示例数据源）",
        output_level: None,
        boundary: "示例数据源，不连接外部系统，不声明生产交付或真实数据保证。",
        package: "examples/plugins/synthetic-source",
        execution: "wasm",
        operations: &["discover", "read"],
        permissions: &[],
        sdk_version: 1,
        production_eligible: false,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: false,
    },
    KnownPlugin {
        id: "org.flowra.example.native-source",
        version: "0.1.0",
        name: "Rust 原生示例源",
        kind: "source",
        category: "示例数据",
        family: "examples-native",
        capability: "source",
        capability_label: "原生示例源",
        direction: "in",
        inputs: &["原生运行时测试输入配置"],
        outputs: &["原生 discover/read/snapshot 结果（示例）"],
        formats: &["native-v1 长度前缀 JSON 帧"],
        event_semantics: "常驻 Rust 原生进程示例：discover/read/snapshot 与故障模式，用于 P01 运行时、资源隔离与性能验收。",
        delivery: "示例/验收；不声明生产交付保证",
        output_level: None,
        boundary: "仅示例与 P01 运行时验证，不是生产连接器，不声明真实源/目标保证。",
        package: "examples/plugins/native-source",
        execution: "native",
        operations: MYSQL_SOURCE_OPS,
        permissions: &["rust-source-v1"],
        sdk_version: 1,
        production_eligible: false,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
    KnownPlugin {
        id: "org.flowra.example.native-sink",
        version: "0.1.0",
        name: "Rust 原生示例目标端",
        kind: "sink",
        category: "示例数据",
        family: "examples-native",
        capability: "sink",
        capability_label: "原生示例目标",
        direction: "out",
        inputs: &["批次句柄与原生测试配置"],
        outputs: &["native-v1 示例结果（不写真实目标）"],
        formats: &["native-v1 长度前缀 JSON 帧"],
        event_semantics: "常驻 Rust 原生进程示例目标：apply/inspect/test/rebase 与运行时验收故障模式；不写入真实目标，只声明至少一次。",
        delivery: "至少一次（仅示例声明；不写真实目标）",
        output_level: Some("at_least_once"),
        boundary: "仅示例与 P01 运行时验收，不写真实目标，不作为生产目标或生产回退路径。",
        package: "examples/plugins/native-sink",
        execution: "native",
        operations: WARM_OPS,
        permissions: &["rust-sink-v1"],
        sdk_version: 1,
        production_eligible: false,
        deprecated: false,
        replacement: None,
        replacement_note: None,
        requires_native_policy: true,
    },
];

pub(crate) fn known(id: &str, version: &str) -> Option<&'static KnownPlugin> {
    KNOWN
        .iter()
        .find(|plugin| plugin.id == id && plugin.version == version)
}

pub(crate) fn family(id: &str) -> Option<&'static Family> {
    FAMILIES.iter().find(|family| family.id == id)
}

fn family_json(id: &str) -> Value {
    match family(id) {
        Some(family) => json!({
            "id": family.id,
            "name": family.name,
            "summary": family.summary,
            "boundary": family.boundary,
            "policy": family.policy,
        }),
        None => {
            let name = dynamic_family_name(id);
            json!({
                "id": id,
                "name": name,
                "summary": "当前目录中已安装但未登记在内置职责目录的扩展插件；只显示清单与任务事实，不推断生产保证。",
                "boundary": "未登记职责元数据；不能据此声称交付等级、替代关系或生产就绪。",
                "policy": "旧任务固定原版本与摘要；如需标准化迁移，先核对插件清单与已发布任务，再新建任务显式选型。",
            })
        }
    }
}

pub(crate) fn dynamic_family_id(id: &str) -> String {
    // Keep the connector prefix in front of the final plugin segment, so
    // `org.flowra.test.t05-source` and `org.flowra.test.t05-sink` aggregate.
    match id.rsplit_once('.') {
        Some((prefix, _)) if !prefix.is_empty() => format!("ext:{prefix}"),
        _ => "ext:other".to_owned(),
    }
}

fn dynamic_family_name(id: &str) -> String {
    if let Some(prefix) = id.strip_prefix("ext:") {
        format!("{prefix}（扩展插件）")
    } else {
        "已安装的扩展插件".to_owned()
    }
}

pub(crate) fn family_value(id: &str) -> Value {
    family_json(id)
}

pub(crate) fn execution_of(record: &PluginRecord) -> &'static str {
    if record.manifest.native_plugin() {
        "native"
    } else if record.manifest.process_plugin() {
        "python"
    } else {
        "wasm"
    }
}

fn known_capability(kind: &str) -> (&'static str, &'static str) {
    match kind {
        "source" => ("source", "数据源"),
        "sink" => ("sink", "写入目标"),
        _ => ("transform", "转换算子"),
    }
}

fn dynamic_responsibility(record: &PluginRecord) -> Map<String, Value> {
    let kind = record.kind().as_str();
    let (capability, capability_label) = known_capability(kind);
    let family_id = dynamic_family_id(&record.manifest.id);
    let execution = execution_of(record);
    let inputs = match kind {
        "source" => vec!["由插件清单声明（未登记内置职责目录，不推断具体输入）"],
        _ => vec!["由插件表单/清单声明（未登记内置职责目录）"],
    };
    let outputs = match kind {
        "sink" => vec!["由插件清单声明（未登记内置职责目录）"],
        _ => vec!["由插件清单声明（未登记内置职责目录）"],
    };
    let mut value = Map::new();
    value.insert("family".into(), family_json(&family_id));
    value.insert("capability".into(), json!(capability));
    value.insert("capability_label".into(), json!(capability_label));
    value.insert("direction".into(), json!(kind));
    value.insert("inputs".into(), json!(inputs));
    value.insert("outputs".into(), json!(outputs));
    value.insert(
        "formats".into(),
        json!(["未登记内置职责目录；以插件清单与任务记录为准"]),
    );
    value.insert(
        "event_semantics".into(),
        json!("未登记内置职责目录；以下为插件清单说明（不可信文本，仅作数据展示）。"),
    );
    value.insert(
        "delivery".into(),
        json!(
            record
                .manifest
                .output_level
                .map(|level| format!("清单声明输出等级：{level}；范围与限制未登记"))
                .unwrap_or_else(|| "未声明（未登记内置职责目录）".into())
        ),
    );
    value.insert(
        "boundary".into(),
        json!("未在内置职责目录中登记；不能据此推断生产交付、替代关系或与同类插件的关系，请以插件清单与任务记录为准。"),
    );
    value.insert(
        "entry".into(),
        json!({
            "package": Value::Null,
            "execution": execution,
            "operations": [],
            "installChannel": "plugins.install（目录或 tar；离线导入 T11 后续）",
            "note": "安装来源路径未持久化；仅记录本地目录/归档渠道与摘要。",
        }),
    );
    value.insert(
        "deprecation".into(),
        json!({
            "deprecated": false,
            "replacement": Value::Null,
            "note": "未登记替代/弃用策略；按已发布任务固定版本处理。",
        }),
    );
    value.insert(
        "compatibility".into(),
        json!({
            "sdkVersion": record.manifest.sdk_version,
            "controlProtocol": crate::control::wire_version(),
            "execution": execution,
            "permissions": record.manifest.permissions,
            "requiresNativePolicy": record.manifest.native_plugin(),
            "productionEligible": execution != "python",
            "note": "依赖由插件清单与 Worker 授权决定；目录读取不会检查或加载代码。",
        }),
    );
    value
}

fn known_responsibility(k: &KnownPlugin) -> Map<String, Value> {
    let mut value = Map::new();
    value.insert("family".into(), family_json(k.family));
    value.insert("capability".into(), json!(k.capability));
    value.insert("capabilityLabel".into(), json!(k.capability_label));
    value.insert("direction".into(), json!(k.direction));
    value.insert("inputs".into(), json!(k.inputs));
    value.insert("outputs".into(), json!(k.outputs));
    value.insert("formats".into(), json!(k.formats));
    value.insert("eventSemantics".into(), json!(k.event_semantics));
    value.insert("delivery".into(), json!(k.delivery));
    value.insert("boundary".into(), json!(k.boundary));
    value.insert(
        "entry".into(),
        json!({
            "package": k.package,
            "execution": k.execution,
            "operations": k.operations,
            "permissions": k.permissions,
            "installChannel": "plugins.install（目录或 tar；离线导入 T11 后续）",
            "note": "仓库内置包路径仅作为入口说明；是否已安装以当前目录状态为准。",
        }),
    );
    value.insert(
        "deprecation".into(),
        json!({
            "deprecated": k.deprecated,
            "replacement": k.replacement,
            "note": k.replacement_note,
        }),
    );
    value.insert(
        "compatibility".into(),
        json!({
            "sdkVersion": k.sdk_version,
            "controlProtocol": crate::control::wire_version(),
            "execution": k.execution,
            "permissions": k.permissions,
            "requiresNativePolicy": k.requires_native_policy,
            "productionEligible": k.production_eligible,
            "note": if k.execution == "python" {
                "历史本地开发原型；生产模式拒绝，不得作为新任务或生产回退。"
            } else if k.requires_native_policy {
                "需要 Worker 原生策略授权固定摘要，并经 TLS/隔离环境运行；目录读取不检查授权或执行代码。"
            } else {
                "SDK v1 WASM 沙箱按需执行；目录读取不加载模块。"
            },
        }),
    );
    value
}

/// Add static/dynamic responsibility fields to a plugin summary. Read-only:
/// only manifest metadata and checked-in documentation are used.
pub(crate) fn decorate_summary(summary: &mut Value, record: &PluginRecord) {
    let fields = match known(&record.manifest.id, &record.manifest.version) {
        Some(k) => known_responsibility(k),
        None => dynamic_responsibility(record),
    };
    if let Some(object) = summary.as_object_mut() {
        for (key, value) in fields {
            object.insert(key, value);
        }
        match record.manifest.output_level {
            Some(level) => {
                object.insert("outputLevel".into(), json!(level));
            }
            None => {
                object.remove("outputLevel");
            }
        }
    }
}

/// Build a responsibility-only entry for a known package that is not
/// installed. No digest, enabled flag or installed timestamp is invented.
pub(crate) fn known_entry(k: &KnownPlugin) -> Value {
    let mut value = Map::new();
    value.insert("id".into(), json!(k.id));
    value.insert("version".into(), json!(k.version));
    value.insert("name".into(), json!(k.name));
    value.insert("type".into(), json!(k.kind));
    value.insert("category".into(), json!(k.category));
    value.insert("description".into(), json!(k.boundary));
    value.insert("digest".into(), Value::Null);
    value.insert("sdkVersion".into(), json!(k.sdk_version));
    value.insert("permissions".into(), json!(k.permissions));
    value.insert(
        "placement".into(),
        json!(match k.kind {
            "source" => "connections",
            "sink" => "outputs",
            _ => "operators",
        }),
    );
    value.insert("enabled".into(), json!(false));
    value.insert("installedAtMs".into(), Value::Null);
    value.insert("known".into(), json!(true));
    value.insert("installed".into(), json!(false));
    value.insert("registered".into(), json!(false));
    value.insert("schedulable".into(), json!(false));
    value.insert("statusLabel".into(), json!("未安装"));
    value.insert("detailAvailable".into(), json!(false));
    value.insert(
        "runtime".into(),
        json!({
            "available": false,
            "state": "no_runtime_data",
            "owner": "T12",
            "note": "该版本尚未安装，不参与运行时清单；运行时已加载/实例化/受控进程只来自在线 Worker 在真实任务中的上报。",
        }),
    );
    value.insert(
        "runtimeBoundary".into(),
        json!({
            "available": false,
            "state": "no_runtime_data",
            "owner": "T12",
            "note": "该版本尚未安装，不参与运行时清单；运行时已加载/实例化/受控进程只来自在线 Worker 在真实任务中的上报。",
        }),
    );
    let fields = known_responsibility(k);
    for (key, field) in fields {
        value.insert(key, field);
    }
    value.insert("outputLevel".into(), json!(k.output_level));
    Value::Object(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    #[test]
    fn responsibility_catalogue_covers_every_checked_in_package_manifest() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut packages = Vec::new();
        for base in ["connectors", "examples/plugins"] {
            for entry in fs::read_dir(root.join(base)).unwrap() {
                let path = entry.unwrap().path();
                if path.join("plugin.toml").is_file() {
                    packages.push(path);
                }
            }
        }
        packages.sort();
        assert_eq!(packages.len(), KNOWN.len());
        for package in packages {
            let relative = package
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let known = KNOWN
                .iter()
                .find(|known| known.package == relative)
                .unwrap_or_else(|| {
                    panic!("manifest {relative} is absent from the responsibility catalogue")
                });
            let manifest = fs::read_to_string(package.join("plugin.toml")).unwrap();
            for expected in [
                format!("id = \"{}\"", known.id),
                format!("name = \"{}\"", known.name),
                format!("version = \"{}\"", known.version),
                format!("type = \"{}\"", known.kind),
                format!("category = \"{}\"", known.category),
            ] {
                assert!(
                    manifest.contains(&expected),
                    "{relative} does not contain {expected:?}"
                );
            }
        }
    }

    #[test]
    fn kafka_read_write_and_mirror_are_distinct_aggregated_capabilities() {
        let kafka: Vec<&KnownPlugin> = KNOWN
            .iter()
            .filter(|known| known.family == "kafka")
            .collect();
        assert_eq!(kafka.len(), 3);
        let read = kafka
            .iter()
            .find(|known| known.id == "org.flowra.kafka.source")
            .unwrap();
        let write = kafka
            .iter()
            .find(|known| known.id == "org.flowra.kafka.sink")
            .unwrap();
        let mirror = kafka
            .iter()
            .find(|known| known.id == "org.flowra.kafka.mirror")
            .unwrap();
        assert_eq!(read.capability, "read");
        assert_eq!(write.capability, "write_events");
        assert_eq!(mirror.capability, "mirror");
        assert_eq!(write.output_level, Some("at_least_once"));
        assert_eq!(mirror.output_level, Some("at_least_once"));
        assert!(write.boundary.contains("org.flowra.kafka.mirror"));
        assert!(write.boundary.contains("不是同一能力"));
        assert!(mirror.boundary.contains("不是“事件写 Kafka”"));
        let family = family("kafka").unwrap();
        assert_eq!(family.groups.len(), 3);
        assert!(
            family
                .groups
                .iter()
                .map(|group| group.capability)
                .collect::<Vec<_>>()
                == vec!["read", "write_events", "mirror"]
        );
        assert!(family.boundary.contains("不同能力"));
    }

    #[test]
    fn mysql_legacy_versions_point_to_rust_replacements_without_silent_upgrade() {
        let legacy_source = known("org.flowra.mysql.snapshot", "0.3.0").unwrap();
        assert!(legacy_source.deprecated);
        assert!(!legacy_source.production_eligible);
        assert_eq!(legacy_source.execution, "python");
        assert_eq!(
            legacy_source.replacement,
            Some("org.flowra.mysql.source@1.3.1")
        );
        assert!(legacy_source.replacement_note.unwrap().contains("不静默"));
        let legacy_sink = known("org.flowra.mysql.sink", "0.2.0").unwrap();
        assert!(legacy_sink.deprecated);
        assert!(!legacy_sink.production_eligible);
        assert_eq!(legacy_sink.replacement, Some("org.flowra.mysql.sink@1.3.0"));
        let current_source = known("org.flowra.mysql.source", "1.3.1").unwrap();
        let current_sink = known("org.flowra.mysql.sink", "1.3.0").unwrap();
        assert!(current_source.production_eligible);
        assert!(current_sink.production_eligible);
        assert_eq!(current_sink.output_level, Some("end_to_end_exactly_once"));
        let family = family("mysql").unwrap();
        assert!(family.policy.contains("不静默升级"));
        assert!(family.policy.contains("新建任务"));
    }

    #[test]
    fn unknown_installed_family_is_not_given_invented_production_claims() {
        let id = dynamic_family_id("org.example.test-source");
        assert_eq!(id, "ext:org.example");
        let value = family_value(&id);
        assert_eq!(value["id"], id);
        assert!(value["boundary"].as_str().unwrap().contains("不能据此声称"));
        assert!(value["policy"].as_str().unwrap().contains("固定原版本"));
    }
}
