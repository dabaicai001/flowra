# K01 / K02 · 数据库变更写入 Kafka 与 Flowra JSON 按键镜像

**状态：连接器隔离与本地生产拓扑托管整链验证通过（含 Studio 向导、JSON CLI 与按键镜像作业走查）；生产门禁、独立验收与发布授权未完成，不是生产就绪。**

分支 `codex/kafka-cdc-sink`（基线 `1b3afd2`）在已有 F16、F18 上增补：

- **K01**：MySQL / PostgreSQL 的变更写入 Kafka，支持 Flowra JSON、Canal JSON、Debezium JSON 三种消息格式；PostgreSQL 触发器源补齐托管分页与持久化序号。
- **K02**：独立 Rust sink 消费 Kafka 中 Flowra JSON 的共享批次，按批合并后写入 MySQL 或 PostgreSQL 的**专用镜像表**，消费位点与数据在同一目标事务提交。

验证分两层，均在本地隔离环境完成：

1. **连接器层**：插件由测试进程以 `native-v1` 帧直接驱动，覆盖 MySQL / PostgreSQL × 三种格式的六组组合、批量发送、账本故障重放与镜像对账。
2. **托管层**：1 Coordinator + 2 Workers 的生产拓扑（`production` 模式、TLS/mTLS 控制面与管理面、签名 `flowra.native.v1` 策略、cgroup v2、共享 PostgreSQL/RustFS）经 `syncs.*` 与 `jobs.submit` 驱动托管同步、PostgreSQL 触发器源和按键镜像；真实浏览器通过生产模式 Studio（HTTPS + 浏览器证书 mTLS）走完向导，JSON CLI 同步走查。

服务运行在单台 WSL2 宿主的隔离 Docker 网络中（Docker 网络命名空间模拟独立主机）。**没有**验证 Kafka 副本/ broker 故障、长期积压与长稳、资源耗尽、密钥轮换或生产性能，因此不改变 F16、0.2 候选 `5a1e1eb`、流式候选或发布结论。生产缺口由 [R31](p00.md) 继续跟踪。

[文档中心](README.md) · [开发排期](development-plan.md) · [R31](p00.md) · [插件契约](plugins.md) · [Studio 交互](studio.md) · [AI 覆盖](ai-coverage.json)

## 范围与入口

| 链路 / 环节 | 插件 | 版本 | 权限与输出级别 | 操作 |
| --- | --- | --- | --- | --- |
| MySQL → Kafka | 源沿用 `org.flowra.mysql.source`；目标 `org.flowra.kafka.sink`（二进制 `flowra-kafka-sink`） | 目标 `0.1.0` | `rust-sink-v1`，`at_least_once` | `test`、`inspect`、`apply` |
| PostgreSQL → Kafka | 源 `org.flowra.postgres.cdc`（二进制 `flowra-postgres-cdc`）；目标同上 | 源 `0.1.0` | `rust-source-v1` | 源 `discover`、`snapshot` |
| Kafka → MySQL / PostgreSQL 镜像 | 读沿用 `org.flowra.kafka.source`（`snapshot` 写入共享批次）；写 `org.flowra.kafka.mirror`（二进制 `flowra-kafka-mirror`） | 镜像 `0.1.0` | `rust-sink-v1`，`at_least_once` | 镜像 `inspect`、`apply` |

插件清单与表单在 `connectors/kafka-sink-rust`、`connectors/postgres-cdc-rust`、`connectors/kafka-mirror-rust`；预置表结构在 `ops/kafka-export.sql`、`ops/kafka-mirror-mysql.sql`、`ops/kafka-mirror-postgres.sql`。F16 的 Kafka 输入、Doris 输出与共享批次契约不变；新增的 Flowra JSON 输入解码只替换流作业中 Kafka 消息值的解析分支（见[边界](#边界与未验证项)）。

同步向导中，事件目标的 `sink.mappingMode` 为 `event-v1`，无目标表 DDL，也不允许覆盖校准（`calibratable` 返回 `event_rebase_unsupported`）。托管界面仍按单表单分区读取：源与目标必须属于同一同步任务、同一流标识，分页变更流只允许全量加增量。向导、`syncs.save`/`syncs.test` 与 `jobs.submit` 的对接见[插件](plugins.md)、[Studio](studio.md)、[AI](ai-cli.md)；这些接线已通过[托管整链与浏览器/CLI 走查](#托管整链与浏览器cli-走查2026-12-29production-拓扑release-构建)验证，独立验收仍待完成。

### 配置与部署

每个原生连接器只从 Worker 宿主配置的环境变量读取非机密路径：`FLOWRA_NATIVE_PROFILES`（别名 JSON）、`FLOWRA_VAULT`（加密密钥库）、`FLOWRA_VAULT_KEY_FILE`（密钥文件）。同一 profile 文件由各原生连接器共享：MySQL 连接器读取 `profiles`，本次新增连接器分别读取 `exports`、`feeds`、`mirrors`、`streams`；MySQL 连接器忽略其余段落，各段内部仍拒绝未知字段。地址、证书、数据库名与凭证引用写在 profile 中；凭证只以名称引用，真实值在密钥库内。镜像的 MySQL 目标在证书名称与连接地址不同时，可在该 `Database` 中额外填写 `server_name`（省略时按连接地址校验证书）。生产模式拒绝回环地址；Kafka、MySQL、PostgreSQL 均校验证书与主机名，Kafka 使用 mTLS。部署方式与既有 Rust 连接器相同（[部署手册](deployment.md)）：把对应二进制改名为 `plugin.bin`，与 `plugin.toml`、`schema.json` 组成独立目录，经 `plugins.install` 安装、核对摘要并授权后启用。

一次 MySQL → Kafka 的目标 profile（`exports.<别名>`）关键字段：

```json
{
  "stream": "orders",
  "batches": { "host": "10.0.0.10", "port": 5432, "database": "postgres", "ca": "/etc/flowra/ca.pem", "user_secret": "pgu", "password_secret": "pgp" },
  "endpoint": { "kind": "kafka", "brokers": ["10.0.0.11:9093"], "topic": "orders", "partition": 0,
                "ca": "/etc/flowra/ca.pem", "certificate": "/etc/flowra/client.crt", "key_secret": "client" },
  "mysql": { "state": { "backend": "postgres", "host": "10.0.0.10", "port": 5432, "database": "postgres",
                         "user_secret": "pgu", "password_secret": "pgp", "ca_cert": "/etc/flowra/ca.pem",
                         "migrate": false },
             "objects": { "endpoint": "https://10.0.0.13:9000", "region": "us-east-1", "bucket": "orders",
                          "extra_ca_cert": "/etc/flowra/ca.pem", "access_key_secret": "access", "secret_key_secret": "secret" } }
}
```

- `mysql` 段落表示目标是 `snapshot-log-v1` 契约，读取 MySQL 源写入共享对象存储的快照/日志批次；省略 `mysql` 时按 `ordered-feed-v1` 契约读取 PostgreSQL 触发器的共享页。两者按 profile 结构区分，不靠声明字段。
- `mysql.state.migrate` 必须为 `false` 或缺省，否则启动即 `migration_forbidden`；共享状态与对象存储的远端校验、生产模式与密钥库读取规则同 F16/P04。
- PostgreSQL 源 profile（`feeds.<别名>`）为 `{ "stream", "source": <Database>, "batches": <Database> }`，目标 profile 的 `batches` 指向同一个共享 PostgreSQL 库。`source` 指向已安装 `ops/postgres-cdc.sql` 的源库；`batches` 是 `flowra_io.export_heads/export_pages` 所在库。
- 镜像 profile（`mirrors.<别名>`）为 `{ "stream", "backend": "postgres"|"mysql", "partition": 0, "batches": <Database>, "target": <Database> }`；目标 `Database` 的 MySQL 形式与上面 `mysql` 目标一致，走 `VerifyFull` TLS。
- 版本 `0.1.0` 只支持每流一个分区、单表；`stream` 为 1–63 位字母、数字或下划线。Kafka 主题名、分区须在 profile 中固定，不在任务表单中临时切换。

部署前由管理员执行一次性的预置（不得由同步任务自行创建）：

```sql
-- 共享 PostgreSQL：导出账本；每个 authorized stream 一行，sync_id 绑定唯一的托管任务
\i ops/kafka-export.sql
INSERT INTO flowra_io.export_heads(stream, sync_id) VALUES ('orders', '<sync-task-id>');
-- 源库：PostgreSQL 触发器 CDC（F18），例如 \i ops/postgres-cdc.sql，psql 变量 source=public.orders
-- 镜像：目标库建专用表与位点行
\i ops/kafka-mirror-postgres.sql   -- 或在 MySQL 目标库执行 ops/kafka-mirror-mysql.sql
INSERT INTO flowra_io.mirror_offsets(stream) VALUES ('orders');
```

部署与运维注意事项：`export_heads`、`export_pages`、`mirror_offsets`、`mirror_rows` 与共享批次表都属于持久数据，备份与恢复必须同批覆盖；新表暂未接入自动保留或生命周期回收，需按流的预期规模配置配额与巡检。镜像表是仅保留最新值的专用表，**不是**对任意既有业务表的逐行复制，也不是完整审计日志。

## 交付语义与账本

### 目标端：至少一次，结果不明不确认

`apply` 先在第一个短事务里锁定 `export_heads` 行，登记 `pending`、`attempt`、`binding` 与 `origin` 并提交；随后在新事务里再次锁定该行，向 Kafka 发送本批记录，最后在同一事务里确认 `head`、`seq`、`next_seq` 并清除 `pending`。Kafka 客户端等待 broker 确认（`acks=all`），不启用幂等生产者；发送超时、响应丢失或确认事务失败都按结果不明处理：

| 阶段 | 失败结果 | 重试行为 |
| --- | --- | --- |
| 预留账本 | 未写 Kafka，返回错误 | 同一句柄可重新 `apply`；旧尝试（`attempt` 小于账本值）为 `stale_attempt` |
| 已写 Kafka、确认未提交 | `commit_unknown`，`pending` 保留 | `inspect` 显示 `pending=true`；重发同一句柄，事件 ID 不变，可能产生重复消息 |
| 已确认、消息又重放 | `head` 等于句柄，`alreadyApplied=true` | 不重复发送 |
| 换主题/分区/格式/契约 | 绑定摘要与账本不符 | `binding_changed`，需人工处理，不能借用旧流 |

- 因此 **Kafka 消息与共享进度不是原子提交**：Kafka 已确认而共享账本提交失败时，同一条消息可能再次出现。下游必须按事件 ID 去重；适配器不替下游承诺端到端精确一次。
- 同一批次重试的 `eventId`、顺序字段与前后镜像保持稳定：`eventId = "{句柄}:{rowSeq}:{part}"`，其中 32 位句柄是共享批次的摘要前缀，`part` 区分主键变更时先后两条记录。编码时间字段 `ts`/`ts_ms`（以及缺省来源时间时的 `es`/`source.ts_ms`）随重试变化，不属于去重依据。
- 事件目标禁止覆盖校准：`apply` 要求代次为 1，其他代次为 `event_rebase_unsupported`；批次来源摘要与已登记的 `origin` 不符时为 `schema_changed`；`schema_policy` 只接受 `block`。
- `batch_rows` 取值 1–4096（默认 500），`batch_bytes` 取值 4096–921600（默认 524288，按单条近似大小加 96 字节估算）。单条超过字节上限返回 `event_too_large`；达到行数或字节上限即发送一次 Kafka `produce`，不会跨批合并。
- 源与目标两侧的报错均不推进位点。失败后连接 slots 会重建，前一条未确认的 `pending` 仍然保留，供 `inspect` 或下一次托管重试核对。

### 源端契约

- **MySQL 源（`snapshot-log-v1`）**：使用既有 P04/P06 Rust 连接器的共享快照与日志句柄；目标账本核对 `snapshotId = "{sync_id}-g1"`、`parent = head`、无影响表结构的 DDL、对象字节数、行数与变更数。快照在目标发送成功并确认之前保持可重放。
- **PostgreSQL 触发器源（`ordered-feed-v1`）**：`discover` 从系统目录读取表、主键与列类型；`snapshot` 要求 `cdc` 等于账本当前 `head`（或首次 `start`）、`follow_seconds = 0`、`snapshotId = "{sync_id}-g1"`。每次读取一页（最多 400 条），在同一事务里把不可变页写入 `flowra_io.export_pages`，返回摘要句柄与游标；并发重试拿到同一页，不一致时 `pending_page_mismatch`/`stale_cursor`。已有 `head` 且当前无新变更时返回 `idle` 而不推进。
- PostgreSQL 源在取数前拒绝不支持无损 JSON 往返的列类型：仅接受 `smallint/int/bigint`、`text/varchar/char`、`boolean`、`real/double precision`、`date/time/timestamp(tz)/uuid`；`numeric`、`json/jsonb`、数组、字节类等返回 `unsupported_column_type`。可空主键在编码时为 `invalid_key`；不匹配列集合或行结构时 `schema_changed`。

## 消息格式

三种格式的 Kafka 消息都写入紧凑 JSON 的 **key = 主键对象**，并携带消息头 `flowra.event_id`（UTF-8）。主键更新先发旧键 `d`（第 0 部分）再发新键 `c`（第 1 部分），两条事件 ID 不同；下游按键分区时先删旧键、再建新键。非主键更新为 `u`，删除为 `d`，快照为 `r`。同一共享变更重试时顺序字段、事件 ID 与镜像保持一致；编码时间字段取本次发送时间。

### Flowra JSON v1（默认）

```json
{"version":1,"batchSeq":3,"rowSeq":1,"part":0,"input":"orders","eventId":"<32位句柄>:1:0","op":"u","database":"shop","schema":null,"table":"orders","key":{"id":1},"tx":null,"sourceMs":null,"record":{"before":{"id":1,"price":10},"after":{"id":1,"price":null}}}
```

`version` 固定为 1；`rowSeq` 是本批内的行序号（快照与后续变更连续编号），`batchSeq` 是账本序号，`input` 为流名；`record.before/after` 保留完整的源行镜像（类型保持 JSON 原值，空值为 `null`）；`tx`、`sourceMs` 在来源提供时填充，否则为 `null`。下游以 `eventId` 去重，以 `(batchSeq, rowSeq, part)` 识别重放；镜像按这一结构严格校验，流作业的输入解码分支只校验版本、输入、事件 ID、主键与操作镜像（见[边界](#边界与未验证项)）。

### Canal JSON

```json
{"id":1,"database":"shop","table":"orders","pkNames":["id"],"isDdl":false,"type":"UPDATE","es":0,"ts":1767000000000,"sql":"","sqlType":{"id":-5,"price":4},"mysqlType":{"id":"bigint","price":"int"},"data":[{"id":1,"price":null}],"old":[{"price":10}]}
```

`type` 为 `INSERT`/`UPDATE`/`DELETE`；`data[0]` 为变更后的镜像（删除时为变更前镜像），`UPDATE` 的 `old` 只含发生变化的字段，非更新时为 `null`。数值与布尔转成十进制字符串（`"10"`、`"true"`），字符串与 `null` 保持原样；嵌套对象/数组返回 `unsupported_canal_type`。`sqlType` 是 JDBC 类型码，`mysqlType` 保留源列类型名；`es` 是源时间戳（缺失时用编码时间），`ts` 是编码时间。`id` 为本批行序号；同一条共享变更重试时 `type`/`data`/`old` 与事件 ID 保持不变。

### Debezium JSON

```json
{"before":null,"after":{"id":1,"price":10},"op":"c","ts_ms":1767000000000,"source":{"name":"orders","db":"shop","schema":null,"table":"orders","snapshot":"false","ts_ms":null},"transaction":null}
```

`op` 为 `r`（快照 `source.snapshot="true"`）、`c`、`u`、`d`；`before/after` 与 Flowra JSON 相同，不做 Canal 式字符串转换；无 schema 包装、无 `payload` 外层。`ts_ms` 是编码时间，`source.ts_ms` 是来源时间（没有时为 `null`）。`transaction` 固定为 `null`。

## K02 · 按键镜像

`flowra-kafka-mirror` 是独立批次作业，不是常驻消费组，也不经过托管同步栅栏。典型驱动顺序：

1. 用 `org.flowra.kafka.source` 的 `snapshot` 按显式 offset 读取 Kafka，把一页 Flowra JSON v1 消息写入共享批次表 `flowra_io.batches`（`ops/stream-batches.sql`）。
2. 把返回的 32 位句柄交给镜像的 `apply`。镜像在目标数据库事务内以 `FOR UPDATE` 锁定 `mirror_offsets` 行，校验共享批次摘要与内容，按主键合并多笔变更，删除后批量 upsert，并更新 `next_offset/batch_seq/row_seq/part/binding/last_handle`，最后提交。
3. `inspect` 只读返回是否会应用，不改目标；`apply` 返回 `nextOffset/written/deleted/replayed/alreadyApplied`。

规则：

- **只接收 Flowra JSON v1**，且批次内每条消息必须：offset 连续；`partition` 与 profile 一致；非 tombstone；`value` 是 `version=1`；`eventId` 与消息头 `flowra.event_id` 一致且等于 `"{句柄}:{rowSeq}:{part}"`；消息 key 是主键对象的紧凑 JSON；`input` 等于流名；`database/schema/table` 与主键列集合在批内保持一致且等于账本绑定；`r/c/u/d` 的前后镜像完整合法。任何不符都整批失败（`offset_gap`、`invalid_event`、`invalid_event_images`、`binding_changed` 等），不写目标。
- **按主键合并**：同一批内同一主键按消息顺序只保留最后一条变更；最后一条为删除则删键（即使此前有插入或更新），最后一条为写入/更新则写入最终镜像。合并后每批只执行一次删除（分批参数列表）和一批 `INSERT … ON CONFLICT` / `INSERT … ON DUPLICATE KEY UPDATE`。行键是主键对象的紧凑 JSON，写入 `row_key`（PostgreSQL `text COLLATE "C"` / MySQL `VARBINARY`），文档存合并后的最终值。
- **重放前缀**：`(batchSeq,rowSeq,part)` 不大于账本游标的记录计入 `replayed` 并跳过；这是为 Kafka 已确认但上游账本未确认时产生的重复前缀准备的保护。镜像不比较事件 ID 去重表：规范要求重发事件保持同一 `(batchSeq,rowSeq,part)`，否则按新事件处理。最后一个已确认批次再次应用时由 `last_handle` 直接返回 `alreadyApplied=true`，不修改目标。
- **失败处理**：目标事务中任一步失败都整体回滚，`mirror_offsets` 保持原值；提交响应丢失时同一批次重试要么按新游标应用，要么按 `last_handle` 返回已应用。跨分区、跨流不合并；同一流的绑定（分区、库/schema/表、主键列）在镜像游标中固定，换分区或表会返回 `binding_changed`；MySQL 与 PostgreSQL 后端各自维护游标，可分别镜像同一流。
- 镜像表只保存最新状态；历史与审计应保留 Kafka 原始事件。目标表和游标行都需要按流做容量与保留管理，本轮没有自动回收或独立 GC。

## 实测

### 环境与命令

| 项目 | 值 |
| --- | --- |
| 宿主 | WSL2 Ubuntu 26.04.1，内核 `6.18.58.1-microsoft-standard-WSL2`，AMD Ryzen 7 7735H（16 vCPU 可见），13 GiB 内存 |
| 工具链 | `rustc 1.100.1` / `cargo 1.100.1`，Docker 29.1.3，全部为 **debug 构建** |
| 服务 | `postgres:16-alpine`、`mysql:8.0`（ROW/FULL/CRC32）、`apache/kafka:3.9.1`（KRaft 单节点，SSL + 客户端证书必需）、`rustfs/rustfs:latest`（共享对象存储），每个容器限制 2 CPU / 1250 MiB |
| 网络 | 测试创建一次性 `--internal` Docker 网络，无宿主端口映射；各服务及客户端证书由临时 CA 签发，IP SAN；生产模式 profile 与加密密钥库；测试结束清理容器、网络、临时证书与密钥 |

```bash
# WSL 内：构建被测二进制（BIN 指向含下列二进制的默认产物目录）
cargo build --locked -p flowra -p flowra-stream-io -p flowra-mysql-source \
  --bin flowra --bin flowra-kafka-source --bin flowra-kafka-sink \
  --bin flowra-kafka-mirror --bin flowra-postgres-cdc --bin flowra-mysql-source
export BIN="/var/tmp/flowra-kafka-target/debug"   # 本次实测的 CARGO_TARGET_DIR 下产物
bash scripts/test-kafka-export.sh
```

`scripts/test-kafka-export.sh` 创建隔离服务、初始化密钥库与 `export_heads`，运行 `cargo test --locked -p flowra-stream-io --test kafka_export -- --ignored --nocapture`（`databases_to_kafka`），最后在目标库核对四个镜像（两个后端口 × 两条流）。

### 连接器隔离实测结果（2026-12-29，工作树 K01/K02 改动，debug 构建）

串行重建并重跑：**1 个隔离集成测试通过（33.77 秒），四个镜像逐键比较通过**。原始输出见 [evidence/k01/e2e-log.txt](evidence/k01/e2e-log.txt)，环境见 [evidence/k01/environment.txt](evidence/k01/environment.txt)，结构化摘要见 [evidence/k01/summary.json](evidence/k01/summary.json)。

为托管链路调整共享 profile 文件读取（MySQL 连接器忽略其他原生连接器的命名段落）和镜像 MySQL 目标的 `server_name` 后，同一脚本再次回归：**1 个隔离集成测试通过（38.05 秒），四个镜像逐键比较再次通过**，原始输出见 [evidence/k01/e2e-rerun-log.txt](evidence/k01/e2e-rerun-log.txt)。同期工作区检查：`cargo fmt --all -- --check`、严格 Clippy 与 `cargo test --locked --workspace` 重新通过（**391 通过，0 失败，51 被忽略**，63 个测试二进制）。

| 检查 | 结果 |
| --- | --- |
| MySQL / PostgreSQL × Flowra / Canal / Debezium，共 6 组 | 快照 → 插入 → 更新为空值 → 删除 → 重放；读回 Kafka 事件核对 key、`op`/`type`、前后镜像、`old` 字段、空值、事件头与重试后 `alreadyApplied` |
| 重启与重放 | 目标进程重启后同句柄 `apply` 返回 `alreadyApplied=true`；换格式调用 `test` 返回 `binding_changed`；非法 `batch_bytes=4095` 返回 `invalid_batch_limits` |
| Kafka 已确认、共享账本确认失败 | 用触发器令 `export_heads.head` 更新失败：目标返回 `commit_unknown`，`inspect` 显示 `pending=true`；重启重发同一批次，记录数 2；镜像按重放前缀跳过重复、只写 1 个键（两个后端均 `replayed=2`、`written=1`） |
| 批量发送 | 400 行连续变更，`batch_rows=500` 时 **1 次** Kafka `produce` 请求；同一数据把 `batch_rows` 改为 1 时 **400 次**请求；两种源均核对请求计数（MySQL 500 行/页，PostgreSQL 400 行/页） |
| 按键镜像 | 两条流（MySQL 源 `orders0`、PostgreSQL 源 `orders3`）各产生 3,601 个键：1 个 `price=null` 的键 + 3,600 个批量键；MySQL 与 PostgreSQL 目标逐键核对 `row_key` 与文档值一致，共 4 组比较 |
| 工作区检查 | `cargo fmt --all -- --check`；`cargo clippy --locked --workspace --all-targets -- -D warnings` 通过；`cargo test --locked --workspace` **391 通过，0 失败，51 被忽略**（需外部服务的既有集成测试；K01 集成测试由脚本显式 `--ignored` 运行） |
| Studio 组件测试 | `npm --prefix studio-e2e run check` 通过；`node studio-e2e/kafka-form.mjs` 通过：真实表单/已安装 schema 渲染出默认 `flowra`，切换 `canal`/`debezium`/`flowra` 后回显正确，方向键可切换，浅色 1100 px 与深色 390 px 截图见 [evidence/k01/form-light.png](evidence/k01/form-light.png)、[evidence/k01/form-dark.png](evidence/k01/form-dark.png) |

### 托管整链与浏览器/CLI 走查（2026-12-29，production 拓扑，release 构建）

入口脚本 [scripts/test_kafka_export_cluster.py](../scripts/test_kafka_export_cluster.py)，由 `scripts/test-delegated.sh kafka-managed` 在 systemd 委派的 cgroup v2 单元内运行；浏览器用例 [studio-e2e/kafka-wizard.mjs](../studio-e2e/kafka-wizard.mjs)。环境、原始输出与截图见 [evidence/k01-managed/environment.txt](evidence/k01-managed/environment.txt)、[run-log.txt](evidence/k01-managed/run-log.txt) 与 [summary.json](evidence/k01-managed/summary.json)。

拓扑：Docker 网络命名空间中运行 Coordinator 与 2 个 Worker（`worker-a`、`worker-b`）；PostgreSQL 16（TLS）、RustFS（TLS）、MySQL 8 源库与 MySQL 8 镜像目标库（TLS）、Kafka 3.9.1（KRaft 单节点，SSL 且客户端证书必需）。Flowra 为 `production` 模式，控制面与管理面启用 TLS；Worker 加载 Ed25519 签名的 `flowra.native.v1` 策略（5 个原生插件的摘要、`rust-source-v1`/`rust-sink-v1` 权限、每插件 128 MiB/s 磁盘 IO 上限）；Coordinator/Worker 位于委派 cgroup v2 单元，Worker 只在 `cpu.max`/`memory.max`/`memory.swap.max`/`memory.oom.group`/`io.max`/`cgroup.kill` 探测成功后才通告插件。测试使用一次性 CA、证书、密钥库与随机凭证，结束后清理容器、网络与临时目录。

结果：**79 项检查通过，3 分 41 秒**。覆盖：

| 范围 | 检查与结果 |
| --- | --- |
| 插件表单 | `resources get plugin` 返回 `format` 下拉选项 `flowra`（默认）、`canal`、`debezium`；镜像表单 `schema_policy=block`、`at_least_once` |
| CLI 托管 MySQL → Kafka（Flowra JSON） | `kafka-mysql`（worker-a，分区 0）：保存草稿 → `syncs.test` 源/目标 ok（事件目标、至少一次、`ownerSync` 绑定、`snapshot-log-v1`）→ 未确认映射时 `syncs.start` 返回 `mapping_unconfirmed` → 确认映射 → 启动 → 基线 applied seq=1 → 插入/更新为 NULL/删除后 r/c/u/d 四类消息经原始 `kafka-console-consumer` 核对键与镜像 → 事件 ID 前缀等于 applied handle → 暂停 |
| CLI 托管 MySQL → Kafka（Canal JSON） | `kafka-canal`（worker-a，分区 2）：流程同上；`INSERT/INSERT/UPDATE/DELETE`、字符串化数值、`old` 仅含变化列、删除数据为删除前镜像 |
| CLI 托管 PostgreSQL → Kafka（Debezium JSON） | `kafka-pg`（worker-b，分区 1）：源 `discover` 返回 `ordered-feed-v1` 预检（generation 1、floor 0、next 1）；`syncs.test` 校验两端 feed 与 owner；启动后 snapshot/`c`/`u`/`d` 事件与 `source.snapshot`/`before`/`after` 核对；`syncs.pause` 后写入的新变更不发布，`syncs.resume` 后补发并核对；`syncs.diagnose` 可用 |
| 校准门禁 | 任意目标先要预览与确认（无预览返回 `confirmation_required`）；事件目标即使 `--dry-run` 预览也返回 `event_rebase_unsupported` |
| 镜像（`jobs.submit`） | `org.flowra.kafka.source` 原生快照作业从分区 0 读 4 条消息写入共享批次并返回 32 位句柄；`org.flowra.kafka.mirror` 分别在 worker-a（MySQL 目标）与 worker-b（PostgreSQL 目标）按批合并：`rows=4, written=1, deleted=1, replayed=0, nextOffset=4`；同一批次重发返回 `alreadyApplied=true, nextOffset=4`；两目标最终仅 1 行（`id=1, price=JSON null`），镜像游标均推进到 4 |
| 浏览器向导（MySQL → Kafka，Debezium） | 真实 Chrome 经生产模式 Studio（HTTPS、客户端证书 mTLS、浏览器证书指纹映射 admin）新建同步 `orders_ui`（partition 3，worker-a）：填表并选 `debezium` → 首次测试因未预置账本显示 `stream_not_provisioned` → 预置 `export_heads(orders_ui, <草稿id>)` 后重测通过 → 选表、核对字段 → 保存全量加增量（`FULL`/`CRC32` 预检）→ 映射表一致、勾选事件确认 → 确认页显示 `orders / 3 · debezium · 至少一次` 与 `Rust 原生 / Rust 原生` → 启动 → 页面 `sync-applied-seq` 到 1、最近句柄 32 位十六进制 → 新增/改 NULL/删除后 Kafka 分区 3 为 r/c/u/d 且 applied=2 → 状态页暂停到“已暂停”、检查点“已确认” |
| 浏览器向导（PostgreSQL → Kafka，Flowra JSON） | 同步 `orders_pg_ui`（partition 4，worker-b）：独立触发器源库 `kafka_source_ui`；测试同上；第三步显示“变更流预检：源代次 1 · 最早序号 0 · 下一序号 1”，`仅快照` 单选禁用；启动后分区 4 的 Flowra JSON r/c/u/d、`input=orders_pg_ui` 与 before/after 核对；暂停与截图 |
| 截图与响应式 | 每个向导流保存 5 张真实浏览器截图：缺账本错误、确认摘要、运行中、已暂停、390 px 深色；390 px 下无横向溢出。文件见 [evidence/k01-managed](evidence/k01-managed/) |

浏览器通过测试专用回环 TCP 中继从 Windows 上的 Playwright Chrome 连到 WSL 内只监听内网地址的生产模式 Studio（未暴露到局域网）；HTTPS 证书由本次临时 CA 签发，Chrome 由测试配置忽略该测试 CA 的主机校验（`ignoreHTTPSErrors`），客户端证书按页面源匹配。生产 Studio 的浏览器身份只验证了 mTLS 证书绑定（无密码/OIDC 登录）；真实登录、多用户与生产证书轮换沿用 [P03](p03.md)/[OIDC 记录](ui02.md) 的既有范围，不在本次新增验证内。

说明与限制：托管层是单台宿主上的 Docker 命名空间模拟，不是独立物理机；Kafka 为单 broker、单副本、每流单分区；测试时长约 4 分钟，不是长稳或性能基线；镜像只是 `jobs.submit` 独立作业，不是常驻消费组；浏览器截图里的角色为 mTLS 映射的 admin。

### 吞吐观测（单宿主 debug 构建，不是性能验收）

`databases_to_kafka` 每轮记录：写入端 `apply`（含账本预留、Kafka 发送、确认）`produce_us`、Kafka 读取并暂存共享批次 `stage_us`，以及两个镜像目标各自的 `apply` `mysql_us`/`pg_us`。第 0 轮为 4 条基线，第 1–5 轮各 400 行（`batch_rows=500`，第 2 轮改为 1），第 6 轮为 1,600 行突发；下表列出热身后第 3–5 轮与突发轮（单位毫秒）：

| 源 | 轮次 | 行数 | Kafka 请求 | produce（写端 apply） | stage（读入暂存） | 镜像 MySQL | 镜像 PostgreSQL |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| MySQL | 3 | 400 | 1 | 27.714 | 26.204 | 38.076 | 31.509 |
| MySQL | 4 | 400 | 1 | 31.071 | 27.671 | 40.021 | 31.311 |
| MySQL | 5 | 400 | 1 | 27.535 | 23.912 | 39.713 | 31.119 |
| MySQL | 6 | 1600 | 4 | 72.148 | 113.278 | 196.319 | 118.638 |
| PostgreSQL | 3 | 400 | 1 | 32.204 | 25.231 | 31.347 | 33.322 |
| PostgreSQL | 4 | 400 | 1 | 28.743 | 30.319 | 37.599 | 36.290 |
| PostgreSQL | 5 | 400 | 1 | 23.899 | 25.607 | 31.511 | 32.130 |
| PostgreSQL | 6 | 1600 | 4 | 97.211 | 118.604 | 126.401 | 129.072 |

单轮数据仅用于确认批量策略生效、观察量级与定位后续调优方向：轮间波动明显，两条流的键分布并不相同，且是 debug 构建、同宿主单盘、单 broker、单副本、无后台负载的单次采样。**不能**据此给出吞吐上限、P99 或性能门槛，也不作为“高性能”依据；R31 要求按固定参考环境、预热后至少三轮稳态与饱和负载重测。

## 边界与未验证项

- **托管层是单宿主模拟，未达生产验收。** 托管整链已在 1 Coordinator + 2 Workers 的 production 拓扑中跑通（见上），但节点是同宿主 Docker 网络命名空间，不是独立主机/故障域；未在事件同步进行中强杀 Coordinator 或 Worker 验证接管/续跑，也未做 MySQL/PostgreSQL/Kafka 服务故障切换。向导规则与原生检查点的单元测试仍保留；生产验收与独立评审未完成。
- **浏览器与 CLI 走查范围。** 真实 Chrome 经生产模式 Studio 走完两个源、两种格式的创建→失败恢复→启动→进度→暂停与截图，并验证 390 px 深色布局；仅覆盖 mTLS 证书映射的 `admin` 与 `ignoreHTTPSErrors` 下的临时测试 CA，没有验证密码/OIDC 登录、越权身份、浏览器证书轮换或不同角色界面。CLI 走查覆盖本次列出的 `plugins`、`syncs.*`、`jobs.submit` 与 `resources get job` 命令；未重跑全量 AI 覆盖审计，清单条目仍按实现者自评口径。
- **Kafka 故障与运维。** 连接器级只测了单 broker、单分区、`replication-factor=1` 与单次 Kafka 已确认/账本失败的注入；托管层为单 broker、每流单分区、约 4 分钟的短时运行。仍未验证 broker 重启或副本故障、长时间积压、消息超时/连接中断下的持续重试、压缩、大消息（>1 MiB）、多分区并行、消费者组 rebalance、密钥/证书轮换与配额耗尽。高吞吐与性能门槛未测。
- **长稳与资源治理。** 未执行持续运行（≥10 分钟档）或 F24 的 ≥72 小时长稳；`flowra_io.export_heads`、`flowra_io.export_pages`、共享批次 `flowra_io.batches`、`mirror_offsets/mirror_rows` 与目标镜像表尚未接入自动保留、配额、告警与回收，需按现有 P10/R29 运行面人工治理。长期堆积与进程重启后的有界性没有证据。
- **Kafka 输出保证是至少一次。** 没有端到端精确一次；下游必须按事件 ID 去重。无 producer 幂等或事务；同批消息在 Kafka 内连续有序，但不同批次、不同分区之间不保证顺序；主键更新拆成两条独立事件，中间状态可被消费者看到。
- **按键镜像范围。** 只接受 Flowra JSON v1 的专用批次，不直接消费 Canal/Debezium、不写任意业务表、不提供多表事务或流间原子性；每批最多 500 条（读取插件分页上限）且批体 ≤4 MiB；不附带自动重试/调度器，`apply` 失败后由上层作业重试。托管拓扑中已验证 `jobs.submit` 驱动的镜像路径（MySQL 与 PostgreSQL 目标各一，单个 4 事件批次 0→4 及同批重发）；连续多批推进、缺口后恢复仍以连接器级测试范围为准，未在托管层重复。镜像性能数字来自 debug 单次采样，不构成速度承诺。
- **stream-worker 的 Flowra JSON 输入解码**（`worker/engine.rs` 接受 `version=1` 消息转成 retract 事件）已实现，但没有本轮专门测试或全链验证，不以此扩展 F16/R29 的既有结论。
- **源端既有约束仍适用。** MySQL 源要求 InnoDB、单列整数主键（见[支持矩阵](support-matrix.md)与 P06）；PostgreSQL 源只支持上列基础标量类型，且仅验证单表单分区。F16 原有边界（Kafka 输入、Doris、共享批次容量）不因此改变。
- 以上连接器隔离与生产拓扑托管验证均为**实现者本地验证**，不构成独立验收、生产就绪或发布授权；F24 未执行，原候选 `5a1e1eb` 的评审记录不变。

## 回退

1. **停写**：暂停或取消仍在提交的同步/作业，等待在途批次返回；结果不明时先查 `export_heads.pending/head` 或 `mirror_offsets.next_offset/last_handle`，不要改账本绕过。
2. **保留现场**：保留 Kafka 主题与消费位点、`flowra_io.export_*`、共享批次、`flowra_mirror_*` 与镜像表；先备份再处理。事件目标不支持覆盖校准，任何旧进度都不能以重新校准方式覆盖。
3. **停用新插件**：在 Coordinator 停用并回退新的目标/源/镜像版本，恢复上一稳定制品与 Worker 配置；已发布任务固定版本不被替换。确认无在途批次后再决定是否删除待确认页或清理预置表。
4. **恢复**：先按事件 ID 核对下游重复与镜像最终键值，再以新任务或独立目标重建；不要复用改变过格式或主题的流绑定（会被 `binding_changed` 拒绝），也不要把 Kafka 与共享账本写成原子提交。

证据与原始输出随本轮提交归档；未执行项在 [R31](p00.md) 与[开发排期](development-plan.md) 保留。
