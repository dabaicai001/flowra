# F15–F21 流作业、在线切换与恢复

2026-12-28，分支 `codex/f14-f20-streaming`，基线 `9b75e48`。本次增量由实现者复核，未授权发布。生产风险见 [R27–R29](p00.md)。原有保存点、MySQL 托管同步和旧插件的版本不变。

## 安装与权限

1. 在目标平台执行 `cargo build --locked --release -p flowra-stream-io --bins`（含 `flowra-stream-worker`、F16 适配器与维护程序 `flowra-stream-settle`）和 `node scripts/package-stream-worker.mjs`。将 `target/packages/stream-worker` 交给管理员走 [原生插件安装、授权与重载](plugins.md) 流程。核对平台、版本和二进制摘要，授权 `rust-source-v1`。`flowra-stream-settle` 不打包为调度插件，按[交付、自动确认与回收维护面](#交付自动确认与回收维护面)单独安装并以显式运维入口运行。构建脚本与测试夹具不进入 Worker 运行环境。
2. 在共享 PostgreSQL 暂存库按[容量手册](stream-capacity.md)安装或升级批次表，再由维护者执行一次 [stream-runs.sql](../ops/stream-runs.sql)。运行角色只需要模式 USAGE、对 `batches` 和 `stream_outputs` 的 SELECT、INSERT 及对 `stream_runs` 的 SELECT、INSERT、UPDATE。按信任边界隔离库和角色。不要授予运行角色清理函数或 DDL 权限。
3. PostgreSQL 源需有 [CDC 触发器](../ops/postgres-cdc.sql)，读取角色仅需模式 USAGE 和 `status`、`changes` 的 SELECT。启动前检查 valid、generation 和 floor_seq。Kafka 沿用 [F16](f16.md) 的 mTLS 单分区配置。所有参与 Worker 使用同一逻辑源和同一共享暂存库。
4. 配置 `FLOWRA_NATIVE_PROFILES`、`FLOWRA_VAULT`、`FLOWRA_VAULT_KEY_FILE`。以下为已有 F16 配置中 `streams.orders` 的示例。只向维表角色授予所列数据的只读权限，建议用具有唯一键索引的专用表。CA、地址及密钥引用按站点替换。

```json
{
  "stream": "sales",
  "batches": {"host":"stage.internal","port":5432,"database":"stage","ca":"/etc/flowra/ca.pem","user_secret":"stage-user","password_secret":"stage-pass"},
  "endpoint": {"kind":"postgres","source":{"host":"source.internal","port":5432,"database":"sales","ca":"/etc/flowra/ca.pem","user_secret":"source-user","password_secret":"source-pass"}},
  "worker": {
    "binding":"sales_v1","mode":"envelope","offset":0,"source_generation":1,
    "dimensions":{"catalog":{
      "source":{"host":"dim.internal","port":5432,"database":"catalog","ca":"/etc/flowra/ca.pem","user_secret":"reader","password_secret":"reader-pass"},
      "schema":"public","table":"regions","keys":["id"],"columns":["id","name","ts"],
      "timeout_ms":1500,"queries_per_second":100
    }}
  }
}
```

## Studio 与 AI 操作

管理员在编辑器添加“流式计算与共享检查点”，填写配置，在调度设置中仅指定一个 Worker。展开“运行原生快照作业”，快照标识填 `sales`，核对超时、资源和写入范围，勾选确认后提交。可以查看等待原因、作业编号、返回摘要及取消按钮。操作会写共享状态。读预览不能运行该插件。AI 先调用 `jobs.validate`，再以唯一请求 ID 调用 `jobs.submit` 或同身份的 `POST /api/v1/jobs/submit`。一次提交一个分片，作业标识不可复用。示例请求如下。

```json
{
  "jobId":"sales-g1-u0-001",
  "plugin":{"id":"org.flowra.stream.worker","version":"0.1.1"},
  "operation":"snapshot","input":{"snapshotId":"sales"},
  "placement":{"mode":"required","workerIds":["worker-a"]},
  "perUnit":{"slots":1,"cpuMillis":1000,"memoryMiB":512},"timeoutMs":60000,
  "config":{
    "profile":"orders","sql":"SELECT o.*, r.name FROM orders o LEFT JOIN LOOKUP regions r ON o.region = r.id TTL 100 TIME ts FETCH PROFILE catalog",
    "sql_key":"","action":"run","session_mode":"continuous-v1","generation":1,"units":1,"unit":0,
    "run_ms":30000,"poll_ms":100,"page_rows":64
  }
}
```

`resources get job` / `runs status` 返回调度结果。流进度使用相同配置、另一个作业 ID 和 `action=status`、`session_mode=once` 读取 `result.snapshot`，或授权只读视图 `flowra_io.stream_progress`。轮询 50–60000 ms。一次 Rust 会话复用连接和语句，`run_ms=0` 只执行一轮，最长 86,300,000 ms。作业时限须覆盖会话、最后一页及网络延迟，至多 86,400,000 ms。0.1.1 的 `session_mode` 默认 once，示例显式启用 continuous-v1。只有 run 和 standby 可续跑，run_ms 至少 1000。每轮独立计时，保留同一原生进程、数据库分片锁、连接和查询语句。作业跨轮次运行，直到分片换代、排空、取消、授权失效或发生错误。其余控制动作使用 once。跨代次请提交新分片。控制作业和提前待命的分片也需可用槽位，不能在满载时假定有空位。

### 输入与查询

- `cdc` 将 PostgreSQL 快照与变更映射为单输入。非窗口 SUM 指定 `sql_key` 可处理 before/after、撤回和跨键变更。追加模式遇 UPDATE 或 DELETE 停止。
- `envelope` 读取只追加的 PostgreSQL 表的 JSONB 列 `message`。`kafka` 读取同格式的 JSON 消息值，省略 source_generation，拒绝墓碑、缺号和非法输入。一个有序日志承载多路逻辑输入。主记录示例为 `{"input":"orders","record":{"region":1}}`，维表删除为 `{"input":"regions","record":{"op":"delete","key":{"id":1}}}`，水位为 `{"watermark":201}`。水位由上游在所有输入取得共同进度后发送。
- 支持 [受限 SQL](f19.md) 的 SUM、TUMBLE、对称区间连接、维表连接。滑动和会话窗口仍属 F15 引擎及 WASM 范围。计划发布本身不启动任务。
- 维表 SQL 末尾可加 `FETCH PROFILE catalog`，对应图配置 `lookupProfile`。命中缓存不访问数据库。未命中时用授权键构造只读参数化等值查询，单分片一次一条，限速 1–10000 次/秒，连接和语句分别受 1–15000 ms 限制。最多 8 个键、64 个投影列、64 KiB 行。结果必须唯一、键一致且包含要求的列。数据库无行时 LEFT JOIN 输出 null，内连接跳过。多行、鉴权错误、超时、错误键和畸形结果均停止该页。
- 回填按维表事件时间计算 TTL，删除和水位过期后允许再次查库。读取查询时已提交数据，未提交页重试可能读到新值，不追改历史输出。新值的事件时间已经过期时只服务当前行。省略 FETCH 时保持原缓存语义。会话摘要含 queries、hits、latencyUs、timeouts、errors，命中率按 hits/queries 计算，失败只记录错误码和计数。

### 检查点、扩缩容和故障

每流 1–8 个分片。分片 0 冻结共同输入页，按键路由后，每个分片只准备本地状态与输出。全部准备好才在一个 PostgreSQL 事务内按版本更新位点、状态和输出索引。单分片直接提交。输出按源序号排列，同一序号内按分片编号及片内顺序排列。窗口迟到数据的端口为 `late`。每页 1–100 条输入、至多 500 条且 4 MiB 输出，运行状态含待提交页与回退副本至多 16 MiB。达到限制时停止，不跳过记录。

| 操作 | 前置条件与恢复 |
| --- | --- |
| run | 第一次从第 1 代和配置 offset 初始化。并发重复分片返回 stream_unit_busy。代次、布局和计划不相符时拒绝执行。 |
| standby / rescale | 可先按新布局为每片提交下一代 standby，等待超过 run_ms 会失败。按当前代次提交 rescale，unit 填 0、units 填目标数。空页立即切换，有在途页时等全片提交。迁移键、窗口定时器和连接缓冲，旧会话停止。未预置的分片需另行提交。 |
| drain / resume | 排空在途页并暂停，恢复需使用暂停后的代次与相同并行度。两次操作各推进一次代次。 |
| abort | 某分片无法继续时，清除未提交的准备结果，保留冻结输入和已提交检查点，暂停并换代。修复后 resume，再以最新代次重放。 |
| rollback | 布局切换后、下一页开始前，可回到上一布局并换代。已有新提交时拒绝旧状态覆盖。 |
| status | 关注 next、prepared、pendingRows、pendingUnits、outputRows、paused。stream_conflict 或提交结果未知时重查，禁止推测成功或手调位点。 |

按 `stream_outputs.first_seq` 顺序从 `batches` 取句柄交给输出端。外键保护未确认批次。Worker 只写共享 PostgreSQL 暂存，不持有 Doris 凭据，也不执行 `confirm_output`/`release_batch`。Doris 交付由独立 `rust-sink-v1` 进程 `flowra-doris-sink` 按单批句柄完成，沿用 F16 至少一次语义；自动确认与回收由独立维护进程 `flowra-stream-settle` 按严格规则执行（见下节），授权维护者仍可在人工核对后调用 `flowra_io.confirm_output`。过期确认拒绝或无效。告警关注 outstanding 增长、配额耗尽、待提交分片长期不变和源 remaining_changes。清理遵守[容量手册](stream-capacity.md)，不从单个任务推断全局安全回收点。

升级前排空并备份共享运行行、批次、输出索引、源代次、授权配置和旧产物。回退时停写新作业，保留未确认输出并恢复匹配的二进制与配置。不得回退单张表。流名、SQL 计划、源、维表策略和绑定标识固定，变更需新流及对账。CDC rebase 后返回 source_generation_changed，重新核对快照再启新流。通用保存点版本迁移仍使用 [F20](f20.md)，不可套用到这里的运行行。

## 交付、自动确认与回收维护面

### 权限与角色

`flowra-stream-worker` 只写共享 PostgreSQL 暂存，不持有 Doris 凭据，也不执行 `confirm_output`/`release_batch`。Doris 交付与确认/回收拆为两个独立权限面，与源进程隔离：

| 进程 | 权限面 | 数据库角色与最小权限 | 持有的凭据 |
| --- | --- | --- | --- |
| `flowra-stream-worker` | `rust-source-v1` | `processor`：模式 `USAGE`；`batches`、`stream_outputs` SELECT、INSERT；`stream_runs` SELECT、INSERT、UPDATE。无 DELETE/DDL，无 `confirm_output`/`release_batch` EXECUTE | 源与暂存 |
| `flowra-doris-sink` | `rust-sink-v1` | `sink`：模式 `USAGE`；`batches` 仅 SELECT | 暂存只读 + Doris |
| `flowra-stream-settle` | 维护程序（不注册为调度插件） | `settler`：模式 `USAGE`；`batches`、`stream_outputs` SELECT；`confirm_output` EXECUTE。无 DML，无 `release_batch` EXECUTE | 暂存确认 + 启动 sink 所需路径 |

在 schema owner 执行 `ops/stream-batches.sql` 与 `ops/stream-runs.sql` 后按站点角色名授权；密码由外部密钥/vault 管理，不写入 SQL、配置或日志：

```sql
CREATE ROLE processor LOGIN PASSWORD '<secret>';
CREATE ROLE sink LOGIN PASSWORD '<secret>';
CREATE ROLE settler LOGIN PASSWORD '<secret>';
GRANT CONNECT ON DATABASE <db> TO processor, sink, settler;
GRANT USAGE ON SCHEMA flowra_io TO processor, sink, settler;
GRANT SELECT, INSERT ON flowra_io.batches, flowra_io.stream_outputs TO processor;
GRANT SELECT, INSERT, UPDATE ON flowra_io.stream_runs TO processor;
GRANT SELECT ON flowra_io.batches TO sink;
GRANT SELECT ON flowra_io.batches, flowra_io.stream_outputs TO settler;
GRANT EXECUTE ON FUNCTION flowra_io.confirm_output(text,bigint,text,text,bigint) TO settler;
```

`flowra_io.release_batch` 继续对 `PUBLIC` 与上述三个角色均不可执行；只有 `confirm_output`（`SECURITY DEFINER`）内部可释放批次。`SET ROLE processor` 或 `SET ROLE sink` 调用 `confirm_output`/`release_batch` 在运行时被拒绝；`settler` 不能写入或删除暂存行。

`flowra-stream-settle` 的配置只含暂存角色与 sink 子进程路径；sink 子进程以空环境启动，仅注入 sink 专属的三个路径变量，不继承 settler 的 profile/vault，也不读取源凭据。示例（配置权限 0600；地址与密钥引用按站点替换）：

```json
{
  "stream": "orders_stream",
  "batches": {"host":"stage.internal","port":5432,"database":"stage","ca":"/etc/flowra/ca.pem","user_secret":"settle_user","password_secret":"settle_pass"},
  "sink": {
    "binary": "/opt/flowra/flowra-doris-sink",
    "profile": "doris_sink",
    "schema_policy": "block",
    "env": {
      "FLOWRA_NATIVE_PROFILES": "/etc/flowra/sink-profiles.json",
      "FLOWRA_VAULT": "/etc/flowra/sink.vault",
      "FLOWRA_VAULT_KEY_FILE": "/etc/flowra/sink.key"
    }
  },
  "poll_ms": 500,
  "sink_timeout_ms": 45000
}
```

显式运维入口，不嵌入 stream-worker：

```sh
FLOWRA_VAULT=/etc/flowra/settle.vault FLOWRA_VAULT_KEY_FILE=/etc/flowra/settle.key \
  /opt/flowra/flowra-stream-settle --config /etc/flowra/settle.json
# --once：处理到无 outstanding 或阻塞；--max N：本次最多确认 N 个批次；不带参数为常驻轮询
```

### 确认规则（fail-closed）

每轮只处理 `stream_outputs` 的当前队首（`first_seq = min(first_seq)`）：

1. 联表读取 `first_seq`、`next_seq`、`handle`、`digest`、`staging_id`、`body`；校验 `handle` 为 32 位小写十六进制且等于 `digest` 前 32 位，`staging_id >= 1`，`sha256("flowra.stream.batch@1\0" + stream + "\0" + body) == digest`；`body` 为 1–500 行，每行 `seq` 从 `first_seq` 连续、`event` 为对象，且 `next_seq == first_seq + 行数`。任一项不符输出 `blocked`，不调用 sink、不确认。
2. 向常驻 `flowra-doris-sink` 子进程依次发 `inspect` 与 `apply`（同一进程复用会话）；核对返回 handle、行数、`output.level=at_least_once`；`apply` 还必须 `applied=true` 且 `alreadyApplied=false`。sink 自身仅在 Doris 返回 `Label` 匹配、`Status=Success` 且 `NumberTotalRows=NumberLoadedRows=rows`、`NumberFilteredRows=NumberUnselectedRows=0` 时返回成功（F16 `verify_load` 语义未改）。
3. 仅以上全部通过后调用 `flowra_io.confirm_output(stream, first_seq, handle, digest, staging_id)` 且必须返回 `true`；函数内部再次要求 `first_seq` 为当前最小值，并由 `release_batch` 绑定 digest 与 staging_id 原子删除 outbox 行与批次。
4. 任何其它结果（`Label Already Exists` → sink `commit_unknown`、`partial_load`、`commit_unknown`、超时、sink 退出/协议错误、本地校验失败、`confirm_output` 返回 false）输出 `blocked` JSON 并以退出码 2 结束，停在该队首；不删除、不跳过、不推进。问题修复前重复运行保持同样阻断。`--once` 下无阻塞且无待处理时输出 `idle` 并退出 0。

stdout 为逐行 JSON：`confirmed`（含 `first_seq`、`next_seq`、`handle`、`rows`、`staging_id`）、`stopped`（`reason=max_batches`）、`blocked`（`code` 与队首信息）、`idle`；配置、vault、连接或子进程启动错误写 stderr 并退出 1。当前没有内建指标/告警接入，也没有 settler 单例、租约或崩溃后自动重启（[A10、B1](streaming-candidate.md)）。

### 人工对账与恢复

`Label Already Exists` 表示同 label 的批次可能已写入 Doris，但自动确认不会据此推进。维护者先核对 Doris 中该 label 的实际行、批次内容与目标表，再二选一：确认目标已完整写入后，作为授权维护者执行 `flowra_io.confirm_output(stream, first_seq, handle, digest, staging_id)`（联表 SQL 见 [R29 用例](../scripts/test_stream_worker.py)）；若未写入或内容不符，修复目标后让 settler 重新投递。禁止直接删除 `stream_outputs` 或 `batches` 行绕过确认。`apply` 与 `confirm_output` 不在同一事务：两步之间强杀会留下“Doris 已写入、outbox 未确认”，重启 settler 得到 `Label Already Exists` 并保持 outstanding，必须人工对账；这是 fail-closed 设计，不是静默确认。

### 边界

- 本切片不改变 F16 适配器语义：Kafka 单分区、显式 offset、无 consumer-group；Doris 经 TLS 终结代理访问真实 BE，`inspect` 不向 Doris 查询。`flowra-stream-settle` 只接受 `schema_policy=block` 与 `at_least_once`，不改变 sink 的重放/确认语义。
- 阻断后的“停写”指 settler 停止后续批次的投递与确认；它不会自动暂停或取消 stream-worker，源侧写入继续受既有 outbox 配额与 drain/cancel 等控制动作约束。需要停止源输入时由运维执行既有流控制。
- 同机同用户不是密码学隔离：settler 必须能启动 sink 子进程并知道其 profile/vault 路径。生产部署应让 stream-worker、sink、settler 使用独立 OS 用户/系统单元，并限制 sink 的 profile/vault 仅 sink 用户可读；本测试只验证进程环境、配置/凭据分离与数据库角色隔离。
- 未验证：Coordinator 调度、签名 native policy、cgroup v2 与非回环生产拓扑（[A3](streaming-candidate.md)）；Doris 多 BE/多副本、提交超时与连接中断后的自动恢复；settler 的 HA/单例/租约、指标告警与审计（A10/B1）；10 分钟持续与 F24 72 小时长稳；吞吐/延迟基线。不得据此宣称生产就绪。

## 生产拓扑调度与故障恢复基线（A3，2026-12-29）

[流式新候选](streaming-candidate.md) A3 的本地真实服务基线。脚本 [test_stream_prod.py](../scripts/test_stream_prod.py) 在单个 WSL2 宿主上以 Docker 网络命名空间模拟独立主机：**1 Coordinator + 3 Worker**，均为 `mode=production`、非回环地址（如 `172.23.0.10–13`）、控制面 mTLS（节点证书、CA 与吊销文件）与管理面 TLS；Worker 加载 Ed25519 签名的 `flowra.native.v1` 策略（授权 `org.flowra.stream.worker@0.1.1`、`rust-source-v1`、固定产物 SHA-256 与整盘 I/O 配额）。Coordinator 与 Worker 使用共享 PostgreSQL 16（TLS，`flowra_runtime_records` 等 10 张表）和 RustFS `rustfs/rustfs:latest`（TLS，path-style S3）；流暂存 `stage` 与触发器 CDC 源 `sales` 是同一 PostgreSQL 服务上的真实库。

脚本自行通过 `systemd-run -p Delegate=yes` 进入委派 cgroup v2 子树，再启动拓扑，因此 Worker 为每个作业创建真实 cgroup 叶组。流作业经 `jobs.submit` 提交：插件 `org.flowra.stream.worker@0.1.1`，`snapshotId=orders_stream`，`placement.required=[worker-a]`，`perUnit={slots:1,cpuMillis:1000,memoryMiB:512}`，配置 `continuous-v1`、`units=1`、`unit=0`、`generation=1`、`page_rows=2`、`run_ms=1000`，SQL 为 `SELECT region, SUM(amount) FROM orders GROUP BY region`（`sql_key=id`）；输入为 [postgres-cdc.sql](../ops/postgres-cdc.sql) 的触发器变更流（`mode=cdc`）。

**实测（2026-12-29，基线 `8e76ccf` 工作树，release 二进制）：连续四次 21 项检查通过（归档为 run14）**，脚本内部 14.9–15.8 秒/次（systemd 单元 17.1–18.3 秒，CPU 约 5.1–5.5 秒，内存峰值 187–294 MiB）。证据：[summary.json](evidence/stream-prod/summary.json)、[run.txt](evidence/stream-prod/run.txt)、[repeat-summary.json](evidence/stream-prod/repeat-summary.json)、[environment.txt](evidence/stream-prod/environment.txt)、[regression.txt](evidence/stream-prod/regression.txt)。复现：

```sh
cd /mnt/d/flowra
CARGO_TARGET_DIR=/root/flowra-f20-target cargo build --locked --release -p flowra -p flowra-stream-io --bins
FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \
FLOWRA_STREAM_PROD_SUMMARY=/root/flowra-e2e/stream-prod-summary.json \
python3 -B scripts/test_stream_prod.py
```

实测覆盖：
- **production + 非回环 + TLS/mTLS**：四节点 `security.status` 均为 `deploymentMode=production`、`controlMutualTls=true`、`managementTls=true`、`loopbackAllowed=false`；控制/管理端点全部是 Docker 私网非回环 IP。
- **共享存储**：PostgreSQL metadata 存在 `flowra_runtime_records` 等 10 张表（检查时 18 条运行时记录）；RustFS 列出 `streamprod/flowra/objects/v1/plugin-package/<digest>`（14,518,752 字节，与 `flowra-stream-worker` 摘要一致）。
- **签名策略**：`policy.json` 由临时 Ed25519 发布密钥签名（`.sig` 64 字节；`.trust` 64 字节 = 公钥 + 策略 SHA-256）；授权绑定流插件摘要 `c6e6c2ad…`，权限 `rust-source-v1`，平台 `linux-x86_64`，I/O 上限 128 MiB/s（设备 `8:48`）。worker-a 与 worker-b 日志均记录 `native_authorized`。
- **cgroup v2 限额**：执行业务的插件进程位于 `$FLOWRA_CGROUP_ROOT/flowra-<pid>-<rand>` 叶组，`cpu.max="100000 100000"`、`memory.max=536870912`（512 MiB）、`memory.swap.max=0`、`memory.oom.group=1`、`io.max="8:48 rbps=134217728 wbps=134217728 riops=max wiops=max"`；`cgroup.procs` 含该进程 PID，`/proc/<pid>/exe` 为展开的 `connector.exe` 且环境含 `FLOWRA_NATIVE_RENEWAL=1`。
- **持续处理与故障恢复**：6 条初始 CDC 变更写为共享 `stream_runs` 的 `next=6`、`sent=6`；在线 UPDATE/DELETE 推进至 `next=8`、`sent=8`，输出与独立计算逐字段一致。SIGKILL `flowra-worker`（worker-a）后插件进程消失、共享分片 advisory lock 释放，旧 run 结束为 `Cancelled`；期间再写入 2 条 CDC 变更（含跨组 UPDATE）时 `stream_runs`、sent 与 outbox 均不前进。在 worker-b 提交同配置新作业后，从共享 `stream_runs` 续跑至 `next=10`、`sent=11`：outbox 批次从 `first_seq=0` 连续覆盖到 11（归档 run 的实际边界为 `0–2、2–4、4–6、6–7、7–8、8–11`，其中在线 UPDATE/DELETE 因到达间隔成为 1 行批次，恢复期跨组 UPDATE+INSERT 为 3 行批次），11 条输出事件（含跨组 UPDATE 的 east→west 两条规范键序）与独立期望列表完全一致，无缺重。worker-b 日志同样记录 `native_authorized`。
- **旧代次拒绝**：在 worker-c 提交 `action=drain`（generation 1）后流进入 `epoch=2, paused=true, next=10, sent=11`；随后提交 generation=1 的作业以 `Failed`/`error.code=stale_generation` 被拒，`epoch`、位点、输出与 outbox 均不变。

**边界（不得外推）：**
- 单宿主 Docker 网络命名空间模拟，不是独立物理机、机架或可用区；Coordinator、RustFS、PostgreSQL 均为单实例。未验证 Coordinator 故障、选主或自动重调度。
- 仅验证 `units=1` 单分片、`page_rows=2`、10 条 CDC 变更→11 条输出；未覆盖扩缩容/待命、多分片、窗口/定时器/维表/区间连接状态、16 MiB 状态或 500 行输出上限、高吞吐和持续压测。
- 故障注入为 SIGKILL `flowra-worker` 后由运维显式 `jobs.cancel` 旧 run 并在另一 Worker 重提同代次作业（人工接管/重提交）；没有自动检测-取消-重调度（[B1](streaming-candidate.md)）。
- 输入仅为 PostgreSQL 触发器 CDC（`mode=cdc`）。Kafka/envelope 未在该生产拓扑下复跑：Kafka mTLS→stream-worker→Doris 的真实服务链见 [A4 证据](evidence/stream-e2e/summary.json)，但那条链由测试宿主直接驱动 native-v1、未经过 Coordinator 调度/签名策略/cgroup；**Kafka+Doris 与 A3 生产拓扑的组合仍未验证**。
- 未验证策略轮换/撤销、错误摘要拒绝、旧代次长会话、槽位满载并发、Coordinator 重启恢复、RustFS/PostgreSQL 故障切换与备份恢复、10 分钟持续/F24 72 小时长稳和性能基线。因此本基线只补充 A3 的本地功能范围，不构成生产就绪。

## 故障与恢复语义（A5，2026-12-29）

[test_stream_faults.py](../scripts/test_stream_faults.py) 在真实 PostgreSQL 16 TLS、临时 vault、真实 stream-worker 进程与 Docker 服务上验证故障行为；证据 [summary.json](evidence/stream-faults/summary.json)、[run.txt](evidence/stream-faults/run.txt)、[prefix-pg.txt](evidence/stream-faults/prefix-pg.txt)（修复前既有行为）、[prefix-blackhole.txt](evidence/stream-faults/prefix-blackhole.txt)（修复前缺陷）、[coord-auto-advance.txt](evidence/stream-faults/coord-auto-advance.txt)（Coordinator 自动重排观察）、[environment.txt](evidence/stream-faults/environment.txt)、[regression.txt](evidence/stream-faults/regression.txt)。最终 `--suite all` **31 项检查通过**，systemd 单元 80.714 秒、CPU 14.822 秒、内存峰值 215.5 MiB（含大状态构造）。复现：

```sh
cd /mnt/d/flowra
FLOWRA_F16_BIN_DIR=/root/flowra-f20-target/release \
FLOWRA_STREAM_FAULTS_SUMMARY=/root/flowra-e2e/stream-faults-summary.json \
python3 -B scripts/test_stream_faults.py --suite all
```

**PostgreSQL 故障（已实测的既有行为）。** 连续 `continuous-v1` 流运行中：终止 `processor` 连接（`pg_terminate_backend`）、重启单个 PostgreSQL 实例、在 `stream_runs`/`batches` 事务执行中重启（测试用 `BEFORE UPDATE` 触发器 `pg_sleep` 命中提交窗口）、以及把 `stage` 设为只读后新建 worker 写入，当前实现都会快速失败为 `stream_store_unavailable`，不会静默停住或继续写入。实测耗时（最终 run）：终止连接 0.109 秒、服务重启 1.062 秒、提交中途重启 0.959 秒；连接关闭后 advisory lock 归零；提交中途重启的事务原子回滚（`next=5` 且 outbox 5 行，无半批次）；只读期间 `status` 仍可读，位点/输出不前进。故障解除后重新提交同配置、同代次/分片的作业，会从共享 `stream_runs` 续跑并输出逐条一致、无缺重。

**网络黑洞缺陷与最小修复。** 修复前若 worker 与 PostgreSQL 之间 TCP 被静默丢弃（iptables `OUTPUT DROP`），共享库调用没有客户端超时，30 秒内没有错误返回（实测等待超时，含强制清理共 54.0 秒），对应“无限阻塞”风险。本次在 `crates/flowra-stream-io/src/worker/mod.rs` 为 `initialize`/`claim`/`load`/`save` 增加 20 秒客户端上界（`STORE_TIMEOUT`）：前两者及 `load` 超时返回 `stream_store_unavailable`，`save` 超时返回 `stream_commit_unknown`（事务是否提交不明，按 fail-closed 处理，共享事务是唯一对账点）。未加入自动重连或重试；源分页原有 30 秒超时与 `profile` 的 5 秒连接超时保持不变。修复后同一黑洞测试在 20.098 秒返回 `stream_store_unavailable`，事件/位点/outbox 不变，advisory lock 释放，重新提交后恰好补齐待处理输出。新增单测 `store_timeouts_are_bounded_and_keep_their_failure_code`；`cargo test --locked -p flowra-stream-io` 9 项通过，严格 Clippy 与 `cargo fmt --all -- --check` 通过。

**失败后的恢复步骤。** `stream_store_unavailable` / 提交结果不明时：保持停写，检查 `stream_runs`（`next`/`sent`/`revision`）、`stream_outputs` 与 `batches`；确认旧作业/旧插件进程已结束且 advisory lock 已释放；修复数据库连通性与可写性（只读或主备切换后需让 profile 指向可写主库，当前不自动换主/换地址）后，用相同配置与 `generation`/`unit` 重新提交作业。`stream_commit_unknown` 时应先重读共享 run 行确认事务实际结果，再决定是否重提；不要手改位点或直接删除 `stream_outputs`。

**Coordinator 故障（开发拓扑观察，不是生产拓扑结论）。** 在 `examples/dev_cluster` 生成的 1 Coordinator + 2 Worker（回环地址、SQLite 作业库，但共享真实 PostgreSQL 16 暂存/源库）上，连续 `continuous-v1` 作业运行中 SIGKILL Coordinator：stream-worker 插件进程在 0.26 秒内停止，停机期间写入的新 CDC 变更不会推进位点或 outbox（3 秒观察），advisory lock 为 0。以同一配置重启 Coordinator 后 Worker 重连，被中断的旧 run 不会静默留在后台：观察到既有调度器将旧 run 置为 `Recovering` 或重新排队为 `Starting`（generation 2，previous Running），并在部分运行中自动消费了待处理变更（[coord-auto-advance.txt](evidence/stream-faults/coord-auto-advance.txt) 记录 `Running` + 自动推进到 offset 6）；最终运行中旧 run 为 `Recovering` 且未推进。测试随后显式 `jobs.cancel` 旧 run（终态 `Cancelled`），确认无插件进程/无 advisory lock 后在 worker-b 重新提交：最终分支从 offset 4 续到 6，另一分支在自动推进后再补一对变更续到 8，outbox 均逐条准确、无缺重。未实现自动调度（B1），也不把既有重排行为当作本轮新增能力；**生产拓扑（签名策略/cgroup/RustFS）下的 Coordinator 故障未验证**，也未验证多 Coordinator 选主。

**大状态与边界。** 用长 group key 的 keyed-sum 状态构造接近上限的 run 行（4500 个唯一分组、约 3.9 KiB 键、`page_rows=100`；引擎键上限为 4096 字节，最初 6.9 KiB 键的夹具被以 `invalid_key` 拒绝，因此改为更多较小键）。第 42 页（`next=4200`、`sent=4200`）提交后 `stream_runs.body` 为 **16,677,547 字节**（距 16,777,216 字节上限差 99,699 字节）；第 43 页（4300 组）触发 **`stream_state_full`**。失败页整体回滚：run 行仍在第 42 页、outbox 仍为 42 批/4200 行，`page` 为空、状态可读；`status` 仍返回 `next=4200`、`outputRows=4200`；重试同一页再次显式返回 `stream_state_full` 且无写入；对最后一个有效状态执行 `drain` 成功（`epoch=2`、`paused=true`）。该溢出是确定性的，恢复需要新建流/计划（当前不支持原地缩小状态）；没有静默截断。本轮未覆盖 500 行/4 MiB 输出批次、8 分片 fanout/恢复和恰好 16 MiB 的 DB 边界；未做性能基线。

**边界与未验证项：**
- 未做真实主备提升、异步/同步复制或 IP 切换；只读测试在新建连接的首个写入路径拒绝（`initialize`/`claim`），不是在线主库切只读后的连续会话切换。连接黑洞只覆盖 worker→单个 PostgreSQL 的存储调用；“save 超时后服务端实际已提交”的提交不明窗口未在线上强制注入。
- Coordinator 故障仅在开发拓扑验证；生产拓扑（共享 metadata/对象存储、签名策略、cgroup、1C+3W）下的 Coordinator 杀进程/重启未跑。没有自动故障检测、自动重调度、Coordinator 高可用或租约接管；旧 run 的自动重排是既有调度器行为，本轮只记录并用取消+重提验证恢复。
- 大状态仅 keyed-sum 状态与 16 MiB run 行上限；未验证 500 行/4 MiB 输出、8 分片、状态迁移/升级、10 分钟持续/F24 72 小时长稳或吞吐。不得据此宣称生产就绪。

## 生产拓扑扩缩容与状态迁移（A7，2026-12-29）

[test_stream_scale.py](../scripts/test_stream_scale.py) 复用 [test_stream_prod.py](../scripts/test_stream_prod.py) 的 production 拓扑夹具（1 Coordinator + 3 Worker 的 Docker 网络命名空间、非回环地址、mTLS、Ed25519 签名 native 策略、共享 PostgreSQL 16 + RustFS、真实 cgroup v2 委派与签名校验；每个 Worker 配置 `slots=2, cpuMillis=2000, memoryMiB=1024`，每个分片/standby/控制作业 `1 slot/1000m/512MiB`），经 `jobs.submit` 驱动两个流。证据：[summary.json](evidence/stream-scale/summary.json)、[run.txt](evidence/stream-scale/run.txt)、[environment.txt](evidence/stream-scale/environment.txt)、[regression.txt](evidence/stream-scale/regression.txt)、[iteration-frozen-page-timeout.txt](evidence/stream-scale/iteration-frozen-page-timeout.txt)（失败迭代记录）。最终 `--suite all` **20 项检查通过**，脚本内部 35.95 秒，systemd 单元 38.500 秒，CPU 14.903 秒，内存峰值 407.6 MiB。复现：

```sh
cd /mnt/d/flowra
FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \
FLOWRA_STREAM_SCALE_SUMMARY=/root/flowra-e2e/stream-scale-summary.json \
python3 -B scripts/test_stream_scale.py --suite all
```

**lookup 缓存迁移（1→2→1）。** `lookup` 流使用 `SELECT o.*, r.name FROM orders o LEFT JOIN LOOKUP regions r ON o.region = r.id FETCH PROFILE catalog`，维表为独立 `dims.public.regions`。gen1/units=1（worker-a）处理两笔订单后缓存键 `[1]`/`[2]` 位于分片 0；随后删除维表行（缓存失效时 LEFT JOIN 只能得到 null）。先提交 gen2/units=2/unit=1 的 standby 作业，再提交 gen1 `rescale`（units=2，worker-c）→ epoch 2；旧 gen1 作业结束，gen2 unit0 在 worker-a、standby unit1 在 worker-b 启动，状态中分片 0 键 `[[1]]`、分片 1 键 `[[2]]`。再写入两笔订单：输出仍使用迁移后的缓存名 east/west（维表行已删除），6 条输出与独立期望逐条一致。再 `rescale` gen2→units=1（worker-c）→ epoch 3，旧 gen2 作业结束，gen3 unit0 的分片 0 合并键 `[[1],[2]]`；此时提交 gen2 的旧代次作业得到 `Failed` + `stale_generation`，位点保持 `next=6, sent=6`；随后写入最后两笔订单，6 条输出仍用缓存名且无重复/缺口；取消运行作业后 advisory lock 归零。

**tumbling window 状态/定时器迁移与故障（1→2→4、drain/resume、杀 Worker）。** `win` 流使用 `SELECT region, SUM(amount) FROM orders GROUP BY region, TUMBLE(ts,60000)`；窗口在 60 秒结束时刻触发，输出顺序为所属分片、定时时间戳、首次注册顺序（用文档化的 SHA-256 key-group 哈希独立计算 key→unit 与期望事件）：

- gen1/units=1：4 条窗口 0 事件（east 10+20、west 5、north 7）缓冲出 3 个定时器、0 输出（`next=4, sent=0`），分片 0 的 keyed map 为 east=30/west=5/north=7。
- 预置 gen2/units=2/unit1 standby + `rescale` gen1→units2 → epoch 2：west 迁到分片 0，east+north 迁到分片 1（各 1/2 个定时器）；再缓冲窗口 1 的 4 条事件，六个定时器均在。
- 预置 gen3/units=4/unit2、unit3 两个 standby（worker-c）+ `rescale` gen2→units4 → epoch 3；gen3 unit0/unit1 在 worker-a/worker-b 启动。状态为：分片 0 west（2 个定时器，sum 5/2）、分片 1 空、分片 2 east+north（4 个定时器，sum 30/5 与 7/3）、分片 3 空——六个定时器与全部键完整迁移。旧代次 gen2 作业被 `stale_generation` 拒绝。
- 写入 watermark 130000（源记录 8）：由迁移后的定时器触发窗口 0/1，按分片/定时顺序精确输出 6 条：west-0=5、west-1=2、east-0=30、north-0=7、east-1=5、north-1=3；触发后定时器与窗口 sum 清空，四分片 watermark 均为 130000。
- `drain` gen3 → epoch 4、`paused=true`，gen3 各分片作业结束；暂停期间写入窗口 2 的三条事件（east 100、west 200、north 300）与 watermark 200000（源记录 9..12），1 秒内 `next` 保持 9、`sent` 保持 6；`resume` gen4 → epoch 5、`paused=false`，启动 gen5 四个分片作业后准确输出窗口 2 三条（west 200、north 300、east 100，sourceSeq 12），`sent=9`。
- 故障：写入窗口 3 三条事件与 watermark 300000（源记录 13..16）前，SIGKILL 持有分片 3 的 worker-c；被杀分片作业进入既有调度器的 `Recovering` 状态，测试显式 `jobs.cancel` 旧分片作业并在确认剩余 3 个 advisory lock 后才注入下一页。分片 0 冻结页面（本次为三条窗口 3 事件，watermark 作为下一页；`next=13`、`sent=9`、`page=3`、`parts=[part,part,part,null]`），outbox 保持 9 行——冻结页不可见、未提交。在 worker-b 提交 gen5/unit3 替换作业后，冻结页提交，随后 watermark 页触发窗口 3；最终 `next=17, sent=12`，12 条输出与独立期望逐条一致，定时器/keyed map 清空、四分片 watermark=300000、`page` 为空、`parts=[null,null,null,null]`。取消全部在跑分片作业后 advisory lock 归零（槽位/资源释放）。

**边界与未验证项：**
- 单宿主 Docker 网络命名空间模拟，不是独立物理机/机架/可用区；1 Coordinator、单 PostgreSQL、单 RustFS；3 Worker×2 slots。仅覆盖 lookup 1→2→1 与 window 1→2→4（含 drain/resume）；未覆盖 8 分片/units>4、并发多流资源竞争、生产拓扑下的 rollback 控制动作（R29 开发拓扑与 F21 引擎测试覆盖回滚/区间连接缓冲迁移，本轮未在生产拓扑复跑 interval JOIN）。
- lookup 未配置 TTL/水位过期，也未发送维表 delete/retract 失效消息；缓存迁移通过“删除维表行后仍命中缓存名”验证。window 仅固定 60 秒窗口、不允许迟到，未断言 late 端口、500 行/4 MiB 输出边界或状态迁移/升级。
- 故障注入为 SIGKILL worker-c（持有分片 3）后显式取消旧作业并在 worker-b 重提；观察到既有调度器将中断作业置为 `Recovering`，但本轮未实现也不依赖自动重调度（B1）；未强制覆盖 standby 超时、页提交中途杀 Worker 或 Coordinator 故障。cgroup/TLS/签名状态未在本脚本重新采样，沿用 A3/A5 同一 production 夹具与 A3 证据。
- 无性能基线或 ≥10 分钟长稳；Windows 9952 评审服务同时运行，时间仅作功能记录。不得据此宣称生产就绪或 F24 完成。

## PostgreSQL 逐键对账与受控修复

由维护者在源所在库安装 [postgres-reconcile.sql](../ops/postgres-reconcile.sql)。只用于**已备份、明确允许修复的独立镜像**。远程目标应先按共同位点导入隔离表，结果由维护者复核后另行切换。禁止向日常 Worker 授权。函数使用调用者权限，需有源及 feed 读取、表锁及镜像写入权限。两个表主键与列签名须一致，拒绝源表自身、触发器、外键、规则、生成列、RLS 及不支持的类型。每侧至多 100000 行。锁会阻塞写入，使用维护窗口、READ COMMITTED、短事务和外部语句时限。

```sql
SELECT generation,next_seq,valid FROM flowra_cdc.status;
SELECT flowra_cdc.reconcile('audit.orders_copy', 1, 120);
```

审阅 missing、extra、different、两侧摘要并确认允许删除多余和替换不一致的镜像行后，在新事务中用相同参数及第四个参数 confirmation 再调用。源位点、身份、表或数据改变需重新审阅。函数在事务内重新核对，按主键和行二进制内容修复并复查，差异非零整体回滚。确认值绑定本次输入，无授权作用。恢复使用镜像备份，禁止反向覆盖源。

## 本地验证与缺口

- [真实 PostgreSQL 用例](../scripts/test_stream_worker.py)使用 Ubuntu 24.04 WSL2、Docker PostgreSQL 16、TLS、临时 vault、委派 cgroup v2、1 Coordinator 和 2 Worker。开发拓扑两片分别由 Studio HTTP 与 CLI 提交。验证缓存、权限、超时、杀插件进程、配额回滚、跨页恢复、切换待命、旧代拒绝、镜像修复和旧确认拒绝。运行命令见 [CI](../.github/workflows/rust.yml) 的 studio 作业。
- [背压用例](../scripts/test_stream_transfer.py)使用 1 Coordinator、3 Worker、共享 PostgreSQL 和 RustFS，两个数据身份通过 mTLS 直传。在 65536 字节窗口延迟 ACK，Chromium 核对 A 有背压、B 为零，确认后另一笔发送完成。初测空共享目录误报 catalog_corrupt，已修复并保留空目录断言。有插件的 Worker 协商 v9，未注册插件时无直传样本。普通浏览器用例覆盖等待调度、取消和移动布局。
- [全链真实服务用例](../scripts/test_stream_e2e.py)（2026-12-29）在 Ubuntu 26.04 WSL2、Docker 29.1.3、PostgreSQL 16-alpine、Kafka 3.9.1 mTLS、Doris 4.1.5 all-in-one（BE 前 TLS 终结）上，以独立的 `flowra-stream-worker`、`flowra-doris-sink`、`flowra-stream-settle` 进程验证 Kafka 输入→常驻 `continuous-v1`（`page_rows=2`、单分片）→共享批次→Doris 交付→自动确认/回收。**23 项检查通过，110.9 秒**；证据 [summary.json](evidence/stream-e2e/summary.json)、[run.txt](evidence/stream-e2e/run.txt)、[environment.txt](evidence/stream-e2e/environment.txt)、[regression.txt](evidence/stream-e2e/regression.txt)（含构建、Rust 单测、严格 Clippy、F16 54 项与 PostgreSQL 流 41 项同版回归）。复现：`CARGO_TARGET_DIR=/root/flowra-f20-target cargo build --locked --release -p flowra-stream-io --bins`；把 `flowra`、`flowra-stream-worker`、`flowra-stream-settle`、`flowra-doris-sink` 放入同一目录后执行 `FLOWRA_F16_BIN_DIR=<目录> FLOWRA_E2E_SUMMARY=<摘要路径> python3 scripts/test_stream_e2e.py`。覆盖：角色权限与运行时越权拒绝、Kafka mTLS 无证书拒绝、6 条输入形成 3 个两行批次、`--max` 有界自动确认、`Label Already Exists` 阻断（重复运行仍阻断且 outbox 与 Doris 行数不变）、人工核对后用 `confirm_output` 恢复、强杀 stream-worker 后共享检查点续跑（无缺重）、`partial_load` 阻断且严格表为空。该用例由测试宿主直接驱动 native-v1 进程并按轮续期，未走 Coordinator/Worker 生产拓扑（[流式新候选 A3](streaming-candidate.md)）；A3 生产拓扑下 PostgreSQL CDC→stream-worker 的调度与杀 Worker 恢复基线见上节。所有数据为一次性合成数据，不构成生产就绪。
- 开发控制面和共享存储夹具不能证明生产多主机、性能或跨区容灾。2026-12-29 已用真实 Kafka mTLS、Doris 4.1.5 与独立 sink/settler 进程验证单分片直接 native-v1 驱动下的正常交付、重复 label、partial_load 与 stream-worker 强杀重启恢复；并在 A3 生产拓扑（1C+3W、production、mTLS、签名策略、cgroup v2、共享 PostgreSQL/RustFS）下验证 PostgreSQL CDC→stream-worker 的 `jobs.submit` 调度、杀 Worker 后人工重提交恢复与旧代次拒绝（见上节）。A5 已补单实例 PostgreSQL 故障/只读/网络黑洞有界失败、开发拓扑 Coordinator 杀进程停写与重提恢复、接近 16 MiB 运行状态边界；A7 已补生产拓扑 lookup 1→2→1 缓存迁移、tumbling window 1→2→4 状态/定时器迁移、standby/rescale/drain/resume、旧代次拒绝与杀 Worker 冻结页重提恢复（均见上节）；A6 已在同一 production 拓扑复核 F20 保存点/任务版本迁移（见 [F20](f20.md#生产拓扑复核a62026-12-29)），并实测流运行行不走 `checkpoints.migrate`（`run_not_found`）、不能原地改计划（`stream_plan_mismatch`）；仍未验证生产拓扑 rollback/interval JOIN/8 分片、真实主备提升与 IP 切换、生产拓扑 Coordinator 故障与高可用、自动重调度（B1）、Kafka+Doris 与 A3 生产拓扑的组合、500 行/4 MiB 输出边界、Doris 多 BE 与提交超时后的自动恢复、settler 单例/租约与异常告警（A10）、任意状态格式升级、流运行行的状态/布局迁移、`sync_managed` 生产路径和 F24 的 72 小时综合长稳。无新性能基线，不作吞吐或外部精确一次承诺。

Windows 上 Rust 格式、严格 Clippy、工作区构建通过。串行工作区测试 367 通过，0 失败，50 个标记忽略的用例未计入通过数。Linux TLS 与调度脚本 41 项通过（19.82 秒）。Studio 语法检查和 Chromium 21 张界面截图流程通过，慢读另测 1 张。首次浏览器用例预期运行后拒绝，实测无授权的制品未被注册，作业等待调度，已按实际状态复核原因和取消。新增 AI 任务映射时范围清单未同步、区间连接夹具使用非对称边界的两次失败均已修正，保留原严格校验。远端结果按提交另查。

提交 `f487808` 启用真实共享库的 F20 七项进程测试通过（25.38 秒）。[PR 作业](https://github.com/dabaicai001/flowra/actions/runs/52323336205/job/161823373497)和[推送作业](https://github.com/dabaicai001/flowra/actions/runs/52323329406/job/161823351599)均在 PostgreSQL 容器启动前失败。远端 Docker 禁止在自动分配的子网上指定容器 IP。测试改为先取 Docker 可用地址池，再显式建网，保留证书 IP 验证。临时口令通过进程环境传入，不打印在失败命令中。

在 `70d5485` 基础上追加 0.1.1 续跑验证。两个执行分片各用 1000 ms 单轮时长，先提交第 11 个输入，等待 2.3 秒后再写入，均处理到位点 12 且 sessionRounds 至少为 2。切换到第 5 代后旧分片正常退出。再次提交单分片，续跑后取消，验证 Cancelled 和数据库分片锁释放。旧宿主、控制动作误用连续模式均拒绝。本地调度回归共 44 项通过（22.07 秒）。初测取消夹具误传已返回的作业详情，服务按预期拒绝 /assignments，改回原提交配置后通过。新包需按新摘要签名、授权并重载，旧 0.1.0 与单轮配置可继续运行。

可在 [stream-worker 测试](../scripts/test_stream_worker.py)的 systemd-run 命令上另加 `--setenv=FLOWRA_STREAM_SOAK=600`。该隔离场景在独立流上每秒写一个编号订单，300 秒时强杀 Worker A，通过调度取消旧作业并将新作业指定到 B。期望 600 秒后逐行比对所有 600 个源序号、输出序号、主表与维表字段，差异为零。这里检验的是人工指定接管路径，未测自动故障选点或外部目标写入。

[5d49ec2 的 PR 运行](https://github.com/dabaicai001/flowra/actions/runs/52325962452/job/161832406864)暴露了另一个启动时序问题。PostgreSQL 镜像的临时初始化服务已接受本地连接，但数据库尚未建成，首次 DDL 报 `database "flowra" does not exist`。就绪探针改为对最终 TCP 端点执行 `sslmode=verify-full` 的目标库查询，每轮容器名称独立，仍在 60 秒内等待。三次冷启动后立即执行批次表 DDL 均成功。完整短流程复测 44 项通过（21.73 秒）。

**10 分钟持续写入实测。** 提交 `5d49ec2`、PostgreSQL 16.16 TLS，单分片每秒 1 笔，第 300 秒强停 A 后显式调度到 B。600 笔共享输出序号、顺序、端口、主表与维表内容逐条一致，差异 0。含启动和短流程共 45 项通过，625.88 秒。见[每分钟采样与二进制摘要](evidence/stream-worker/600s.json)。本次执行在就绪探针变更前启动。
