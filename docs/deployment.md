# Flowra 0.1 部署与运行手册

[P11 运维手册](p11.md) 说明受认证采集、告警、就绪探针、扩缩容、升级回退和停写冷备恢复。新建同步可选 Rust MySQL 源 1.2.1 与目标 1.2.0。部署前保留旧产物及恢复清单，禁止修改已发布任务固定版本。[P12](p12.md) 记录准入缺口。

托管 Rust MySQL 1.2.0 须按 [P10](p10.md) 在所有节点统一配置 `storage.lifecycle` 与 `storage.sync_checkpoint_history`。先用 `dry_run=true` 核对用量与候选。为 `p10/` 专用命名空间授予最小删除权限，保留对象版本和一致的元数据备份。生产部署禁止混用不同桶、前缀或集群，既有任务不得替换固定产物。

使用 PostgreSQL 共享元数据时，Coordinator 先检查本地控制身份、Worker 信任列表与管理凭证，再参与选主。同一个数据库只承载一个集群。旧版单主切换前必须排空并隔离旧进程。两个版本均支持相同栅栏时，先逐台替换备机，确认待命后再让主。多地址、日志、主节点切换、升级及回退见 [P09 运行说明](p09.md)和[排障手册](troubleshooting.md)。本文后续的单节点开发例子不验证主备切换。

[P06d 升级与回退](p06d.md#升级与回退) 要求暂停同步并排空旧作业，备份共享元数据后成对升级 Coordinator 和插件 Worker。控制协议 v8 与 v7 不混用。Worker 需要读取同一套共享作业、同步与检查点记录。已写入新版托管作业记录时禁止直接降级。

[P01a 宿主](p01.md) 已通过本地与远端 CI 验收（仅宿主侧），使用 Worker 独立授权和内核隔离；[P03](p03.md) 已交付跨主机 TLS/mTLS、节点 PKI、加密密钥库与 MySQL TLS/凭证基础（本地隔离验证）；[P02b](p02b.md) 已交付共享存储运行时切换（显式 `storage` 配置使用 vault 凭证、PostgreSQL 16/MySQL 记录契约与 S3 不可变对象；WSL 真实 PostgreSQL/RustFS 1 Coordinator + 3 Worker 主库恢复切换验证与[远端 CI run 51527252071](https://github.com/dabaicai001/flowra/actions/runs/51527252071) 七作业通过）。此处的 `dev_cluster` 生成配置显式标记 `mode:"development"`，仅用于单机开发。P04–P12 完成前不要将本手册用于生产；无 `storage` 的本机 SQLite/目录路径仍只允许开发验收。

[项目首页](../README.md) · [路线图](roadmap.md) · [开发排期](development-plan.md) · [排障手册](troubleshooting.md) · [F07 验收记录](f07.md)

**适用范围：** Flowra 0.1 本地开发环境（F01–F07）与 P03 的本机安全配置验证。本手册描述能够从空目录构建、生成隔离开发配置、启动一个 Coordinator、多个独立 Worker、Studio 和管理 CLI 的步骤；P03 跨主机形态所需的非回环配置、CA/证书签发/轮换/吊销、管理/Studio TLS、加密 vault 与 MySQL TLS 字段见 [P03 实现与验收](p03.md)。**当前仍不是生产发行版**：`dev_cluster` 只生成回环开发配置、单 Coordinator 与本地 SQLite；生产高可用、Rust 连接器与备份/长稳仍待交付。目标部署架构见[系统架构](architecture.md)。

> **P00 生产就绪专项审查（2026-12-23）：当前仍只能在本地开发环境使用本手册，F14 已暂停，尚无生产部署手册。** P03 已补齐跨主机传输与凭证配置基础，但 F10–F13 同步向导/MySQL 连接器仍是本地原型；Python 连接器、回环监听、本地 SQLite/文件暂存与单 Worker 同步不满足生产要求。正式生产路径必须按 P01–P12 继续完成 Rust 连接器、共享持久存储实际切换、真实资源隔离、多 Worker 分片、高可用、可观测性和多机故障恢复/备份演练后再编写生产部署/升级/回滚/备份恢复手册（P11/P12）。差距与源码证据见 [P00 审查报告](p00.md) 与 [P03 边界](p03.md#已知限制与交接)。

## 1. 已验证环境与前置条件

| 项目 | 要求 / 0.1 实测 |
| --- | --- |
| 操作系统 | Windows x64（Windows 11 10.0.26300 本地验收）；Ubuntu 24.04（Studio CI）。控制与数据通道限定 IPv4 回环 |
| Rust | stable 1.98.0，`edition = "2024"`；使用仓库 `Cargo.lock` 的 `--locked` 构建 |
| 构建工具 | C/C++ 编译工具链与 CMake（`aws-lc-rs` 需要）；从源码重建示例插件另需 `wasm32-unknown-unknown` 目标与 Python 3；仓库已提交 `examples/plugins/*/plugin.wasm`，日常部署无需重建 |
| Node.js | 仅浏览器 E2E 需要；本地验收为 Node 24.22.0、Playwright 1.60.0 Chromium；CI 使用 Node 22 |
| 网络 | 本机回环 TCP 端口；生成的开发证书有效期为一天。不需要外网、数据库、账号或外部凭证 |
| 磁盘 | 构建目录 `target/`（数 GB）以及运行目录 `run/cluster/`；运行数据为本地 SQLite 与插件文件 |

同一台主机只运行本手册描述的开发集群；不要复用生产数据、真实账号或真实连接串。运行的配置、证书、令牌和 SQLite 文件不要提交到版本库。

## 2. 组件与拓扑

```text
浏览器 ──HTTP 127.0.0.1:9752──▶ flowra-studio（只代理 /api/v1/*）
                                      │ 回环管理 API（令牌只在代理进程内）
                                      ▼
flowra CLI ──回环管理 API──▶ flowra-coordinator ──TLS 1.3 控制长连接──▶ flowra-worker × N
   │                              │ jobs.sqlite / management.sqlite / plugins/（本地共享目录）
   └──回环管理 API──▶ 各 Worker（可读自身 execution、reload、shutdown 等）

Worker A ⇄ Worker B：独立的有界数据通道（F04 合成记录直传），业务记录不经过 Coordinator。
```

| 可执行文件 | 角色与职责 | 监听 / 连接 | 持久化与共享 |
| --- | --- | --- | --- |
| `flowra-coordinator` | 唯一调度器；排队、分配、资源预留、幂等操作、目录与审计 | `control.address` 为 Worker 接入监听；`management.address` 为回环管理监听 | `control.job_store` → `jobs.sqlite`；`management.store` → `management.sqlite`；`control.plugins` → 共享插件目录 |
| `flowra-worker` | 在不少于一个独立进程中执行 probe、exchange、插件作业 | 主动连接 `control.address`；`management.address` 读取自身状态 | 与 Coordinator 指向同一个 `control.plugins` 目录；不写 `jobs.sqlite` |
| `flowra-studio` | 嵌入式 Studio 页面与同源 HTTP(S) 代理；不执行插件、不直接改库 | 开发显式 `--development` 回环，默认 `127.0.0.1:9752`；非开发须 `--listen` 非回环+TLS | 读取 Coordinator 配置中的 `management` TLS、令牌/vault 与发现文件；草稿由管理 API 保存在 `management.sqlite` |
| `flowra` | 非交互 JSON CLI；能力发现、读取、`invoke`、校验/提交、运行状态与取消 | 依 `--config` 找对应进程的 `management` 发现文件 | 不保存业务数据；幂等、操作记录与审计由目标进程保存 |

只有 Coordinator 可以被多个 Worker 与控制台访问；Studio 和 CLI 都依赖同一套管理 API 与权限模型。**没有 Worker 时作业只能等待，不会在 Coordinator 内执行。**

## 3. 从空环境初始化

以下以仓库位于 `D:\flowra`（Windows）为例；Linux/macOS 将可执行文件后缀和路径分隔符换为对应形式。

### 3.1 构建

```powershell
Set-Location D:\flowra
$env:CARGO_BUILD_JOBS = "1"   # 内存有限的机器可限制并行度；不是必需
cargo build --locked --workspace --bins --examples
```

生成的二进制在 `target\debug\`：`flowra-coordinator.exe`、`flowra-worker.exe`、`flowra-studio.exe`、`flowra.exe`；初始化示例在 `target\debug\examples\dev_cluster.exe`。Linux/macOS 无 `.exe`。

验证构建：

```powershell
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

### 3.2 生成隔离的开发凭据与配置

```powershell
D:\flowra\target\debug\examples\dev_cluster.exe
```

在**当前工作目录**下生成 `run/cluster/`（不覆盖已有目录，已存在时失败退出）。不要把该目录生成在已有生产或验收现场上。内容如下：

| 文件 | 用途 |
| --- | --- |
| `coordinator.json`、`worker-a.json`、`worker-b.json` | 三个进程的配置；`worker-a`/`worker-b` 的节点 ID、标签、槽位与直传对端各不相同 |
| `pki/`、`ca.der`、`*.der`、`*.key`、`*.trust.pem` | 一天有效的开发 CA、带节点身份 SAN 的证书/私钥与 trust bundle；兼容副本供旧开发配置使用。私钥 0600，只用于本地开发 |
| `admin.token`、`viewer.token` | 32 字节随机的管理身份令牌（只写进对应进程可读的配置引用，不进入页面或日志） |
| `plugins/` | 共享插件目录（启动时不存在则创建；安装后放入内容寻址产物） |
| 运行时生成：`coordinator.management.json`、`worker-a.management.json`、`worker-b.management.json` | 各进程实际管理地址、角色与 PID；不含令牌 |
| 运行时生成：`jobs.sqlite`、`management.sqlite` | 作业与调度账本；管理请求幂等、操作、审计、草稿与确认 |

若需放在其他运行目录，从该目录执行同一 `dev_cluster` 可执行文件即可；后续把 `--config` 指向其真实路径。生成器使用固定控制端口 `127.0.0.1:9751`。端口被占用或要从零重建时：

1. 停止该目录的全部进程并做好需要保留的备份。
2. 将旧 `run/cluster` 移走（不要在有活动进程时删除）；在空闲端口上重新生成，或复制一套新目录后把三个配置的 `control.address` 统一改成同一空闲回环端口。
3. 不同集群不要共用令牌、证书、节点 ID、数据库或插件目录。

也可在仓库根直接运行 `cargo run --locked --example dev_cluster`，结果同样是仓库根的 `run/cluster`。`dev_cluster` 只用于本地开发并显式写入 `mode:"development"`；跨主机 PKI、加密 vault、证书签发/轮换/吊销见 [P03](p03.md)，认证助手例如 `flowra security pki-issue/rotate/revoke`。

## 4. 启动、验证与停止

### 4.1 启动顺序

在仓库根目录（与生成的 `run/cluster` 对应）打开独立终端：

```powershell
# 终端 1：Coordinator（必须最先启动；--console 从标准输入读取开发命令）
D:\flowra\target\debug\flowra-coordinator.exe --config run\cluster\coordinator.json --console

# 终端 2、3：两个独立 Worker 进程
D:\flowra\target\debug\flowra-worker.exe --config run\cluster\worker-a.json --console
D:\flowra\target\debug\flowra-worker.exe --config run\cluster\worker-b.json --console

# 终端 4：Studio 页面与代理
D:\flowra\target\debug\flowra-studio.exe --development --config run\cluster\coordinator.json --listen 127.0.0.1:9752
```

进程启动后标准输出先打印一行 `event:"started"` JSON 日志；Worker 随后在约 200 ms 内自动注册并通过心跳续租（租约 3 秒）。`--console` 只用于开发手测；不使用 `--console` 时进程不监听标准输入，适合后台运行。Studio 打印 `studio_started` 后浏览器打开 `http://127.0.0.1:9752`。**先启动协调端/Worker，再打开 Studio 或 CLI**：在线管理接口只在进程运行期间可用。

### 4.2 最小健康检查

将构建出的 `target\debug` 加入 `PATH`（或使用其绝对路径）后，以下只读命令应返回退出码 0 与单个 JSON 对象：

```sh
flowra --config run/cluster/coordinator.json capabilities --json
flowra --config run/cluster/coordinator.json --identity viewer capabilities --json
flowra --config run/cluster/coordinator.json resources list node --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json invoke process.health --json
flowra --config run/cluster/coordinator.json config validate --json
```

预期：`capabilities` 列出 10 个资源类型与 16 个操作（含 F08 的 `operator`/`plan` 与 `plans.validate`/`plans.publish`/`plans.shards`），并返回 `streamOperators` 与 `planningDefaults`；`resources list node` 返回 `worker-a` 与 `worker-b`，各有 `session`/`seq`/`resources`；Worker 自读节点时出现 `execution.capacity/reserved/free`。如果返回退出码 4 和 `service_unavailable`，按[排障手册](troubleshooting.md#2-先判断哪一层不可用)逐层检查。F08 的计划校验、发布与分片试算只在 Coordinator 可用，详见 [F08 指南](f08.md)。

### 4.3 安装示例插件并让 Worker 使用

仓库已带可安装的示例插件目录：`examples/plugins/normalize`（0.1.0）、`examples/plugins/normalize-v2`（0.2.0）、`examples/plugins/synthetic-source`。安装路径由 **Coordinator 进程按自己的工作目录解析**，推荐传绝对路径。

准备 `install.json`（路径按实际仓库位置替换）：

```json
{ "path": "D:\\flowra\\examples\\plugins\\normalize" }
```

```powershell
Get-Content install.json -Raw | flowra --config run\cluster\coordinator.json invoke plugins.install --request-id install-normalize --json
flowra --config run\cluster\coordinator.json plugins list --json
flowra --config run\cluster\coordinator.json --identity viewer plugins list --json
```

- 安装会校验清单/表单/schema/产物摘要、保存不可变版本并递增目录修订号；同 `--request-id` 同输入重放返回原响应，修改输入返回 `request_conflict`。
- 新安装或启停插件后，**运行中的 Worker 不会自动更新已注册快照**。在 Worker 控制台输入 `reload`，或以管理员身份调用 Worker 的管理接口：`flowra --config run/cluster/worker-a.json invoke process.reload --request-id reload-a --json`。等待其重新连接并注册插件摘要。未 reload 的作业会以 `plugin_unavailable` 等待，不会换版本或绕过约束。
- Studio 点“刷新目录”或用 `GET /api/v1/plugins` 读取同一目录；在页面完成节点表单、草稿保存、运行设置、试算与受限预览。完整的交互见 [Studio 指南](f06.md)、[F06a 运行设置](f06a.md)。

F10–F13 的 MySQL 可信进程插件不是 WASM 示例：源插件 `org.flowra.mysql.snapshot@0.3.0` 需要 Worker 私有源连接别名文件与 `FLOWRA_SOURCE_POLICY`，目标插件 `org.flowra.mysql.sink@0.2.0`（F12 验收版本为 0.1.0，F13 增加只读 `test` 与校准 `rebase` 后升版）需要独立的目标别名文件与 `FLOWRA_SINK_POLICY`（条目中 `sourceStage` 指向同一 Worker 的源暂存目录）。两份授权文件只在 Worker 私有目录保存，安装后分别核对 `plugin.py` 摘要并 `reload`。配置、所需数据库权限与回退见 [F10](f10.md)、[F11](f11.md)、[F12](f12.md) 与 [F13](f13.md)。未授权的 Worker 不会通告对应插件，也不得使用生产账号或共享/生产数据。

F13 的连续同步在 Studio“同步”页面由五步向导创建并由同一 Coordinator/Worker 编排；本机开发与验收应为源、目标使用两个独立隔离的 MySQL 8.0 实例。源实例需要 ROW/FULL 行镜像、`binlog_row_metadata=FULL`、CRC32、至少 3600 秒日志保留和 `REPLICATION CLIENT/SLAVE`；目标实例只需目标库写权限与独立目标别名，不应与源共用该实例，否则目标账本 DDL 可能进入源 binlog 导致同步按源端契约停止。F13 不新增部署进程或依赖；`FLOWRA_F13_TARGET_PORT` 只是集成脚本选择第二隔离实例端口的测试环境变量，不是 Coordinator/Worker 配置。

### 4.4 正常停止

按 **先 Studio（可选）→ Worker → Coordinator** 的顺序停止：

- 控制台输入 `shutdown` 或发送 Ctrl+C；进程打印 `stopped` 后退出（正常退出码 0）。
- 或用管理 CLI 的受确认操作（需要管理员）：先 `flowra --config run/cluster/coordinator.json invoke process.shutdown --dry-run --json`，从 `result.confirmation.token` 读取一次性令牌，再 `flowra ... invoke process.shutdown --request-id stop-1 --confirm TOKEN --json`。令牌绑定身份、操作、输入指纹与时长（默认 60 秒；配置项 `management.confirmationTtlMs`）；完整字段见 [F05a 接口](f05a.md)。
- 强制终止进程（任务管理器/`kill -9`）可模拟故障：Worker 的租约会在最多约 3 秒后过期并在 Coordinator 节点列表消失；重启会建立新 `session`。但强杀不会执行清理逻辑，可能有残留发现文件或未落盘数据，仅用于故障演练。

不要在停止前删除或覆盖 `jobs.sqlite`、`management.sqlite` 或 `plugins/`；需要保留草稿、幂等结果、审计与任务历史时先按第 6 节备份。

## 5. 配置参考

配置必须为 UTF-8 JSON，大小不超过 16 KiB，未知字段会被拒绝。顶层字段：

| 字段 | 适用角色 | 说明 |
| --- | --- | --- |
| `role` | 两者 | `coordinator` 或 `worker`，必须与可执行文件一致 |
| `node_id` | 两者 | 1–64 字符 `[A-Za-z0-9._-]`；也是默认发现文件名与日志身份 |
| `max_pending` | Coordinator | 排队上限，默认 `1024`，范围 `1..=65536`；Worker 不允许设置 |
| `control` | 两者 | 可选；省略即 F01 无控制/无调度器模式（只适合兼容性验证，不是 0.1 完整功能） |
| `management` | 两者 | 可选；省略则该进程不提供管理 API，CLI 只能对其做本地 `config validate` |

`control` 内的 `ca`、`certificate`、`key`、`job_store`、`plugins` 以及 `management` 的 `store`、`tokenFile`、`discovery` 都相对**配置文件所在目录**解析。不要只复制 JSON 而漏掉同目录的证书/令牌。

### 5.1 `control`

| 字段 | 说明 |
| --- | --- |
| `address`、`advertise_address` | 顶层 `mode:"production"`（默认）要求 Coordinator 监听具体非回环地址与非零端口（通配监听须同时配 `advertise_address`），Worker 的 `address` 是 Coordinator 的非回环可达地址；`mode:"development"` 只允许回环端口。Worker 还需 `server_name` 与 `server_id` 校验 Coordinator 证书 DNS/IP SAN 与节点身份（Production 必填） |
| `ca`、`certificate`、`key`、`revocations` | CA 信任包（单个 DER 或 PEM bundle，轮换宽限期可含新旧 CA）、节点叶/私钥文件；Production 还须配置 `revocations` 撤销序列号文件（`pki.json`）。私钥文件 0600，不进配置/镜像/日志/仓库；可用 `flowra security` vault 封存与受控导出 |
| `workers` | 仅 Coordinator；映射 Worker ID → 该节点有效叶证书的 trust bundle（可含轮换中的新旧叶，1–32 个 ID）。TLS 握手校验 CA 链、节点身份 SAN、允许列表、过期与吊销；新增 Worker 必须先签发证书并同步 trust bundle |
| `job_store` | 仅 Coordinator 可设。使用共享 `storage` 时作业持久化到共享元数据后端。无共享存储的开发环境可用 `jobs.sqlite` |
| `plugins` | 开启插件目录，Worker 还需 `resources.capabilities` 含 `"plugin"`。使用共享 `storage` 时目录和产物从共享后端读取，各节点只使用可重建的缓存。无共享存储的开发进程需指向同一实际目录 |
| `production`、`native_policy` | P07 起，顶层 `mode:"production"` 强制 Coordinator 和 Worker 执行严格插件准入，省略或关闭 `control.production` 都不能绕过。开发环境可以显式开启相同策略。仅 Worker 可配置 `native_policy`，逐个授权原生产物的版本、摘要、权限、平台和磁盘配额 |
| `resources` | 仅 Worker。配置 `slots` 1–8、`capabilities` 1–8 个唯一能力名、`pool`（默认 `default`）、`labels` 最多 8 个键值对、`cpuMillis` 1–1000000、`memoryMiB` 1–1048576。调度预留必须匹配实际可用资源。原生插件按每单元规格实施 CPU 和内存硬隔离，严格策略还要求 Linux cgroup v2 整盘 IO 配额，见 [P01](p01.md) |
| `transfer` | 仅 Worker，可选的 [P07 数据块直传配置文件](p07-transfer.md)。需要共享存储、原生策略、专用数据身份和双向 TLS。使用 `process.health` 核对 `transfer.remoteHits`、`remoteBytes` 和 `peakInFlightBytes` |
| `exchange` | 可选，仅需要 F04 直传的 Worker；含 `peers`（对端 ID → trust bundle）、`batch_records`、`consume_delay_ms`。Production 须配置非回环 `listen` 与每个 peer 的 `peer_addresses`（Development 默认回环）；两端互列 `peers` 并持有可用于数据服务端的证书。直传仍只承载当前有界合成流/插件契约，不是生产多表 CDC 数据面；详见 [F04](f04.md) 与 [P03](p03.md) |

`resources.plugins`、`resources.exchangePeers` 是运行派生字段，不能直接写在配置中。节点的资源、标签、能力和插件摘要会进入注册快照；`reload` 或重启后才会刷新。修改静态配置须重启对应进程，同时遵守证书、数据目录和版本兼容要求。

### 5.2 `management`

```json
{
  "management": {
    "address": "127.0.0.1:0",
    "store": "management.sqlite",
    "checkpointDir": "checkpoints",
    "confirmationTtlMs": 60000,
    "apiWorkers": 8,
    "apiQueue": 64,
    "requestTimeoutMs": 5000,
    "syncTickMs": 120,
    "identities": {
      "admin": { "role": "admin", "tokenFile": "admin.token" },
      "viewer": { "role": "viewer", "tokenFile": "viewer.token" }
    }
  }
}
```

- `address` 按顶层 `mode` 校验：开发模式只允许回环，Production 要求非回环具体地址；`advertise_address` 可指定通配监听对外公布的地址，发现文件带实际地址、`tls` 与 `serverName`。写端口 `0` 仅开发模式使用。
- `store` 为本地 SQLite 文件（默认 `management.sqlite`），集中保存幂等请求、操作记录、审计事件、确认令牌、草稿与 F08 的计划版本；不要与 `job_store` 混用同一文件。F08 首次启动会把管理库 schema 从版本 1/2 迁移到版本 3（仅新增 `plans` 表）。F09 不改管理库 schema。
- `checkpointDir` 可选，默认 `checkpoints`（相对配置文件所在目录解析；必须是非空、非 `:memory:`、最多 8 级路径的文件路径），仅供 Coordinator 使用：目录内为 F09 共享检查点库 `checkpoints.sqlite`（schema v1）与 `snapshots/<sha256>.json` 状态快照及临时上传文件。该目录是本地开发用共享存储模拟，不能放到不可靠或不受保护的共享盘；Worker 忽略它，所有检查点操作经 Coordinator 管理 API 完成。备份/恢复与回退须连同此目录一起处理，旧二进制不读取它。
- `identities` 1–8 个、至少一个 `admin`；名称与 `node_id` 规则一致。开发模式可用 `tokenFile`（普通文件、拒绝符号链接、16–256 个 ASCII 图形字符、≤4 KiB）；`tokenSecret` 从加密 vault 读取，Production 要求 `tls`、`vault`、`vaultKeyFile`（或 `FLOWRA_VAULT_KEY_FILE`）且所有身份使用 `tokenSecret`，拒绝明文 tokenFile。vault 中令牌可用 `flowra security vault-rotate` 保留明确 previous 宽限窗口，`vault-finalize` 关闭；管理服务在新连接重载，旧令牌按窗口失效，不写配置/日志/审计。密钥库文件 0600，主密钥来自外部文件或密钥服务；格式见 [P03](p03.md)。
- `tls { ca, certificate, key, serverName }`：Production 必填，提供 TLS 1.3 管理 API 与证书/服务器名校验；CLI/Studio 按配置验证。开发模式可省略以下发回环明文。
- `discovery` 可选，相对文件名；默认 `<node_id>.management.json`。文件由进程以临时文件+重命名发布，包含实际 `address`、`nodeId`、`role`、`pid`、`startedAtMs`，不含令牌；CLI/Studio 依它连接管理 API。
- `confirmationTtlMs` 默认 60000，范围 10–3,600,000；目前仅 `process.shutdown` 声明需要确认。
- P08 管理 API 使用固定请求线程池（`apiWorkers` 默认 8、范围 1–64）与有界队列（`apiQueue` 默认 64、范围 1–4096）。[每连接总时限](p08-deadlines.md) `requestTimeoutMs` 默认 5000，范围 100–60000 毫秒，从接收连接起计算，覆盖排队、TLS 握手与全部网络读写。队列满时开发明文连接尽力返回 `server_busy`，TLS 连接直接关闭。已提交的变更不会随网络超时撤回，重试前核对原请求和持久状态。
- 同步控制循环运行于独立 `sync-controller` 线程，间隔 `syncTickMs`（默认 120、范围 20–5000 毫秒），使用独立的 Store 连接。版本接口 `server.api` 暴露 `rejectedBusy`、`deadlineExceeded`、在途与峰值请求数、控制器 tick 指标。
- `viewer` 可以读资源/调用只读操作，但所有写操作都返回 `permission_denied`；0.1 没有对象级 ACL、用户账号、CSRF/登录会话或审计导出。Studio 以进程 `--identity` 代浏览器访问，不能暴露到不受信网络。

### 5.3 `storage`（P02b 共享存储切换）

顶层可选 `storage`：显式配置后，Coordinator/Worker 的管理草稿、幂等请求、操作/事件、计划/同步任务、调度作业、插件目录/制品、检查点决议/清单与快照使用共享后端；`management.store`、`checkpointDir`、`control.job_store` 的本地文件不再是权威状态，`storage.cache_dir` 与 `plugin-cache` 等本地目录只是可删除重建的缓存。示例（字段为 snake_case；凭证名不是凭证值）：

```json
{
  "storage": {
    "metadata": {
      "backend": "postgres",
      "host": "pg.internal",
      "port": 5432,
      "user": "flowra",
      "database": "flowra",
      "password_secret": "metadata-password",
      "ssl_mode": "verify_full",
      "ca_cert": "tls/pg-ca.pem",
      "connect_timeout_ms": 10000
    },
    "objects": {
      "backend": "s3",
      "endpoint": "https://s3.internal:9000",
      "region": "us-east-1",
      "bucket": "flowra",
      "prefix": "prod",
      "access_key_secret": "objects-access",
      "secret_key_secret": "objects-secret",
      "max_object_bytes": 67108864,
      "multipart_threshold": 8388608,
      "part_size": 8388608,
      "request_timeout_ms": 30000
    },
    "vault": "vault.json",
    "vault_key_file": "master.key",
    "cache_dir": "storage-cache",
    "cache_max_bytes": 67108864,
    "migrate": false
  }
}
```

- `metadata.backend` 支持 `postgres`/`mysql`；所有数据库/S3 凭证只通过 `flowra security vault-set` 写入加密 vault，用 `*_secret` 名称引用（名称不是密码），主密钥来自外部 `vaultKeyFile`/`FLOWRA_STORAGE_VAULT_KEY_FILE`（或 `FLOWRA_VAULT_KEY_FILE`，也可继承 `management.vaultKeyFile`）。不要把密码、访问密钥或真实连接串写进配置/仓库/日志。
- Production 配置要求数据库 `ssl_mode:"verify_full"`（MySQL 还需 `ca_cert` 与 `server_name`）和 HTTPS endpoint；`ssl_mode:"disable"`/`allow_insecure_http:true` 只允许显式 development 隔离夹具。`metadata.host` 与 endpoint 由 `mode` 校验，回环/明文开发配置不得带入生产。vault 文件权限 0600，主密钥不随 vault 同处明文分发。
- 首次启用共享存储须先按 [P02a 迁移契约](p02.md) 建 schema；`migrate:true` 仅在显式运维授权下允许启动时把旧 schema 前进到当前版本，永不降级更新版本；运行时发现更新 schema 会拒绝启动。禁止双写或删掉 `storage` 回退到本地 SQLite/目录来继续生产写入。
- 本地 `cache_dir`/`plugin-cache`/`checkpoint-cache` 只作可校验重建缓存（默认 `storage-cache`，`cache_max_bytes` 有界）；清空后必须从共享对象存储与元数据恢复。对象层仍是 S3 兼容 P02a 适配器；真实多主机/高可用/备份恢复/长周期运行见 P04–P12。

### 5.4 Rust MySQL 源连接器（P04；性能验收未完成，不得据此宣称生产就绪）

实现、限制与真实服务验证见 [P04](p04.md)。当前部署注意：

1. 使用 `cargo build --release --locked -p flowra-mysql-source -p flowra-mysql-sink --bins` 构建本平台 Rust 产物。将 `flowra-mysql-source`、`flowra-mysql-sink` 分别复制到两个独立打包目录，改名为 `plugin.bin`，与各自 `connectors/mysql-*-rust` 的 `plugin.toml` 和 `schema.json` 一同安装。[P07 范围分片](p07-shards.md) 使用 `org.flowra.mysql.source@1.1.0` 和 `org.flowra.mysql.sink@1.1.0`。为新产物单独核算摘要并授权，不要提交二进制或覆盖历史版本。
2. Worker 控制配置仍需 `plugins` 目录与 `native_policy` 路径；策略文件条目包含完整 `artifact`（id/version/digest）、`permission: "rust-source-v1"` 与平台。Worker 进程（或服务管理器）还需提供三个绝对路径环境变量：`FLOWRA_NATIVE_PROFILES`（0600 非秘密 profile JSON）、`FLOWRA_VAULT`（P03 加密 vault）、`FLOWRA_VAULT_KEY_FILE`（0600 密钥文件）。宿主不继承其它环境变量；对经核验的托管同步目标步骤，宿主还会注入非秘密 `FLOWRA_NATIVE_SYNC_FENCE`（`syncId/generation/attempt` JSON）供目标插件执行事务内栅栏，见 [P06e](p06e.md)。口令/S3 密钥在 vault 中设置（`flowra security vault-set ...`），profile 只引用名称；不要把栅栏变量写入 Worker 配置或镜像。
3. profile 示例（`mode` 默认 production；本地夹具用 `development`，生产必须 `verify_full` + `ca_cert` + `server_name`，S3 端点必须 HTTPS；`state` 支持独立 PostgreSQL/MySQL 元数据存储，`migrate` 仅在受控迁移时显式设为 true）：

```json
{
  "profiles": {
    "source-p04": {
      "mode": "production",
      "mysql": {
        "host": "mysql.internal", "port": 3306,
        "user_secret": "p04-mysql-user", "password_secret": "p04-mysql-password",
        "database": "flowra_source", "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/mysql-ca.pem", "server_name": "mysql.internal",
        "connect_timeout_ms": 10000
      },
      "state": {
        "backend": "postgres", "host": "metadata.internal", "port": 5432,
        "user_secret": "p04-pg-user", "password_secret": "p04-pg-password",
        "database": "flowra_runtime", "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/pg-ca.pem", "connect_timeout_ms": 10000,
        "migrate": false
      },
      "objects": {
        "endpoint": "https://objects.internal:9000", "region": "us-east-1",
        "bucket": "flowra-runtime", "prefix": "p04",
        "access_key_secret": "p04-s3-access", "secret_key_secret": "p04-s3-secret",
        "allow_insecure_http": false, "max_object_bytes": 1073741824,
        "multipart_threshold": 8388608, "part_size": 8388608,
        "request_timeout_ms": 30000
      }
    }
  }
}
```

4. **源 MySQL 与元数据存储必须分离**：若元数据与源共用同一 MySQL 实例/binlog 流，句柄写入自身会触发增量位点推进；P04 实测/推荐使用独立 PostgreSQL 16 或独立 MySQL 实例作为共享元数据。
5. 原生连接器当前只支持 InnoDB 单表、单一非空整数主键与受支持标量列；增量模式拒绝生成列/外键，要求 MySQL 8.0、ROW/FULL/FULL 元数据、CRC32、未压缩/未加密 binlog；`follow_seconds` 只接受 `0`。Worker 单次分配时限在 P06b 起由任务 `timeoutMs` 配置（默认 60000，范围 1000–86400000）；跨批常驻会话、自动分段与大表连续追平仍归 P06/P08；`scripts/test_p04_mysql_source.py` 只能在 WSL/Linux 一次性 Docker 服务上运行，不能替代多主机生产验收。

6. 使用私有 CA 时，节点 `storage.objects.extra_ca_cert` 指向相对于配置目录的 PEM 文件，连接器 profile 同步设置 `objects.extra_ca_cert`。升级先分发信任包。回退至不支持此字段的二进制前需要恢复原受信存储配置，不能关闭 HTTPS 验证。
7. P07 将多表组拆成单表提交单元。按 [分片契约](p07-shards.md) 设置 `rangeShards`，并给每个可调度的 Worker 安装相同源、目标版本及授权。启用 [数据块直传](p07-transfer.md) 时，Worker 自动向经核验的托管分配注入 `FLOWRA_TRANSFER_CONFIG` 和 `FLOWRA_TRANSFER_MODE`。不得从任务或表单传入证书、私钥、节点地址或这些宿主变量。严格准入要求策略条目中的 `disk` 包含实际整盘 `major`、`minor` 与正值 `bytesPerSecond`。无法落实硬隔离时拒绝启动。

### 5.5 Studio 进程选项

```text
flowra-studio [--config PATH] [--identity NAME] [--listen ADDR] [--timeout-ms N]
              [--development] [--tls-cert FILE --tls-key FILE [--tls-ca FILE]]
```

`--config` 默认 `run/cluster/coordinator.json`（或 `FLOWRA_CONFIG`）；`--identity` 默认 `admin`（或 `FLOWRA_IDENTITY`），用 `viewer` 启动只读页面；`--listen` 默认 `127.0.0.1:9752`。开发模式必须显式传 `--development`，只能回环且不能与 TLS 参数同用；非开发模式必须给 `--tls-cert`/`--tls-key` 并监听非回环具体地址，可选 `--tls-ca` 要求浏览器客户端证书。`--timeout-ms` 范围 1–600000。Studio 不执行插件，不持有业务数据面；配置里的 Coordinator 令牌仅由 TLS 代理进程使用，不会出现在 HTML/JS/日志中。

### 5.6 CLI 全局选项与退出码

`flowra [--config PATH] [--identity NAME] [--timeout-ms N] [--json] <command>`；默认配置为 `run/cluster/coordinator.json`，默认身份 `admin`，默认超时 10 秒。退出码：

| 退出码 | 含义 |
| --- | --- |
| 0 | 成功（包括提交/查询返回合法 `Pending`） |
| 2 | 输入、配置、未知字段、算法版本等校验错误 |
| 3 | 无权限、确认缺失/无效/过期 |
| 4 | 服务离线、超时、暂时不可用（如无调度器） |
| 1 | 其他失败（请求/任务冲突、资源不存在、存储失败等） |

完整命令、错误信封、幂等与确认语义见 [AI CLI 文档](ai-cli.md)、[F05a](f05a.md)；真实覆盖核对见 [F07](f07.md)。

## 6. 备份、升级与回退（本地开发）

0.1 开发夹具默认持久状态就是本地文件，没有远程元数据库、迁移工具或自动备份。**若配置了 P02b `storage`**，权威状态在外部 PostgreSQL/MySQL 与 S3 兼容对象存储；此时备份必须覆盖共享数据库与对象（本地 `management.sqlite`/`checkpoints/`/`plugin-cache` 不能作为恢复依据）。P02b 的域隔离脚本演示了停写后 `pg_dump` 恢复到第二个主库并清空本地缓存重建，但不是生产备份方案；正式备份/恢复演练归 P11/P12，详见 [P02b 边界与回退](p02b.md#生产影响风险与限制)。下面步骤仅适用于本地开发/验收环境：

1. **停写**：正常停止 Studio、所有 Worker、Coordinator。不要在运行中复制 SQLite 或 vault。
2. **备份**：复制整个 `run/cluster` 目录（配置、`pki/` CA/叶/trust bundle/撤销状态、开发令牌、加密 vault 与外部主密钥、`plugins/`、`jobs.sqlite`、`management.sqlite`、F09 `checkpoints/` 与发现文件）；备份包含开发私钥/令牌，按秘密妥善保管且不提交。P03 生产形态下备份/轮换/吊销的密钥必须在离线管理员环境单独受控保存，主密钥不与 vault 同处明文分发；详见 [P03 回退与限制](p03.md#已知限制与交接)。
3. **升级**：用同一版本、同一次构建的二进制替换 Coordinator 与全部 Worker；不要混用不同控制协议版本（F05 插件协议为 v5，[F10](f10.md) 携带插件列表时要求 v6，F04 数据通道要求对应证书用途与对端配置）。启动后检查健康、节点注册与插件摘要，再验证一个小作业。替换二进制前保留旧版本及原数据备份。
4. **回退**：停止全部进程，切回旧二进制并使用与其匹配的备份数据。**不要假定旧版本能直接读新数据库**：管理库 schema、`jobs.sqlite` 的作业记录以及草稿/策略字段均可能在里程碑间变化；F05a/F06/F06a/F08/F09 的文档记录了不兼容情况。特别是 F08 把管理库升级到 schema 版本 3（新增 `plans` 表）后，F07 及更早二进制会以 `unsupported management store version` 拒绝启动；回退前必须恢复升级前的管理库备份，不要手工改版本号。F09 保持管理库 schema 3，但其 `management.checkpointDir` 是新增可选字段：F08 二进制会拒绝配置中显式写出的 `checkpointDir`，回退到 F08 前需停止 Coordinator 并从配置移除该字段（使用原配置备份即可）；`checkpoints/` 目录不被 F08 读取，若要保留 F09 检查点或之后再次前进，请与配置一起备份/保留该目录，不要手工改版本号或删除快照。最稳妥的方式是恢复升级前的完整 `run/cluster` 备份；若只是回退插件，停写后恢复 `plugins/` 与相应数据库备份并重启/`reload`。
5. **重新生成/轮换证书**：开发证书一天有效；P03 后使用 `flowra security pki-rotate-node` 保留旧/新叶 trust bundle 宽限，`pki-revoke` 撤销旧序列号并向所有节点同步 `pki.json`；`pki-rotate-ca` 把新 CA 加入 bundle，所有节点叶迁移后再 `pki-retire-previous-ca`，不能只替换单节点或只更新单机撤销表。证书过期或私钥泄漏立即停写、吊销并重新签发；不得以关闭 TLS、降级明文或回环恢复服务。作业/管理库是否沿用取决于二进制版本兼容性，不能默认跨集群复用。

生产级升级、备份恢复和密钥轮换属于后续里程碑；详见 [F05a 回退说明](f05a.md#6-限制回退与下一步)、[F06 持久化说明](f06.md#持久化兼容与回退)、[F06a 回退](f06a.md#复现与回退)、[F08 边界与回退](f08.md#边界未验证项与交接) 与 [F09 边界与回退](f09.md#边界未验证项与交接)。

## 7. 部署验收清单

- [ ] 从锁定依赖构建出 `flowra-coordinator`、`flowra-worker`、`flowra-studio`、`flowra` 与示例初始化器。
- [ ] 在一个全新目录生成独立 CA、令牌和三个配置；没有覆盖旧目录或复用生产材料。
- [ ] 同时运行 1 个 Coordinator 与至少 2 个 Worker，`resources list node` 返回两台独立 `instance/session`；无 Worker 时作业保持 `Pending`（可用无控制模式或停掉 Worker 核对）。
- [ ] 安装示例插件后未 `reload` 的 Worker 保持旧快照、作业等待 `plugin_unavailable`；`reload` 后同一作业在匹配 Worker 完成。
- [ ] `viewer` 能读目录/节点/队列/草稿并试算，但写插件、草稿、预览、取消、关闭都被拒绝；管理员在确认后可以关闭进程。
- [ ] Studio 能看到同一目录、草稿与节点快照；修改草稿后 CLI 读到同一内容；受限预览只读且无目标写入。
- [ ] 按 [F07 验收记录](f07.md) 运行自动验收，核对 AI 覆盖清单、资源争用、优先级、节点约束、断连重连、四种算法和资源释放。
- [ ] 停止顺序与数据备份、凭据保护符合团队要求；不要把 `run/`、`*.token`、`*.key` 或真实样本提交进仓库。

故障定位、等待原因与恢复路径见[排障手册](troubleshooting.md)。
