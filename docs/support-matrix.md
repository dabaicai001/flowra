# Flowra 0.2 生产候选支持矩阵与已知限制

[首页](../README.md) · [文档中心](README.md) · [预发布评审](release-readiness.md) · [流式新候选台账](streaming-candidate.md)

本矩阵记录冻结候选 `5a1e1eb` 的能力和限制。复核过程见 [F14](f14.md) 第 5 节，最终结论见[第 6.5 节](f14.md#final-review)。

> **2026-12-29 新流式候选（准备中）。** 本矩阵仍绑定 0.2 冻结候选 `5a1e1eb`。新候选（F15–F23、R27–R30、UI-02，含按用户决定隐藏的 SQL 前端入口）的范围、本地证据、缺口与未验证项见[流式新候选台账](streaming-candidate.md)；本页尚未扩展新候选的矩阵行，不能当作新候选的支持矩阵。

**先读结论：**

- **F14 实现者自评通过。** 独立用户验收、发布授权和 F24 的 72 小时综合长稳仍未完成。
- F15–F23 的证据只覆盖[联合记录](f14-f20.md)所列场景。流式画布、Kafka/Doris/PostgreSQL、SQL 和保存点迁移均不属 0.2。
- **证据绑定口径。** F14 在 `5a1e1eb` 上只重跑了 P10 600 秒、P07 完整重跑与冻结候选 F06a 浏览器路径（[f14](f14.md) §3）；P12c 的准入清单绑定 `134e7df`（[review.json](evidence/p12c/admission/review.json)），其余 P 证据绑定各自记录中的提交。下表的“有证据”表示仓库实现与所列 P 记录/原始证据支持，**不表示已在 `5a1e1eb` 上重新实测**。缺少的绑定与未验证项见 [f14](f14.md) §6。

## 状态口径

| 标记 | 含义 |
| --- | --- |
| **已实现·有证据** | 代码已交付，所指 P 记录/原始证据在隔离环境有实测；不等于 0.2 或生产验收 |
| **受限** | 已实现，但有明确边界、门槛差距或未覆盖场景；差距原样保留 |
| **未验证** | 实现或接口存在，但缺目标环境/候选级验证 |
| **不支持** | 明确不提供，或禁止进入 0.2 生产路径 |
| **开发中** | F15–F23 按各自范围自评，不属 0.2 |

生产部署的操作步骤见[部署与运行手册](deployment.md#production)，故障处置见[排障手册](troubleshooting.md#prod-troubleshooting)。本文中的性能数字均来自隔离测试环境，不是生产 SLA。

## 1. 版本与部署形态

| 能力/形态 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| 0.2 生产候选冻结版本 | 候选冻结 | `5a1e1eb`；[5a1e1eb-binaries.sha256](evidence/f14/5a1e1eb-binaries.sha256)、[f14](f14.md) §1.1、[environment.txt](evidence/f14/environment.txt) | 候选级证据链仍缺：P12c 清单绑定 `134e7df`、P06 修复回归原始 JSON 丢失（仅摘要，[regression-summary.txt](evidence/p06-timeout-fix/regression-summary.txt)）、P07 插件版本未记录、进程扫描范围见 L7 |
| 跨主机生产模式 | 已实现·有证据 | [p03](p03.md)（3 命名空间 36 项、P12c 44 项，[p03.json](evidence/p12c/p03.json)）；[p07-docker](p07-docker.md)；[p09](p09.md)；[p12c](p12c.md) | 生产模式强制非回环、TLS/mTLS、共享存储与签名原生策略；Docker 网络命名空间模拟独立主机，不推断物理机、机架或可用区失效；单宿主共享内核/磁盘 |
| 本地开发模式（`mode:"development"`） | 仅开发 | [deployment](deployment.md) §1–§4、§6–§7；[f07](f07.md) | 显式回环、`tokenFile`、本地 SQLite/目录、无签名策略；**不得用于生产或生产验收**，不得作为生产回退路径 |
| 0.3 流式画布 / 0.4 更多计算入口 | 开发中 | [联合记录](f14-f20.md) · [流作业](stream-worker.md) | Rust Worker 持续会话、受限 SQL、维表回查、检查点与分片切换、慢读背压诊断、独立镜像修复已做本地验证。自动续调与生产迁移待验。 |
| 正式发行/发布授权 | 不支持/未取得 | [f14](f14.md) §6.1、§7；[p12c](p12c.md) | 无 0.2 发行版；F14 验收与发布授权相互独立；F24 的 72 小时综合长稳未执行 |

## 2. 组件能力矩阵

### 2.1 Coordinator

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| 管理 API（能力目录、资源、invoke、幂等、操作记录、确认、审计） | 已实现·有证据 | [p03](p03.md) §3；[p12c](p12c.md) §R16；[ai-cli](ai-cli.md)；[p12c/p03.json](evidence/p12c/p03.json) | 当前为**角色级**授权（admin/viewer），无逐表/逐列自定义 ACL；TLS 管理入口的 viewer 仅可读 node、process、security、algorithm 及 `process.health`/`process.observe`/`security.status`，其余资源、事件、操作结果与预览需 admin |
| 管理 API TLS 1.3 与 `management.tls` | 已实现·有证据 | [p03](p03.md) §3；[p03.json](evidence/p12c/p03.json)；[deployment](deployment.md#52-management) | Production 必填 `tls`、`vault`、`vaultKeyFile`，所有身份用 `tokenSecret`、拒绝明文 `tokenFile`；发现文件只给地址/角色/PID，不含令牌；轮换/确认令牌绑定凭证，旧确认令牌在升级/轮换后失效 |
| 管理 API 连接总时限与背压 | 受限 | [p08](p08.md)；[p08-failure.json](evidence/p12c/p08-failure.json)；[p08/verification.json](evidence/p08/verification.json) | `requestTimeoutMs`、`apiWorkers`、`apiQueue`、队满 `server_busy`；P08 管理压力延迟中位数 **+17.086%**（预设 ≤10%，超出 7.086 个百分点），按用户 2026-12-28 口径记通过并保留差距；部分轮 `deadlineExceeded` 非零 |
| PostgreSQL 主租约 / Coordinator 高可用 | 已实现·有证据 | [p09](p09.md)（六次切换 P50/P95/P99 10.140/12.323/12.323 秒）；[docker-preflight.json](evidence/p09/docker-preflight.json)；[storage-preflight.json](evidence/p09/storage-preflight.json)；F14 [p10-600s.json](evidence/f14/p10-600s.json) | 仅 `storage.metadata.backend:"postgres"` 支持自动竞选；`coordinator_lease_ms` 默认 9000、范围 6000–15000，不能用于 Worker、MySQL 元数据或无共享存储。**MySQL 元数据无 HA、不能部署多个写主**。PostgreSQL 唯一写主、主备提升由基础设施负责，Flowra 不实现数据库选主；客户端/Studio 不自动发现新主，需切换入口 |
| 写入栅栏与失租退出 | 已实现·有证据 | [p09](p09.md) §写入和接管；[p12c](p12c.md)（P09 storage 接管 13.712 秒/对账 27.735 秒）；[storage.json](evidence/p12c/storage.json) | 共享批写在事务内锁租约行并在操作前后复核；未当选连接拒写 `dispatch.*`/`checkpoint.*`/`management.sync`；失租或续租不明即终止进程由外部管理器重启；**应用栅栏不能限制绕开 API 的数据库管理员**；禁止删除租约行、清零 epoch 或在运行中降级 schema |
| Worker 注册允许列表与候选预检 | 已实现·有证据 | [p03](p03.md)；[p09](p09.md) §P09 滚动升级补验；[p06b](p06b.md) | `control.workers` 是 Worker ID → 有效叶 trust bundle 的允许列表（1–32）；竞选前检查本地控制/管理身份，错误身份 `identity_mismatch`、缺凭证 `cannot open credential`；预检不替代实际握手，也不保证待命期间证书不过期 |
| 共享插件目录与不可变制品 | 已实现·有证据 | [p02b](p02b.md)；[p05](p05.md)；[p06f](p06f.md) | 共享后端时目录/制品以共享元数据 + 内容寻址对象为准，本地仅可重建缓存；已发布任务固定 `id@version@digest`，不静默升级；安装/启停后需 Worker `reload` |
| 健康与监控接口 | 已实现·有证据 | [p11](p11.md) §采集和探针；[p09](p09.md) §监控和回退 | `process.health` 返回 `leadership.role/epoch/leaseMs/workers`、`server.api` 并发/队满/时限指标；健康快照只供观测，写权由事务检查决定；`process.observe` 每次最多 16 个互异同步 ID，采样写审计 |

### 2.2 Worker

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| 控制面 mTLS 与节点身份 | 已实现·有证据 | [p03](p03.md) §2、§验收场景；[p03.json](evidence/p12c/p03.json)（44 项） | 控制面强制 mTLS；校验 CA 链、节点 SAN/角色、允许列表、过期、吊销；每次新握手重载本机证书、对端 trust 与 `pki.json`；撤销表为文件分发序列号集合，**无签名 CRL/OCSP 在线服务**；既有长连接不会在线中途重加密，需新连接/显式重连 |
| 0.2 控制协议版本 | 已实现·有证据 | [T20-A](v02/records/T20-A.md)（控制协议 **v10** 全双工；[workers](workers.md)）；[p06d](p06d.md)、[p06e](p06e.md)（`PLUGIN_PROTOCOL=8`）；`5a1e1eb` 源码 | 0.2 冻结候选 `5a1e1eb` 为插件协议 **v8**；T20-A 工作树控制连接统一为 **v10**（与插件订单协议 v8 解耦），v1–v9 轮询 Worker 一律 `incompatible_version`，不降级、无长轮询；v10 内只有当前实现版本，跨协议切换见 T36/T37；F14–F20 历史的 v9 直传计数协商已被 v10 心跳取代且不属 0.2 冻结候选 |
| 插件签名策略（`.sig`/`.trust`、Ed25519） | 已实现·有证据 | [p12c](p12c.md) §R14、§同版复验；[faults.json](evidence/p12c/faults.json)（运行中撤销 4.262 秒、待确认保留、差异 0） | 生产强制 `control.native_policy` 指向已签名 `flowra.native.v1` 文档；发布方离线 Ed25519 签名，Worker 只读 64 字节信任文件（32 字节公钥 + 32 字节策略 SHA-256）；策略 ≤64 KiB，目录不可被 Worker/插件写入；信任锚不得来自插件包；`dependencyLockSha256` 与依赖清单/构建的对应关系由发布审查核实；签名覆盖整份文档，换签影响全部在途授权；运行中每 500 ms 复查，不保证最坏停机时间 |
| 签名策略失败语义 | 已实现·有证据 | `crates/flowra/src/plugin/native.rs`；[p01](p01.md) §验证输入 | 无授权/策略无效/摘要或权限不符 `native_not_authorized`；运行中撤权/变更 `native_authorization_revoked`；生产缺 `disk` 授权 `disk_quota_required`；非 Linux 或 `bytesPerSecond=0` `isolation_unavailable`；历史 Python 包 `legacy_python_disabled` |
| 原生插件宿主与常驻复用 | 已实现·有证据 | [p01](p01.md)；[p04](p04.md)；[p05](p05.md) | 受信原生进程以 `native-v1` 帧通信（单帧 ≤4 MiB、响应 ≤8 KiB），同一分配内复用连接/缓冲区；不支持跨作业共享授权；无脚本/WASM 权限混用；生产路径只用 Rust，Python 仅历史原型 |
| 资源隔离：Linux cgroup v2 | 已实现·有证据 | [p01](p01.md) §运行与信任边界；[p12c](p12c.md) §同版复验（1 槽/2 CPU/1024 MiB、委派 cgroup v2、真实块设备） | 每分配独立 cgroup v2 叶组，写 CPU/内存/交换/IO 限额，`cgroup.kill` 清理，最小 reaper 处理 Worker 异常退出；需委派 cgroup v2 子树（`FLOWRA_CGROUP_ROOT`，默认 `/sys/fs/cgroup`）与 `+cpu +memory +io`；不支持设备/缺失委派/配置失败拒绝启动；整机掉电或内核崩溃后的残留组治理未在 P01a 验证 |
| 资源隔离：Windows Job Object | 受限 | [p01](p01.md) §运行与信任边界、§证据、限制与回退；[p01/acceptance.json](evidence/p01/acceptance.json) | Windows 可兑现 CPU 硬上限、Job 内存硬上限与进程树清理；**Windows 不支持 Job IO 限速**，带 `disk` 的生产签名授权在 Windows 被拒（`isolation_unavailable`），不能以无约束运行代替。生产签名原生连接器实际只在 Linux 验证；Windows 可用于 Studio/CLI/开发或非磁盘配额宿主验证 |
| 任务失联/接管与旧代次隔离 | 已实现·有证据 | [p07](p07.md)（强杀 `worker-a` 后 `worker-b` 6.651 秒接管）；[p12c](p12c.md)（P07 7.085/11.715 秒）；[f14/p07.json](evidence/f14/p07.json) | Worker 租约约 3 秒；Worker 调用前核对分配、代次与共享决议；失联后应用调度重分配；固定单 Worker 的同步不会自动改用其他节点，多表动态放置可重分配；旧分配/旧代次被拒；禁止手工改分配/代次 |
| Worker 间数据块直传（FRT1） | 已实现·有证据 | [p07-transfer](p07-transfer.md)；[p07](p07.md)；F14 [p10-600s.json](evidence/f14/p10-600s.json)（在途峰值 ≤247,002 字节、背压/失败 0）、[p07.json](evidence/f14/p07.json)（≤253,002 字节） | 仅托管 Rust 同步的日志/普通快照块；独立数据身份（`worker` 角色、独立证书/私钥，数据身份**不得**加入 Coordinator `control.workers`）；双向 TLS；`control.transfer` 文件配置 `cacheBytes` 64 KiB–1 GiB、`inFlightBytes` 64 KiB–256 MiB、`timeoutMs` 50–30000、`ttlSeconds` 1–3600（默认 300）；内存缓存非权威，故障回退共享对象；直传命中不能作为共享存储完整性或备份验证证据；F17 的 `execution.transfer` 节点快照诊断属开发中 |
| 原生托管同步的 Worker 侧栅栏 | 已实现·有证据 | [p06d](p06d.md)、[p06e](p06e.md)；[p06f/verification.json](evidence/p06f/verification.json) | Worker 在原生调用前核对调度分配、同步代次、待确认决议；宿主注入 `FLOWRA_NATIVE_SYNC_FENCE`；目标事务内 `_flowra_sink_fences` 单调抢占并锁定复核；旧代次/旧尝试/其他同步 ID 拒写；宿主不继承其它环境变量，只注入非秘密文件引用与宿主变量 |

### 2.3 Studio

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| Studio TLS 与代理 | 已实现·有证据 | [p03](p03.md) §6；[p03.json](evidence/p12c/p03.json)；[p12c](p12c.md) §R16 | 生产入口必须非回环具体地址 + `--tls-cert`/`--tls-key`/`--tls-ca`/`--browser-identities`，拒绝 `--identity`；浏览器不持有管理令牌；仅代理 `/api/v1/*` 与静态页面；使用 TLS 1.3 |
| 浏览器客户端证书身份映射 | 已实现·有证据 | [p12c](p12c.md) §R16；[p03.json](evidence/p12c/p03.json) | 绑定文件 ≤64 KiB、≤256 项；叶证书 DER 的小写 SHA-256 → 管理身份名；每人/服务独立身份与 vault 凭证；无证书/未绑定/重复指纹/无效文档拒绝，记录 `studio_access_denied` 并返回 403 `permission_denied`；每个 HTTP 请求独立握手，收齐请求体后再次核对；拒绝跨站请求与非 JSON 写请求；**不得把自动化身份绑定给浏览器**；浏览器只能代表已绑定身份；仅角色级授权；证书轮换期间可短期并列新旧指纹，删除旧项后原子替换绑定文件 |
| 浏览器基线 | 受限 | [f07](f07.md) §3.3（Windows 11、Node 24.22.0、Playwright 1.60.0 Chromium）；[p11](p11.md)（Windows Chrome、390px 窄屏）；[studio-5a1e1eb/result.json](evidence/f14/studio-5a1e1eb/result.json)（`ok:true`、16 张截图、F06a 路径） | 已验证基线为本地/CI **Chromium（Playwright）**，0.1 与 P11 场景使用真实 Chrome/Chromium；冻结候选 `5a1e1eb` 的复验为**debug 构建**、仅 F06a 基础流程、缺独立运行日志/退出码文件，**不是 release 复验**；F15–F20 新画布/SQL 的 19 张截图来自含开发改动的工作树，不计入 0.2；未验证 Firefox/Safari、企业代理/HSM 客户端证书、移动真机、无障碍人工审计与独立用户验收 |
| 0.2 页面能力 | 已实现·有证据 | [p06c](p06c.md)；[p07](p07.md)；[p10](p10.md)；[p12c](p12c.md)（P06 浏览器 `browser:true`、P07 多表组、P11 Studio） | 同步向导、原生配对、多表/整库发现、检查点与待确认重试、暂停/排空/停止/回收站/接管、集群节点与直传指标；跨表无原子提交；F15–F20 画布/SQL 面板不属 0.2 |
| 客户端入口切换 | 受限 | [p09](p09.md) §监控和回退 | 备选 Coordinator 未持租不监听；Studio/CLI 不自动发现新主，主节点切换后需把配置/发现文件切到新主 TLS 入口；未验证统一 VIP/负载均衡自动切换 |

### 2.4 CLI 与 AI 能力覆盖

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| `flowra` JSON CLI 与管理 API 同源 | 已实现·有证据 | [f05a](f05a.md)；[f07](f07.md)；[ai-cli](ai-cli.md) | 默认输出单个 JSON 对象；退出码 0/1/2/3/4；`--identity`、`--config`、`--timeout-ms`、`--dry-run`、`--request-id`、`--confirm`；幂等重放与 `request_conflict`；TLS 管理入口 viewer 权限收紧（见 2.1） |
| 0.2 候选覆盖清单 | 已实现·有证据 | `5a1e1eb` 的 [ai-coverage.json](ai-coverage.json)、[ai-cli](ai-cli.md)（原始 65/43 → 现为 69 可读/47 动作、15 资源/35 操作） | 工作树含 F20 开发改动后为 15 资源/36 操作/69 可读/48 动作；**0.2 以 `5a1e1eb` 的 35 操作/47 动作为准**；F07 仅在 0.1 范围逐项实测 39/19；P12c P03 44 项覆盖 admin/viewer/monitor 与越权；未做一次 `5a1e1eb` 全量 AI 覆盖独立复核 |
| 运维与安全离线命令 | 已实现·有证据 | [p03](p03.md) §2、§4；`flowra security` | `pki-*`、`vault-*` 不经过在线管理 API，私钥/秘密不进响应/操作记录/审计；秘密仅从有界 stdin 输入；导出仅写新建 0600 文件、不覆盖；离线命令不在在线能力目录内，自动化需按部署运维脚本编排 |
| AI 同权限与审计 | 已实现·有证据 | [ai-cli](ai-cli.md)；[p12c](p12c.md) §R16 | 同一身份在页面/CLI/自动化共享授权与审计；写操作需管理员；浏览器绑定身份与自动化身份分离；审计读在 TLS 管理入口需 admin（监控仅 `process.observe` 等只读）；`request_conflict` 先核对原状态与外部副作用，禁止换 ID 重发 |
| 同步/检查点/生命周期操作 | 已实现·有证据 | [ai-cli](ai-cli.md) §F13、§P10；[p10](p10.md) | `syncs.save/test/start/pause/resume/stop/delete/takeover/calibrate/diagnose`、`checkpoints.*`、`resources get snapshot` 等；`syncs.stop/delete/takeover` 需最新 `scopeDigest`、先 dry-run 再确认；组父项与成员原子处理；普通插件作业无逐作业暂停/恢复 |
| v02 插件职责目录与版本详情（T10） | 已实现·本地自评 | [T10](v02/records/T10.md)；[ai-cli](ai-cli.md)；[plugins](plugins.md) | 新增只读 `plugins.catalog`（16 类资源/48 个操作；当前工作树含 T10，v02 统一验收）与只读详情/引用投影；`runtime.available=false`（T12 未交付）、离线导入归 T11；本地隔离范围，不代表生产就绪或 0.2 冻结候选 `5a1e1eb` 已支持 |
| v02 插件离线导入与版本管理（T11） | 已实现·本地自评 | [T11](v02/records/T11.md)；[ai-cli](ai-cli.md)；[plugins](plugins.md)；[studio](studio.md) | 新增管理员 `plugins.import.begin/chunk/status/preview/commit/abort`、`plugins.uninstall`、`plugins.switch`（16 类资源/56 个操作；99 可读项/74 动作映射随 T11 更新）；分块暂存/断传续传/静态预览/原子登记/离线依赖/升级回退/引用检查/历史保留；导入不执行插件代码、不联网；T12 运行时加载与 T13 容量不在本卡；本地隔离夹具，不代表生产就绪或 0.2 冻结候选已支持 |

## 3. 数据、同步与共享状态

### 3.1 Rust MySQL 连接器与托管同步

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| Rust 源连接器（`org.flowra.mysql.source@1.3.1`） | 已实现·有证据 | [p04](p04.md)；[p04-validation](p04-validation.md)；[p09](p09.md) §R21；[p12c](p12c.md) | 常驻 `rust-source-v1`，profile 仅引用加密 vault 与 TLS 端点；快照写共享内容寻址对象，句柄写共享元数据；binlog 逐事件核对、GTID、轮转、断档、DDL、配额/背压；仅 InnoDB 单表、单一非空整数主键、受支持标量列；增量拒绝生成列/外键；要求 MySQL 8.0、ROW/FULL/FULL 元数据、CRC32、未压缩/未加密 binlog；`follow_seconds` 只接受 0；**源 MySQL 与元数据存储必须分离**；未接入有状态流算子执行器 |
| Rust 目标连接器（`org.flowra.mysql.sink@1.3.0`） | 已实现·有证据 | [p05](p05.md)；[p06f](p06f.md)；[p07-shards](p07-shards.md) | `rust-sink-v1`，`end_to_end_exactly_once`（单表托管范围）；数据、`_flowra_sink_*` 账本、`_flowra_sink_fences`、结构历史与裁剪同事务提交；`alreadyApplied` 幂等；旧句柄/乱序/危险 DDL 拒绝；`schema_policy`、`rebase`、`ledger_retention_batches`；不自动建表；不读源 Worker 本地文件 |
| 全量基线（单表/多表/整库） | 已实现·有证据 | [p04](p04.md)；[p07](p07.md)；[p10](p10.md)；[p06f](p06f.md)（120,000 行快照强杀重建） | 整数主键范围并行读取、一致快照 + binlog 低位/高位合并；整库 `tables:["*"]` 发现最多 32 个基础表，超限拒绝，禁止截断结果；`autoIncludeTables` 仅持续整库任务；新表需空目标/无账本/映射匹配/空表保护；不自动删除目标中消失的源表 |
| 增量同步与位点 | 已实现·有证据 | [p04](p04.md)；[p06f](p06f.md)（600 秒、1,799 事务、7,116/7,116 变更）；[p10](p10.md)；[p12c](p12c.md)（600 秒 600 次更新差异 0） | 增量轮询新建默认 50 ms（`pollIntervalMs` 50–60000，保留原任务值）；按表独立提交，**无跨表原子性**；多表 `rangeShards` 1–16；合并窗口遇 DDL 保守停止；日志缺口/结构变化显式失败，不跳过；空闲不累计延迟；跨批常驻会话/自动分段未交付 |
| 重放、幂等与目标栅栏 | 已实现·有证据 | [p05](p05.md)；[p06e](p06e.md)；[p06f](p06f.md)；[faults.json](evidence/p12c/faults.json) | 目标事务内 `_flowra_sink_fences` 按 `(generation, attempt)` 单调抢占并锁定复核；旧代次/旧尝试 `stale_generation`，其他同步 ID `sink_fence_owner_mismatch`，零写入；`alreadyApplied` 只用于同句柄同摘要重试；不得删除栅栏表/账本绕过 |
| DDL 与校准 | 已实现·有证据 | [p06f](p06f.md) §源 DDL 中断与校准恢复；[p07-shards](p07-shards.md) | 源 `schema_changed` 时目标零写入；危险 DDL 不能靠 `schema_policy` 放行；需人工修复目标结构或 `syncs.calibrate`（先 dry-run 预览范围 + 一次性 `--confirm`）；校准重建基线、覆盖源键、删除目标多余键；**待确认输出 `outputs_pending` 时拒绝校准**；群组校准 `group_calibration_unsupported`，只能按成员校准；保留最近 16 条校准历史（超出旧记录滚动） |
| 检查点决定与待确认输出 | 已实现·有证据 | [p06](p06.md)；[p06f](p06f.md)；[p12c](p12c.md)（`browser.json`、`faults.json`）；F14 [p10-600s.json](evidence/f14/p10-600s.json) | 先持久化检查点决议再派发目标；源未确认输出保留原决议与批次，只能按原决议重试；普通 F09 写操作对托管运行返回 `sync_checkpoint_managed`；待确认时 `commit_pending`/`outputs_pending`；`stale_generation`/`stale_assignment`/`stale_sync_assignment` 拒绝旧写入；不得手工推进托管检查点 |
| 多 Worker 扩展与接管 | 已实现·有证据 | [p07](p07.md)；[p07-docker](p07-docker.md)；[p12c](p12c.md)（P07 3.1474×）；F14 [p07.json](evidence/f14/p07.json)（6 稳态窗 3.3334×、效率 0.8334；接管 6.651/11.636 秒） | 12 表 × 10,000 行、4 范围分片、1 槽/2,000 mCPU/1,024 MiB；4 Worker 相对 1 Worker 中位 3.3334×（门槛 2.5×）；单表固定 Worker 不自动换节点，多表动态放置可在约束内重分配；未验证任意拓扑/网络分区/机架失效与 72 小时 |
| 同步可观测与延迟口径 | 已实现·有证据 | [p11](p11.md) §指标口径；[p12c](p12c.md)（`sourceToAckMs` 7,994、`batchAckMs` 7,825、`pendingBytes` 353）；[p11/recovery.json](evidence/p11/recovery.json) | `progress.lag`、源提交时间、源位点差、时钟异常；时钟倒退/源时间超前时延迟为空并报告异常；延迟含轮询/重试/确认等待，不提供目标存储引擎精确落盘时刻；跨表不推断原子性 |

### 3.2 检查点、共享快照与恢复语义

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| 多输入屏障与共享状态快照（F09 协议层） | 已实现·有证据 | [f09](f09.md)；[p02b](p02b.md)（共享对象化）；[p06](p06.md) | 快照严格 `flowra-state@1`、内容寻址 SHA-256；`checkpoints.open/start/snapshot/prepare/resolve/recover/ackOutput`；托管同步不直接使用普通 F09 写路径；多输入屏障对齐器为库能力，通用流任务执行器未交付 |
| 提交决议与恢复 | 已实现·有证据 | [p06](p06.md)；[p06f](p06f.md)；[p12c](p12c.md)；[faults.json](evidence/p12c/faults.json)；[storage.json](evidence/p12c/storage.json) | 无决议回滚到最后已提交位点；有决议返回 `commit_pending`/`pendingOutputs`，由新代次幂等完成；**绝不回滚已提交外部写入**；旧代次 `stale_generation`；待确认时禁校准；故障恢复的“差异 0”仅指夹具 12,000 行与触发器次数，不代表任意故障/时长 |
| 检查点历史与容量 | 已实现·有证据 | [p06](p06.md)；[p10](p10.md)；[p12c](p12c.md) | `storage.sync_checkpoint_history` 2–16（默认 8）仅裁剪已确认旧历史；连续中止额外保留最后已提交恢复点；F09 每运行一份控制元数据，受 1 MiB 记录上限约束 |
| 保存点迁移（F20） | 开发中 | [共享存储进程实测](f20.md) | `checkpoints.migrate` 在开发模式 PostgreSQL + RustFS 完成正例和失败栅栏验证。生产 TLS 多主机迁移和插件制品回滚待验。 |

### 3.3 共享存储、生命周期与配额

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| PostgreSQL 共享元数据（运行时记录） | 已实现·有证据 | [p02](p02.md)；[p02b](p02b.md)（23 项）；[p09](p09.md)（R19 主库切换）；[p12c](p12c.md)（[storage.json](evidence/p12c/storage.json)） | `flowra-store` schema v3；原子 CAS 批写/删除、版本前置条件；生产强制 TLS `verify_full`；`migrate:true` 仅显式受控前进、永不降级，运行遇更新 schema 拒绝启动；F14 未重做主库切换；领先/落后节点读一致性由数据库主库保证，MySQL 元数据模式无 HA 且未做 3 Worker 端到端切换 |
| S3 兼容对象存储（RustFS） | 已实现·有证据 | [p02](p02.md)；[p02b](p02b.md)；[p07](p07.md)（私有 CA `objects.extra_ca_cert`）；[p12c](p12c.md) | 运行时验证后端为 S3 兼容（测试用 RustFS）；P02a 的 Flowra 内置 Blob/HDFS 仅适配器验证，**未在运行时切换/多 Worker 端到端验证**；对象多副本、桶版本、跨区域、供应商备份未验证，由基础设施负责；生产强制 HTTPS、私有 CA 用 `extra_ca_cert`（节点 `storage.objects` 与插件 profile 同步配置） |
| 本地可重建缓存 | 已实现·有证据 | [p02b](p02b.md)（清空缓存后重建）；[p09](p09.md)（新缓存目录恢复）；[p10](p10.md) | `storage.cache_dir` 默认 `storage-cache`，`cache_max_bytes` 1 B–16 GiB（默认 64 MiB）；本地缓存不是权威，清空后从共享元数据/对象重建；不得把 `storage` 删除后回退本地 SQLite/目录继续生产写入 |
| 生命周期、配额与回收（P10） | 已实现·有证据 | [p10](p10.md)（600 秒、配额拒绝/恢复差异 0、19 采样点有界）；[p12c](p12c.md)（暂存 ≤20 项/15,730 字节、账本 32、审计热记录 ≤104）；[p10/recheck.json](evidence/p10/recheck.json) | 所有 Coordinator/Worker 必须配置相同 `storage.lifecycle` 与 `sync_checkpoint_history`；`max_bytes` 1 B–2⁵⁰、`max_items` 1–10,000,000、`grace_seconds` 1–2,592,000、`job_history` 32–10,000、`generation_history` 1–16；托管任务目标账本默认保留 128 批，可用 `ledger_retention_batches` 调整；逻辑字节不含数据库索引/WAL/S3 旧版本/供应商副本，物理容量仍需独立监控；源 binlog 保留由 DBA 负责；**仅验证 600 秒窗口，F24 72 小时未执行** |
| 配额/锁等待处置 | 已实现·有证据 | [p10](p10.md) §操作与故障处理；[p09](p09.md) §R22；[p12c](p12c.md) | `staging_quota_exceeded`/`snapshot_quota_exceeded` 拒绝推进、位点不动，恢复配额后按原位点续传；`snapshot_lock_timeout`（MySQL 1205）保留 5 秒读锁上限、不强杀其他会话；`lifecycle_sweep_failed`/`lifecycle_history_failed` 持续失败需处置；禁止清账本、删对象或跳位点 |
| 审计归档与容量 | 已实现·有证据 | [p11b/p12b](p12b.md) §R24；[p12c/restore.json](evidence/p12c/restore.json)（`archives:1`、`firstReconciled:true`）；[p12b/restore-9354621.json](evidence/p12b/restore-9354621.json) | `storage.audit {hot_events,max_events,dry_run}` 所有共享存储节点一致；省略即不启用限额/归档；`hot_events≥100`、`max_events-hot_events≥100`；到 80% 或热记录超预算触发 `FlowraAuditCapacity`；上限拒绝新请求（含监测）`audit_capacity_exhausted`；禁止重置序号；`audit_result_unknown`/`audit_sweep_failed` 需核对；仅 1 次归档演练与首条一致性验证，长期增长与容量规划未在 72 小时验证 |

## 4. 安全、可观测与运维

| 能力 | 状态 | 证据 | 限制与未验证项 |
| --- | --- | --- | --- |
| 节点 PKI（签发/轮换/吊销） | 已实现·有证据 | [p03](p03.md) §2、§验收场景；[p12c](p12c.md) §R14/R16；[p03/acceptance.json](evidence/p03/acceptance.json)；[p03.json](evidence/p12c/p03.json)（44 项） | `flowra security pki-init/pki-issue/pki-rotate-node/pki-revoke/pki-rotate-ca/pki-retire-previous-ca/pki-verify`；ECDSA P-384、TLS 1.3、节点 SAN URI/DNS/IP、短期有效（`--validity-days` 1–3650，默认 365）；新旧 CA/叶 trust bundle 宽限；`pki.json` 序列号撤销表；**无 HSM/PKCS#11、无外部 Vault/KMS、无在线 CRL/OCSP、无自动证书分发**；撤销依赖运维同步分发到所有节点（含数据面 peer 与 Studio 客户端 CA 信任） |
| 加密 vault 与密钥轮换 | 已实现·有证据 | [p03](p03.md) §3–§4；[p12c](p12c.md) §R16；[p03.json](evidence/p12c/p03.json) | AES-256-GCM，主密钥来自 0600 外部文件或 `FLOWRA_VAULT_KEY_FILE`；文件/条目上限 4 MiB/64 KiB；`vault-keygen/init/set/rotate/finalize/remove/list/export/rekey`；`vault-rotate` 保留上一值宽限、`vault-finalize` 结束宽限；管理令牌新连接重载；**文件后端，无 HSM/KMS/外部 Secret Manager 适配**；`vault-rekey` 后旧主密钥失效，需独立备份；数据库/S3 凭证与 vault 主密钥在进程启动时读取，变更后需滚动重启验证 |
| 节点 TLS 私钥保管 | 受限 | [p03](p03.md) §4、§已知限制 | 运行时叶私钥仍由部署方从 vault 导出或受保护挂载为 0600 文件，进程不直接以 vault 句柄代替文件密钥；备份/轮换/吊销在离线管理员环境受控；CA 私钥仅保留在签发环境，不分发节点 |
| 管理入口与身份 | 已实现·有证据 | [p12c](p12c.md) §R16；[ai-cli](ai-cli.md)；[p03.json](evidence/p12c/p03.json) | 生产 Studio 浏览器 mTLS + `--browser-identities`；生产管理身份 `tokenSecret`；确认/幂等指纹绑定凭证；撤权顺序：先撤证书映射，再轮换并结束旧令牌宽限，禁用账号需改管理配置并滚动重启；已受理操作仍需核对；无逐表/逐列 ACL；自动化身份不得绑定给浏览器 |
| 权限边界与审计 | 已实现·有证据 | [p12c](p12c.md) §R16；[f05a](f05a.md)；[p12b](p12b.md) | admin/viewer 角色级；TLS 管理入口 viewer 仅 node/process/security/algorithm 与 health/observe/security.status；审计记录调用者、请求、目标、结果，不含密码/令牌/私钥/业务原文；审计归档需共享存储 `audit` 策略；允许绕过 API 的 DBA 修改不受应用栅栏限制 |
| 进程可观测 `process.observe` | 已实现·有证据 | [p11](p11.md) §采集和探针；[p12c](p12c.md)（监控停机对账通过）；[p11/recovery.json](evidence/p11/recovery.json) | viewer 身份可用；`{}` 读节点指标，`{"syncIds":[...]}` 最多 16 个互异 ID；群组父项、缺失 ID、向 Worker 传同步 ID 拒绝整份采样；输出 `live/ready/nodeId/sampledAtMs/prometheus/traces`；高频采样产生审计事件（R24）；监控失败或未就绪不得作为写入授权或自动提升依据 |
| Prometheus 规则、采集与告警 | 已实现·有证据 | [p11](p11.md) §采集和探针；[ops/flowra.rules.yml](../ops/flowra.rules.yml)（15 条告警 + 4 条记录规则）、[ops/flowra.dashboard.json](../ops/flowra.dashboard.json)（16 面板/28 表达式）、[ops/collect.sh](../ops/collect.sh)；[p11/ops-recheck.json](evidence/p11/ops-recheck.json) | 已验证 Prometheus 2.45.3、Node Exporter 1.7.0、TLS 管理 API + viewer；`FlowraCapacity` 外部 HTTPS webhook `firing`/`resolved` 已收到（[p12c/restore.json](evidence/p12c/restore.json)）；**未实装 Grafana 自动开通、Alertmanager 路由/值班/升级流程**，告警路由及实际值班通知尚待部署验证；未验证 Windows 采集；采集/监控进程可独立停止，数据正确性不依赖监控 |
| 备份与恢复 | 受限 | [p11](p11.md) §备份与恢复；[p12c/restore.json](evidence/p12c/restore.json)（RTO **23.63 秒**、已确认批次 RPO 0、12,000 行差异 0、损坏副本拒绝、恢复后新增写入 1 笔对账）；[p11/ops-recheck.json](evidence/p11/ops-recheck.json)（23.922 秒） | 仅一次性 Docker 夹具的同镜像冷备演练（三套数据卷重建；源、密钥库与配置存续）；**无内置生产备份工具**，需按 P11 维护窗口步骤使用数据库/对象存储原生备份；未验证跨大版本物理恢复、异地副本、托管服务、在线一致切点、整机全损、密钥丢失、跨区域恢复；RTO/RPO 是夹具实测，不是生产 SLA；72 小时未验证 |
| 升级与回滚 | 受限 | [p09](p09.md) §P09 滚动升级补验、§跨版本滚动；[p06d](p06d.md)；[p06f](p06f.md)；[p07](p07.md) §升级与回退；[p10](p10.md) | 滚动升级仅在同时支持相同 PG 主租约与栅栏的构建间验证（3C+4W、稳定后让主、旧主退出）；**`5f8f1ae` 等无选主基线不可与新主并行**；已写入新版共享记录后禁止直接降级；F14 未验证任意版本滚动/回退；F15–F20 不在可升级范围；回退不得回到 Python、回环、纯本地存储或关闭 TLS/签名 |
| 审计与监控缺失的恢复 | 已实现·有证据 | [p11](p11.md)（监控停止期间写入仍追平）；[p12c](p12c.md)（`monitorOutageReconciled:true`）；[p11b](p12b.md) | 监控组件故障不影响数据正确性；采集失败/未就绪时停止向该端点引流并检查租约/控制器/Worker；审计缺失需查 `storage.audit`、容量与归档；禁止删除审计记录或重置序号 |

## 5. 已知限制与未验证项（必须随发布/评审继续披露）

| 编号 | 限制 / 未验证项 | 事实与影响 | 证据 / 跟踪 |
| --- | --- | --- | --- |
| L1 | **P01b 性能差距** | 稳态吞吐 **1.424×**（预设 3×，差 1.576×，为门槛 47.5%）；P99 为基线 **84.3%**（预设 ≤33.3%，超出 51.0 个百分点）；比较器退出码 1、`P01b steady gate missed` 保留；200,020 次更新与触发器逐项一致、传输失败/背压 0 | [p01b-300.json](evidence/p12c/p01b-300.json)；[p12c](p12c.md) §基准差距；按用户 2026-12-28 口径记通过并保留差距，不写成达标 |
| L2 | **P08 管理压力延迟差距** | 延迟中位数 0.677038 → 0.792716 秒，**+17.086%**（约 +17.09%；预设 ≤10%，超出 7.086 个百分点）；另一次全套 +19.86%；P95/P99 也上升，部分轮 `deadlineExceeded` 为 1；断言失败原样保留 | [p08-failure.json](evidence/p12c/p08-failure.json)；[p12c](p12c.md) §基准差距 |
| L3 | **P06 间歇超时观测** | 全套合并运行曾出现 `syncs.test` 30 秒 `pending` 与 `p07-group` 60 秒 `pause_pending`；根因定位为调度器在共享作业存储单次写失败后永久停用，`eaadde3` 修复（失效后从已提交存储重建、继续重试、`scheduler_error`/`scheduler_recovered`）；修复回归摘要存在，但原始运行 JSON 随 WSL 重启丢失；修复前根因未定位的观测按用户处置保留为非阻塞测试时序观测，继续跟踪 | [regression-summary.txt](evidence/p06-timeout-fix/regression-summary.txt)；[p12c](p12c.md) §后续修复；[f14](f14.md) §3.4、§6.1 |
| L4 | **F24 的 72 小时综合长稳未执行** | 当前只有 600 秒/10 分钟窗口与故障恢复；不得写成已验证或据此声称生产就绪；仍是 1.0 发行评估的单独门禁 | [f14](f14.md) §6.1；[p10](p10.md)；[p06f](p06f.md) |
| L5 | **F15–F23 不纳入 0.2** | 流式画布、Kafka、Doris、PostgreSQL CDC、SQL、保存点和扩缩容均按各自场景自评。Doris 的 BE 需要 TLS 终结代理，禁止跟随携带凭据的明文重定向。部署前逐项核对连接器约束。 | [联合记录](f14-f20.md) · [连接器](f16.md) · [Worker 增量](stream-worker.md) |
| L6 | **候选复核范围** | P12c 清单绑定 `134e7df`。`5a1e1eb` 复验调度、P10、P07 与基础浏览器流程，未全量重跑 P 矩阵。P06 仅余回归摘要，P07 JSON 缺插件版本和摘要。 | [F14](f14.md) §6.5、[环境](evidence/f14/environment.txt) |
| L7 | **候选进程采样边界** | `5a1e1eb` 的五节点进程与依赖扫描未发现 Python。采样不能穷尽短时进程或覆盖所有部署。 | [候选扫描](evidence/f14/process-scan.json)、[F14](f14.md) §6.5 |
| L8 | **Windows 不支持磁盘限速** | Windows 可兑现 CPU/Job 内存/进程树清理，但无 Job IO 限速；生产签名策略要求 `disk`，带磁盘配额的授权在 Windows 拒绝（`isolation_unavailable`），不能以无约束运行替代；生产签名原生连接器实测为 Linux（委派 cgroup v2 + 真实整盘设备） | [p01](p01.md) §运行与信任边界；[p12c](p12c.md) §同版复验；本文 2.2 |
| L9 | **高可用边界** | Coordinator 仅 PostgreSQL 主租约；MySQL 元数据无主备切换、不能多写主；PostgreSQL 提升/防双主由基础设施负责；备选 Coordinator 不监听，客户端不自动发现新主；主库切换后到恢复冗余前无法抵御第二次存储损坏 | [p09](p09.md) §启动与配置、§R19；[p12c/storage.json](evidence/p12c/storage.json) |
| L10 | **对象存储与灾备边界** | 运行时仅验证 S3 兼容/RustFS；对象多副本、版本保留、跨区域、加密与供应商备份由基础设施负责且未验证；未验证整机全损、密钥丢失、跨大版本恢复、在线一致切点；RTO 23.63 秒/RPO 0 为夹具数据 | [p11](p11.md) §备份与恢复；[p12c/restore.json](evidence/p12c/restore.json)；本文 4 |
| L11 | **可观测与值班缺口** | 未实装 Grafana 自动开通、Alertmanager 路由、值班/升级流程；实际告警通知仅验证 `FlowraCapacity` 外部 webhook firing/resolved；未验证 Windows 采集；R24 审计长期容量仅 1 次归档演练 | [p11](p11.md) §实测与交接；[p12c/restore.json](evidence/p12c/restore.json) |
| L12 | **安全能力边界** | 无 HSM/KMS/外部 Secret Manager；节点私钥为 0600 文件/受控导出；无在线 CRL/OCSP，`pki.json` 人工同步；仅角色级授权、无逐表/逐列 ACL；应用栅栏不限制 DBA；管理/Studio 客户端需手工切换新主；未验证企业代理、HSM 客户端证书、Firefox/Safari 与独立用户验收 | [p03](p03.md) §已知限制；[p12c](p12c.md) §R16；本文 2.3、4 |
| L13 | **同步与数据面边界** | 单表无中间有状态算子；跨表无原子提交；不自动建表/加索引；仅 InnoDB、单整数主键、受支持标量列；增量拒绝生成列/外键、压缩/加密 binlog；`follow_seconds` 仅 0；源 MySQL 与元数据分离；跨批常驻会话/自动分段未交付；直传命中不等于共享存储完整性 | [p04](p04.md)；[p05](p05.md)；[p06f](p06f.md)；[p07](p07.md)；[p07-shards](p07-shards.md)；[p07-transfer](p07-transfer.md) |
| L14 | **升级回滚边界** | 仅验证同租约/栅栏构建间滚动；跨任意旧版本、schema 升降级、插件保存点迁移未见真实演练；已写入新版记录后只能恢复匹配备份或保持停写；F20 保存点迁移不在本候选范围 | [p09](p09.md) §跨版本滚动；[p10](p10.md) §操作与故障处理；[f14-f20](f14-f20.md) §F20 |
| L15 | **独立用户验收未完成** | 非实现者尚未按冻结候选与最终运行手册执行并记录；F14 仍缺该项；本矩阵与运行手册补丁也不替代独立复核 | [f14](f14.md) §6.1、§6.2 |

## 6. 明确不支持或禁止的生产用法

- 生产路径不得依赖 Python 连接器、解释器或 `parallel` 进程模型；F10–F13 Python 插件仅为历史本地原型。`FLOWRA_SOURCE_POLICY`/`FLOWRA_SINK_POLICY` 为历史开发授权，不进入 0.2 生产部署。
- 不得使用回环监听/回环地址、本机 SQLite/本地文件暂存、无共享存储的 `mode:"production"` 作为生产或生产回退路径。
- 不得关闭或降级 TLS/mTLS、节点吊销校验、管理身份认证、Studio 浏览器证书映射、原生策略签名或 `disk` 配额。
- 不得删除 `_flowra_sink_*` 账本、`_flowra_sink_fences` 栅栏、检查点/提交决议、共享对象或租约行来“恢复”；不得手工推进位点、重置审计序号、手改 schema 版本。
- 不得让两个可独立写入的 PostgreSQL 副本同时服务一个集群；不得在 MySQL 元数据模式下部署多写主；不得把 `5f8f1ae` 等无选主基线二进制与新主并行。
- 不得把 `flowra-blob`/HDFS 适配器、F16 的 Kafka/Doris/PostgreSQL 连接器、F18 触发器 CDC、F19 SQL、F20 保存点迁移列为 0.2 已支持能力。
- 不得把 P01b/P08 的保留差距写成“达标”，不得把 600 秒/10 分钟窗口写成 72 小时长稳，不得把 F14 文档复核或本矩阵写成生产就绪或发布授权。

## 7. 证据索引

| 证据 | 支撑内容 |
| --- | --- |
| [P12c 自评清单](evidence/p12c/admission/review.json) | P01a–P12、R01–R26 的准入清单（绑定 `134e7df`，`reviewMode:"self"`、`releaseAuthorized:false`） |
| [p12c/p03.json](evidence/p12c/p03.json) | 44 项：生产模式拒绝、mTLS、管理 TLS、证书/令牌轮换与撤销、Studio HTTPS、viewer 权限、跨主机直传、无秘密泄漏 |
| [p12c/faults.json](evidence/p12c/faults.json) | 12,000 行：ENOSPC 4.615 秒、源进程退出 4.393 秒、目标事务中进程退出 3.842 秒（待确认保留）、运行中撤权 4.262 秒（待确认保留）、时钟后移 10 秒无效并抑制；各场景外部更新 1 次、差异 0 |
| [p12c/restore.json](evidence/p12c/restore.json) | RTO 23.63 秒、已确认批次 RPO 0、12,000 行差异 0、损坏副本拒绝、`FlowraCapacity` webhook firing/resolved、审计归档 1 且首条一致、监控停机对账、日志缺口停写、主切换 10.02 秒 |
| [p12c/storage.json](evidence/p12c/storage.json) | PostgreSQL 16 TLS 同步流复制备库；接管 13.712 秒、对账 27.735 秒、待确认保留、外部更新 1 次、差异 0 |
| [p12c/contention.json](evidence/p12c/contention.json)、[pressure.csv](evidence/p12c/pressure.csv) | 600 秒 600 次更新差异 0、两次强杀 9.993/10.309 秒、暂存/账本/句柄/审计有界、19 采样点管理时限 0 |
| [p12c/browser.json](evidence/p12c/browser.json)、[p07multi.json](evidence/p12c/p07multi.json) | P06 浏览器（恢复、待确认重试、超时、旧分配、代次栅栏、快照中断、DDL、窄屏）；P07 多表组动态放置、约束 Worker、强杀 `worker-a` 后恢复、三表行数 300/300/20 |
| [p12c/p01b-300.json](evidence/p12c/p01b-300.json)、[p08-failure.json](evidence/p12c/p08-failure.json) | P01b 1.424×/P99 84.3% 与 P08 +17.086% 的原始测量及保留差距 |
| [p06f/verification.json](evidence/p06f/verification.json) | 10 分钟持续同步（1,799 事务、7,116 变更、2 次强杀 + 1 次目标故障）、快照强杀重建、源 DDL 校准恢复、目标栅栏 |
| [p06-timeout-fix/regression-summary.txt](evidence/p06-timeout-fix/regression-summary.txt) | P06 间歇超时修复与三组回归摘要（原始运行 JSON 已丢失） |
| [f14/p10-600s.json](evidence/f14/p10-600s.json)、[f14/p07.json](evidence/f14/p07.json) | 冻结候选 `5a1e1eb`：P10 600 秒、P07 6 稳态窗 3.3334× 与接管 6.651/11.636 秒 |
| [studio-5a1e1eb/result.json](evidence/f14/studio-5a1e1eb/result.json) | 冻结候选 F06a 浏览器路径（debug 构建、16 图） |
| [p09/docker-preflight.json](evidence/p09/docker-preflight.json)、[storage-preflight.json](evidence/p09/storage-preflight.json)、[rolling.json](evidence/p09/rolling.json) | 六次切换、R19 主库联动、跨版本滚动与停机单主回退 |
| [p11/recovery.json](evidence/p11/recovery.json)、[ops-recheck.json](evidence/p11/ops-recheck.json)、[p11/studio.json](evidence/p11/studio.json) | 监控/告警/配额/日志缺口、冷备重建 55.24 秒与 23.922 秒、Chrome 页面回归 |
| [p02b/acceptance.json](evidence/p02b/acceptance.json) | 共享存储 23 项：清空缓存、`pg_dump` 恢复切换、幂等重放、拒绝较新 schema |
| [p07/verification.json](evidence/p07/verification.json)、[p07-studio/verification.json](evidence/p07-studio/verification.json) | 多表组、整库发现、目标写入中强杀接管、浏览器与窄屏 |
| [p01/acceptance.json](evidence/p01/acceptance.json)、[p04/acceptance.json](evidence/p04/acceptance.json)、[p05/acceptance.json](evidence/p05/acceptance.json) | 宿主隔离、Rust 源/目标功能与规模回归 |
| [ops/flowra.rules.yml](../ops/flowra.rules.yml)、[ops/flowra.dashboard.json](../ops/flowra.dashboard.json)、[ops/collect.sh](../ops/collect.sh) | 15 条告警 + 4 条记录规则、16 面板/28 表达式、采集脚本 |
| [F14 验收记录](f14.md)、[f14-f20](f14-f20.md)、[P12c](p12c.md)、[P11](p11.md)、[P10](p10.md)、[P09](p09.md) | 候选复核、开发状态、运维边界与各自原始证据索引 |
