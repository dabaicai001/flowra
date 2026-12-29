# 流式新候选（准备中）：范围、缺口台账与未验证项

**增补 K01 / K02**　[Kafka 输出与按键镜像](kafka-export.md) 在独立任务分支验证，区别于 F16 的 Kafka 输入。R31 仍开放，原候选的证据不覆盖新链路。

> **状态：准备中，不是生产就绪。**
> - 分支：`codex/streaming-release-candidate`（基线 `main` `1265cb5` + UI-02 提交；本文件按 2026-12-29 15:15 的候选工作树核对，task-1/task-3/task-5/task-6/task-7/task-8/task-9/task-10 已提交并归档证据）。
> - 旧 0.2 候选：`5a1e1eb` 及其评审记录不变，不因本候选扩展而改判。
> - F24 未执行；独立验收与发布授权未完成。
> - 本文件是新候选范围、缺口台账与未验证项的真值；旧文档待同步处见 §6（本文件不修改旧文档）。
> - 只有已提交且归档到 `docs/evidence/` 的运行才计入候选证据；task-1/task-3 只按各自声明的本地范围有效。

**维护规则**：状态只随已提交、可复现证据更新；不得把“实现/自评/适配器验证/有界预览”写成“生产可用/端到端已验”；新增能力前先补验收证据。

## 1. 状态与范围决定

### 1.1 方案 2 纳入范围

按用户选择，本轮新候选把以下能力纳入范围（不再是仅 0.2 MySQL 同步）：

- 流式画布；订单改价/删除的有界预览（F15/F17）。
- Kafka 输入、Doris 输出（F16）；PostgreSQL CDC（F18）。
- 常驻 `stream-worker`（`continuous-v1`）、共享运行状态/分片切换，以及 F15–F23 记录所覆盖的流式计算、迁移、容灾、权限审计能力范围。
- 受限 SQL 的 Worker 后端执行（F19）与历史验证保留；**前端 SQL 计划入口不交付**。
- UI-02/R30 工作流、账号与角色、按需插件加载。

### 1.2 用户 2026-12-29 范围决定

- 前端 SQL 计划入口隐藏：`SQL_ENTRY_ENABLED=false`（实现保留）；F19 后端与历史验证保留，但不在前端交付。见 [f17.md:5](f17.md#L5)、[f19.md:5](f19.md#L5)、[studio.md:153-159](studio.md#L153-L159)。
- 通过 SQL 做滑动/会话窗口不做；F15 的滑动/会话仍只在原引擎/WASM 范围，不在常驻 Worker 交付。
- 常驻 Worker 的 SQL 范围以 R29 为准：SUM、TUMBLE、对称区间连接、维表连接；不含滑动/会话 SQL。见 [stream-worker.md:49-55](stream-worker.md#L49-L55)。
- **F24 的 ≥72 小时长期测试不在本轮执行。**

### 1.3 口径

- 严格区分：本地测试/自评、候选级验收、生产就绪。前两者不得写成生产可用。
- 现有最长流式本地证据为 600 秒（[stream-worker.md:101](stream-worker.md#L101)）；不等于 72 小时，也不代表生产多主机、性能或跨区。
- 生产部署仍需 production 模式、TLS/mTLS、签名原生策略、共享持久存储、真实资源隔离与独立复核；Docker 模拟不外推物理多机/机架/可用区失效。

## 2. 本轮已完成的本地验证（只列事实）

截至 2026-12-29 13:00，已提交并归档的本地事实：

| 验证 | 结果与证据 | 边界（不得外推） |
| --- | --- | --- |
| F17 浏览器复验（2026-12-29） | 19 张截图；[result.json](evidence/f17-fresh/result.json)、[run.txt](evidence/f17-fresh/run.txt)；修复“预览完成后节点条刷新把画布嵌进原节点条/重复上游选择器”；测试断言 SQL 入口不出现（[17-sql-deferred.png](evidence/f17-fresh/17-sql-deferred.png)） | 本地 debug 构建；仅画布/预览（含 3 行事件时间聚合、改价 80、删除）；SQL 前端入口隐藏；不是 release/独立验收；慢节点端到端仍未验（[f17.md:43-45](f17.md#L43-L45)） |
| UI-02 本地验证 | [verification.json](evidence/ui02/verification.json)、[workflow-browser.txt](evidence/ui02/workflow-browser.txt) 与截图；四角色登录/越权、11 个算子预览、节点库布局/展开、256 条目录与按需加载、deploy 生成器 | 本地开发认证集群（1 Coordinator + 2 Worker）；`productionReady:false`；真实企业 IdP、多节点轮换、容量/故障未验（[ui02.md:74-79](ui02.md#L74-L79)） |
| task-3 OIDC 本地 IdP 与多节点会话（2026-12-29） | [oidc-e2e.json](evidence/ui02/oidc-e2e.json)（53/53 checks，候选构建最终复跑 13.86 秒，绑定提交 `40a4ba8`、二进制 SHA-256 `0454e8cf…`）、[运行日志](evidence/ui02/oidc-e2e.txt)、[脚本](../scripts/test_oidc.py)；覆盖授权码 + PKCE S256 成功回合、错误 state/nonce/iss/aud/sub/签名/过期/PKCE/重放/绑定、强制 `caFile` 私有 CA、登出、双 Studio 粘性/非粘性/重启 | 本地临时 HTTPS IdP + 真实生产模式 Studio；**不等于真实企业 IdP**（签名策略、证书链/HSM、JWKS 轮换、多租户未验）；未启 Coordinator，只验证到管理代理 503；双进程同宿主 TCP 透传，无真实 LB/跨主机/共享会话存储；会话仍在进程内存，需粘性 |
| task-1 流式全链 Kafka→worker→Doris→settle（2026-12-29） | [summary.json](evidence/stream-e2e/summary.json)（23/23 checks，110.9 秒）、[run.txt](evidence/stream-e2e/run.txt)、[environment.txt](evidence/stream-e2e/environment.txt)、[脚本](../scripts/test_stream_e2e.py)；真实 Kafka 3.9.1 mTLS、PostgreSQL 16 暂存、Doris 4.1.5 经 BE 前 TLS 终结代理；成功自动确认、重复 label 与 partial_load 阻断、stream-worker 强杀重启恢复；同版 F16 54 项与 R29 stream-worker 41 项回归通过 | 测试宿主直接驱动 native-v1 进程并按轮续期，**未走 Coordinator/Worker 生产拓扑与签名策略**；三进程同机同 OS 用户（角色/凭据分离，非密码学隔离）；单分区/单分片、6→10 条消息；Doris 多 BE、超时恢复未验；`apply` 与 `confirm` 非原子，`Label Already Exists` 需人工对账；settler 无 HA/单例/指标/告警；不宣称生产就绪 |

| A3 生产拓扑基线（2026-12-29） | [summary.json](evidence/stream-prod/summary.json)（21/21 checks，15.78 秒，归档 run14；连续 4 次通过）、[repeat-summary.json](evidence/stream-prod/repeat-summary.json)、[environment.txt](evidence/stream-prod/environment.txt)、[脚本](../scripts/test_stream_prod.py)；1C+3W Docker 网络命名空间、production/非回环/mTLS、Ed25519 签名 native 策略、cgroup v2 真实限额、共享 PostgreSQL 16 + RustFS、`jobs.submit` 调度 PostgreSQL CDC 流、SIGKILL worker-a 后人工重提同代次至 worker-b 并续跑（11 条输出逐条一致）、旧代次 `stale_generation` | 单宿主 Docker 命名空间模拟，非物理多机/机架/AZ；Coordinator/PG/RustFS 单实例；units=1、page_rows=2、10 条 CDC→11 条输出；运维显式 cancel+重提，无自动检测重调度（B1）；Kafka+Doris 未在该生产拓扑下组合复跑；策略轮换/撤销、多分片、扩缩容、Coordinator/PG/RustFS 故障、备份恢复、长时间/性能未验 |

| task-8 F23/UI-02 角色矩阵与 R30 边界（2026-12-29） | [acceptance.json](evidence/f23-roles/acceptance.json) 与运行日志；TLS 管理 API（vault 令牌）+ 生产模式 Studio 密码会话下 designer（8 个允许操作/7 类可读）、operator（13/6）逐项核对 37 个操作；正向保存/删除草稿、保存/读取同步、诊断、health/observe；30+ 次越权均为 `permission_denied` 且状态不变；审计/日志无令牌、密码、Cookie；Cookie 换证书/篡改/登出 401；每身份 6 次/分钟限制生效且按身份隔离；同一夹具复跑 256 条插件目录与固定版本调度、auth 4 项、既有权限/Studio 控制测试 | 测试夹具无 control/dispatch：被允许的预览/同步启停仅到 `dispatch_unavailable`，真实 Worker 正向往返未在本项验证；R30 不是压力/长稳测试（无 256 并发/重连风暴/会话 1024 并发）；未重跑四角色页面浏览器 e2e；对象/列 ACL、auditor、自定义角色、真实企业 IdP、生产多节点未覆盖；`syncs.delete/takeover/calibrate` 仍为 admin-only |

| A5 流式故障与恢复语义（2026-12-29） | [summary.json](evidence/stream-faults/summary.json)（31/31 checks，systemd 80.714 秒）、[run.txt](evidence/stream-faults/run.txt)、[prefix-pg.txt](evidence/stream-faults/prefix-pg.txt)（修复前 12 项）、[prefix-blackhole.txt](evidence/stream-faults/prefix-blackhole.txt)（修复前无限阻塞）、[coord-auto-advance.txt](evidence/stream-faults/coord-auto-advance.txt)、[脚本](../scripts/test_stream_faults.py)；单实例 PostgreSQL 连接终止/重启/提交中断/只读均快速 fail-stop 且原子回滚；网络黑洞修复后 20s 返回 `stream_store_unavailable`；大状态 16,677,547 B 提交成功、下一页 `stream_state_full` 整页回滚、status/drain 可用；Coordinator 开发拓扑被杀后 0.26s 停写、重启后旧 run 状态 + 取消重提恢复；R29 41 项与 A3 21 项同版回归 | 无真实主备/复制/提升/IP 切换；黑洞只覆盖 worker→单个 PostgreSQL 存储调用；Coordinator 仅开发拓扑（无共享存储/签名策略/cgroup），无自动重调度（B1）；大状态仅 keyed-sum 16 MiB run 行，未覆盖 500 行/4 MiB 输出、8 分片与状态迁移；未做 10 分钟持续/F24/性能 |

| B2 性能基线（2026-12-29，attempt 5） | [summary.json](evidence/stream-perf/summary.json)、[rounds](evidence/stream-perf/rounds/)、[原始数据说明](evidence/stream-perf/README.md)、[脚本](../scripts/bench_stream.py)、[方法/结果](stream-perf.md)；1C+3W production 拓扑、真实 PostgreSQL CDC→stream-worker→outbox、合成消费者调用真实 `confirm_output`；18 项检查通过；稳态（3×2000 行，目标 100 rows/s）中位输入 77.96/outbox 77.42 rows/s，P50/P95/P99 275/537/697 ms；单事务 6000 行突发 2.463s 排空，outbox 2523 rows/s；插件 CPU 1.49–1.80% 单核、峰值 RSS 10.2–10.5 MiB；暂停 0.890s | 单 WSL2 宿主、单分片/单活跃 Worker、服务端合成源；延迟含 20 ms 监控采样；未覆盖 Doris/Kafka/settle、多分片扩展、故障接管/恢复、长稳（F24）；没有冻结回归阈值；4 次完整运行 P99 抖动 338–1326 ms（含尝试 2–4 留档），不作生产吞吐/SLA/“高性能”结论 |

| A7 生产拓扑扩缩容与状态迁移（2026-12-29） | [summary.json](evidence/stream-scale/summary.json)（20/20 checks，35.95 秒）、[run.txt](evidence/stream-scale/run.txt)、[environment.txt](evidence/stream-scale/environment.txt)、[失败日志](evidence/stream-scale/iteration-frozen-page-timeout.txt)、[脚本](../scripts/test_stream_scale.py)；1C+3W、production/mTLS/签名策略/cgroup v2/共享 PG+RustFS、每 Worker 2 slots；lookup 缓存 1→2→1 迁移（entries 重分布后仍命中已失效维表缓存并输出正确）、window 1→2→4 迁移（6 个定时器/keyed map、watermark 触发 6 条输出顺序一致）、drain/resume（暂停期间位点不动，恢复输出 3 条）、SIGKILL worker-c 后冻结页由 worker-b 重提 unit3 完成（12 条输出逐条一致、无缺重）、旧代次 `stale_generation` 拒绝 | 单宿主 Docker 模拟，1C/1 PG/1 RustFS/3W×2 slots；未覆盖 8 分片/units>4、并发多流资源竞争、生产拓扑 rollback、生产拓扑 interval JOIN 缓冲迁移、TTL/迟到端口断言、500 行/4 MiB 输出边界、standby 超时、页提交中杀 Worker/Coordinator；故障路径为显式取消+人工重提，无自动重调度（B1）；cgroup/TLS/签名沿用 A3 夹具，无性能/长稳结论 |

| A6 F20 生产拓扑迁移复核（2026-12-29） | [summary.json](evidence/f20-prod/summary.json)（77/77 checks，25.68 秒，连续两次通过）、[run.txt](evidence/f20-prod/run.txt)、[environment.txt](evidence/f20-prod/environment.txt)、[脚本](../scripts/test_f20_prod.py)；1C+3W production/mTLS/签名策略/共享 PostgreSQL+RustFS/cgroup v2；完整检查点迁移正例（清单/快照/源位点/已确认输出保持、generation 1→2）、待确认/另一 preparing/rewired/不同任务/有状态配置/错误摘要拒绝且指针不变、五条旧代次路径与旧迁移重放 `stale_generation`、Coordinator 杀进程重启后继续检查点、流运行行 `checkpoints.migrate` → `run_not_found`、改 SQL 重提 → `stream_plan_mismatch` | 单宿主 Docker 模拟；`sync_managed` 进程级拒绝、插件制品缺失后恢复演练、连续 v2→v3/同版本配置迁移、Worker/PG/RustFS 故障与备份恢复未覆盖；无性能/长稳；无产品代码改动 |

**已提交但未纳入本轮证据 / 不在范围**：

- task-2 已停止（SQL 滑动/会话窗口不做）；F19 后端保留，不进入本轮前端交付。
- 旧 0.2 候选事实不变：`5a1e1eb` 的 F14 自评范围、P12c 授权范围与旧支持矩阵不因本文件扩展。
- 生产拓扑、主库/Coordinator 故障、大状态、自动故障调度、跨区、流式备份恢复、F24 长稳仍**未验证**（B2 仅提供单宿主、单分片、无 Doris/Kafka/故障的性能基线，不是生产吞吐或 SLA），见 §3–§5。

## 3. 缺口台账：A / B / C

### 3.1 A 档——本轮新候选必须先做

未完成时，对应能力只能按“预览/未验证/不支持”发布，不得写“已纳入/已验收”。

| ID | 事项、关键证据与验收判据 | 依赖 | 本机 WSL/Docker |
| --- | --- | --- | --- |
| A1 | **冻结新候选制品与证据绑定**：记录 commit、二进制 SHA-256、插件版本、协议/schema 与相对 `5a1e1eb` 的差异；按受影响域重跑或明确引用旧证据（UI-02 改 auth/role 影响 P03/P12/R16；R29 影响 F16/F18/F21；F17 前端）。证据：[release-readiness.md:5-14,37-41](release-readiness.md#L5-L14)、[support-matrix.md:3,9,27](support-matrix.md#L3)。判据：评审每行唯一绑定新候选或明确引用范围；旧证据不冒充新候选。 | 无（先冻结；A2–A11 依赖 A1） | 是 |
| A2 | **发布口径、支持矩阵与未验证项统一**：按 §6 修订旧文档（本文件不改）；矩阵新增流式/UI-02/R27–R30 行；发布说明逐条保留 §5。判据：无“F15–F23 不属 0.2”等冲突表述；SQL 前端隐藏、SQL 滑动/会话不做、F24 未执行、各项未验证写明。 | A1、task-1/3 结果 | 是（文档） |
| A3 | **本地生产拓扑基线通过（2026-12-29，1C+3W，21/21，4 次连续；单宿主 Docker 模拟，人工重提）**：**流式生产拓扑基线**：production、TLS/mTLS、签名 native policy、cgroup v2、共享 PG/RustFS、1C+3W；调度提交 `continuous-v1`；PG CDC + envelope；运行中杀 Worker 后从共享 run 行恢复。现状为 dev_cluster/回环/SQLite（[test_stream_worker.py:18-56](../scripts/test_stream_worker.py#L18-L56)、[stream-worker.md:87](stream-worker.md#L87)）；task-1 e2e 直接调用 Native。判据：日志/JSON 证明 production/签名/cgroup/非回环；无缺重、旧代次拒绝。 | A1、task-1 | 是 |
| A4 | **本地切片通过（2026-12-29，23/23，真实 Kafka/Doris；生产拓扑中的 Kafka+Doris 组合复跑仍待补，A3 只覆盖 PostgreSQL CDC）**：**task-1 验收关闭（Kafka→worker→Doris 交付与输出确认/回收）**：仅 Doris 验证成功时确认；`Label Already Exists`/`partial_load`/`commit_unknown` 停写并保持 outstanding；Worker 无 Doris/确认权限，仅 settler 可 `confirm_output`；手工对账保留；真实 Kafka mTLS + Doris 的 e2e 归档后在生产拓扑复跑一条链。证据：[stream-runs.sql:29-44](../ops/stream-runs.sql#L29-L44)、[worker/mod.rs:231-243](../crates/flowra-stream-io/src/worker/mod.rs#L231-L243)、[stream-worker.md:70,89](stream-worker.md#L70)。判据：e2e/权限/故障检查通过并有证据；未提交的 settle/e2e 不计。 | task-1；A3 | 是（Doris 镜像/TLS 代理有风险） |
| A5 | **本地故障语义基线通过（2026-12-29，31/31；单实例 PostgreSQL/黑洞/大状态/开发拓扑 Coordinator；无真实主备、生产 Coordinator 或自动重调度）**：**故障与恢复：主库、Coordinator、大状态**：stream-io 无 reconnect/retry，无主库提升/运行中 Coordinator 故障/大状态测试；状态行上限 16 MiB、输出 500 行/4 MiB、连续作业 24 小时边界（[mod.rs:207](../crates/flowra-stream-io/src/worker/mod.rs#L207)、[dispatch/mod.rs:31](../crates/flowra/src/dispatch/mod.rs#L31)）。判据：失效时无旧主提交；定义并验证 fail-stop/恢复/重提；接近上限的状态迁移/恢复正确或显式拒绝；记录 RTO/内存。证据：[stream-worker.md:59,89](stream-worker.md#L59)、[store.rs:21-58,126-153](../crates/flowra-stream-io/src/worker/store.rs#L21-L58)。 | A3；B1 | 是（Docker 主备/杀进程） |
| A6 | **本地生产拓扑复核通过（2026-12-29，77/77，连续两次；正例/关键负例/旧代次/Coordinator 重启/流边界；无 `sync_managed`、制品缺失恢复、连续迁移）**：**F20 生产复核**：production TLS 多主机 + 真实 PG/RustFS 重跑迁移正/负例与旧代次栅栏；补 `sync_managed` 进程级、连续/配置迁移边界、插件制品缺失→恢复演练；明确流运行行不走 `checkpoints.migrate`、不能原地改计划。证据：[f20.md:44-49](f20.md#L44-L49)、[stream-worker.md:72](stream-worker.md#L72)。判据：不兼容/错误不改指针/代次；旧代次全部被拒；制品恢复；证据绑定候选。 | A1、A3 | 是 |
| A7 | **本地生产拓扑基线通过（2026-12-29，20/20，lookup 1→2→1、window 1→2→4、drain/resume、杀 worker 冻结页恢复；无 8 分片/interval 生产/rollback/自动接管）**：**F21 生产复核**：生产拓扑 2–4 分片、窗口/定时器/lookup/interval 状态扩缩容；预置 standby；页提交前后杀 Worker/Coordinator；新页提交后 rollback 被拒；记录资源释放。证据：[f21.md:104-120](f21.md#L104-L120)、[test_stream_worker.py:194-218](../scripts/test_stream_worker.py#L194-L218)、[engine.rs:48-89](../crates/flowra-stream-io/src/worker/engine.rs#L48-L89)。判据：键集合/状态/输出逐条一致；无缺页/重复输出；有 runbook。 | A3 | 是 |
| A8 | **F22 流式跨区/容灾复核**：把 stream-worker 连续流（PG CDC/Kafka）加入 F22 夹具，分区/冻结旧主/强杀当前主/接管，核对未决输出、旧代次、RPO/RTO；元数据 PG 主库切换在拓扑内重跑或明确排除。证据：[f22.md:113,150-158](f22.md#L150-L158)、[test_f22_zones.py:679](../scripts/test_f22_zones.py#L679)。判据：无缺/重、旧主不提交、达到冻结门槛；未做则发布说明写“F22 仅 MySQL 同步、流式跨区未验”。 | A5；B1（自动接管若需要） | 部分（逻辑 AZ 是；物理否） |
| A9 | **本地角色矩阵完成（f23 3/3、auth 4/4、256 条目录复跑通过；designer/operator TLS 与 Studio 会话、审计、登录限速）；真实企业 IdP、R30 压力/长稳、真实 Worker 正向往返与对象级 ACL 待补**：**F23 + UI-02/R30 权限与认证**：F23 结论更新为四角色 + 密码/OIDC 会话；补 designer/operator 在管理 API 与 Studio 会话的正/负向矩阵；覆盖 drafts/syncs/jobs/resources/events 越权拒绝与审计、会话过期/重启/撤权；接收 task-3 本地 OIDC IdP 证据（错误 state/nonce/issuer/audience/subject）；`workflow.mjs` 或生产变体进 CI/发布门禁。证据：[f23.md:44-69](f23.md#L44-L69)、[settings.rs:24-60](../crates/flowra/src/management/settings.rs#L24-L60)、[f23.rs:282-283](../crates/flowra/tests/control/f23.rs#L282-L283)、[auth.rs:541-558](../crates/flowra/src/studio/auth.rs#L541-L558)。判据：越权/审计/会话测试通过；真实企业 IdP 留 C3；未完成不写通过。 | task-3（本地 IdP）；A1 | 是（真实 IdP 否） |
| A10 | **未开始**：**流式可观测性与告警**：现仅 MySQL 同步指标（[flowra.rules.yml:1-43](../ops/flowra.rules.yml#L1-L43)）；为 outstanding、staging free/used、pending/prepared、confirm 失败/阻塞、CDC remaining、settle 阻塞、Worker 错误建立采集/告警/仪表盘（SQL 视图或 exporter）；确认/释放审计。证据：[stream-worker.md:70](stream-worker.md#L70)、[stream-runs.sql:21-27](../ops/stream-runs.sql#L21-L27)。判据：fixture 触发/解除、promtool/`test_f23_ops.py` 通过、runbook 含停写/恢复。 | A4；A11；task-1 日志 | 是 |
| A11 | **未开始**：**流式状态备份恢复与升级回滚**：对 `flowra_io`/`flowra_cdc`、run 行、输出批次、源位点、目标 Doris、元数据/对象存储做停写备份/恢复演练；验证已确认输出 RPO 0、未确认保留、重启续跑；Worker/Coordinator 滚动升级回滚、`run.version`/旧运行行兼容。证据：[f23.md:147-163](f23.md#L147-L163)、[support-matrix.md:130](support-matrix.md#L130)。判据：RPO/RTO 实测、差异 0、回滚不覆盖新提交、runbook 禁止只恢复单表/单作业。 | A3、A4；P11 流程 | 是（Doris 目标恢复需设计） |

### 3.2 B 档——可随后做（不阻塞发布，但必须在发布说明/矩阵保留对应限制）

| ID | 事项与验收判据 | 依赖 | 本机 WSL/Docker |
| --- | --- | --- | --- |
| B1 | **自动故障调度与监督（stream + settler）**：检测失联、取消旧作业、按同 generation/unit 重提到合格 Worker、退避、避免重复 unit；settler 单例/租约/重启；不得自动推进位点/输出。判据：杀 Worker/停 settler 自动恢复、无重/丢失、审计可查。证据：[stream-worker.md:97](stream-worker.md#L97)、[test_stream_worker.py:350-368](../scripts/test_stream_worker.py#L350-L368)。 | A5、A4 | 是 |
| B2 | **本地单宿主基线已记录（2026-12-29 attempt 5，18 checks，稳态约 75–80 rows/s、稳态 P99 697 ms、单事务 6000 行 2.46s 排空；非生产 SLA；未含 Doris/Kafka/扩展/故障；阈值未冻结）**：**性能基线与饱和**：固定参考环境，预热 + ≥3 轮稳态 + 饱和；吞吐、P50/P95/P99、CPU、峰值 RSS、在途/背压、分片扩展、确认/结算延迟、恢复耗时；预注册阈值与回归门禁。证据：[stream-worker.md:89](stream-worker.md#L89)。 | A3、A4 | 是（WSL 结果不外推生产硬件） |
| B3 | **压测/极限/混沌**：16 MiB 状态、500 行/4 MiB 输出、8 分片、100k CDC、1,024 批、高速率、重复扩缩容、lookup 超时、Doris partial、Kafka broker 重启、主库切换、磁盘满/GC、时钟偏移、多流公平。证据：[stream-worker.md:59](stream-worker.md#L59)、[store.rs:21-28,95-124](../crates/flowra-stream-io/src/worker/store.rs#L21-L28)。 | A5、A11 | 是 |
| B4 | **F24 准备**：按 §4 完成脚本、逐分钟采样、告警、阈值预注册、续跑监督、runbook、1–6 小时 dry-run；不得写 72 小时通过。 | A10、A11 | 是 |
| B5 | **R30 容量/故障与多节点**：512 版本/256 per Worker、>768 聚合分页、重连/重载风暴、会话 1024/过期、多副本粘性；[ui02.md:64](ui02.md#L64)、[plugin.rs:61-112](../crates/flowra/tests/control/plugin.rs#L61-L112)。 | task-3 | 是（多副本入口需配置） |
| B6 | **流式作业升级/状态格式演进**：决定是否支持有状态算子/计划升级；支持则做状态版本/兼容/回退并与 F20 区分；不支持则发布说明写“改 SQL/计划需新建流”。证据：[f20.md:46](f20.md#L46)、[stream-worker.md:72](stream-worker.md#L72)。 | A6、A7 | 是（设计/实现） |
| B7 | **R28 自动/半自动前缀释放、R27 公平/预留**：在全部消费者/恢复点确认下提供可审计释放；容量告警、公平调度；保留人工确认。证据：[stream-capacity.md:35-44](stream-capacity.md#L35-L44)。 | A10 | 是（多消费者/多节点） |
| B8 | **CI/门禁固化**：把 stream e2e/settler、`workflow.mjs`、F16/F18/F22/F23 纳入定时或 dispatch CI 并归档证据（[rust.yml:43-83](../.github/workflows/rust.yml#L43-L83)、[package.json:7-10](../studio-e2e/package.json#L7-L10)）。 | A4、A9 | 是（CI 时长/镜像成本） |
| B9 | **F17 慢节点端到端、混跑与 F22 扩展故障**：慢节点完整集群→节点页→Studio、旧/新 Worker 混跑、netem 延迟/丢包/部分分区/第三区。证据：[f17.md:43-45](f17.md#L43-L45)、[f22.md:153-157](f22.md#L153-L157)。 | A3、A8 | 是（物理网络否） |

### 3.3 C 档——只能外部环境、独立验收或发布后

| ID | 事项与判据 | 本机 |
| --- | --- | --- |
| C1 | **F24 ≥72 小时全产品长稳**：在冻结且稳定的候选、固定参考环境上真实运行 ≥72 小时；按 §4 产出原始数据/报告。**本轮/本会话不能完成，不得写通过。** | 否（须稳定候选真实运行） |
| C2 | **跨区域容量与故障报告**：真实多区域/独立故障域、真实 RTT/丢包/带宽、容量增长与水位、故障切换 RPO/RTO；单宿主 Docker 逻辑 AZ 不能外推。按 §4。 | 否（需真实多区域环境） |
| C3 | **真实企业 IdP、生产多节点认证与真实值班**：真实 OIDC 授权码/PKCE/密钥轮换、多副本/负载均衡会话、企业代理/HSM 证书、真实 Grafana/Alertmanager 路由与值班；task-3 的本地 IdP 仅代码路径验证。证据：[ui02.md:79](ui02.md#L79)、[f23.md:232](f23.md#L232)。 | 否 |
| C4 | **物理高可用与灾备**：物理多机/机架/可用区失效、第三区、真实网络、整机/密钥丢失、跨大版本恢复；[f22.md:152-157](f22.md#L152-L157)。 | 否 |
| C5 | **1.0 评估、独立验收与发布授权**：F24 报告 + 跨区报告 + 新候选终审 + 支持矩阵/已知限制 + 独立评审；授权独立于自评（[release-readiness.md:35-42](release-readiness.md#L35-L42)）。 | 否 |
| C6 | **明确不支持/发布后功能**：逐对象/列 ACL、自定义角色/auditor、HSM/KMS/在线 CRL/OCSP、自动备份/回滚、Grafana/Alertmanager 自动开通、多区域对象存储、通用状态迁移、SQL 滑动/会话（已决定不做）；[f23.md:63-69,228-234](f23.md#L63-L69)、[support-matrix.md:154-162](support-matrix.md#L154-L162)。 | 不适用（发布后/不支持） |

## 4. F24：≥72 小时、跨区报告与 1.0 评估

**F24 未执行，且不在本轮执行。** 现有证据最长仅 600 秒/10 分钟；仓库无 F24 脚本、CI 或 `docs/evidence/f24/`。见 [development-plan.md:146](development-plan.md#L146)、[support-matrix.md:141](support-matrix.md#L141)。

| 子项 | 前置 | 必须度量 | 门禁与落点 |
| --- | --- | --- | --- |
| ≥72 小时全产品长稳 | 新候选冻结；A 档关键项完成；监控/告警、备份、故障注入 runbook、多流监督与每日作业续跑就绪；数据量和阈值运行前冻结。连续流作业有 24 小时硬边界（`run_ms` 最大 86,300,000 ms，`timeoutMs` 最大 86,400,000 ms；[mod.rs:207](../crates/flowra-stream-io/src/worker/mod.rs#L207)、[dispatch/mod.rs:31](../crates/flowra/src/dispatch/mod.rs#L31)），必须设计续跑/重提监督 | 全链路吞吐、源/端到端延迟分位、错误/重试、源剩余变更/积压、确认延迟、未确认数、RTO/RPO、逐键差异/重复副作用、CPU/峰值 RSS、磁盘/对象/DB 增长、在途/背压、暂存/账本/审计/状态有界、租约/主切换、告警触发解除 | 至少 72 小时连续；已确认外部提交 RPO 0；接管 ≤30 s、对账/恢复 ≤120 s（沿用既有门槛）；无旧代次写/重复外部副作用；失败自动追平或安全停写，不跳位点；绑定候选 commit/制品。落点：`../scripts/test_f24_soak.py`、`../scripts/test-delegated.sh`、`../ops/collect.sh`、告警/仪表盘、`docs/evidence/f24/`、`docs/f24.md`、`../scripts/index-evidence.mjs`、门禁脚本 |
| 跨区域容量与故障报告 | 真实多主机/区域拓扑、代表性 RTT/丢包/带宽、独立故障域、各区域存储与容量数据；不能由单宿主 Docker 推断 | 各区域容量/CPU/内存/磁盘/对象增长与水位、跨区延迟/吞吐、复制/切换、分区/丢包时 RPO/RTO、脑裂/旧主写入、容量余量与扩容需求、故障根因/恢复时间 | 真实跨区故障无丢失/重复；已确认提交 RPO 0；接管/对账达冻结门槛；容量余量满足承诺；报告写明区域边界。落点：`docs/evidence/f24/regions/`、容量/故障报告；复用 F22 拓扑抽象但须真实区域环境 |
| 1.0 发行评估 | F24 长稳 + 跨区报告完成；新候选评审、支持矩阵、已知限制、备份恢复/升级回滚、性能/安全证据、独立评审与授权流程齐备 | 范围、未验证项、残留风险、回退/升级、支持矩阵、复现实验、发布建议、独立签署 | 阻塞项关闭或有明确书面接受；发布授权独立于验收；不得以候选自评替代。落点：`docs/f24.md`、支持矩阵、证据索引、评审清单 |

**本会话能做/不能做**：可准备 F24 脚本、逐分钟采样、流式/同步指标与告警、续跑监督、阈值预注册、故障注入清单、运行手册、证据 schema 和 1–6 小时 dry-run；**不能**给出 72 小时、跨区或 1.0 的通过结论。任何未完成项保持“未执行”。

## 5. 发布前必须保留的未验证项/已知限制

即使 A 档完成，以下仍需在发布说明/支持矩阵保留；未完成项不得写成通过：

- **候选门禁**：新候选尚无独立/用户验收与发布授权；旧 `5a1e1eb` 自评与 P12c 授权不适用于新候选；F24 未执行。
- **流式运行时**：现有流式证据为短窗口/有限分片（A3：1C+3W production 拓扑、单分片、10 条 CDC→11 条输出、约 15 秒；R29：1C+2W 开发拓扑、600 秒/600 行；A7：1C+3W production、lookup 1→2→1 与 window 1→2→4、drain/resume、杀 worker-c 后冻结页人工重提恢复，20 项检查/约 36 秒）；A5 补单实例 PostgreSQL 故障/只读、网络黑洞 20s 有界、16 MiB run 行边界和开发拓扑 Coordinator 被杀后的停写/重提；B2 给单宿主、单分片、无 Doris/Kafka/故障的吞吐/延迟/资源基线（稳态约 75–80 rows/s、P99 697 ms、单事务 6000 行 2.46s 排空，四轮 P99 338–1326 ms 抖动，不是生产吞吐或 SLA）；真实主备提升/IP 切换、生产拓扑 Coordinator 故障/自动重调度、8 分片/units>4、生产拓扑 interval JOIN 缓冲迁移/rollback、500 行/4 MiB 输出、并发多流、跨区、72 小时仍未验；输出为至少一次 + 确认，不宣称端到端精确一次；计划/绑定不可原地变更；目标分片需预置，无自动故障调度；需全部分片在线，缺片会停。
- **Kafka/Doris**：consumer-group 再分配未验；Doris BE 需 TLS 终结代理、禁止跟随带凭据重定向（[f14-f20.md:42](f14-f20.md#L42)）；Doris 多 BE/超时/未知提交恢复未验；settler 的 HA/审计/运维未完成（B1/A10）；自动确认/回收只在 task-1 的真实服务切片验证（23/23，见 §2），`Label Already Exists` 仍需人工对账，`apply` 与 `confirm` 非原子（[stream-worker.md](stream-worker.md#交付自动确认与回收维护面)）。
- **F16/F18**：Kafka 为单分区/显式 offset；PostgreSQL 为触发器 CDC，快照/增量各 100,000 行，超限回滚源写入，rebase/镜像修复人工执行，不是逻辑复制，无自动数据级校验（[stream-capacity.md:33-44](stream-capacity.md#L33-L44)、[stream-worker.md:76-83](stream-worker.md#L76-L83)）。
- **F19/F15**：SQL 为受限语法（单聚合/连接、无 WHERE/子查询/ORDER BY 等；[f19.md:244](f19.md#L244)）；前端入口隐藏；滑动/会话 SQL 不做；F15 滑动/会话仅原引擎/WASM；维表缓存不持久，重试可能读到新值（[stream-worker.md:55](stream-worker.md#L55)）。
- **F20/F21**：无通用有状态/状态格式迁移；`checkpoints.migrate` 与流运行行分离（A6 已在生产拓扑复核后者返回 `run_not_found`，A7 复核扩缩容/定时器迁移）；`checkpoints.migrate` 生产复核仍未覆盖 `sync_managed` 拒绝、插件制品缺失恢复、连续 v2→v3/同版本配置迁移与 Worker/PG/RustFS 故障；A7 未覆盖 8 分片/units>4、生产 interval JOIN 缓冲迁移、生产 rollback 与 TTL/迟到端口；JOIN 迁移仅 lookup/interval；无处理时间定时器/TTL/增量快照；16 MiB/500 行/4 MiB 上限（[f20.md:46-48](f20.md#L46-L48)、[stream-worker.md:59](stream-worker.md#L59)）。
- **F22/F23**：F22 仅 MySQL 同步、逻辑 AZ、单宿主、元数据主库切换未重跑（[f22.md:113,156](f22.md#L113)）；F23 无逐对象/列 ACL、自定义角色、auditor；备份恢复只引用旧三卷演练；`test_f23_ops.py` 未入 CI；真实 Grafana/Alertmanager 未验（[f23.md:226-234](f23.md#L226-L234)）。
- **UI-02/R30**：本地开发集群；本地临时 IdP 授权码/PKCE 与双进程粘性/非粘性检查 53/53 通过（task-3，§2），designer/operator 在 TLS 管理 API 与 Studio 密码会话下的 37 操作矩阵、越权不改变状态、审计与登录限速已通过（task-8，§2）；但真实企业 IdP、生产多节点入口/轮换、R30 压力/长稳（256 并发/重连风暴/会话 1024 并发）仍未验；会话在进程内存、需粘性、重启需重登；登录限速不跨实例；账号/角色变更需重启；`workflow.mjs` 未入 CI；对象/列 ACL、auditor、自定义角色未实现；真实 Worker 预览/同步启停正向往返未在角色夹具验证；生产 password/OIDC 组合未验（[auth.rs:93-112,252-254](../crates/flowra/src/studio/auth.rs#L93-L112)、[ui02.md:34,79](ui02.md#L34)）。
- **既有 0.2 差距**：P01b 1.424×/P99 84.3%、P08 +17.086%、P06 间歇超时观测、Windows 无磁盘 IO 限速、无 HSM/KMS/在线 CRL/OCSP、对象多区域/多副本未验、MySQL 元数据无 HA（[support-matrix.md:134-152](support-matrix.md#L134-L152)）。
- **F17 边界**：新候选复验仅本地 debug 构建的画布/预览；慢节点端到端、旧/新混跑未验；SQL 前端入口隐藏（[f17.md:5,43-45](f17.md#L5)）。

## 6. 旧文档待同步项（E 表精简；本文件不改旧文档）

| 位置 | 现状/问题 | 建议处理 |
| --- | --- | --- |
| [release-readiness.md:1,5-14](release-readiness.md#L1)、[support-matrix.md:8,30,142](support-matrix.md#L8)、[../README.md:39](../README.md#L39)、[../README.en.md:39](../README.en.md#L39)、[docs/README.md:20-30](README.md#L20-L30)、[architecture.md:26,40](architecture.md#L26)、[deployment.md:9](deployment.md#L9)、[troubleshooting.md:5](troubleshooting.md#L5)、[development-plan.md:133](development-plan.md#L133)、[../AGENTS.md:9,13,15](../AGENTS.md#L9)、[studio.md:20](studio.md#L20) | 仍写“0.2 仅 MySQL / F15–F23 不属 0.2”；与本候选范围冲突 | 新候选评审对象与版本名先确定；统一改范围/状态；旧 0.2 记录保留为历史 |
| [support-matrix.md:3,7-9,27,78](support-matrix.md#L3)、[release-readiness.md:13-14](release-readiness.md#L13) | 矩阵绑定 `5a1e1eb`，无流式 Worker/UI-02/R27–R30 行；评审对象表无 UI-02/R30 | 新增/重写新候选支持矩阵与评审清单 |
| [f23.md:44-47,57,61,66-69](f23.md#L44-L69) 对比 [settings.rs:24-60](../crates/flowra/src/management/settings.rs#L24-L60)、[f23.rs:282-283](../crates/flowra/tests/control/f23.rs#L282-L283) | 仍写“仅 admin/viewer”“无登录会话”；现有四角色 + 密码/OIDC 会话；F23 测试只建 admin/viewer | 更新 F23 安全模型与测试；不能把旧结论用于新候选 |
| [architecture.md:32-34](architecture.md#L32) | 当前状态表仍写 admin/viewer、无登录会话、无通用有状态执行器；与 UI-02/R29 冲突 | 更新新候选当前状态并标明旧 0.2 口径 |
| [f21.md:3](f21.md#L3) 对比 [f21.md:15-18,104-113,117-120](f21.md#L104-L120)、[f14-f20.md:28](f14-f20.md#L28) | 头部说 R29 已接入在线迁移；正文仍写“未接入运行时/无运行时调用方”；联合表仍写“不迁移 JOIN 缓冲” | 区分纯 API 限制与运行时；历史段标 R29 前；更新联合表 F21 行 |
| [f19.md:17,240,252](f19.md#L17) 对比 [f19.md:3-5](f19.md#L3-L5)、[f14-f20.md:5,26](f14-f20.md#L5) | 正文仍写非常驻/未接入 Worker/仍待复核验收；顶部已接 R29 且联合表列自评通过；新范围已隐藏前端 SQL | 统一 F19 状态：R29 前后、本候选前端不交付；保留旧测试记录 |
| [f14-f20.md:22-32](f14-f20.md#L22-L32) | 联合表 F15–F21 多行仍写未接线/未接入常驻任务；第 32 行“stream.sum 仅 WASM 预览、F16 适配器未接入共享检查点”对 PG/Kafka 源已不成立 | 按 R29 更新各行；仍缺的 Doris 独立适配、滑动/会话等保持缺失 |
| [f16.md:65,69](f16.md#L65)、[f18.md:42,45](f18.md#L42) | 正文仍写适配器未经 Coordinator/Worker 签名策略/调度；R29 的 PG/Kafka 源路径已部分覆盖 | 正文改为区分“历史直接调用”与 R29 Worker 路径；`f16.md:3` 的 Kafka/Doris 新路径仍待验保留 |
| [f20.md:48](f20.md#L48) | “数据级校验修复未实现”与 R29 的 `postgres-reconcile.sql`（独立镜像、人工、≤100k 行）不一致 | 改为“仅人工镜像修复；无自动端到端校验/目标修复” |
| [stream-worker.md:70](stream-worker.md#L70) 对比 [worker/mod.rs:231-243](../crates/flowra-stream-io/src/worker/mod.rs#L231-L243)、[stream-capacity.md:5,31,42-44](stream-capacity.md#L5) | “Doris 沿用 F16 至少一次”易读成 Worker 可写 Doris；Worker 策略不接受 Doris 端点；settler/e2e 未提交；容量文档仍写未接入自动确认 | 明确“Doris 由独立 sink 完成，settler 为独立维护进程（验证前不宣称可用）”；task-1 完成后再更新 |
| [ai-cli.md:18,213](ai-cli.md#L18)、[support-matrix.md:78](support-matrix.md#L78)、[ai-coverage.json](ai-coverage.json) | 同文档 73/53（与 JSON 一致）vs 66/43（旧）；矩阵 69/48、36 操作（F20 时点，未计 UI-02） | 统一“当前”计数与历史里程碑；建议自动校验计数 |
| [../README.md:22](../README.md#L22)、[../README.en.md:21-23](../README.en.md#L21-L23)、[deployment.md:3,7,9](deployment.md#L3-L9) | 构建示例仅 MySQL 源/目标，缺 `flowra-stream-worker`/`flowra-stream-settle` 构建、打包、部署、settler 授权与运行；deployment §0 未纳入流式主线 | 新候选补流式安装/打包/staging schema/CDC 触发器/Doris TLS 代理/角色授权/排空升级回滚 |
| [ui02.md:43,79](ui02.md#L43)、[development-plan.md:15-19](development-plan.md#L15-L19)、[auth.rs:541-558](../crates/flowra/src/studio/auth.rs#L541-L558) | UI-02c 列“企业 OIDC”验收，但现有只有配置拒绝/歧义 subject 单测，无授权码端到端；task-3 正在补本地 IdP | 明确“企业 OIDC 未验证；本地 IdP 与真实 IdP 区分”；不写成端到端已验 |
| [f17.md:3-5,43-45](f17.md#L3)、[studio.md:153](studio.md#L153)、[f19.md:5](f19.md#L5) | F17 复验为本地 debug、画布/预览、SQL 入口隐藏；慢节点/混跑未验；README/路线图仍把“SQL/画布”整体描述为已实现 | 在 README/路线图/矩阵明示 SQL 前端隐藏与 F17 边界；不把 19 图写成 release 证据 |
| [f23.md:147-163](f23.md#L147-L163)、[support-matrix.md:130](support-matrix.md#L130)、[f14.md:352](f14.md#L352) | 备份恢复只引用 P11/P12c 的 MySQL 三卷；未覆盖流式 staging/CDC/run 行/输出；旧 F14 证据仍绑定旧候选与旧限制 | 发布说明明确流式备份/恢复未验；新候选按 A1 重新绑定，旧材料保留为旧候选记录 |

## 7. 维护与决策注记

- 本文件只记录新候选范围与缺口；task-1/task-3 已提交并按 §2 范围计入，不得把“本地切片通过”直接改成“完成生产验收”；A 档其余项与 B/C 档仍按表跟踪。
- 旧 0.2 候选 `5a1e1eb` 与既有 P12/F14 结论保持原样；本文件不改变历史判定。
- 未决口径（需 lead 确认，不在本文件擅自改写）：
  1. 方案 2 中“SQL 纳入”的对外表述：当前仅 Worker 受限 SQL 后端，前端 SQL 计划入口隐藏。
  2. F22 现有实测仅 MySQL 同步；若本轮不补流式跨区（A8），发布说明与支持矩阵必须限定。
  3. F22 元数据主库切换是否在本轮拓扑重跑；不跑则保留“引用 P09/P11/P12c”的披露。
- 任务边界：task-1（Kafka→worker→Doris 交付/确认）、task-3（本地 OIDC IdP/多节点）、task-5（A3 生产拓扑基线）、task-6（A5 故障/恢复语义）、task-7（B2 性能基线）、task-8（A9b 角色矩阵/R30 边界）、task-9（A7 扩缩容与状态迁移）与 task-10（A6 F20 生产迁移复核）已完成本地切片并归档证据；**A8、A10、A11、B1、B3、B4 与 UI-02 生产 IdP/多节点验证仍待推进**；F24 未执行。
