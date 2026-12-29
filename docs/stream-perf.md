# 流式性能基线（B2，准备中）

[流式新候选台账](streaming-candidate.md) · [流 Worker](stream-worker.md) · [测试数据](evidence/README.md) · [原始证据](evidence/stream-perf/README.md)

> **状态：准备中；本地单宿主基线，不是生产吞吐、SLA 或“高性能”结论。**
> - 分支 `codex/streaming-release-candidate`，主运行绑定 HEAD `1a569bf`（含 A5 `STORE_TIMEOUT` 修复）；旧 0.2 候选 `5a1e1eb` 不变。
> - 本文件只记录 B2；未修改 `stream-worker.md`、`streaming-candidate.md` 或产品源码；未提交。
> - 正式采集：2026-12-29 14:22–14:25（+08）。**主证据 = attempt 5**；attempts 2–4 的完整运行（摘要/说明）也保留，避免只挑最好的一轮。
> - 本基线不能关闭 A5 的主库/接管、F24 长稳、Kafka/Doris 或 `settle` 缺口；见[台账](streaming-candidate.md)。

## 1. 结论（先看）

在 **1 Coordinator + 3 Worker、production TLS/mTLS、共享 PostgreSQL/RustFS、真实 cgroup v2、签名 native policy、真实 PostgreSQL 触发器 CDC → `stream-worker` → 共享 outbox** 的固定拓扑上，以单分片 `SELECT region, SUM(amount) FROM orders GROUP BY region` 为负载：

- **三轮稳态（每轮 2000 行、目标 100 rows/s、source 每行一提交）**：4 次完整运行（attempts 2–5，共 12 个稳态轮）实测输入 **75.0–80.4 rows/s**、outbox **75.2–80.9 rows/s**；P50 **229–333 ms**、P95 **305–814 ms**、P99 **338–1326 ms**。目标 100/s 只达到约 75–80/s，是源端每行 `INSERT`+`COMMIT`+`pg_sleep` 的实际节拍，不是 worker 满负荷上限。
- **单事务 6000 行突发（attempts 3–5）**：提交后积压 6000 行在 **2.46–2.73 s** 排空，outbox **2244–2523 rows/s**；端到端 P50 **3080–3339 ms**、P99 **3742–4022 ms**。这是“已提交突发排队”的排空结果，不是持续吞吐上限。
- **资源**（attempt 5 稳态）：stream-worker 插件 CPU **1.49–1.80% 单核**、Flowra 进程合计 **13.4–16.5% 单核**；插件峰值 RSS **约 10.2–10.5 MiB**；Coordinator / worker-a / worker-b / worker-c 峰值 RSS 约 61.9 / 46.9 / 16.7 / 17.7 MiB；插件 cgroup `memory.peak` 约 3.6–4.0 MiB（与 `/proc` RSS 口径不同，见 §7）。
- **暂停**：请求 `drain` 到观察到 `paused=true`（generation 2）**0.877–0.918 s**（轮询粒度 0.15 s，含 CLI/psql）；本基准未测恢复/故障接管时间。
- **正确性**：主运行 18 项检查全部通过；13,500 行输入对应 13,500 条 outbox 事件，逐序、逐条等于独立计算的按 region 运行 SUM/撤回镜像；每轮核对后由合成消费者调用真实 `flowra_io.confirm_output` 释放批次，staging 收尾为 `0|0|0`。
- **抖动是真实观察**：attempt 4/5 的稳态 P95/P99 尾延迟明显高于 attempt 2/3（P99 最高 1326 ms vs 338–444 ms）；根因未隔离，宿主背景 CPU 4.4–32.5%（Harness/Chrome/微信/artex 等）。基线按范围披露，不取单轮最小值。

## 2. 被测制品与环境

| 项目 | 值 |
| --- | --- |
| 源码/分支 | `codex/streaming-release-candidate`，HEAD `1a569bf8fe7789087154411c40fb876ab99b3aa7`（A5 `Bound stream store calls and cover fault-recovery boundaries`） |
| 构建 | `cargo build --locked --release -p flowra -p flowra-stream-io --bins`（`CARGO_TARGET_DIR=/root/flowra-f20-target`；2026-12-29 复跑报告 up-to-date，未重编） |
| 二进制 SHA-256 | `flowra` `4e073a10…a3a7c`；`flowra-coordinator` `3605e3da…0658dc`；`flowra-worker` `d8af66a6…af39`；`flowra-stream-worker` `397b068f…2fad`（完整值见 `binaries.sha256` 与 `summary.json`） |
| 插件 | `org.flowra.stream.worker@0.1.1`，digest `397b068ffdb9743d3eecf5d1403cbfff7517ec947ff178b7b50a134ea6b12fad`；签名策略 SHA-256 `d8c8fec6…27df` |
| 宿主/WSL | WSL2 Ubuntu，内核 `6.18.58.1-microsoft-standard-WSL2`；AMD Ryzen 7 7735H（16 逻辑 CPU）；WSL 内存约 13.5 GiB；Docker 29.1.3；Windows 宿主 28,356.9 MB 内存 |
| 镜像 | `postgres:16-alpine` `e7642ac3e515…`；`rustfs/rustfs:latest` `2b7ab5b97481…`（完整 ID 见 `environment.json`） |
| 拓扑 | `scripts/test_stream_prod.py` 的 `StreamTopology`：1 Coordinator + 3 Workers 位于独立 Docker 网络命名空间；production 模式；TLS/mTLS；共享 PostgreSQL 元数据/暂存；RustFS；Ed25519 签名 `flowra.native.v1`；`systemd-run -p Delegate=yes` 下的 cgroup v2 硬限制 |
| 清理 | 2026-12-29 13:44:20 停止 8 个遗留 Windows 评审 Flowra 进程（`run/accept-1265cb5`、`run/ui02`；采样 281.2 ms CPU/3 s ≈ 9.37% 单核、134.2 MB；较早抽样约 6.8%/130 MB）；**未停 artex/其它服务**。详见 `precleanup.json` 与 `environment.txt` 追加节 |

清理后宿主：无 Flowra/cargo/rustc/test 进程；WSL 无其它容器，仅 `artex-*` 三容器；Windows 背景 CPU 抽样 4.4–32.5%、空闲内存 7.2–10.9 GB。本机不是隔离性能机，背景负载与 WSL 休眠/启动噪声计入尾延迟。

## 3. 拓扑与工作负载（冻结参数）

- **拓扑**：1C + 3W 全部在线；流负载只用 **1 个分片（unit 0）固定 worker-a**，worker-b/c 在线但不承载流量。因此这不是多分片扩展或 3-worker 并行吞吐测量。
- **输入**：`sales.public.orders(id bigint PK, region text, amount integer)` + `ops/postgres-cdc.sql` 触发器 CDC；`stream-worker` profile `mode=cdc`、`SQL SELECT region, SUM(amount) FROM orders GROUP BY region`、`sql_key=id`。
- **worker 配置**：`continuous-v1`、`units=1`、`page_rows=64`、`poll_ms=50`、`run_ms=5000`、`timeoutMs=900000`、`perUnit={slots:1,cpuMillis:1000,memoryMiB:512}`。`run_ms` 每 5 s 续跑；`timeoutMs` 覆盖整轮。
- **生成器**：源端 PL/pgSQL `bench_produce(base_id, rows, batch, sleep_ms, tag)` 直接 `INSERT public.orders`（触发器写 CDC）+ `bench_input` 时间戳；**服务端执行**，不把 Python/psql 逐行启动开销计入；每批 `COMMIT` 后用 `pg_sleep` 限速。每行 `region`/`amount` 由 id 确定性生成（east/west/north/south；10–99）。
- **冻结档位（formal）**：
  - 预热：1500 行，batch=1、目标 100 rows/s（实际 sleep=10 ms/行）。
  - 稳态：3 轮 × 2000 行，batch=1、目标 100 rows/s。
  - 饱和：**单事务 6000 行**（batch=6000、无 sleep），提交后观察队列排空。
  - monitor 采样 20 ms；资源采样 200 ms；steady/saturation 不修改运行中参数；每轮后确认/释放。
- **合成消费者**：stream-worker 不确认输出。基准在每轮核对后按 `first_seq` 顺序调用真实 `flowra_io.confirm_output`（`bench_confirm_all`），再核对 staging `0|0|0`；确认时间在轮次测量窗口之外。**未接 Doris**，因此这不是端到端 Doris 提交吞吐/至少一次验证（见 task-1 / `stream-e2e`）。

## 4. 方法、口径与原始数据

- **端到端延迟**：源端 `bench_input.inserted_at`（`clock_timestamp()`，INSERT 所在事务内）→ 首个满足 `stream_runs.sent > 输出 seq` 的 `stage.bench_samples` 采样时刻；即 `observed_at - inserted_at`。包含页累积、worker 轮询/处理、PostgreSQL 提交、monitor 20 ms 采样间隔；steady 的 P50/P95/P99 用全部行计算（线性插值），无截尾/剔除。
- **吞吐**：`inputRowsPerSecond = rows / (bench_produce.finished_at - started_at)`（DB 时钟）；`outboxRowsPerSecond = rows / (last_observed - first_observed)`；两者都受 20 ms 采样与源节拍影响，已在结果中并列展示。
- **积压**：`maxBacklogRows` = **producer 提交之后**采样中 `(轮前已输入行数 + 本轮行数 - stream_runs.sent)` 的最大值（已提交未出队）；`maxOfferedBacklogRows` 额外把“已插入但仍在未提交源事务中”的行计入；`maxInflightRows = next - sent`（本基准始终为 0，worker 在同一提交内同时推进 next/sent）。本轮 6000 行单事务是最大积压来源。
- **资源**：每 200 ms 读 `/proc/<pid>/stat`（CPU ticks）、`/proc/<pid>/status`（VmRSS/VmHWM）；插件 cgroup 读 `cpu.stat`/`memory.current`/`memory.peak`/`memory.max`/`cpu.max`；Flowra 进程 CPU 以单核百分比表示并合计；**不含** PostgreSQL/RustFS 容器、Docker daemon、Windows 侧负载。`memory.peak` 与 RSS 口径不同，未强行合并。
- **暂停**：轮末向空闲 worker-c 提交 `action=drain`（generation 1）作业，记录从 `jobs.submit` 到采样到 `paused=true && epoch=2` 的耗时；轮询 150 ms。不是故障接管 RTO。
- **原始数据**（最终 attempt 5）：
  - `evidence/stream-perf/summary.json`：聚合结果、配置、方法、checks、环境、候选哈希；
  - `evidence/stream-perf/rounds/{warmup,steady-1,steady-2,steady-3,saturation}.json`：逐行 `{seq, sourceSeq, insertedAtMs, observedAtMs, latencyMs}`、monitor 采样、资源采样、outbox 批次元数据与 producer 元数据；
  - `environment.*`、`binaries.sha256`、`preflight.json`、`run.txt`、`idle-wsl-before-formal.txt`、`precleanup.json`、`host-idle-*`；
  - `attempts/` 下 attempts 1–4 的摘要/说明（attempt 1 含 debugcum 诊断；attempts 2–4 的大体积 raw rounds 已删除以控制体积，逐轮指标保留在各自 `summary.json`）。
- **方法限制**：服务端生成器与 benchmark 的确认维护都在同一 WSL Docker 宿主；延迟含 monitor 采样；吞吐受源端每行提交/节拍约束；单分片、单宿主、无故障注入、无 Doris/Kafka/settle；结果不能外推生产、物理多机或 SLA。

## 5. 结果

### 5.1 主运行 attempt 5（2026-12-29 14:22–14:25，`summary.json`）

| 轮次 | 输入行数 | 输入 rows/s | Outbox rows/s | P50 / P95 / P99 (ms) | 已提交积压 max / offered max | Outbox 批数 / 字节 |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| warmup | 1500 | 81.49 | 80.43 | 58 / 298 / 326 | 15 / 31 | 553 / 214,119 |
| steady-1 | 2000 | 77.96 | 77.42 | 275 / 537 / 697 | 33 / 54 | 142 / 290,142 |
| steady-2 | 2000 | 75.00 | 75.19 | 333 / 691 / 952 | 17 / 68 | 119 / 290,119 |
| steady-3 | 2000 | 78.61 | 79.62 | 251 / 361 / 411 | 4 / 35 | 171 / 290,491 |
| saturation（单事务 6000 行） | 6000 | 1562.91 | 2523.13 | 3254.5 / 3827 / 3881 | 6000 / 6000 | 94 / 889,094 |

- 稳态三轮中位：输入 77.96 rows/s、outbox 77.42 rows/s、P50 275 ms、P95 537 ms、P99 697 ms；稳态每轮 `postProducerSeconds` 0.259–0.532 s（含末页确认前的排空）。
- 饱和：`producerSeconds` 3.839 s；`postProducerSeconds` 2.463 s；P99 3881 ms、max 3912 ms；两轮确认/释放后 staging 空。
- 资源（attempt 5 稳态范围）：插件 CPU 1.49–1.80% 单核、Flowra 合计 13.42–16.47% 单核；插件峰值 RSS 10.36–10.47 MiB；cgroup `memory.peak` 3.61–3.96 MiB；warmup/saturation 插件 CPU 6.2–6.3%，合计 17.4–17.9%。
- 18 项 checks 全过；暂停探测 0.890 s（epoch 2，sent 13500 不变）。

### 5.2 多次完整运行（防挑选）

| 运行 | 稳态 P50 (ms) | 稳态 P95 (ms) | 稳态 P99 (ms) | 输入 rows/s | Outbox rows/s | 饱和形态 | 饱和 Outbox rows/s | 饱和 post-producer (s) | 饱和 P50 / P99 (ms) | 暂停 (s) |
| --- | --- | --- | --- | --- | --- | --- | ---: | ---: | --- | ---: |
| attempt 2 | 229–247 | 326–363 | 383–444 | 79.06–80.44 | 79.09–80.46 | batch=500，**未排队** | 1283.7 | 0.263 | 389 / 821 | 0.918 |
| attempt 3 | 229–236 | 305–342 | 338–416 | 78.99–80.43 | 78.79–80.94 | 单事务 6000 行 | 2460.0 | 2.511 | 3080 / 3742 | 0.879 |
| attempt 4 | 246–267 | 351–814 | 400–1326 | 75.99–79.44 | 76.61–79.35 | 单事务 6000 行 | 2243.8 | 2.734 | 3339 / 4022 | 0.877 |
| attempt 5（主） | 251–333 | 361–691 | 411–952 | 75.00–78.61 | 75.19–79.62 | 单事务 6000 行 | 2523.1 | 2.463 | 3254.5 / 3881 | 0.890 |

- 12 个稳态轮总体：输入 **75.00–80.44 rows/s**，outbox **75.19–80.94 rows/s**，P50 **229–333 ms**，P95 **305–814 ms**，P99 **338–1326 ms**。
- 3 次突发饱和（attempts 3–5）：outbox **2243.8–2523.1 rows/s**，`postProducer` **2.463–2.734 s**，P50 **3080–3339 ms**，P99 **3742–4022 ms**，积压 6000 行（attempt 4/5 经修正口径；attempt 3 的 backlog 字段受旧公式影响，原始时间戳仍可复算）。
- attempt 2 的 batch=500 无排队说明“未受限的 500 行事务源”未压垮 worker；不能把它的 1283.7 rows/s 当作饱和上限；attempts 4/5 的慢尾说明单宿主噪声会显著影响 P95/P99。

## 6. 失败、调试与重跑记录（全部保留）

| 运行 | 结果/问题 | 处理 |
| --- | --- | --- |
| 正式 attempt 1（13:46–13:54） | 预热与 3 轮稳态通过；饱和 6000 行（batch=50）在 300 s 内未追平。debugcum 复现：job `Failed`、错误 `staging_quota_exceeded`、`sent=next=10150`——基准从未确认输出，累计触达 1,024 批上限。 | **非产品上限问题**；脚本改为每轮核对后经真实 `confirm_output` 释放，再跑。失败摘要、诊断日志（`debugcum-run.txt`/`debugcum-summary.json`）留在 `attempts/formal-attempt-1/`。 |
| 正式 attempt 2（14:08–14:11） | 完成；饱和 batch=500 未形成队列（backlog 0，post 0.263 s）。 | 保留为“未饱和”对照；不作为最终饱和结果。 |
| 正式 attempt 3（14:15–14:17） | 完成；饱和改为单事务 6000 行，稳态较紧；`maxBacklogRows` 派生公式少算轮前基数（字段报 0，原始采样/时间戳完整）。 | 修复派生公式（不会改变原始数据）；原始摘要保留在 `attempts/formal-attempt-3/`。 |
| 正式 attempt 4（14:19–14:21） | 完成；稳态尾延迟抖动（P99 1143/400/1326 ms，P95 最高 814 ms）。 | 按“出现抖动应重跑且不挑数据”保留该轮并执行 attempt 5。 |
| 正式 attempt 5（14:22–14:25） | 完成；稳态 P99 411–952 ms，仍有尾抖动；饱和 2244–2523 rows/s，与 attempt 4 一致。 | 作为主证据；全部 attempts 2–5 的范围写入本文件。 |

调试期另跑过 `smoke`/`debug`/`debugsat`/`debugburst`（均未作为正式证据，且 debugsat/debugburst 的旧目录已清理）；其中一次临时运行在宿主抖动下出现明显更慢的排空，进一步说明单宿主尾延迟不可当容量上限。

## 7. 局限与未验证项

1. **单宿主、共享内核/磁盘**：三 Worker 与 Coordinator 是同一 WSL2 宿主机上的 Docker 网络命名空间；psql/Docker/Windows 背景与 WSL 启停噪声计入；不得外推物理多机、生产硬件、跨区或 SLA。
2. **单分片、单 active worker**：1C+3W 在线，但只测 unit 0；无多分片扩展、无多 Worker 并行、无 worker-b/c 负载；不能宣称扩展效率。
3. **不是“满负荷上限”**：稳态目标 100 rows/s 实际约 75–80/s（源端逐行提交/`pg_sleep`/commit 开销），结果是该冻结负载下的表现；饱和是 6000 行单事务突发后的排空（2244–2523 rows/s），两者都不能当作持续最大吞吐或容量规划数。
4. **没有 Doris/Kafka/settle/端到端确认**：outbox 确认是基准的合成消费者维护动作，确认不在轮次窗口内；不等同真实 Doris 交付、至少一次验证、settle 自动确认、RPO 或外部副作用核对。确认只验证了 head 顺序与 `0|0|0` staging。
5. **延迟口径**：20 ms monitor + 150 ms drain 轮询 + DB 提交/fsync 抖动均计入；无外部客户端网络/回环客户端；`inserted_at` 在源事务内，单事务 6000 行时延迟含事务提交等待。P99 对单宿主噪声敏感。
6. **资源口径**：只测 Flowra 进程与 plugin cgroup；未测 PostgreSQL/RustFS 容器、Docker、Windows CPU/IO 总量；插件 `cgroup memory.peak`（约 3.6–4.0 MiB）低于 `/proc` RSS（约 10.4 MiB），两者口径未对齐，不能互相替代。
7. **未测**：主库/Coordinator 故障与接管、恢复时间、持久化/配额耗尽、长稳 ≥72 h、跨区、内存/磁盘长期增长、多流竞争、Doris 背压。A5 覆盖了部分故障恢复正确性，但不是本性能基线。
8. **失败/抖动原因未完全定位**：attempt 4/5 尾延迟抬升与宿主背景 CPU（4.4–32.5%）相关，但未做隔离实验；不把抖动解释为产品退化或性能达标。

## 8. 下次门槛建议（待 lead 冻结；本轮不设通过/失败门槛）

- **正确性硬门禁（每轮）**：18 项 checks 全过；输入/输出逐条等于独立 SUM 期望；无缺/重/乱序；每轮确认后 staging `0|0|0`；`sent==next==N`、单分片 epoch 1；任何一项失败即失败并保留原始数据。
- **环境硬门禁**：正式跑前无其它 Flowra/cargo/rustc/test 进程，`docker ps` 仅 artex（或经 lead 批准的等价背景），`preflight.otherLoadProcesses=[]`；记录 Windows 背景 CPU/空闲内存与 WSL loadavg；不满足则标注或重跑，不删除旧结果。
- **建议回归线（下一轮候选，非本轮断言）**：同一 commit 语义/同一 1C+3W 拓扑/同一参数下，稳态 3 轮中位：输入 ≥75 rows/s、outbox ≥75 rows/s、P50 ≤350 ms、P99 ≤1200 ms（本轮 attempts 2–5 的 per-run 中位 P50 231–275 ms、P99 342–1143 ms）；突发饱和：`postProducer ≤4.0 s`、outbox ≥1800 rows/s、P99 ≤4500 ms；暂停 ≤1.5 s。阈值需在下一轮开始前由 lead 书面冻结，不因失败放宽。
- **运行纪律**：出现单轮尾延迟/吞吐异常时保留该轮并重跑至少一轮，报告全部 attempts 与范围，不挑最好的一轮；不同硬件/WSL 背景应重建基线，不直接跨环境比较。

## 9. 复现与证据

```sh
# WSL2 root；先确认无其它 Flowra/cargo/test 进程，仅允许 artex 容器
cd /mnt/d/flowra
export PATH="/opt/rust-1.100/bin:$PATH" CARGO_TARGET_DIR=/root/flowra-f20-target
cargo build --locked --release -p flowra -p flowra-stream-io --bins
FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \
  python3 -B scripts/bench_stream.py --profile formal \
  --out /mnt/d/flowra/docs/evidence/stream-perf 2>&1 | tee /tmp/stream-perf-run.txt
```

- 脚本自动在 `systemd-run -p Delegate=yes` 中重入，创建并清理 `flowra-stream-perf-*` 容器/网络；默认约 2 分钟；失败可加 `--keep` 保留工作区。`--profile smoke` 用于正确性 smoke（约 1 分钟，不作基线）。
- 证据索引：[docs/evidence/stream-perf/README.md](evidence/stream-perf/README.md)。原始汇总：[summary.json](evidence/stream-perf/summary.json)；逐轮原始：[rounds/](evidence/stream-perf/rounds/)；失败/重跑：[attempts/](evidence/stream-perf/attempts/)；环境/清理：[environment.txt](evidence/stream-perf/environment.txt)、[precleanup.json](evidence/stream-perf/precleanup.json)；提示：主 `run.txt` 为 attempt 5 终端捕获。
- 测试数据均为一次性合成数据/临时 vault/临时证书，不含生产数据或真实凭据；`/root` 下的临时 workspaces 在收尾清理。

**交接**：本文件与 `scripts/bench_stream.py` 主动改动的仅此 B2 范围；`docs/streaming-candidate.md`、`docs/stream-worker.md` 未改，待 lead 决定 B2 在支持矩阵/发布说明中的引用方式；未提交、未切分支。
