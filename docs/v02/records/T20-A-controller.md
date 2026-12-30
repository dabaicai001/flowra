# T20-A 控制器子任务：同步定向唤醒/兜底与增量精确定时

> **状态（2026-12-30，已由主代理串行编译、测试并汇入 T20-A 记录）**：子代理按“暂停 cargo”要求交付代码与测试；主代理随后串行验证：`cargo test --locked -p flowra --lib` 228 通过（含本文件 12 个 controller 单测与 6 个 sync 单测）、`--test processes` 66 通过、`cargo clippy -j 1 --locked -p flowra --all-targets -- -D warnings` 与 `cargo fmt --all -- --check` 通过；忽略基准 `t20_controller_wake_latency_500`（500 次：P99 56 µs）与 `t20_timer_precision_50ms_x50_rounds`（200 次：早触发 0、迟到 P99 1 ms）通过。主代理另修正：测试闭包 `Send` 约束、clippy（`div_ceil`/`while let`/类型别名/`if` 合并）、Windows Condvar 约 15 ms 粒度导致 50 ms 定时迟到 14 ms（改为粗等待 + 最后 25 ms 高分辨率分片，重跑 P99 1 ms）、定向组单测夹具 `base.state=done`。最终结果以 `T20-A.md` 与 `docs/evidence/t20-a/` 为准。

## 1. 范围与改动文件

分支 `codex/v02-t20`，基线 `fe02c63`（含主代理 T20-A control/dispatch 改动）。仅改以下文件，未触碰 `control/**`、`dispatch/**`、`studio/**`、`tasks.md`、`progress.md`、`tests/**`、`scripts/**`：

| 文件 | 改动 |
| --- | --- |
| `crates/flowra/src/runtime.rs` | 新增有界去重 `SyncWake`（容量 1 信号 + dirty id 集合，队列上限 1024）与 `WakeEntry`/`WakeBatch`；`Runtime.sync_wake` 类型改为 `Mutex<Option<Arc<SyncWake>>>`（`lib.rs` 的 `Mutex::new(None)` 与 `sync.rs` 测试构造点无需改动）；新增 `Runtime::wake_sync_jobs(&[String])`、`wake_sync_ids(&[String])`；保留 `wake_sync_controller()`（非阻塞合并的全量唤醒） |
| `crates/flowra/src/management/controller.rs` | 重写控制器循环：单调时钟定时队列（最早 deadline）+ 事件定向唤醒 + 仅针对在途作业的周期兜底 + 启动/溢出全量扫描 + 兼容心跳；`ControllerMetrics` 增加唤醒/去向/定时/延迟指标与有界环形样本；`ControllerMetrics` 改为 `Arc` 以共享给控制器线程；新增单元测试 |
| `crates/flowra/src/management/sync.rs` | 新增 `SyncSchedule`/`sync_schedule`（从持久状态推导 deadline/fallback，纯函数）；`tick_record` 抽出原 `tick_until` 单记录状态机；`tick_all` 全量兜底（按子记录先、组父后处理，返回调度视图）；`tick_ids` 定向处理（按 id 重读持久记录、子→父联动、组父展开成员与暂停边界聚合、缺失/退役记录清理定时器）；API 写路径改为按 id 唤醒（新建记录用全量兜底唤醒）；`tick_until` 保留为全量兜底封装（`#[allow(dead_code)]`）；新增调度/定向单元测试 |
| `crates/flowra/src/management/server.rs` | `server::start` 构造 `SyncWake` → `Controller::spawn` → `Runtime::install_sync_wake` → `Dispatch::install_terminal_wake`；hook 通过 `Weak<Runtime>` 调用 `Runtime::wake_sync_jobs`（避免 `Runtime → Dispatch → hook → Runtime` 引用环）；`Handle::drop` 与启动失败路径把 hook 换回 no-op 并清除 runtime 槽；`process.health` 增加 `controller` 快照；`ServerMetrics.controller` 改为 `Arc` |
| `crates/flowra/src/management/observe.rs` | `process.observe` Prometheus 输出增加控制器唤醒/去向/定时/延迟/队列/空闲指标（仅 node 标签，不引入高基数标签或敏感文本） |
| `docs/v02/records/T20-A-controller.md` | 本记录 |

## 2. 关键设计

### 2.1 WakeSet（`runtime.rs::SyncWake`）

- 容量 1 `mpsc::sync_channel::<()>` 仅作提示信号；`Mutex<WakeState>` 保存 `Vec<WakeEntry>` + `HashMap<id,index>` 去重索引，最多 `SYNC_WAKE_QUEUE_CAPACITY = 1024` 个不同 id（`SyncWake::new(capacity)` 便于测试小容量）。
- `wake_jobs(ids)`：调度器终态 hook 入口（`Runtime::wake_sync_jobs`）。每个 id 只保留一条；若同一 id 已有 API 提示，则把到达时间重置为本次终态 hook 时间并标记 `job=true`（用于延迟样本）。
- `wake_records(ids)`：API 定点唤醒（`Runtime::wake_sync_ids`）。
- `wake_all()`：非定向唤醒（`Runtime::wake_sync_controller`），清空 dirty 集合并置 `full=true`，下一次控制器轮次做全量持久扫描；新建记录（`existed == false`）使用该兜底，更新/启动/暂停/恢复/校准/连接测试/整库发现均按 id 定向。
- 溢出：达到容量上限且仍有新 id 时清空 dirty、置 `full=true`、`queueOverflow++`、`wakeIdsDropped += 被清空数 + 1`；**不是丢唤醒**，而是升级为全量兜底扫描。队列已满（full 或 full 标志已置位）时新 id 计入 `wakeIdsCoalescedByFull`，不增长内存。
- 非法 id（`config::valid_id` 不通过）被忽略并计入 `wakeIdsDropped`。
- 所有生产者路径只拿短锁 + `try_send`，不等待控制器/存储锁；可在调度器终态事务提交后（锁外）和 API 工作线程调用。
- `take()` 返回 `WakeBatch::{Empty, Ids(Vec<WakeEntry>), All}`；`All` 优先于 ids。`Controller::drop` 用 `signal()`（不产生 dirty/计数语义）唤醒长定时睡眠。

### 2.2 定时与循环（`controller.rs`）

- `SyncSchedule { id, due_at_ms: Option<u64>, fallback: bool }` 由 `sync_schedule` 仅从持久记录推导：
  - `Running/Pausing` 且有 `active_job_id`：`due=None, fallback=true`（等待终态 hook；`fallback` 由周期兜底核验）。
  - 无在途作业但 `pending.is_some()`（含检查点待确认批次）或 `Pausing`/`pause_requested`：`due=now`，保证 pending/暂停边界优先于 `nextPollAtMs`。
  - 否则仅当 `next_poll_at_ms > now` 才 `due=next_poll_at_ms`；不早于持久间隔（`pollIntervalMs` 在完成批次时已写入 `nextPollAtMs`，范围仍为 50–60000，校验未改）。
  - `Draft` 有 `Pending` 检查/发现作业：`due=now+syncTickMs`（检查作业无 `sync_id`，由定时轮询）。
  - 组父：`Draft` 且有 Pending 检查，或 `auto_include_tables && Running` 时 `due=now+syncTickMs`；其余由成员定时/终态唤醒驱动（子终态定向处理会同时聚合父）。
  - 退役/暂停/完成/失败：无定时。
- `TimerQueue`：`BTreeMap<(dueAtMs, syncId), ()>` + `HashMap<id, dueAtMs>`，O(log n) 取最早 deadline、O(k) 弹出到期项、重复设置同 id 自动替换；每次 `apply` 用新的 schedule 覆盖该 id 的定时与 fallback 标记。
- 每轮睡眠上限取四者最小值：`最早定时 deadline`（按当前 `unix_ms` 与单调 `Instant` 计算剩余）、`fallback` 到期（仅当 fallback 集合非空）、`syncTickMs` 心跳（兼容 P08 的 `ticks` 推进与 `process.observe` 的 `lastTickAtMs ≤ 15s` 就绪判定）、以及容量 1 信号唤醒。`syncTickMs` 仍为 20–5000（未改 settings 校验），作为兜底/兼容上限；无业务（无定时、无 fallback、无唤醒）时心跳只增加回合/`idleRounds`/`idleSleeps`，**不读存储、不扫描记录**。心跳保证 `ticks` 在空闲时仍按配置推进，P08 既有断言不需要修改。
- 工作选择（每轮）：`WakeBatch::All` / 启动首轮 / 全量失败重试 → `tick_all`；否则若 fallback 到期 → 只对 `fallback` 集合 id 调用 `tick_ids`（读取持久 sync 记录 + `Command::Status` 核验作业）；再把唤醒 ids 与到期定时 ids 合并去重后调用 `tick_ids`。全量与定向均先重读持久状态，提示不是权威。
- 失败处理：全量扫描失败保持旧定时并 `full_retry = now + syncTickMs`；兜底/定向失败不忙等，把已弹出/批内 id 重新挂到 `now + syncTickMs` 并计入 `errors`；`scanFailed` 只反映全量扫描，保持旧语义。
- 倒退时钟保护：等待按单调 `Instant` 计算；若到期时 `unix_ms() < deadline`，不提前轮询，计入 `timerEarly` 并在下一轮按剩余时间重排；`timerLateUs` 以 `fired_ms - deadline_ms` 记录（毫秒精度 ×1000）。
- `Controller::drop`：置 `stop`、`wake.signal()`、join；线程在每条记录间与每轮等待前后检查 `stop`。

### 2.3 多表组父子联动（`sync.rs`）

- `tick_all`：先处理单表/成员，再处理组父（同轮父聚合看到成员已提交状态）；本身为 `Failed` 的父先走既有“逐成员 `request_pause`”分支；本轮新转 `Failed` 的父已先持久化，循环后再进一次 Failed 分支向 Running 成员发 pause 围栏（`request_pause` 会校验持久父状态），然后以成员最新状态刷新定时视图。
- `tick_ids`：由请求 id 重读持久记录；组父展开全部成员（成员先处理），成员把父加入目标（父最后处理）。组父为 `Failed` 时在持久化后再执行一次 Failed 分支以暂停 Running 成员；随后处理 `Running/Pausing` 成员（无在途作业的成员当场落 `Paused`），最后重读父聚合并返回父/成员调度；`Failed/Pausing` 父暂停边界不会悬空。缺失/退役/不在库的请求 id 返回 `SyncSchedule::idle`，使控制器清除旧定时器与 fallback 标记。
- 原有检查点/待确认不变量未改：`schedule_next` 仍先处理 `pending`（检查点 pending 优先），再处理 Pausing，再检查 `nextPollAtMs`；`sync_schedule` 亦把 `pending.is_some()` 映射为立即到期。

### 2.4 指标字段与读取方式

`ControllerMetrics::snapshot()` 同时出现在：

1. `capabilities` → `result.server.api.controller`（P08 既有路径，`server.rs`）。
2. `process.health` → `result.controller`（`server.rs`，新增；`bounded_health` 后附加）。
3. `process.observe` → `prometheus` 文本（`observe.rs`），指标名见下表。
4. `ServerMetrics::snapshot()` 内 `controller` 字段。

保留原有字段与语义：`running`、`ticks`、`scanUs`、`scanErrors`、`scanFailed`、`errors`、`lastTickAtMs`、`lastTickDurationMs`、`maxTickDurationMs`（`ticks`/`errors`/`lastTickAtMs`/时长现在按每个控制回合更新；`scanUs` 仅全量扫描）。

新增 JSON 字段（`controller.*`）：

| 字段 | 含义 |
| --- | --- |
| `sleeps` / `wakeups` / `timeouts` | 有超时的等待次数 / 信号唤醒次数（含 drain）/ 超时到期次数；用于核对 `无忙等` |
| `fullScans` | 全量持久扫描次数（启动、溢出/非定向唤醒、全量失败重试） |
| `fallbackScans` / `fallbackRecords` | 周期兜底轮次 / 兜底处理返回的记录数（lost terminal wake 核验） |
| `targetedBatches` / `targetedRecords` | 定向批次 / 定向处理返回的记录数（含组展开） |
| `timerFires` / `timerEarly` | 定时触发次数 / 到期时墙钟仍早于 deadline 的次数（正常为 0） |
| `timerLateUs` / `timerLateMaxUs` | 最近一次/最大 `fired_ms - deadline_ms`（微秒） |
| `timerLateP50Us` / `timerLateP95Us` / `timerLateP99Us` | 最近 256 个定时样本的最近秩分位（微秒） |
| `timerSamples` | 最近最多 64 条 `{deadlineAtMs, firedAtMs, lateUs}`（新→旧） |
| `jobTerminalWakeCount` | 记录的终态→控制器处理完成延迟样本数 |
| `jobTerminalWakeP50Us` / `P95Us` / `P99Us` | 最近 512 个样本的最近秩分位（微秒） |
| `jobTerminalWakeSamples` | 最近最多 32 条 `{enqueuedAtMs, completedAtMs, latencyUs}`（新→旧） |
| `idleRounds` / `idleSleeps` / `idleSleepMs` | 无存储工作的回合 / 其中真正超时睡眠的回合 / 累计空闲睡眠毫秒 |
| `queueCapacity` / `queueDepth` / `queueFull` / `queueOverflow` | 唤醒去重集容量、当前深度、full 标志、溢出次数 |
| `wakeSignals` / `wakeSignalsCoalesced` | 成功入队的容量 1 信号数 / 被合并的信号数 |
| `wakeAllRequests` / `wakeJobRequests` / `wakeRecordRequests` | 全量唤醒 / 终态 hook / API 定点唤醒的请求次数 |
| `wakeIdsOffered` / `wakeIdsQueued` / `wakeIdsDeduped` / `wakeIdsDropped` / `wakeIdsCoalescedByFull` | 去重/有界/丢弃计数 |

`process.observe` Prometheus 新增（均为 `flowra_` 前缀、`{node="..."}` 标签）：`controller_sleeps_total`、`controller_wakeups_total`、`controller_timeouts_total`、`controller_full_scans_total`、`controller_fallback_scans_total`、`controller_fallback_records_total`、`controller_targeted_batches_total`、`controller_targeted_records_total`、`controller_timer_fires_total`、`controller_timer_early_total`、`controller_timer_late_microseconds`、`controller_timer_late_max_microseconds`、`controller_timer_late_p50_microseconds`、`controller_timer_late_p95_microseconds`、`controller_timer_late_p99_microseconds`、`controller_idle_rounds_total`、`controller_idle_sleeps_total`、`controller_idle_sleep_milliseconds`、`controller_wake_queue_capacity`、`controller_wake_queue_depth`、`controller_wake_queue_overflow_total`、`controller_wake_signals_total`、`controller_wake_ids_queued_total`、`controller_wake_ids_deduped_total`、`controller_wake_ids_dropped_total`、`controller_job_terminal_wake_count_total`、`controller_job_terminal_wake_p50_microseconds`、`controller_job_terminal_wake_p95_microseconds`、`controller_job_terminal_wake_p99_microseconds`。

**延迟口径**：`jobTerminalWake*` 从调度器终态事务提交后、hook 把 `sync_id` 写入 `SyncWake` 的时刻（`enqueuedAtMs` / 单调 `Instant`）量到控制器完成该批 `tick_ids`（重读持久 sync 记录与作业状态、提交持久转移）之后。它**不包含** dispatch 事务提交到 hook 调用之间的极短间隔（hook 只给 `sync_id` 列表，不携带提交时间）；benchmark 若需“落库→处理完成”端到端值，可在外部记录作业终态可见时刻与此差值合并说明。溢出/被全量合并的 id 不产生单项延迟样本（分别计入 `queueOverflow`/`wakeIdsDropped`/`wakeIdsCoalescedByFull`）；`Ids` 批次若碰上全量重试仍会记录样本。

**游标读取示例（benchmark）**：
- `flowra invoke process.health --json`，读取 `result.controller.jobTerminalWakeSamples` 计算 P50/P95/P99 或直接读 `result.controller.jobTerminalWakeP50Us/P95Us/P99Us`；读取 `result.controller.timerSamples` 对照 `deadlineAtMs`/`firedAtMs`；读取 `result.controller.fullScans/fallbackScans/targetedRecords/targetedBatches/wakeups/sleeps/idleRounds/idleSleeps/queueOverflow` 观察唤醒去向与空闲行为。
- `flowra invoke process.observe --input '{"syncIds":[]}' --json` 读取 `prometheus` 中 `flowra_controller_*`（同步详情 trace 仍只含既有字段，不含样本）。
- `capabilities` 的 `result.server.api.controller` 与 `process.health` 的 `result.controller` 为同一快照结构。

## 3. 新增测试（均已运行通过）

`controller.rs`（`#[cfg(test)]`，使用真实线程 + 注入的 `Processor` 桩，真实时间）：
- `timer_queue_orders_and_replaces_deadlines`：最早 deadline、重复 id 覆盖、到期弹出顺序。
- `wake_set_dedupes_bounds_and_escalates_to_full_scan`：去重、非法 id 丢弃、API→终态升级、容量溢出→`All`、`wake_all` 合并。
- `runtime_wake_api_coalesces_without_blocking_and_clears`：`Runtime::wake_sync_ids/wake_sync_jobs/wake_sync_controller`、`install/clear`。
- `controller_metrics_snapshot_exposes_wake_timer_and_latency_fields`：快照字段齐全与旧字段语义。
- `terminal_wake_merges_dedupes_and_processes_without_waiting_for_tick`：600ms 心跳下终态唤醒 <500ms 定向处理（不等待 tick）、重复 id 合并、不触发全扫/定时/兜底。
- `dirty_queue_overflow_escalates_to_full_scan_without_waiting_for_tick`：129 个 id 溢出→立即全扫、`queueOverflow`/`wakeIdsDropped`。
- `lost_terminal_wake_is_covered_by_periodic_fallback`：无 hook/无唤醒时按 200ms 兜底重读并解除 fallback，之后不再轮询。
- `timers_fire_at_earliest_deadline_and_never_early`：50/200/1000ms 三任务按 deadline 顺序触发、绝不早于 deadline、`timerFires`/`timerEarly`/样本。
- `processed_pause_settlement_cancels_its_timer`：处理后返回 idle 取消定时，不再触发。
- `idle_loop_heartbeats_without_rescans_or_busy_wait`：40ms 心跳下 300ms 仅 1 次全扫、0 次定向/兜底/定时、`ticks` 有界推进、`idleRounds/idleSleeps/sleeps` 可核对。
- `startup_scan_recovers_overdue_poll_deadline_without_wake`：重启/启动扫描恢复过期 deadline 并记录迟到。
- `terminal_wake_records_commit_to_controller_processing_latency`：hook 唤醒产生延迟样本与分位。

`sync.rs`（`#[cfg(test)]`，纯调度函数 + 无 dispatch 的 `tick_record`/`tick_ids` 持久状态场景）：
- `incremental_schedule_respects_poll_interval_and_pending_priority`：间隔内不提前、pending/检查点/暂停立即到期、在途作业 fallback、`next_poll_at_ms` 为唯一增量定时、暂停/失败无定时。
- `draft_checks_and_group_discovery_poll_on_controller_cadence`：Draft 检查/整库发现/自动纳表的控制器节奏定时。
- `pause_boundary_preempts_incremental_poll_deadline`：暂停边界在 `nextPollAtMs` 前落 `Paused` 并清定时。
- `pending_batch_preempts_incremental_poll_interval`：待确认批次先于轮询间隔被尝试（无插件目录时失败关闭），证明 pending 优先不变量。
- `targeted_group_parent_expands_members_and_settles_pause_boundary`：定向唤醒组父→展开成员→暂停边界→父聚合全部 `Paused`。
- `targeted_member_hint_also_aggregates_group_parent`：定向唤醒已完成成员→父在当轮聚合 `Completed`。

未新增/未改动的验证：未修改 `tests/control/**` 任何既有断言；P08 的 `ticks` 推进依赖保留的心跳（不读存储）。

## 4. 串行验证结果（主代理）

- `cargo test --locked -p flowra --lib`：228 通过 / 0 失败 / 2 ignored（T20-A 基准）；其中本子任务 controller 12 项、sync 新增 6 项全部通过。
- `cargo test --locked -p flowra --test processes`（从 `crates/flowra` 运行）：66 通过 / 0 失败。
- `cargo clippy -j 1 --locked -p flowra --all-targets -- -D warnings`、`cargo fmt --all -- --check`：通过（主代理修正了测试闭包 Send、类型别名与若干 clippy 项）。
- `cargo test --locked -p flowra --lib t20_ -- --ignored --nocapture`：`t20_controller_wake_latency_500` 500 次 P99 56 µs、`t20_timer_precision_50ms_x50_rounds` 200 次早触发 0、P99 迟到 1 ms；输出见 `docs/evidence/t20-a/controller-timer-bench.txt`。
- 主代理修正：Windows Condvar/`recv_timeout` 约 15 ms 粒度导致 50 ms 定时首轮 P99 迟到 14 ms；`wait_for_signal` 增加精确定时路径（粗等待 + 最后 25 ms 500 µs 高分辨率分片），重跑 P99 1 ms；未改阈值。测试夹具 `targeted_group_parent_expands_members_and_settles_pause_boundary` 补齐成员 `base.state=done`。

## 5. 边界与未验证项

1. 控制器/定时器基准的 Processor 为无 I/O 桩，隔离控制链路；真实 `tick_ids/tick_all` 的持久状态迁移、组联动、兜底与暂停/检查点不变量由单测与 P06/P07/P08 集成回归覆盖。
2. `jobTerminalWake*` 口径从终态 hook 写入 `SyncWake` 到控制器定向处理完成；不包含调度事务提交到 hook 调用的极短间隔。基线旧代码无终态唤醒路径，未直接采样。
3. 空闲时保留 `syncTickMs` 心跳（推进 `ticks`/`lastTickAtMs`，不读存储）以兼容 P08 断言与 `process.observe` 就绪判定；未删除该心跳。
4. 有在途作业时按 `syncTickMs` 兜底重读相关 id；仅有未来 deadline 时不扫描；`auto_include_tables` 组父沿用按 `syncTickMs` 复核的 opt-in 语义。
5. 多主机诊断/复制控制器/跨节点时钟校准归 T32/T34/T36/T39；未修改 `settings.rs` 校验范围或 `control/**`/`dispatch/**`。
