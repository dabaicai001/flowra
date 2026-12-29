# F16、F18 容量回归和运维

[流作业输出](stream-worker.md)的 stream_outputs 外键保护未确认批次。由受权维护者按最早序号逐个确认，确认成功前禁止回收。源位点还需综合全部消费者和恢复点。

2026-12-28，基线 `e296280`。范围为 [F16 共享暂存](f16.md) 与 [F18 单表触发器 CDC](f18.md)。两套脚本可以安装在不同的 PostgreSQL 库。此处记录数据库级修复与容量保护；单批 `confirm_output` 的自动确认/批次释放已由独立维护程序 `flowra-stream-settle` 提供（2026-12-29，见 [stream-worker.md](stream-worker.md#交付自动确认与回收维护面)），但预留/`release_batch` 仍是人工维护操作，容量回收未自动化。

## 升级和回退

先停止新批次，排空并核对待提交决议、所有消费者和可恢复检查点。将源表、CDC 表、暂存表、目标账本和配置作一致备份并验证可还原。使用有表所有权的独立维护身份及校验服务器身份的 TLS 连接。通过外部服务配置选择对应数据库，分别执行下列命令。新库使用原安装命令，只有从基线升级时才传 `upgrade_capacity=true`。

```sh
psql -X -v ON_ERROR_STOP=1 -v upgrade_capacity=true -f ops/stream-batches.sql
psql -X -v ON_ERROR_STOP=1 -v upgrade_capacity=true -f ops/postgres-cdc.sql
```

脚本分别在单事务内变更，锁等待上限 5 秒。升级时禁止并发 DDL，预留表重写与索引空间。CDC 从当前代第一条非快照记录恢复边界，原序号不重排。核对批次数、摘要、读权限、`floor_seq` 与 `next_seq`，再按原位点恢复。任一失败保持停写并核对两库，已提交的另一库不会自动回退。旧适配器仍可按原列名读取。降级表结构前必须恢复匹配的整套备份，有新增写入时先保存增量并逐键核对，不能直接删除新列或清空历史。

## R27 共享暂存

总上限为 1,024 批，每批至多 4 MiB。默认共享空余空间。需要隔离的流应在开始写入前由维护身份预留。下例给 `orders` 保留 64 批，已使用的部分不会重复扣减。其他流最多占用剩余 960 批。

```sql
INSERT INTO flowra_io.reservations(stream,slots) VALUES ('orders',64)
ON CONFLICT (stream) DO UPDATE SET slots=excluded.slots;
SELECT stream,used,reserved,charged FROM flowra_io.capacity;
SELECT 1024-coalesce(sum(charged),0) AS shared_free FROM flowra_io.capacity;
```

按流取实际使用量与预留量的较大值，再合计。预留或新增批次超过总额时事务报 `P1024`，适配器沿用 `staging_failed`，不得确认该批。并发争用同一空位时仅一方可提交，序列化冲突应重试整个事务。监控 `shared_free` 与每流剩余预留，容量预警须早于预计排空时间。没有预留的流仍可能相互阻塞。

仅在停止相关写入并核对**所有引用已释放**后，维护者才可用确认清单中的 `stream, handle, digest, staging_id` 参数调用 `flowra_io.release_batch(text,text,text,bigint)`。返回 false 时重新核对，不得按时间、前缀或缺失确认推定可删。重新暂存同一内容会生成新身份。回收后重试原位点，核对摘要和目标效果。不能对 `commit_unknown` 批次执行回收。

2026-12-29：`flowra-stream-settle` 可在 Doris 返回验证后的 `Status=Success` 且四项计数全部核对后自动调用 `flowra_io.confirm_output`（仅独立维护角色 `settler` 有 EXECUTE；`processor`/`sink` 无），由该函数原子释放队首 outbox 行与对应暂存批次；它不改变预留、容量上限与 `release_batch` 的人工属性。`Label Already Exists`、`partial_load`、`commit_unknown` 一律保持 outstanding；`Label Already Exists` 需维护者核对 Doris 实际行后手工调用 `confirm_output`。命令、角色授权、边界与真实服务证据见 [stream-worker.md](stream-worker.md#交付自动确认与回收维护面) 与 [stream-e2e 摘要](evidence/stream-e2e/summary.json)；不要把它理解为容量预留或 `release_batch` 的自动回收。

## R28 触发器 CDC

初始快照及每次 `rebase` 仍最多 100,000 行。另计最多 100,000 条未释放增量，维护者可按容量在 `feed.max_changes` 设置 1–100,000。事件仍限 8 KiB。上一代历史未归档释放时阻止再次重建，升级前遗留的历史不自动删除。

```sql
SELECT valid,generation,floor_seq,snapshot_end,next_seq,max_changes,remaining_changes
FROM flowra_cdc.status;
```

按写入速率监控剩余条数、磁盘和锁等待。**增量真正耗尽时源表写入仍会回滚**，避免未记录的变更成功提交。无法接受同步背压的业务不得启用此触发器。应提前归档并校验备份，停止相关消费者变更后，由维护者根据所有持久确认与恢复点中最小的下一读取序号，调用 `flowra_cdc.release_prefix(generation, floor_seq, next_exclusive)`。该事务只移除严格小于新边界的记录（含已归档旧代），返回实际行数。代次或当前下界过期、未来位点均拒绝。同一下界可仅释放归档旧代。重读状态和保留区间，重试回滚的源事务。过旧读者收到 `offset_gap` 时停写核对，禁止跳到最新位点。

以上两个维护函数默认撤销 PUBLIC 执行权，不能授予插件；`confirm_output` 只可额外授予独立维护角色 `settler`（见 [stream-worker.md](stream-worker.md#交付自动确认与回收维护面)），`release_batch` 仍仅由函数 owner 内部执行。函数只验证身份或位点边界，数据库无法自行判断外部任务是否仍有引用。维护者须留存审批、备份、确认清单、数据库审计日志及提交结果。证据不足时保留数据，停止接收新批次。

## 隔离回归

Windows 宿主、WSL2、Docker PostgreSQL 16.16，单容器 2 CPU、768 MiB，512 MiB 临时数据卷，无网络、无端口映射。使用一次性合成数据。运行 [回归脚本](../scripts/test_stream_capacity.sh)，传入通过 `git archive e296280 ops/` 解出的旧版 ops 目录还可验证存量升级。

| 场景 | 基线与本轮结果 |
| --- | --- |
| 99,999 行快照后更新同一键两次 | 基线第二次违反 `feed_check`，值停在 1。本轮两次提交，序号连续，增量余量 99,998。 |
| 增量上限设为 2 | 第三次更新完整回滚。释放至 100,000 后重试，保留序号 100,000 和 100,001，前后镜像为 2 和 3。拒绝未来位点、旧代和未释放历史上的重复重建。 |
| 两个流竞争空间 | 基线单流写满 1,024 批会阻塞另一流。本轮预留 1 批，繁忙流第 1,024 批被拒，另一流成功。满额重放、错误摘要、相同内容重新暂存、防旧清理与最后一槽并发竞争通过。 |
| 旧库升级 | 旧快照 2 行、1 条变更与 1 个暂存批次保留。按原插件权限新增变更与批次，序号为 0–3，旧句柄与内容不变。 |

同一工作树在 WSL2 用 Rust 1.96.0 构建 Linux debug 版 `flowra` 与 `flowra-postgres-source`。以 `FLOWRA_F16_BIN_DIR=<debug 目录> python3 -B scripts/test_f18_postgres_cdc.py` 驱动一次性 TLS PostgreSQL，30 项通过，耗时 7.5 秒，覆盖断库续读、DDL 拒绝、重建、重放和证书校验。Python 仅用于旧测试脚本的编排。

Windows 本地 `cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo build --locked --workspace` 通过。按 Windows CI 的 `RUST_TEST_THREADS=1` 运行 `cargo test --locked --workspace`，55 套、362 通过、0 失败、50 忽略。原基线 `e296280` 的 [push Windows 失败](https://github.com/dabaicai001/flowra/actions/runs/52286423053/job/161698927146)发生在 workspace 测试步骤，[同版 PR Windows 复跑通过](https://github.com/dabaicai001/flowra/actions/runs/52313143550/job/161788513591)。未确认首次失败根因，未放宽超时或跳过用例。新提交的 CI 需单独核对。

单库功能结果不支持吞吐、自动回收或生产就绪结论。上线前仍需常驻 Worker、共享检查点保护、跨主机争用与故障恢复验证。
