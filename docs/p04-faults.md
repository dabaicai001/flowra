# P04 源端故障与异常载荷专项

[P04](p04.md) · [开发排期](development-plan.md) · [P00 风险](p00.md)

本轮补 P04 在单台 WSL2 真实服务上的源端故障与异常载荷证据：源库停机与重启续读、binlog 载荷篡改、压缩事务载荷和加密 binlog 的显式拒绝。源连接器实现、`native-v1` 协议、句柄编码和候选插件产物均不变；测试与一次性夹具之外，还修复了首次推送的 CI 回归暴露的宿主调度缺陷（见下）。生产多主机、存储集群容灾与至少 72 小时综合长稳仍由后续任务验证。

## 测前约定

- 环境为单台 WSL2 Ubuntu 26.04.1、Linux 6.18.58.1、Rust 1.100.1 debug 测试构建。使用两个一次性 MySQL 8.0.46 容器（MySQL TLS 自定义 CA；主实例 `binlog_transaction_compression=OFF`，第二实例启用 `--binlog-encryption=ON` 与 `keyring_file`）、独立 PostgreSQL 16.16 共享元数据、RustFS 共享对象存储和加密 vault。Python 只编排一次性服务和运行被忽略的真实服务用例；连接、快照、binlog 回放、句柄持久化均为 Rust。
- 主 MySQL 夹具不带 `--rm` 启动，以便用例在 `docker stop` 后对同一容器执行 `docker start` 并保留其 binlog；脚本 `finally` 始终 `docker rm -f` 清理全部一次性容器。测试用户增加 `SYSTEM_VARIABLES_ADMIN`，仅用于在一次性实例上切换 `binlog_transaction_compression`；生产 profile 的凭据、所需权限和连接池不变。
- 场景一（源库停机与重启续读）：建立 `fault_items` 增量基线，推进 1 笔事务后再写入 3 笔待消费事务；`docker stop -t 1` 停止源库后请求下一批，必须显式失败且共享元数据不新增句柄、父位点不变；`docker start` 后同一常驻 `Connector` 用原父句柄重试，必须恰好重放 3 笔变更并达到新高位点。
- 场景二（binlog 载荷篡改）：在待消费事务后执行 `FLUSH BINARY LOGS` 冻结父句柄所在文件；按事件头找到首笔事务事件的载荷字节并翻转 1 位；请求必须返回 `binlog_checksum_failed`，不得新增句柄或推进父位点；恢复原字节后重试必须恰好重放该事务，最终源表逐键一致。
- 场景三（压缩事务载荷）：仅将写入连接设置为事务压缩，写入 4,000 字节文本行；连接器预检连接仍看到压缩关闭，回放遇到压缩载荷事件必须返回 `binlog_transaction_compression_unsupported` 且不发布句柄、父位点不变；另在服务器全局开启压缩后新建常驻连接器，增量预检同样显式拒绝。测试结束恢复全局和会话开关为关闭。
- 场景四（加密 binlog）：第二 MySQL 实例建立空表并取得空范围增量基线，插入 1 行后请求下一批必须返回 `encrypted_log_unsupported`，不得新增句柄或推进父位点；带该父句柄的 `discover` 也必须显式拒绝，不能声称范围可读。
- 任一显式失败都必须返回错误结果，不允许成功空批次、跳过事件或发布部分事务。测试夹具和一次性容器失败时由脚本清理，结果以本轮完整退出码和断言为准。

## 实测结果

2026-12-24 在本分支（基线 `11b4b2d`）实测：

- 标准 debug 运行：`9 passed; 0 failed; 0 ignored; 1 filtered out`，用时 36.55 秒；被过滤的是既有百万行重场景。重场景运行（`FLOWRA_P04_HEAVY=1`）：`10 passed; 0 failed`，用时 96.08 秒，百万行快照 8.775 秒、≥256 MiB 单事务 26.266 秒、65 文件轮转 9.427 秒。新增的 `live_08`、`live_09`、`live_10` 在两次运行中均通过。
- Windows 全工作区：`cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings` 通过；修复宿主调度缺陷后 `cargo test --locked --workspace` 为 **242 passed / 0 failed / 37 ignored**（新增真实服务用例无服务时保持 ignored，新增 1 项调度单测）。

| 故障输入 | 预期 | 实测 |
| --- | --- | --- |
| 主源 MySQL 停止后从有效父句柄请求增量 | 显式失败、无新句柄、父位点不变 | `mysql_error`；共享元数据句柄记录数不变；父句柄位点不变 |
| 同一容器 `docker start` 后用原父句柄重试 | 从原位点恰好消费 3 笔待处理事务，无遗漏/重复 | 父链保持，3 条变更依次为插入 id=3、更新 id=2、删除 id=1；位点到达重启后高位点，最终源表逐键一致 |
| 冻结的 binlog 事件载荷翻转 1 位 | 校验失败、无新句柄、父位点不变 | `binlog_checksum_failed`；句柄记录数不变；父位点不变 |
| 恢复被篡改字节后原父句柄重试 | 仅消费该事务一次并抵达原高位点 | 恰好 2 条插入变更 id=4、5；位点等于轮转后的高位点；最终 4 行逐键一致 |
| 写入会话压缩 + 大文本事务，连接器预检仍见关闭 | 回放遇到压缩载荷事件显式失败、无新句柄 | `binlog_transaction_compression_unsupported`；句柄记录数不变；父位点不变 |
| 服务器全局开启压缩后新常驻连接器从 `start` 请求增量 | 预检显式拒绝、无新句柄 | `binlog_transaction_compression_unsupported`；句柄记录数保持 |
| 启用 binlog 加密后的空范围基线 / 插入后增量 / 带游标发现 | 空范围可建基线；非空范围与发现均拒绝且不推进 | 空范围基线成功；增量返回 `encrypted_log_unsupported`，新句柄为 0、父位点不变；`discover` 返回 `encrypted_log_unsupported` |

原始结构化摘要见[故障专项证据](evidence/p04/faults.json)。

## CI 回归中发现的宿主调度缺陷

- 首次推送 `842ce4b` 的[远端 CI run 51564152894](https://github.com/dabaicai001/flowra/actions/runs/51564152894) 中 `p04`、`studio`、`storage` 等 7 个作业通过；Windows `check` 作业在既有进程用例 `control::plugin::upgrade_keeps_old_pin_and_missing_artifact_fails_closed_then_recovers` 失败：固定到 `normalize@0.1.0` 的作业在产物被删除后等待 10 秒仍为 `Pending / plugin_unavailable`（`generation=2`，`previous` 为一次 `Requested` 分配），而期望进入 `Failed / missing_artifact`。
- 复现条件：Coordinator 重启后 Worker 重连；删除被固定版本的产物后 Worker 再次重连或 reload，会重新计算可广告产物并排除缺失的旧版本；Coordinator 只依据 Worker 广播列表判定 `plugin_unavailable`，使作业无限排队。本地快速运行 12 次因时序窗口未触发重连而全部通过，CI 较慢的 Windows 调度下触发。
- 修复：`PluginStore::pinned_artifact_error` 对齐 Worker 启动前的目录/摘要校验并区分可恢复目录错误；`Scheduler::fail_missing_pinned` 只对 `Pending / plugin_unavailable` 的固定作业，在目录确认 `missing_artifact` 或 `artifact_digest_mismatch` 时持久化转入 `Failed` 并写入错误，其他可恢复错误（如 `artifact_store_corrupt`）仍保持排队；`Dispatch` 在调度操作后执行该确认。新增调度单测 `pending_pinned_job_fails_explicitly_when_catalog_confirms_artifact_loss`；进程回归在删除产物后向两个 Worker 发送 `reload`，确认新会话不再广告旧版本，再断言 `old-missing` 以 `missing_artifact` 失败；恢复产物并再次 reload 后，`old-restored` 以原旧摘要成功完成。
- 这属于宿主插件调度与恢复路径的真实缺陷修复，保护 P04 源插件及后续 P05 固定产物作业；不改变协议、句柄或插件制品。
- 修复提交 `e083dc4` 的[远端 CI run 51568007996](https://github.com/dabaicai001/flowra/actions/runs/51568007996) 八项作业全部通过：Windows 作业通过；`p04` 作业重场景 **10 passed / 0 failed**（109.47 秒，含新增 `live_08`/`live_09`/`live_10`），20 秒冒烟 **1 passed**（20.81 秒）。首轮失败 run 保留用于追溯，不视为通过。

## 生产影响与未验证项

- 本轮验证了源连接中断、源服务重启、事件字节篡改和两种不支持载荷的失败关闭与恢复语义；所有失败都保留父句柄，恢复后的重试没有重复或遗漏已提交变更。它们不改变句柄/对象格式，不引入第二套存储路径，也没有生产数据或真实凭据进入仓库。
- 仍是单台 WSL2 回环、一次性容器的一次本地功能验证：未覆盖真实多主机网络分区/丢包/高 RTT、跨主机的 MySQL 故障切换与 GTID 续读、对象存储集群容灾、GC/保留期耗尽、时钟偏移、备份恢复与生产可观测性。≥72 小时综合长稳按用户确认留到项目功能全部完成后统一执行，并由 P12 复核生产门禁。
- P04 本地开发范围验收状态与回退边界见 [P04](p04.md) 和[验收摘要](evidence/p04/acceptance.json)；该记录不代表生产就绪，也不授权发布。

## 复现与回退

在 WSL/Linux 仓库根目录，以构建好的 debug 或 release 产物运行：

```sh
# 首次或代码变更后构建（debug 或加 FLOWRA_P04_RELEASE=1）
cargo build --locked -p flowra -p flowra-mysql-source --bins
FLOWRA_P04_HEAVY=1 python3 scripts/test_p04_mysql_source.py
```

仅验证测试与夹具的改动可整体回退到 `11b4b2d`，不涉及句柄或插件制品迁移。失败时停止推进并保留持久父句柄与不可变对象；`mysql_error` 在源恢复后从原父句柄重试，`binlog_checksum_failed`/`binlog_gap` 必须修复或保留源日志后再试，`binlog_transaction_compression_unsupported`/`encrypted_log_unsupported` 必须停用不支持的源配置并重新建立可验证范围，禁止跳过事件或回退到 Python 连接器、本地文件/SQLite 或明文路径。
