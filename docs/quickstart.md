# 本地试运行

[首页](../README.md) · [English](quickstart.en.md) · [文档目录](README.md)

使用隔离的开发集群和测试数据。重复演练时更换作业 ID。CLI 示例使用 Bash，假定编译好的 `flowra` 已在 PATH 中，也可将命令开头的 `flowra` 换成 `cargo run --locked --bin flowra --`。

## 启动集群并验证调度

完整组件拓扑、配置字段、字段参考见[部署与运行手册](deployment.md)（生产见 [§0](deployment.md#production)，本地开发见 §1–§4、§6–§7）；常见启动、TLS、等待原因、插件与权限故障见[排障手册](troubleshooting.md)；0.1 全链路复核结果与截图见 [F07 验收记录](f07.md)。

准备 Rust stable、C/C++ 工具链和 CMake。在仓库根目录运行一次以下命令，在 `run/cluster` 生成一天有效的测试证书和配置。已有目录不会被覆盖。

```sh
cargo run --locked --example dev_cluster
```

在三个终端中分别运行一条命令。

```sh
cargo run --locked --bin flowra-coordinator -- --config run/cluster/coordinator.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-a.json --console
cargo run --locked --bin flowra-worker -- --config run/cluster/worker-b.json --console
```

在 Coordinator 输入 `health`，确认两个节点各有两个槽位，并显示 `pool`、`labels`、`cpuMillis` 和 `memoryMiB`。然后输入以下命令，等待约一秒再查询状态。

```text
submit orders 3
status orders
```

进入 `Running` 后，分配列表应显示两个单元在 A，一个在 B。在两个 Worker 分别输入 `health`，观察 `lease.execution.tasks` 中的计数和 `lease.execution` 的 `capacity`、`reserved`、`free`。回到 Coordinator 输入 `cancel orders`，再次查询直到 `Cancelled`。再试一个带范围与资源的作业：

```text
submit zoned 2 probe mode=required workers=worker-a labels=tier:dev unit=1,1000,1024
status zoned
```

该作业只会在 A 上启动，`cancel zoned` 释放槽位。把 `mode` 改为 `preferred`，A 离线时会在 B 上运行并把 `fallback` 写进分配。等待原因和 `blocked` 缺口诊断见 [F03a 指南](f03a.md)。

使用本版生成的配置，在两个 Worker 在线时试运行直传。

```text
submit stream 2 exchange
status stream
```

进入 `Running` 后，在两个 Worker 输入 `health`。核对 `lease.execution.tasks[0].exchange` 中的方向、对端、递增的记录数和发送端的在途字节峰值。默认每批 128 条，最多 32 KiB 未确认载荷。在 Coordinator 输入 `cancel stream` 释放资源。旧配置要在新目录生成开发证书和配置，详见 [F04 直传与压测](f04.md)。

## 安装示例插件并运行有界算子

新的开发配置带有共享的 `run/cluster/plugins` 目录，Worker 的 `plugin` 能力随已启用插件摘要注册。在 Coordinator 输入以下命令安装并查看两个示例：

```text
plugin install examples/plugins/normalize
plugin install examples/plugins/synthetic-source
plugin list
plugin show org.flowra.example.normalize@0.1.0
```

在 Worker 启动前完成安装，之后启动即可；已运行的 Worker 输入 `reload` 重新扫描目录并重连。把下面内容保存为 `run/cluster/normalize.json`，然后在 Coordinator 提交并查询：

```json
{
  "config": { "column": "name" },
  "input": { "records": [{ "id": 1, "name": "  Ada  " }] }
}
```

```text
submit trim 1 plugin=org.flowra.example.normalize@0.1.0 payload=run/cluster/normalize.json
status trim
```

作业进入 `Completed` 后，`result.records[0].clean_name` 为 `Ada`，`plugin` 显示固定版本和摘要。路径含空格时用双引号包住整个 `payload=...` 片段。再安装 `examples/plugins/normalize-v2` 并 `reload`，0.2.0 会合并内部空白，旧作业仍保持 0.1.0 的摘要与结果；`plugin disable ID@VERSION` 阻止新提交。完整的数据源分页、权限、包限制、sandbox 边界和失败码见 [F05 插件与隔离执行](f05.md) 及 [插件契约](plugins.md)。

## 用 JSON CLI 查看和操作

`dev_cluster` 为三个进程生成回环管理配置、发现文件和开发令牌（`run/cluster/admin.token`、`viewer.token`；不要提交）。`flowra` 默认使用 `run/cluster/coordinator.json`，标准输出始终是一个 JSON 对象；`--json` 可放在任意位置。先用只读身份发现能力，再查看进程、节点和直传指标：

```sh
flowra --config run/cluster/coordinator.json --identity viewer capabilities --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json resources list job --limit 10 --json
flowra --config run/cluster/coordinator.json events list --limit 50 --json
```

使用仓库提供的 [trim.json](../examples/quickstart/trim.json)。提交后，把 `RUN_ID` 换成响应中的运行标识。取消只适用于尚未结束的作业。最后一条展示通过 CLI 安装插件的方式，已安装时无需重复操作。写入时同一请求标识和内容可重试，同一标识换用其他内容将返回冲突。

```sh
flowra --config run/cluster/coordinator.json jobs validate --json < examples/quickstart/trim.json
flowra --config run/cluster/coordinator.json jobs submit --request-id trim-cli-01 --json < examples/quickstart/trim.json
flowra --config run/cluster/coordinator.json runs status --json --run-id RUN_ID
flowra --config run/cluster/coordinator.json runs cancel --json --run-id RUN_ID --request-id stop-01
flowra --config run/cluster/coordinator.json invoke plugins.install --request-id install-01 --json <<< '{"path":"examples/plugins/normalize"}'
```

需要确认的 `process.shutdown` 先用 `--dry-run` 取得预览和一次性令牌，再用 `--confirm TOKEN` 执行；令牌过期、身份不符或输入被替换都会拒绝。退出码约定：0 成功（含 Pending 查询）、2 输入/配置错误、3 无权限或确认被拒、4 离线/超时/不可用、1 其他失败。查看 [F05a 接口、权限、限制与验收](f05a.md)、[AI 契约](ai-cli.md) 和 [覆盖清单](ai-coverage.json)；本地管理 API 是开发期回环令牌方案，不是生产远程接口。

## 校验、发布计划与分片预览（F08）

Coordinator 的管理 API 与 `flowra` CLI 新增 `plans.validate`、`plans.publish` 与 `plans.shards`，并可用 `resources list operator` 发现 6 个内置流算子的版本化契约。计划发布固定插件版本与摘要、规范化配置、调度/分片/状态 schema 版本；节点状态身份只由稳定节点 ID 推导，拖动画布或调整顺序不改变状态身份。同一任务语义相同的内容幂等返回原版本，语义变化创建下一个不可变版本（`taskId@version`），历史版本保持只读。下面使用[订单聚合计划](../examples/quickstart/plan.json)，根据地区汇总订单金额。

```sh
flowra invoke plans.validate --json < examples/quickstart/plan.json
flowra invoke plans.publish --request-id publish-01 --dry-run --json < examples/quickstart/plan.json
flowra invoke plans.publish --request-id publish-01 --json < examples/quickstart/plan.json
flowra resources get plan orders-summary@1 --json
flowra invoke plans.shards --json <<< '{"keys":[{"order_id":1},{"order_id":10}],"sharding":{"keyGroups":64,"units":4}}'
```

校验拒绝环路、缺失字段、未知/禁用插件与不兼容的变更模式：例如把 `retract` 或 `upsert` 变更直接接到只追加目标或 F05 `transform` 会被拦截，需接入支持撤回的算子或显式编码算子 `flowra.changelog-encode`。F08 同时交付 Rust 库 `flowra::plan` 中的键编码与确定性分片、键控状态、算子状态、事件时间定时器、严格快照编解码及内置算子的有界参考执行。详见 [F08 指南](f08.md)。

## 检查点、共享快照与恢复（F09）

本节演示本地开发后端。使用新计划或复用已发布版本。准备算子时把 `<snapshotId>` 换成快照操作返回的摘要。跨主机共享后端见[部署手册](deployment.md#production)。

Coordinator 的 `management.checkpointDir`（默认 `checkpoints`，相对配置目录）保存共享检查点库 `checkpoints.sqlite` 与内容寻址的 `snapshots/<sha256>.json`。管理 API/CLI 新增 `checkpointRun`、`checkpoint`、`snapshot` 资源与七个管理员写操作；先发布任务版本，再打开运行、开始检查点、上传算子状态快照、上报三类准备证据、记录提交决议，最后确认输出句柄：

```sh
flowra invoke plans.publish --request-id f09-plan --json < examples/quickstart/plan.json
flowra invoke checkpoints.open --request-id f09-open --json <<< '{"runId":"orders-run","planId":"orders-summary@1","participants":[{"id":"src","kind":"source"},{"id":"agg","kind":"operator"},{"id":"out","kind":"sink"}]}'
flowra invoke checkpoints.start --request-id f09-start --json <<< '{"runId":"orders-run","generation":1}'
flowra invoke checkpoints.snapshot --request-id f09-snap --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","state":{"encoding":"flowra-state@1","scope":null,"watermark":0,"nextTimerSeq":0,"keyedValues":[],"keyedLists":[],"keyedMaps":[],"operatorLists":[],"timers":[]}}'
flowra invoke checkpoints.prepare --request-id f09-prep-src --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"src","position":{"pos":1234}}'
flowra invoke checkpoints.prepare --request-id f09-prep-agg --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"agg","snapshotDigest":"<snapshotId>"}'
flowra invoke checkpoints.prepare --request-id f09-prep-out --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1,"participantId":"out","outputHandle":{"txn":"txn-01"}}'
flowra invoke checkpoints.resolve --request-id f09-resolve --json <<< '{"runId":"orders-run","generation":1,"checkpointId":1}'
flowra invoke checkpoints.ackOutput --request-id f09-ack --json <<< '{"runId":"orders-run","generation":1,"handleId":"orders-run:1:out","outcome":"committed"}'
flowra resources get checkpoint orders-run@1 --json
flowra invoke checkpoints.recover --request-id f09-recover --json <<< '{"runId":"orders-run"}'
```

没有提交决议时 `recover` 回滚到最后已提交检查点的位点、快照状态与输出句柄并中止未提交句柄；已有提交决议时返回 `action=commit_pending` 与 `pendingOutputs`，由新代次幂等完成确认，不能回退造成重复输出。旧代次对 `start/snapshot/prepare/resolve/ackOutput` 全部返回 `stale_generation`。viewer 可读取运行/检查点/快照但不能写入；Worker 返回 `coordinator_only`。托管 MySQL 同步另见 [P06](p06.md)。完整语义、上限与回退见 [F09 指南](f09.md)。

## 用 Studio 编辑节点与预览

在 Coordinator 与 Worker 运行时，另开终端启动本地 Studio（只监听回环地址；默认身份 `admin`，令牌只保留在服务端；这是本地开发服务，没有登录或远程访问）：

```sh
cargo run --locked --bin flowra-studio -- --development --config run/cluster/coordinator.json --listen 127.0.0.1:9752
```

Studio 前端采用 **Linear / shadcn 风格设计语言**：中性灰白表面与靛蓝强调色、6–8px 圆角、可折叠侧栏、紧凑同步任务列表、随页面本地打包的 Lucide 线性图标，以及浅色/深色模式；顶栏调色板按钮可在靛蓝、鸢尾、琥珀、青瓷四套强调色间切换并记住选择，规范见 [Studio 设计规范](studio.md#studio-design-system)。

浏览器打开 `http://127.0.0.1:9752`。先按上文安装并启用示例插件（新装的插件版本需要在 Worker 控制台执行 `reload` 才进入执行快照）。在“编辑器”的插件目录点击插件旁的“＋”，表单会按插件 `form.fields` 自动生成；选择输入字段、保存草稿，刷新页面或在“草稿”页重新打开后配置与固定版本保持不变。示例输入可编辑，校验出错会在对应字段显示错误码与 JSON Pointer 路径；“运行预览”只接受已启用的数据源/转换算子，输入记录最多 100 条，经调度在匹配 Worker 上执行，不创建写入端、不修改目标。若 Worker 尚未注册该插件版本，页面会保持等待并给出恢复指引；在 Worker 的 `reload` 后同一预览作业自动完成，结果显示在预览表中。目录版本切换会先提示字段变化并要求确认，旧作业仍保持原版本。草稿写入使用 `expectedRevision` 防止覆盖并发修改。接口、边界、回滚与验证见 [F06 Studio 指南](f06.md)；AI/脚本可用 `flowra invoke drafts.save`、`flowra invoke jobs.preview` 与 `flowra resources get draft` 读写同一份数据。

展开“运行设置”选择资源池、Worker、标签、单元资源、优先级和算法，保存到当前草稿。点击“预览分配”查看候选节点、缺口和预计分配，再用“运行预览”核对实际节点。等待中的作业可在“调度队列”查看。窄屏下通过“添加节点”打开插件目录。参见 [F06a 指南与截图](f06a.md)。

优先级与分配算法按作业指定，默认 `priority=normal`、`algorithm=balanced@1`：

```text
submit urgent 1 probe priority=critical
submit spreader 2 probe algorithm=spread
submit rr 2 probe algorithm=round_robin
```

`critical` 不会抢占已运行的实例，只有取消或完成释放槽位后才轮到等待作业。`status` 同时显示原始 `priority`、实际 `effectivePriority` 和 `waitedMs`；等待每满 30 分钟自动提升一档，最多到 `high`。算法规则、版本拒绝与恢复行为见 [F03b 指南](f03b.md)。用 `shutdown` 或 Ctrl+C 退出。

任务记录保存在 `run/cluster/jobs.sqlite`。重试同一 ID 会返回原任务，改变资源、范围、优先级或算法参数会返回 `job_conflict`，重新演练请换新 ID。已有 F02 配置需按 [F03a 配置与恢复说明](f03a.md)升级。另见 [TLS 排障](f02.md)和[无网络示例](f01.md)。
