# 系统架构

[项目首页](../README.md) · [插件](plugins.md) · [流计算与 CDC](streaming-cdc.md) · [Studio](studio.md)

本文记录目标架构。当前工作区包含 `flowra-plugin-api` 元数据契约和 `flowra` 程序。程序有 Coordinator、Worker 和开发检查工具三个入口，已实现[跨进程描述任务](workers.md)。表中的其他组件随可验证的功能加入，避免为远期设计创建空包。

## 1. 从页面到执行

```mermaid
flowchart TB
    subgraph clients["入口"]
        UI["Studio / Vue + TypeScript"]
        CLI["可选 CLI"]
    end
    subgraph control["控制面"]
        API["管理 API / Axum"]
        Catalog["Hub / 插件注册与能力查询"]
        Planner["逻辑校验 → 物理计划"]
        Coord["Coordinator / 调度和恢复"]
        Meta[("元数据与版本")]
    end
    subgraph data["数据面 · 独立 Worker 进程池"]
        Source["Source / CDC"]
        Ops["算子链与分区交换"]
        Sink["Sink"]
        Store[("本地状态与持久快照")]
    end
    UI --> API
    CLI --> API
    API --> Catalog --> Planner
    API --> Planner --> Coord
    API --> Meta
    Coord --> Meta
    Coord -.-> Source
    Coord -.-> Ops
    Coord -.-> Sink
    Source --> Ops --> Sink
    Ops --> Store
    Coord --> Store
```

用户提交的配置从管理 API 进入。数据记录直接在执行节点之间传输。服务端推送聚合指标和受限预览，浏览器不参与持续的数据交换。

| 组件 | 职责 | 边界 |
| --- | --- | --- |
| Studio | 同步向导、画布、预览、任务中心 | 只保存凭证引用，服务端重复校验 |
| Hub | 清单校验、能力发现、版本与权限 | 读取描述时不执行插件代码 |
| Planner | 类型推导、变更模式检查、算子链和分区规划 | 禁止把无法处理删除的下游接入可删除流，除非显式转换 |
| Coordinator | 分配任务、调度检查点、决定提交或恢复 | 保存持久化决议，按执行代次隔离失效 Worker |
| Worker | 执行插件、管理本地状态、传递数据和控制消息 | 只加载计划固定的插件版本和摘要 |
| State / Snapshot | 键控状态、算子状态、定时器、源位点、输出提交句柄 | 工作状态、恢复快照与管理元数据分别管理 |

预期依赖方向为入口 → 服务 → 计划与运行时 → 共享类型。插件依赖公开 SDK，内核通过接口调用插件，具体数据库驱动留在插件内。内置插件也要通过相同的描述校验。

## 2. 任务模型

一次任务包含三种身份，避免调整画布布局影响状态恢复。

1. **草稿**持有稳定的节点 ID、连线、插件选择和页面布局。拖动位置不改变节点 ID。
2. **发布版本**保存不可变的逻辑图、插件版本和摘要、配置、状态模式版本及凭证引用。发布前检查图的环路、必填字段、端口类型、主键和输出能力。
3. **运行实例**绑定发布版本、尝试次数、并行度、执行代次和恢复点。重复提交同一启动请求应返回同一实例。故障重试递增代次，旧实例不得继续写入。

同步向导和画布生成相同的逻辑图。后续 SQL 入口可复用 DataFusion 中适用的表达式和计划能力，连续查询的更新、撤回、时间推进和状态生命周期由 Flowra 定义。Rust SDK 通过同一套计划验证。

```mermaid
stateDiagram-v2
    [*] --> Draft
    Draft --> Ready: 校验并发布
    Ready --> Pending: 请求启动
    Pending --> Running: Worker 接受分配
    Running --> Pausing: 请求暂停
    Pausing --> Paused: 恢复点已持久化
    Pausing --> Running: 保存失败且原实例健康
    Paused --> Running: 校验后恢复
    Running --> Recovering: 可重试故障
    Recovering --> Running: 重放并追平
    Recovering --> Failed: 需要人工处理
    Running --> Finished: 有界输入完成且输出已提交
    Running --> Stopped: 终止完成
```

## 3. 执行与资源

- 同一分区、同一并行度且无隔离要求的相邻算子可合并执行。按键重分区、广播、跨进程隔离形成独立交换边界。
- 有界队列按字节和批次数限流。下游阻塞向上游传递，网络接收按额度放行。数据和检查点屏障维持通道顺序，管理心跳单独传输。
- Tokio 负责异步 I/O。CPU 密集计算和阻塞驱动使用受限工作池。列式批次优先评估 Arrow，控制批次大小和等待时间以平衡吞吐与延迟。
- 在任务级核算缓冲区、算子状态、插件进程和快照资源。达到预算时先减速，再按策略落盘或报告资源不足，不静默丢记录。
- Worker 将键映射到稳定键组，调整并行度时按键组重分配状态与定时器。映射算法、键编码和键组总数写入恢复元数据。

## 4. 部署拓扑

Flowra 从第一版采用独立的 Coordinator 和 Worker 进程。Coordinator 负责调度，所有任务执行和数据预览必须派发给 Worker。没有可用执行资源时进入 Pending，向用户说明缺少的插件、资源或权限。开发环境也使用相同的进程边界。

| 层次 | 设计 | 故障处理 |
| --- | --- | --- |
| 控制面 | Studio 与管理服务调用 Coordinator，PostgreSQL 保存任务版本和提交决议 | 重启时先读取持久决议，再重建分配 |
| 执行面 | Worker 主动注册资源、插件和标签，数据通过 Worker 间通道交换 | 租约过期立即停止接收旧代次结果，按恢复点重新调度 |
| 共享存储 | 快照和插件包保存到共享对象存储，Worker 本地缓存可重建 | 存储不可用时禁止确认新快照 |
| 高可用 | 协调者租约、单调递增代次、输出端写入隔离 | 验证网络分区与失效主节点后再声明高可用 |

当前 TCP 原型仅用于隔离网络内的描述任务。正式集群必须先实现节点身份验证、传输保护、权限控制和可靠的租约机制。

## 5. 可观测性

任务详情按 `job_id / revision / run_id / node_id` 关联事件、指标和日志。至少显示吞吐、积压、背压时间、事件时间进度、状态大小、最近成功快照和失败原因。高基数记录键和业务原文不进入指标标签。
