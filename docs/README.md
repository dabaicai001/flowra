# Flowra 文档中心

[0.2 开发排期](v02/README.md) · [当前进度](v02/progress.md) · [逐项工单](v02/tasks.md) · [Agent 交接模板](v02/record-template.md)

[K01 / K02 · 数据库 → Kafka → 按键镜像](kafka-export.md) · 三种 JSON 格式、部署与恢复、真实服务测试。

[UI-02 工作流与访问管理](ui02.md) · 单清单部署、登录、企业单点、工作流节点库与 Worker 按需加载。

[流式新候选（准备中）](streaming-candidate.md) · 方案 2 范围、A/B/C 缺口台账、F24 边界与未验证项。

[项目首页](../README.md) · [English](../README.en.md) · [AI 导航](../llms.txt) · [预发布评审](release-readiness.md) · [测试数据](evidence/README.md)

## 按任务查找

| 我想做什么 | 从这里开始 | 进一步了解 |
| --- | --- | --- |
| 启动第一个作业 | [本地试运行](quickstart.md) · [English walkthrough](quickstart.en.md) | [Studio](studio.md) · [作业调度](scheduling.md) |
| 评估 MySQL 同步 | [0.2 支持矩阵与限制](support-matrix.md) | [快照分片](p07-shards.md) · [增量和恢复](streaming-cdc.md) · [同步生命周期](p10.md) |
| 评估流式新候选 | [流式新候选台账](streaming-candidate.md) | [流式画布](f17.md) · [流作业](stream-worker.md) · [联合记录](f14-f20.md) |
| 部署和排障 | [候选运行手册](deployment.md#production) · [按症状排障](troubleshooting.md#prod-troubleshooting) | [运维配置](../ops/) · [安全反馈](../SECURITY.md) |
| 写插件或接入自动化 | [插件契约](plugins.md) · [JSON CLI](ai-cli.md) | [能力清单](ai-coverage.json) · [示例](../examples/) · [连接器](../connectors/) |
| 阅读运行时源码 | [系统架构](architecture.md#current-status) · [Worker 协议](workers.md) | [Rust 工作区](../crates/) · [流作业](stream-worker.md) · [配额与回收](stream-capacity.md) |
| 参与开发 | [路线图](roadmap.md) · [排期与依赖](development-plan.md) | [贡献指南](../CONTRIBUTING.md) · [协作规约](../AGENTS.md) · [许可](../LICENSE) |

## 按版本查找

F 编号对应功能记录，P 编号对应生产整改，R 编号对应风险。分项文档保留测试当时的结论。判断候选是否可发布，请从[预发布评审](release-readiness.md)核对版本与证据。

| 范围 | 功能记录 |
| --- | --- |
| 0.1 集群 | [F01 进程](f01.md) · [F02 认证与租约](f02.md) · [F03 资源槽](f03.md) · [节点选择](f03a.md) · [优先级](f03b.md) · [F04 直传](f04.md) |
| 0.1 工作台 | [F05 插件](f05.md) · [F05a CLI](f05a.md) · [F06 表单](f06.md) · [F06a 调度](f06a.md) · [UI 规范](ui-01.md) · [F07 集成验收](f07.md) |
| 0.2 基础和本地原型 | [F08 计划与状态](f08.md) · [F09 检查点](f09.md) · [F10 快照](f10.md) · [F11 增量](f11.md) · [F12 写入](f12.md) · [F13 向导](f13.md) |
| 0.2 Rust 同步候选 | [P 系列整改](development-plan.md#p-remediation) · [F14 最终复核](f14.md#final-review) · [冻结候选证据](evidence/f14/) |
| 0.3 流处理 | [F15 窗口与撤回](f15.md) · [F16 Kafka 和 Doris](f16.md) · [F17 画布](f17.md) |
| 0.4 计算与迁移 | [F18 PostgreSQL CDC](f18.md) · [F19 SQL 与 Join](f19.md) · [F20 保存点](f20.md) |
| 弹性、容灾和运维 | [F21 扩缩容](f21.md) · [F22 容灾](f22.md) · [F23 审计与回滚](f23.md) · [联合记录](f14-f20.md) |

流式新候选（方案 2，2026-12-29 起）的当前状态以[台账](streaming-candidate.md)为准：本轮前端 SQL 计划入口隐藏（`SQL_ENTRY_ENABLED=false`），SQL 滑动/会话窗口不实现；上表 F15–F23 是既有实现与分项自评记录，不等于本轮候选已验收，F24 的 ≥72 小时长稳仍未执行。

## 按风险查找

| 领域 | 整改记录 |
| --- | --- |
| 审查与基线 | [P00 风险表](p00.md) · [P01 宿主隔离](p01.md) · [基准](p01b.md) · [轮询对照](p01b-50.md) |
| 存储和身份 | [P02 后端](p02.md) · [运行时切换](p02b.md) · [P03 安全通信](p03.md) |
| Rust 连接器 | [P04 源](p04.md) · [复验](p04-validation.md) · [持续写入](p04-pressure.md) · [异常载荷](p04-faults.md) · [P05 目标](p05.md) |
| 检查点与输出 | [P06 决议](p06.md) · [超时](p06b.md) · [配对](p06c.md) · [代次](p06d.md) · [事务栅栏](p06e.md) · [故障演练](p06f.md) |
| 分片与可用性 | [P07 多表](p07.md) · [直传](p07-transfer.md) · [Docker 拓扑](p07-docker.md) · [P08 混合负载](p08.md) · [时限](p08-deadlines.md) · [P09 选主](p09.md) |
| 长期运行和复核 | [P10 配额](p10.md) · [P11 观测与恢复](p11.md) · [P12 准入](p12.md) · [隔离演练](p12b.md) · [早期失败](p12b-review.md) · [P12c 复核](p12c.md) |

## 引用实测结果

先查[测试数据目录](evidence/README.md)或[机器清单](evidence/index.json)，再回到相应记录核对提交、拓扑、输入、门槛和失败处理。引用数字时一并给出适用范围。历史 F10–F13 本地原型只供对照，部署请使用运行手册中的 Rust 连接器路径。
