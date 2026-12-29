# 0.2 MySQL 同步预发布评审

[首页](../README.md) · [文档中心](README.md) · [支持矩阵](support-matrix.md) · [原始数据](evidence/README.md)

> **2026-12-29 新流式候选（准备中，不计入 0.2）。** 用户选择方案 2，把流式画布、订单改价/删除有界预览、Kafka、Doris、PostgreSQL CDC 与常驻流任务纳入新候选。新候选的范围、A/B/C 缺口、已归档本地证据（task-1 真实 Kafka→worker→Doris→settle 23/23、A3 生产拓扑 21/21、task-3 本地 OIDC 53/53、F17 复验 19 图）与未验证项见[流式新候选台账](streaming-candidate.md)。本页仍只针对冻结的 0.2 MySQL 同步候选 `5a1e1eb`，其评审对象与清单不变；不得把本页结论或旧授权用于新候选。

**截至 2026-12-28，可以准备预发布评审。** 冻结候选 `5a1e1eb` 在 F14 的差异复核范围内通过实现者自评。独立用户验收与发布授权仍待完成。仓库开发版本和其他分支的最新提交均不能直接沿用这个结论。

## 先确认评审对象

| 对象 | 已有证据 | 适用范围 |
| --- | --- | --- |
| [P12c](p12c.md) · `134e7df` | [自评清单](evidence/p12c/admission/review.json)、分项风险与性能报告 | 先前对 P12 的单独授权只适用于对应范围 |
| [F14](f14.md#final-review) · [`5a1e1eb`](https://github.com/dabaicai001/flowra/commit/5a1e1eb) | [二进制摘要](evidence/f14/5a1e1eb-binaries.sha256)、[调度测试](evidence/f14/dispatch-unit-tests.txt)、[浏览器复验](evidence/f14/studio-5a1e1eb/result.json) | 0.2 的 Rust MySQL 全量与增量同步，按表独立提交。未在该提交逐项重跑 P03、P06、P07 多表、P11、P12 全部矩阵 |
| [F15–F23](f14-f20.md) 及 [R27–R29](stream-worker.md) | 流计算、连接器、SQL、迁移及运维的分项自评 | 后续开发范围。单独核对[容量治理](stream-capacity.md)和 Worker 运行边界 |
| [F24](development-plan.md) | ≥72 小时全产品综合长稳尚未执行 | 归入 1.0 发行评估。以下 10 分钟专项仅覆盖指定场景 |

## 如何解读数字

冻结候选使用 WSL2 和 Docker 模拟独立主机。结果限于实际拓扑，未验证物理机架或可用区整体失效。

| 验证项 | 观察值 | 复核入口 |
| --- | --- | --- |
| P10 持续写入和接管 | 3 个 Coordinator、4 个 Worker，600 秒内 600 次更新，差异 0。两次主节点强杀后接管耗时 9.183 秒和 10.8 秒 | [完整结果](evidence/f14/p10-600s.json) · [中断留档](evidence/f14/p10-interrupted-1.txt) |
| P07 分片扩展 | 6 个稳态窗口，4 Worker 吞吐中位数为单 Worker 的 3.3334 倍 | [完整结果](evidence/f14/p07.json) · [早期不完整记录](evidence/f14/p07-incomplete.json) |

**以下三项是 P12c 的已接受偏差，原门槛均未达到。** P07 比较不同 Worker 数量，P01b 比较不同实现，两种倍率不能互换。

| 项目 | 原门槛 | 实测 | 原始记录 |
| --- | --- | --- | --- |
| P01b 稳态吞吐 / 基线 | ≥3 倍 | 1.424 倍 | [300 ms 对照](evidence/p12c/p01b-300.json) |
| P01b P99 延迟 / 基线 | ≤1/3 | 84.3% | [同次运行](evidence/p12c/p01b-300.json) |
| P08 管理压力下延迟中位数增幅 | ≤10% | +17.086% | [失败留档](evidence/p12c/p08-failure.json) |

P06 曾出现间歇超时。调度修复、回归结果和原始数据缺口见[支持矩阵 L3](support-matrix.md)和 [F14 复核](f14.md)。保留失败记录，勿用最近一次成功覆盖。

## 评审清单

- [ ] **确定制品**。核对提交、插件版本、摘要和部署配置。换用新提交时，列出与冻结候选的差异，重跑受影响的检查并关联本次结果。
- [ ] **独立验收**。由非实现者依照[部署手册](deployment.md#production)和[排障手册](troubleshooting.md#prod-troubleshooting)复核同步、故障恢复与逐键对账，记录环境、结果及签署意见。
- [ ] **核对上线条件**。逐条核对[支持矩阵](support-matrix.md)的限制、偏差及未验证项，确认目标环境的备份、恢复和回退路径。没有兼容旧版本时停写并保留决议、账本和恢复点。
- [ ] **取得独立发布授权**。记录授权对应的版本、制品和范围。自评、CI 结果和合并代码均不代替此项。

更新状态时，请附对应提交和原始证据链接，保留旧候选的记录。
