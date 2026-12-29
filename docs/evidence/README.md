# 测试数据与验收证据

[文档中心](../README.md) · [预发布评审](../release-readiness.md) · [机器清单](index.json)

共 **424** 份原始材料，分为 **51** 组。目录收录通过、失败、中断和历史对照，结果以对应提交的复核记录为准。

CSV × 12 · JSON × 198 · JSONL × 3 · MD × 1 · PNG × 110 · SHA256 × 8 · TXT × 92

## 常用对照

- **0.2 候选**　[P10 完整结果](f14/p10-600s.json)与[中断记录](f14/p10-interrupted-1.txt)，[P07 六个窗口](f14/p07.json)与[不完整运行](f14/p07-incomplete.json)。
- **浏览器**　[冻结候选 16 图](f14/studio-5a1e1eb/)与[开发工作树预览](f14/studio/)分开引用。
- **性能偏差**　[P01b 300 ms 对照](p12c/p01b-300.json)与[P08 压力失败](p12c/p08-failure.json)绑定 P12c，详见[原门槛与实测](../release-readiness.md)。
- **流处理**　[Worker 600 秒采样](stream-worker/600s.json)绑定 5d49ec2，接管步骤见[演练记录](../stream-worker.md)。

## 候选复核和后续开发

| 目录 | 复核记录 | 文件数 | 格式 |
| --- | --- | ---: | --- |
| [f14](f14/) | [0.2 冻结复验与早期对照](../f14.md) | 53 | JSON × 6 · PNG × 36 · SHA256 × 2 · TXT × 9 |
| [p12c](p12c/) | [P12 最终复核与偏差](../p12c.md) | 61 | CSV × 1 · JSON × 57 · JSONL × 1 · SHA256 × 1 · TXT × 1 |
| [stream-worker](stream-worker/) | [Worker 持续写入与接管](../stream-worker.md) | 1 | JSON × 1 |
| [f16](f16/) | [Kafka 与 Doris](../f16.md) | 3 | JSON × 1 · TXT × 2 |
| [f18](f18/) | [PostgreSQL CDC](../f18.md) | 2 | JSON × 1 · TXT × 1 |
| [k01](k01/) | [Kafka 输出与按键镜像](../kafka-export.md) | 8 | JSON × 1 · PNG × 2 · TXT × 5 |
| [k01-managed](k01-managed/) | [Kafka 托管整链与浏览器走查](../kafka-export.md) | 14 | JSON × 1 · PNG × 10 · TXT × 3 |
| [f21](f21/) | [分片迁移](../f21.md) | 6 | JSON × 1 · TXT × 5 |
| [f22](f22/) | [容灾切换](../f22.md) | 3 | JSON × 1 · TXT × 2 |
| [f23](f23/) | [权限、审计与回滚](../f23.md) | 10 | JSON × 2 · TXT × 8 |
| [f17-fresh](f17-fresh/) | [画布、SQL 与订单预览复验](../f17.md) | 5 | JSON × 1 · PNG × 3 · TXT × 1 |
| [stream-e2e](stream-e2e/) | [流式全链：Kafka→worker→Doris→settle](../stream-worker.md) | 11 | JSON × 2 · TXT × 9 |
| [stream-prod](stream-prod/) | [流式 production 拓扑基线（1C+3W）](../stream-worker.md) | 7 | JSON × 2 · TXT × 5 |
| [f23-roles](f23-roles/) | [角色权限矩阵与 R30 边界](../f23.md) | 9 | JSON × 1 · TXT × 8 |
| [stream-faults](stream-faults/) | [流式故障与恢复语义（A5）](../stream-worker.md) | 16 | JSON × 5 · TXT × 11 |
| [stream-perf](stream-perf/) | [流式性能基线（B2）](../stream-perf.md) | 48 | JSON × 30 · MD × 1 · SHA256 × 5 · TXT × 12 |
| [stream-scale](stream-scale/) | [流式扩缩容与状态迁移（A7）](../stream-worker.md) | 5 | JSON × 1 · TXT × 4 |
| [f20-prod](f20-prod/) | [F20 生产拓扑迁移复核（A6）](../f20.md) | 4 | JSON × 1 · TXT × 3 |

## 生产整改与故障演练

| 目录 | 复核记录 | 文件数 | 格式 |
| --- | --- | ---: | --- |
| [p00](p00/) | [风险基线](../p00.md) | 1 | JSON × 1 |
| [p01](p01/) | [宿主与资源隔离](../p01.md) | 3 | JSON × 1 · JSONL × 2 |
| [p01b-50](p01b-50/) | [轮询间隔对照](../p01b-50.md) | 18 | CSV × 2 · JSON × 16 |
| [p02a](p02a/) | [存储适配器](../p02.md) | 3 | JSON × 3 |
| [p02b](p02b/) | [共享后端切换](../p02b.md) | 1 | JSON × 1 |
| [p03](p03/) | [通信与凭证](../p03.md) | 1 | JSON × 1 |
| [p04](p04/) | [Rust MySQL 源](../p04.md) | 8 | CSV × 1 · JSON × 7 |
| [p05](p05/) | [Rust MySQL 目标](../p05.md) | 2 | JSON × 2 |
| [p06a](p06a/) | [检查点决议](../p06.md) | 1 | JSON × 1 |
| [p06b](p06b/) | [调用时限](../p06b.md) | 1 | JSON × 1 |
| [p06c](p06c/) | [Studio 配对](../p06c.md) | 4 | JSON × 1 · PNG × 3 |
| [p06d](p06d/) | [Worker 代次](../p06d.md) | 1 | JSON × 1 |
| [p06e](p06e/) | [事务栅栏](../p06e.md) | 1 | JSON × 1 |
| [p06f](p06f/) | [单表故障恢复](../p06f.md) | 1 | JSON × 1 |
| [p06-timeout-fix](p06-timeout-fix/) | [超时修复回归摘要](../f14.md) | 1 | TXT × 1 |
| [p07](p07/) | [多表与分片](../p07.md) | 2 | JSON × 2 |
| [p07-studio](p07-studio/) | [多表任务界面](../p07.md) | 4 | JSON × 1 · PNG × 3 |
| [p08](p08/) | [管理压力](../p08.md) | 1 | JSON × 1 |
| [p09](p09/) | [主节点选举与切换](../p09.md) | 11 | CSV × 3 · JSON × 8 |
| [p10](p10/) | [配额和回收](../p10.md) | 5 | JSON × 5 |
| [p11](p11/) | [监控与恢复](../p11.md) | 3 | JSON × 3 |
| [p12](p12/) | [准入检查](../p12.md) | 4 | CSV × 2 · JSON × 2 |
| [p12b](p12b/) | [隔离演练与早期复核](../p12b.md) | 18 | CSV × 3 · JSON × 15 |

## 工作台、开发基线与历史原型

| 目录 | 复核记录 | 文件数 | 格式 |
| --- | --- | ---: | --- |
| [ui-01](ui-01/) | [界面设计](../ui-01.md) | 21 | JSON × 2 · PNG × 19 |
| [ui02](ui02/) | [UI-02 工作流、账号与按需加载](../ui02.md) | 7 | JSON × 2 · PNG × 3 · TXT × 2 |
| [f06](f06/) | [Studio 节点与预览](../f06.md) | 7 | PNG × 7 |
| [f06a](f06a/) | [调度设置](../f06a.md) | 7 | PNG × 7 |
| [f07](f07/) | [0.1 集成验收](../f07.md) | 13 | JSON × 1 · PNG × 12 |
| [f08](f08/) | [计划与状态](../f08.md) | 1 | JSON × 1 |
| [f09](f09/) | [检查点协议](../f09.md) | 1 | JSON × 1 |
| [f10](f10/) | [MySQL 快照](../f10.md) | 1 | PNG × 1 |
| [f11](f11/) | [增量续读](../f11.md) | 1 | PNG × 1 |
| [f13](f13/) | [同步向导](../f13.md) | 4 | JSON × 1 · PNG × 3 |

## 维护与引用

运行结果按任务归档，保留原始失败与重跑。每次引用写明提交、环境、输入规模和测量窗口。凭证、个人信息和未脱敏日志禁止入库。

清单中的 path 和 record 相对仓库根目录。bytes 与 gitBlob 对应 Git 中的文件大小和对象 ID。制品校验仍以各次运行的 SHA-256 为准。

本页和 index.json 由[索引脚本](../../scripts/index-evidence.mjs)生成。先暂存原始材料与复核记录，再在仓库根目录执行以下命令。

```sh
node scripts/index-evidence.mjs
node scripts/index-evidence.mjs --check
git add docs/evidence/README.md docs/evidence/index.json
```
