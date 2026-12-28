# P07 · Worker 间数据块直传

[整改排期](development-plan.md#p-remediation) · [同步父项](p07.md) · [Worker 协议](workers.md) · [插件契约](plugins.md)

本项在基线 `e20c855` 的 P06 共享检查点之上增加数据通道 FRT1，涉及 P00 的 R08、R11–R13。适用范围是有原生授权、共享存储和有效分配的托管 Rust 同步。跨主机验证与性能门禁由 [P07](p07.md) 汇总，本项仅记录传输协议与专项回归。未获生产发布授权。

传输复用现有 rustls、tokio-rustls 和节点 PKI。TLS 公共实现移至 flowra-security，flowra-store 将安全库和异步 TLS 从测试依赖提升为运行依赖。未引入新的外部服务。

## 读取和提交边界

1. 源端在共享对象存储成功写入快照块或日志块后，向本 Worker 的常驻内存缓存发布同一数据。Worker 检查对象种类、长度及 SHA-256 后才接受。临时分片清单、检查点、插件包不进入数据通道。
2. 共享句柄外层的可选 `producer` 记录日志及普通快照块的发布节点，`shardProducers` 按分片索引记录各范围的发布节点。两字段不进入规范化的句柄正文、目标幂等摘要或提交决议。旧句柄无提示时仍按原共享路径读取。大清单空间不足时省略提示。
3. 目标 Worker 的受信原生插件在验证句柄摘要后，按清单顺序直连发布 Worker 请求对象，并在接收端再次检查 SHA-256。一次仅索引最近加载的一份清单，路由提示只能匹配配置内的身份，不能指定任意网络端点。控制面仅接收有界的同步结果。数据可通过多个源 Worker 流入一个目标事务。
4. 缓存满、超时、断线、Worker 退出、身份验证失败、协议不匹配、摘要错误或没有路由时，丢弃该次传输并按原种类和摘要读取共享对象。直传不改变源端的持久化条件。若共享回读也失败，原同步错误路径保留决议，目标事务不得确认。直传命中不能作为共享存储完整性或备份验证的证据。

## 启用

在每个 Worker 的 `control` 中添加 `"transfer": "transfer.json"`。文件路径相对节点配置，文件内容中的路径相对该文件。以下地址为文档示例，部署前替换成隔离网络的实际端点。每个 Worker 的 `node` 必须出现在 `peers` 中。该项对应本机监听地址，其他项指定可直连节点。同 IP 不同端口可共用一台主机。

```json
{
  "node": "data-a",
  "ca": "pki/ca-bundle.pem",
  "certificate": "pki/nodes/data-a.der",
  "key": "pki/nodes/data-a.key",
  "revocations": "pki/pki.json",
  "peers": {
    "data-a": {"address": "192.0.2.11:18500", "serverName": "data-a.internal", "trust": "pki/nodes/data-a.trust.pem"},
    "data-b": {"address": "192.0.2.12:18500", "serverName": "data-b.internal", "trust": "pki/nodes/data-b.trust.pem"}
  },
  "cacheBytes": 67108864,
  "inFlightBytes": 16777216,
  "timeoutMs": 2000,
  "ttlSeconds": 300
}
```

- 使用 [P03](p03.md) 的 `pki-issue` 为每个节点签发独立数据面身份，角色为 `worker`。地址与证书 DNS 名匹配，配置中仅保留文件引用。控制面节点与数据面节点使用不同 ID、证书和私钥，数据身份不得加入 Coordinator 的 Worker 注册允许列表。每个数据域只放置互信节点。受信连接器与宿主必须能读取本节点数据面密钥，仅分发对端公开信任束。不要分发 CA 私钥。
- 仅 Worker 可启用，需要 `control.plugins`、`control.native_policy`、共享存储和可绑定端口。通过原生插件授权与持久分配检查后，宿主才向带 `sync_id` 的调用注入 `FLOWRA_TRANSFER_CONFIG` 路径和 `FLOWRA_TRANSFER_MODE`。插件参数、表单和作业不接受这些字段。开发模式只能使用回环，生产模式必须使用具体的非回环单播地址与非零端口，始终启用 TLS 1.3 双向认证。
- 配置最多 64 KiB，节点数 1–32，端点唯一。缓存容量 64 KiB–1 GiB、在途字节 64 KiB–256 MiB、超时 50–30000 ms、保留时间 1–3600 秒，默认 300 秒。最多缓存 4096 项，按进入顺序淘汰。每个 Worker 最多接纳 32 条会话。内存预算还须包括 TLS、协议头、索引及插件进程本身。服务由 Worker 生命周期管理。
- 新连接重新加载 CA、证书、私钥、对端叶证书信任束和吊销状态。新证书先发布双叶信任束再替换证书与私钥，确认新连接正常后撤销旧证书。撤销全部证书产生的空信任束只阻断该对端。紧急撤销需同时断开在途会话或重启受影响 Worker。配置端点或限额变更需滚动重启。

## 协议、流控和健康指标

请求头固定 46 字节，顺序为 ASCII 魔数 `FRT1`、从 1 开始的 32 位序号、1 字节动作（1 发布、2 获取）、1 字节类型（1 快照、2 日志）、32 字节原始 SHA-256、32 位数据长度。整数采用网络字节序。响应头固定 9 字节，包含原序号、1 字节状态（0 未命中、1 授予额度、2 成功）和 32 位长度。序号严格连续，每个连接最多 256 次请求，服务端只在建立连接后 30 秒内接受新帧。客户端按节点复用串行连接，取消时丢弃未完成帧。

- 只有与监听节点身份相同的发布者可写。发布方必须等待额度后发送载荷，接收方验证后回执。获取请求长度必须为零，未命中立即返回。命中后服务端先预留字节额度，发送数据并等待消费者校验回执，再释放额度。单块上限取 16 MiB、缓存字节和在途字节三者最小值。
- 握手、帧、空闲连接均有时限。流控等待超时、异常帧、断连均结束对应会话并归还额度。客户端对故障地址至少冷却 1 秒，长超时取配置的时长。无明文重试。数据通道与 F04 合成记录交换、控制协议 v8（具备直传指标时可协商到 v9）及原生插件协议独立演进。
- 使用同一管理身份在 Worker 上调用 `process.health` 读取 `transfer`，或经 `resources get process` 查看 `health.transfer`。记录 `publishedBytes`、`remoteBytes`、`remoteHits`、`localHits`、`misses`、`evictions`、`cacheBytes`、`inFlightBytes`、`peakInFlightBytes`、`backpressure` 和 `failures`。跨 Worker 验证需见 `remoteBytes` 和 `remoteHits` 增长，只有本地命中不足以证明。计数自 Worker 启动累积，重启清零。F14–F20 开发中，协商到控制协议 v9 的 Coordinator 节点快照还会在 `execution.transfer` 显示 `inFlightBytes`、`peakInFlightBytes`、`remoteBytes`、`backpressure`、`failures` 这组固定宽度计数（Studio 节点页据此给出直传诊断，尚未验收）。
- 持续出现失败或发布增长但远端命中停滞时，核对调度位置、数据证书及吊销、节点时间、端口、缓存容量和块大小。背压持续增长时检查消费端响应、链路时延和额度；禁止放宽身份验证。只有服务端实际接收到的请求才可能记入服务端计数，客户端无法连接时需对照共享存储读取量与作业状态。

## 专项验证及回退

```sh
cargo test --locked -p flowra-store --lib transfer::
cargo test --locked -p flowra-mysql-source --test unit shard_routes
```

第一组用临时 PKI、两个身份、真实 TLS 套接字，检查跨节点有序传输、同摘要不同类型隔离、容量淘汰、错误 DNS、撤销、越权发布、乱序、过量、坏摘要和慢读回执超时。64 KiB 窗口占满时第二次请求应等待，超时后恢复，峰值不得超出 65536 字节。第二组使用单元测试内的内存存储适配器与真实 TLS，核对分片路由提示、共享回读、损坏对象拒绝和正文摘要稳定性。真实共享服务证据另见父项。

回退时停止新分配并暂停相关同步，保留共享决议、对象和目标账本。移除各 Worker 的 `control.transfer` 并滚动重启，确认仍能按原句柄从已验证的共享后端恢复。内存缓存可直接丢弃。不要切换到旧版不支持分片或群组语义的运行时，不删除待确认决议。
