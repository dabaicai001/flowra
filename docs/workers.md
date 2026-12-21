# Coordinator 与 Worker

[项目首页](../README.md) · [系统架构](architecture.md) · [原型代码](../crates/flowra/src/cluster.rs) · [进程测试](../crates/flowra/tests/cluster.rs)

**执行单元是独立的 Worker 进程。** Coordinator 按所需能力派发任务。未找到匹配节点时继续等待，协调端不接管计算。当前唯一可分配的任务是读取已注册插件的页面描述。

## 复现实验

在每个参与节点准备同一提交，执行 `cargo build --locked -p flowra`。以下命令从仓库根目录执行。Windows 在程序名后加 `.exe`。用回环地址可以在同一开发环境启动三个独立进程，测试时不需要开放外部端口。

终端 A 启动协调端，看到 `listening` 后再启动 Worker。

```sh
./target/debug/flowra coordinator 127.0.0.1:7800 org.example.mask@0.1.0
```

终端 B 先注册只有数据源描述的 Worker，再注册满足任务条件的 Worker。

```sh
./target/debug/flowra worker 127.0.0.1:7800 worker-a examples/plugins/mysql
./target/debug/flowra worker 127.0.0.1:7800 worker-b examples/plugins/mysql examples/plugins/mask
```

第一个进程输出 `no matching task` 后退出。第二个输出 `completed org.example.mask@0.1.0`。协调端输出中 `worker` 应为 `worker-b`，`entry.placement` 应为 `operators`，然后正常退出。没有匹配节点时可用 Ctrl+C 停止等待。

跨主机演示仅限隔离可信测试网络。把上述地址替换为协调节点可达的测试网 IP 和端口，Worker 主动连接，插件路径相对于各自工作目录。**此原型没有身份认证或加密，禁止暴露到公网或传送凭证。**

## 当前协议

```mermaid
sequenceDiagram
    participant A as Worker A
    participant C as Coordinator
    participant B as Worker B
    A->>C: register / mysql
    C-->>A: no_match
    B->>C: register / mysql + mask
    C->>B: describe / mask
    B-->>C: completed / catalog entry
    C-->>B: accepted
```

- TCP 开启 `TCP_NODELAY`，每帧使用 4 字节大端长度和 JSON 正文，正文上限 1 MiB，先校验长度再接收。连接复用收发缓冲，单次读写超时 5 秒。Worker ID 为 1 到 64 个英文字母、数字、下划线或连字符。
- Worker 启动时校验本地描述，重复的 `ID@版本` 会被拒绝。注册只发送节点标识和插件坐标；协调端无法指定任意文件路径或要求执行程序。
- Coordinator 串行接受连接，将待处理集合与节点能力取交集。每次最多下发 16 个插件坐标，同一连接按序回传结果，匹配任务全部返回后统一确认。结果只核对 ID 和版本，不能据此信任第三方返回的内容。会话失败后等待下一个连接。
- Worker 完成匹配任务后退出，Coordinator 收齐所有请求的描述后退出。没有常驻节点池、并发调度、持久任务、自动重试、心跳或真实流处理。`cargo test --locked -p flowra --test cluster` 会启动真实子进程验证该路径。

### 验证连接复用

为 Coordinator 指定多个坐标，并在另一个终端运行带有两个示例目录的 Worker。

```sh
./target/debug/flowra coordinator 127.0.0.1:7800 org.example.mask@0.1.0 org.example.mysql@0.1.0
```

```sh
./target/debug/flowra worker 127.0.0.1:7800 worker-b examples/plugins/mysql examples/plugins/mask
```

本例在同一连接内交换 5 帧，依次为一次注册、一次批量请求、两个结果和一次最终确认。标准输出每个结果一行，重复坐标去重。当前窗口 16 是原型参数，尚未进行吞吐或尾延迟调优。

## 通信性能设计

| 链路 | 载荷 | 调度与流控目标 |
| --- | --- | --- |
| Worker ↔ Coordinator | 注册、租约、资源增量、任务指令、检查点确认 | 每节点保持可重连会话，异步处理不同节点。心跳与取消指令使用预留额度，进度指标合并后再报送 |
| Worker ↔ Worker | 记录批次、分区、水位线、屏障 | 按节点对复用连接，按分区通道授予字节额度。每通道有序，调度时公平轮转，慢分区不能独占队列 |
| Worker ↔ 共享存储 | 状态块、插件产物 | 直接传输，协调端只接收定位信息、摘要和决议。快照并发设限，避免抢占控制带宽 |

常驻协议需要会话代次、请求 ID、超时、重试幂等和接收端限额。独立的控制连接避免大批数据阻塞心跳。控制队列按消息类型和总字节数限流，指标可合并，提交决议不可丢。小批次达到字节阈值或等待上限任一条件即发送。网络拥塞时减少在途字节，反压逐级传至源端。

压测时固定硬件和载荷，分别测 1、10、100 个 Worker，改变网络往返时延、并行分区和检查点频率。对比逐条请求与批量请求的握手次数、控制字节数、每秒任务数、P99 派发延迟、CPU 和内存。注入慢读节点、业务传输饱和及快照上传，验证健康节点心跳和取消请求仍可及时送达。当前集成测试只验证协议行为。

## 常驻集群设计

1. **注册与授权**。管理页签发限时入网凭据。建立受保护的双向认证连接后协商协议版本、节点标识、实例代次、资源槽、可达地址、插件摘要和租户范围。过期凭据不能重新入网。
2. **选择节点**。按权限、协议、插件版本及摘要、网络可达性和资源余量依次过滤，再考虑数据局部性和负载。分配携带运行 ID、分片 ID、尝试代次、租约与截止时间。任务被接受前不计为运行中。
3. **心跳与隔离**。心跳上报资源、运行分片、进度和检查点。租约到期后停止写入和派发，隔离旧代次，确认输出提交状态后再从共享快照恢复。若输出无法隔离过期写入则暂停并要求核查。
4. **数据交换**。同一 Worker 内可合并算子。跨 Worker 以分区通道传输批次、屏障和水位线，使用有界缓冲及背压，业务记录不绕行协调端。
5. **排空与升级**。管理页先禁止新增分配，等待或触发恢复点，迁移任务并核对状态，再允许节点退出。丢失本地缓存时能从共享存储和固定摘要重建。

常驻版本的验收需要多个并行节点、进程终止、连接中断、旧代次迟到回报、容量不足、产物不匹配和恢复前后数据对账。
