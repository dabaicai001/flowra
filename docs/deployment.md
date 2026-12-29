# Flowra 部署与运行手册（0.2 生产候选与本地开发）

[UI-02 新版配置与访问手册](ui02.md) 提供单清单生成、账号密码、企业 OIDC、designer / operator 角色与按节点选择插件。以下冻结版命令仍适用于原证书入口，启用登录还需指定 `--auth-file`。

[文档中心](README.md) · [0.2 候选](#production) · [配置样例](#config-samples) · [本地开发](#local-dev) · [路线图](roadmap.md) · [开发排期](development-plan.md) · [排障手册](troubleshooting.md) · [支持矩阵](support-matrix.md) · [F14 验收记录](f14.md) · [F07 验收记录](f07.md)

[流式 SQL 作业安装与回退](stream-worker.md)使用独立 Worker、受信 Rust 制品、共享 PostgreSQL、TLS、vault 和显式调度。镜像修复属于独立维护步骤。

> **状态（2026-12-28）**　[§0](#production) 适用于 0.2 冻结候选 `5a1e1eb`。[F14](f14.md) §6.5 记录实现者自评通过，独立用户验收与发布授权仍待确认。F15–F23 不属 0.2，F24 的 72 小时综合长稳未执行。
>
> **怎么读：** 生产部署与运维从 [§0](#production) 开始；[§5 配置参考](#5-配置参考) 是两种模式共用的字段说明；§1–§4 与 §6–§7（从 [§1](#local-dev) 起）保留为**本地开发模式**，与生产严格隔离，**不用于生产验收**。能力、证据、限制总表见[支持矩阵与已知限制](support-matrix.md)；按症状排障见[排障手册](troubleshooting.md#prod-troubleshooting)。
>
> **生产前提（缺一不可）：** 跨主机非回环地址、`mode:"production"`、强制 TLS/mTLS、显式共享 `storage`、签名原生策略、Rust 连接器、真实 OS 资源隔离、运维管理的 PostgreSQL 唯一写主与 S3 兼容对象存储。任一缺失应停止部署或保持停写，**不得**回退开发模式、Python 连接器、回环或本地存储作为替代。

**既有整改记录的运维提示（保留，仍适用于相关步骤）：** [P11](p11.md) 说明受认证采集、告警、就绪探针、扩缩容、升级回退和停写冷备恢复；[P10](p10.md) 要求所有节点统一配置 `storage.lifecycle` 与 `storage.sync_checkpoint_history`，先用 `dry_run=true` 核对用量与候选，保留对象版本与一致元数据备份，禁止混用不同桶、前缀或集群，既有任务不得替换固定产物；[P09](p09.md) 要求同一 PostgreSQL 数据库只承载一个集群，候选先检查本地控制身份、Worker 信任列表与管理凭证再参与选主，旧版单主切换前排空并隔离旧进程，两个版本均支持相同栅栏时先逐台替换备机、确认待命后再让主；[P06d](p06d.md) 要求暂停同步并排空旧作业、备份共享元数据后成对升级 Coordinator 和插件 Worker，控制协议 v8 与 v7 不混用，已写入新版托管作业记录时禁止直接降级；[P01a](p01.md)、[P03](p03.md)、[P02b](p02b.md)、[P06f](p06f.md)、[P09](p09.md)、[P10](p10.md)、[P11](p11.md)、[P12c](p12c.md) 提供各专项证据与边界。`dev_cluster` 生成的配置显式标记 `mode:"development"`，仅用于单机开发。

<a id="production"></a>

## 0. 0.2 生产候选部署与运维

### 0.1 状态、前提与参考拓扑

本节是 F14 收口项 1（运行手册、能力矩阵与已知限制）的生产部署/运维补丁，面向 0.2 生产候选（冻结 `5a1e1eb`，见 [F14 验收记录](f14.md) 与 [支持矩阵](support-matrix.md)）。它不表示 F14 已验收或允许发布。

**不可省略的生产前提：**

1. **跨主机、非回环、生产模式。** 所有 Coordinator/Worker 使用 `"mode":"production"`、具体非回环地址与非零端口；Coordinator 监听控制面的 `control.address`，Worker 连接该地址并配置 `server_name`/`server_id`；最多 5 个候选地址（首地址 + `alternates` 最多 4 个）。
2. **强制 TLS/mTLS。** 控制面 mTLS、管理 API TLS 1.3、Studio 浏览器 mTLS、Worker 直传双向 TLS、远程 MySQL 与元数据/对象存储 TLS 校验；生产模式拒绝明文、回环与降级配置。
3. **共享持久存储。** 显式配置 `storage`：PostgreSQL 16（推荐）或 MySQL 8 元数据 + S3 兼容对象存储；本地只有可重建缓存。**0.2 高可用仅支持 PostgreSQL 主租约**；MySQL 元数据模式无主备切换，不能部署多个写主。
4. **签名原生策略与 Rust 连接器。** 生产 Worker 必须配置指向已签名文档的 `control.native_policy`（`policy.json` 同目录提供 `policy.json.sig` 与 `policy.json.trust`）；源 1.3.1 / 目标 1.3.0 原生连接器以 `plugin.bin` + `plugin.toml` + `schema.json` 安装并经 `reload` 生效。禁止 Python、脚本或未签名授权。
5. **真实资源隔离。** Linux 使用委派 cgroup v2 与整盘 `io.max`；Windows 仅 Job Object（CPU/内存/进程树），不支持磁盘限速，不能作为带 `disk` 配额的生产签名原生 Worker。
6. **运维前置。** PKI 与撤销表分发、vault 主密钥离线备份、PostgreSQL 唯一写主与备库、对象存储多副本/版本、时间同步（NTP）、备份与告警接入均已就绪。每项能力与差距见[支持矩阵](support-matrix.md)。

**0.2 参考拓扑（P12c/F14 实测形态）：**

| 层 | 组件 | 说明 |
| --- | --- | --- |
| 入口 | Studio、`flowra` CLI、自动化/采集 | Studio 生产入口为 HTTPS + 浏览器客户端证书；CLI 通过 TLS 管理 API + vault 令牌；采集使用独立 viewer 身份 |
| 控制面 | 3 × `flowra-coordinator` | 同一 PostgreSQL 主库、对象前缀与 Worker 允许列表；仅主节点监听并派发，备机待命 |
| 执行面 | 4 × `flowra-worker` | 各 1 槽/2,000 毫核/1,024 MiB 的实测配置；独立控制身份与数据身份；直传 64 MiB 缓存、16 MiB 在途 |
| 共享状态 | PostgreSQL 16（主库；物理备库与外部提升见 P09/P12c R19）、S3 兼容对象存储（RustFS 实测）、MySQL 8 元数据可选 | 管理/调度/同步/检查点/审计与对象；生产禁止混用桶、前缀或集群 |
| 数据源/目标 | 2 × 远程 TLS MySQL 8.0（源、目标分离） | 源需 ROW/FULL/FULL 元数据、CRC32、未压缩/未加密 binlog、足够日志保留；目标只授予目标库所需权限 |
| 密钥与信任 | 节点 PKI、`pki.json`、`vault.json`、0600 主密钥、0600 原生 profile | CA 私钥离线；主密钥与 vault 分开保管 |
| 观测 | Prometheus、Node Exporter textfile、采集脚本、外部 Alertmanager/webhook | 监控故障不影响数据正确性；实际值班路由未随仓库交付 |

**实测环境与边界。** P12c/F14 使用 WSL2 Ubuntu 26.04.1（内核 `6.18.58.1-microsoft-standard-WSL2`）、Docker 29.1.3、Rust 1.100.1 release 构建；3 Coordinator + 4 Worker 分别位于独立 Docker 网络命名空间，远程 MySQL 8、PostgreSQL 16、RustFS 为独立容器，生产模式 + TLS + 委派 cgroup v2 + 真实块设备。见 [environment.txt](evidence/f14/environment.txt)、[p12c](p12c.md) §同版复验。**所有节点共享同一宿主、内核与磁盘，结论不外推独立物理机、机架或可用区失效**；F24 72 小时长稳未执行。

**0.2 明确不支持或未验证的组合：**

| 组合 | 状态与处理 |
| --- | --- |
| PostgreSQL 元数据 + S3 对象 + 3 Coordinator/4 Worker | 已验证的参考路径；P12c/F14 证据为隔离 Docker 拓扑 |
| MySQL 8 元数据 + 多 Coordinator 高可用 | **不支持**：MySQL 元数据无主备切换/选主；适配器验证不等同多写主 HA，不能部署多个可写主 |
| Flowra 内置 Blob / HDFS 作为运行时对象存储 | **未验证**：仅 P02a 适配器验证；0.2 运行时只验证 S3 兼容对象存储 |
| Windows 作为带 `disk` 配额的生产签名原生 Worker | **不支持**：无 Job IO 限速，`isolation_unavailable`；生产签名原生连接器用 Linux |
| 无 `storage` 的 `mode:"production"` | **禁止作为生产**：历史兼容路径可能仍可启动本地 SQLite/目录，但生产验收要求共享存储；发现未配置 `storage` 必须停止，不得据此上线 |
| F15–F23 功能 | 各自范围内自评，不属 0.2；不得接入 0.2 生产部署或作为回退 |

### 0.2 PKI：签发、分发、轮换与吊销

节点 PKI 使用文件后端（ECDSA P-384、TLS 1.3、带 `urn:flowra:node:<role>:<node-id>` SAN URI、DNS/IP SAN、短期有效期）。`flowra security` 为离线命令，不经过在线管理 API。默认有效期为 365 天（`--validity-days` 1–3650）；示例用 `/etc/flowra/pki` 作为签发目录，实际路径由部署方决定。

```bash
flowra security pki-init /etc/flowra/pki --name "Flowra Production CA" --validity-days 365
flowra security pki-show /etc/flowra/pki

# 每个 Coordinator 独立叶证书；DNS/IP SAN 必须覆盖实际连接使用的主机名与地址
flowra security pki-issue /etc/flowra/pki --node coord-a --role coordinator \
  --dns coord-a.internal --ip 192.0.2.11 --validity-days 90
flowra security pki-issue /etc/flowra/pki --node coord-b --role coordinator \
  --dns coord-b.internal --ip 192.0.2.12 --validity-days 90
flowra security pki-issue /etc/flowra/pki --node coord-c --role coordinator \
  --dns coord-c.internal --ip 192.0.2.13 --validity-days 90

# 每个 Worker 两套身份：控制面 + 数据面（transfer 的 node 身份，不得加入 control.workers 允许列表）
flowra security pki-issue /etc/flowra/pki --node worker-a --role worker \
  --dns worker-a.internal --ip 192.0.2.21 --validity-days 90
flowra security pki-issue /etc/flowra/pki --node data-a --role worker \
  --dns data-a.internal --ip 192.0.2.21 --validity-days 90
flowra security pki-verify /etc/flowra/pki/nodes/worker-a.der
```

- 产物：`ca-bundle.pem`、`pki.json`（撤销序列号集合）、各节点 `nodes/<id>.der`、`nodes/<id>.key`（0600）与 `nodes/<id>.trust.pem`。以命令输出路径为准；不要提交 CA/节点私钥，不要分发 CA 私钥。浏览器客户端证书另行单独签发（见 0.3）。
- 分发：每个节点只拿自己的叶证书与私钥、CA/旧 CA 信任包 `ca-bundle.pem`、Worker 允许列表所引用的对端 trust 文件（Coordinator 的 `control.workers`）及 `pki.json`。数据面 peer 的 trust 束放入 `transfer` 文件的 `peers.*.trust`；构建传输/管理信任时，所有节点都必须拿到最新 `pki.json`。私钥可通过 0600 受控挂载或从 vault 导出至新建 0600 文件（`flowra security vault-export ... --output FILE`，不覆盖已有文件）。**当前无自动分发协议、无 HSM/KMS、无在线 CRL/OCSP**；分发与撤销由运维通过配置管理/主机基线完成，替换文件应原子写入。
- 配置绑定：Coordinator `control.{ca,certificate,key,revocations,workers}`；Worker `control.{ca,certificate,key,revocations,server_name,server_id,alternates}`；管理 API `management.tls.{ca,certificate,key,serverName}`；Studio `--tls-cert/--tls-key/--tls-ca`；直传 `control.transfer` 文件中的 `ca/certificate/key/revocations/peers`。每次新握手重新读取本机证书、对端 trust 与 `pki.json`；撤销/轮换后建立**新连接**才生效，既有长连接不会在线中途重加密（等待结束或显式重连）。

**叶证书轮换（不停机）：**

1. `pki-rotate-node DIR --node <id> --dns ... --ip ...` 生成新叶并保留旧/新叶 trust 宽限。
2. 先把含新旧叶的 trust 束分发到所有需要对端（Coordinator 的 `control.workers`、直传 `peers` 等），再原子替换该节点 `certificate`/`key`。Studio 服务端证书轮换需同步替换 `--tls-cert`/`--tls-key` 并重启 Studio；`--tls-ca` 是浏览器客户端证书的信任包，不参与节点叶固定。
3. 建立新连接/重连并核对 `process.health`、Worker 注册、直传与 Studio 访问成功；随后 `pki-revoke DIR --node <id> --serial <旧序列号>` 并分发新 `pki.json`，最后从 trust 束移除旧叶（保留到撤销生效确认后）。
4. 多节点逐台进行；不要同时替换全部节点或只改单边 trust。

**CA 轮换：** `pki-rotate-ca DIR --name ...` 生成新 CA 并把新 CA 加入 `ca-bundle.pem`（旧+新）→ 分发 bundle → 逐节点重签/轮换叶证书（新叶由新 CA 签发）→ 全节点新连接验证成功后再 `pki-retire-previous-ca DIR` 移除旧 CA → 分发最终 bundle。旧 CA 未退出前不得移除旧根；所有节点 trust 同步前不要让旧叶提前失效。

**撤销与应急：** `pki-revoke DIR --node <id> [--serial HEX]` 默认撤销活动证书，也可按 `--serial` 撤销旧叶。撤销立即停新连接/新分配，**运行中的原生授权另由签名策略撤销**（见[排障手册 §11.3](troubleshooting.md#prod-troubleshooting)）。证书或私钥泄漏时：先停止新提交/派发并暂停相关同步（安全停写），保留共享决议、栅栏、账本与对象；吊销对应序列号并分发 `pki.json` 与 trust 束；将该节点从 `control.workers`/`transfer.peers` 移除或替换；重新签发并对账后恢复。**禁止**以关闭 TLS、降级明文或回环恢复服务。证书到期监控当前不由 `process.observe` 提供，需用外部到期监控覆盖叶证书与 CA；到期前按上述轮换流程处理。

<a id="studio-identity"></a>

### 0.3 身份、授权与 Studio 浏览器证书

管理身份在 `management.identities` 中定义（1–8 个、至少一个 `admin`；名称符合 `[A-Za-z0-9._-]{1,64}`）。生产模式要求 `management.tls`、`management.vault`、`vaultKeyFile`（或 `FLOWRA_VAULT_KEY_FILE`），且所有身份使用 `tokenSecret`（vault 条目名），**拒绝明文 `tokenFile`**。

| 身份/角色 | 生产 TLS 管理入口权限 | 说明 |
| --- | --- | --- |
| `admin` | 全部读写与运维操作 | 安装/启停插件、`process.reload/shutdown`、草稿/计划/检查点、同步启停/校准/接管、事件与操作读取等；确认与幂等指纹绑定凭证 |
| `viewer`（含 `monitor` 等只读身份） | 仅 node、process、security、algorithm 资源与 `process.health`、`process.observe`、`security.status` | 不能读事件/操作结果/作业预览，也不能写；监控采集用独立 `monitor` 身份，不共用 admin 或 admin 密钥库 |
| 浏览器身份 | 由 Studio 客户端证书映射到上述管理身份 | 每人/每服务独立身份与 vault 凭证；**自动化/采集身份不得绑定给浏览器** |

**Studio 生产入口：**

```bash
flowra-studio --config /etc/flowra/coord-a/coordinator.json \
  --listen 192.0.2.30:9752 \
  --tls-cert /etc/flowra/studio/server.der \
  --tls-key /etc/flowra/studio/server.key \
  --tls-ca /etc/flowra/studio/client-ca.pem \
  --browser-identities /etc/flowra/studio/browser-identities.json
```

- `--listen` 必须是具体非回环地址；`--tls-cert`/`--tls-key` 为浏览器访问的 Studio 主机名/IP 服务端证书（SAN 匹配）；`--tls-ca` 为签发给浏览器客户端证书的 CA 信任包；生产入口**拒绝 `--identity`**。浏览器不持有管理令牌。
- 为每位用户单独签发客户端证书（可用同一受信 CA 或独立客户端 CA；**不复用节点或服务私钥**），将叶证书 DER 的小写 SHA-256 与身份名写入绑定文件（≤64 KiB、≤256 项）：

```json
[
  {
    "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "identity": "admin"
  },
  {
    "sha256": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "identity": "viewer"
  }
]
```

  上例为格式示例，摘要必须替换为真实叶证书 DER 的 SHA-256。证书/密钥经安全渠道交付用户并导入其浏览器/系统证书库；不要用共享浏览器证书或把它放进页面/仓库。
- 无证书、未绑定、重复指纹、无效文档均不可访问；每个 HTTP 请求独立握手，收齐请求体后重新核对绑定。拒绝跨站请求与非 JSON 写请求，记录 `studio_access_denied` 并返回 403 `permission_denied`。
- **轮换/撤权顺序：** 先撤销或移除证书映射（删除旧指纹后原子替换绑定文件）→ 再用 `vault-rotate` 轮换/替换该身份令牌 → 验证新证书/新令牌可用后 `vault-finalize` 结束旧令牌宽限 → 如禁用账号，同步修改管理配置并滚动重启相关 Coordinator。此前已受理的操作与确认需分别核对；旧确认令牌在轮换/升级后不可用，需重新预演。原请求 ID 若返回 `request_conflict`，先核对原状态与外部副作用，**禁止换新 ID 直接重发**。
- 权限为**角色级**，无逐表/逐列自定义 ACL。不要在 Studio 前放置会剥离客户端证书或改写 Host/Origin 的代理；企业代理/HSM 客户端证书未验证。

### 0.4 Vault、凭证与轮换

凭证只存放在 AES-256-GCM 加密 vault（0600）中，配置只引用条目名（`tokenSecret`、`*_secret`）；主密钥来自外部 0600 文件或环境变量。**禁止**把密码、令牌、私钥、访问密钥写进配置、镜像、任务、日志、审计、页面或仓库。

```bash
# 生成独立主密钥（0600），创建 vault；主密钥与 vault 分开保管
flowra security vault-keygen /etc/flowra/master.key
flowra security vault-init /etc/flowra/vault.json --key-file /etc/flowra/master.key

# 秘密仅从 stdin 输入；示例值必须替换为强随机秘密
printf '%s' '<admin-token>' | flowra security vault-set /etc/flowra/vault.json \
  --key-file /etc/flowra/master.key --name admin-token
printf '%s' '<viewer-token>' | flowra security vault-set /etc/flowra/vault.json \
  --key-file /etc/flowra/master.key --name viewer-token
printf '%s' '<monitor-token>' | flowra security vault-set /etc/flowra/vault.json \
  --key-file /etc/flowra/master.key --name monitor-token
printf '%s' '<metadata-password>' | flowra security vault-set /etc/flowra/vault.json \
  --key-file /etc/flowra/master.key --name metadata-password
printf '%s' '<objects-access-key>' | flowra security vault-set /etc/flowra/vault.json \
  --key-file /etc/flowra/master.key --name objects-access
printf '%s' '<objects-secret-key>' | flowra security vault-set /etc/flowra/vault.json \
  --key-file /etc/flowra/master.key --name objects-secret

flowra security vault-list /etc/flowra/vault.json --key-file /etc/flowra/master.key
```

- 条目名示例：`admin-token`、`viewer-token`、`monitor-token`；共享存储的 `metadata.password_secret`、`objects.access_key_secret`、`objects.secret_key_secret`（可选 `objects.session_token_secret`）；原生连接器 profile 的 `user_secret`/`password_secret` 以及其 `state`/`objects` 引用的秘密。配置文件中的名字必须与 vault 条目一致；值只在 stdio/内存中处理。

**Worker 进程环境（由部署方/服务管理器提供，非任务输入）：**

| 变量 | 用途 |
| --- | --- |
| `FLOWRA_VAULT`、`FLOWRA_VAULT_KEY_FILE` | 原生连接器读取加密 vault 与主密钥；三者（含 `FLOWRA_NATIVE_PROFILES`）均须绝对路径（`profile_paths_must_be_absolute`）；`FLOWRA_VAULT_KEY_FILE` 同时作为存储/管理主密钥的末位回退 |
| `FLOWRA_STORAGE_VAULT_KEY_FILE` | 共享存储主密钥的专用覆盖；优先级为 `storage.vault_key_file` → 本变量 → `management.vaultKeyFile` → `FLOWRA_VAULT_KEY_FILE` |
| `FLOWRA_NATIVE_PROFILES` | 0600 非秘密 profile JSON 路径，仅含 vault 条目名与端点，不含密码 |
| `FLOWRA_NATIVE_SYNC_FENCE` | **宿主注入**的托管同步栅栏令牌（`syncId/generation/attempt`）；不写入 Worker 配置、任务或镜像 |
| `FLOWRA_TRANSFER_CONFIG`、`FLOWRA_TRANSFER_MODE` | 启用直传后**宿主注入**的插件环境；不得从任务/表单传入 |

历史 Python 连接器的 `FLOWRA_SOURCE_POLICY`、`FLOWRA_SINK_POLICY`、`FLOWRA_SOURCE_PROFILES`、`FLOWRA_SINK_PROFILES` 只属于 F10–F13 开发原型，**不进入 0.2 生产部署**。Worker 宿主启动原生插件时清空并只注入白名单环境变量；不要指望自定义环境变量透传。

**轮换：**

1. 先新增/轮换到新值（`vault-rotate` 保留旧值宽限；新条目用 `vault-set`），并同步更新上游数据库/对象存储账号（MySQL `ALTER USER`、PostgreSQL `ALTER ROLE`/S3 密钥策略等）。
2. 生效范围：**管理身份令牌**在每个新连接重新加载，`vault-rotate` 宽限期内旧/新令牌都可用，`vault-finalize` 后旧令牌立即失效；**共享存储凭证与 vault 主密钥**在进程启动时读取，变更后须滚动重启对应组件；**原生连接器**在新分配/新插件进程读取 vault 与 profile，新分配生效，正在运行的调用不保证中途切换。每次轮换后用真实调用验证，未验证前保留旧条目宽限。
3. 旧值宽限结束用 `vault-finalize VAULT --key-file KEY --name NAME` 关闭；`vault-remove` 删除不再需要的条目；`vault-rekey VAULT --key-file OLD_KEY --new-key-file NEW_KEY` 重新加密（旧主密钥随后失效）。`vault-rekey` 前备份 vault 与旧主密钥，按批滚动重启所有节点并确认新 key 可读；**不要**删除旧密钥文件直到全节点核验完成。
4. `vault-export VAULT --key-file KEY --name NAME --output FILE` 只写新建 0600 文件、不覆盖；用于节点私钥/受控分发。导出物按秘密保管，不进入日志/镜像/仓库。
5. **最小权限：** 运行时数据库账号只对本集群 schema/表与必要对象前缀有读写；`migrate:true` 所需迁移权限和对象删除权限只在受控迁移/回收窗口授予，平时收回或独立账号；`pki.json`、策略与 vault 仅部署账户可写，Worker 只读。vault 为文件后端，**无 HSM/KMS/外部 Secret Manager 适配**；主密钥泄漏时用 `vault-rekey` 生成新主密钥并轮换全部密文，同时调查审计。

### 0.5 共享存储：PostgreSQL、对象存储、schema 与缓存

生产 `storage` 由所有 Coordinator 与 Worker 指向**同一集群的同一 PostgreSQL 数据库与同一对象桶/前缀**；各节点可用独立 `cache_dir`。字段完整定义见 [§5.3](#storage-fields)；生产样例见 [§0.8](#config-samples)。凭证名必须先在 vault 中创建（见 0.4）。

**生产存储拓扑与前置条件：**

- **PostgreSQL 16 元数据：** 使用唯一可写主库；可配置流复制物理备库（P09 R19 实测 `PostgreSQL 16 TLS synchronous streaming`）。主备提升、防双主、服务 IP 迁移由数据库/基础设施负责；Flowra 应用只连接当前写主，不实现数据库选主/复制管理。**禁止两个可独立写入的副本同时服务同一集群**。提升后备库前核实没有继承主库的同步等待名单，否则新主竞选会等待自身（P09 记录）。
- **MySQL 8 元数据：** 适配器支持，但**不提供主备切换/自动选主**，`coordinator_lease_ms` 与 PG 主租约不适用；不能部署多个可写主。0.2 生产参考为 PostgreSQL。
- **S3 兼容对象存储：** 生产要求 HTTPS endpoint 与 TLS 校验；私有 CA 时将 PEM 放入配置目录并在 `storage.objects.extra_ca_cert` 与插件 profile 的 `objects.extra_ca_cert` 同时指定。桶版本、多副本、跨区域、服务端加密与供应商备份由基础设施负责，**未在 Flowra 验证**。对象是内容寻址不可变数据；**不得按前缀或文件时间直接清理**，只允许通过 P10 生命周期回收；不同集群/环境使用独立桶或前缀，禁止混用。
- **数据库 TLS：** `metadata.ssl_mode:"verify_full"`；PostgreSQL 私有 CA 用 `metadata.ca_cert`（相对配置目录，文件必须存在；不配置则使用系统信任库）；MySQL 元数据还必须提供 `metadata.server_name`。`ssl_mode:"disable"` 与 `allow_insecure_http:true` 仅允许显式开发隔离夹具，生产拒绝。

**schema 迁移（当前无独立迁移 CLI）：**

1. 迁移前在维护窗口停写：暂停全部同步并等待 `paused`，停止新提交，停掉全部 Coordinator/Worker；备份共享元数据、对象版本与清单、目标表与全部 `_flowra_sink_*`/`_flowra_sink_fences`、配置/策略/信任文件/vault。旧版本二进制、夹具与恢复清单保留。
2. **仅在单个 Coordinator** 的 `storage` 配置中临时设 `"migrate": true`（其他节点保持停止或 `false`）；启动该 Coordinator 使 `flowra-store` schema 从旧版本前进到当前 **v3**（空库首次部署同样由此创建 schema）。迁移只前进、永不降级；运行中发现 schema 比运行时更新会以 `shared metadata schema is newer than this runtime` 拒绝启动。
3. 确认日志无迁移错误、schema 版本为当前版本后，将 `migrate` 改回 `false`；再启动其余 Coordinator 与 Worker。**不要**在多个节点同时保留 `migrate:true`，不要手工改 schema 版本号。若升级需要先备份再迁移，恢复时使用与 schema 匹配的备份。
4. 启动报 `shared metadata schema is behind v3; run controlled migration first` 时按上述步骤受控迁移；报 `... newer than this runtime` 时保持停写，升级到匹配运行时或恢复匹配备份，禁止降级猜测。

**主库切换（R19 实测流程）：**

1. 故障或计划切换时停止/隔离原主，防止旧主恢复后继续写入；由基础设施提升备库并迁移服务地址。确认新主可写且不存在双主。
2. 重启/启动 Coordinator 候选（或等待其重连/重新竞选）；核对 `coordinator_elected`/`process.health` 的 `leadership.role/epoch/leaseMs` 与 Worker 注册；新主重读活跃作业、保留运行 ID、按原决议恢复。P12c 的 [storage.json](evidence/p12c/storage.json) 记录：接管 13.712 秒、对账 27.735 秒、待确认决议保留、目标外部更新 1 次、12,000 行差异 0；[p09/storage-preflight.json](evidence/p09/storage-preflight.json) 复验为 10.969 秒/15.317 秒。
3. 对象存储暂不可达时，核对原检查点、位点、句柄与插件引用一致、目标无新增副作用；**保留待确认决议**，恢复对象网络与 Worker 后再按原决议追平，最后逐键对账并核对目标账本序号/外部更新次数。
4. 切换后只有一个数据库副本可写，**恢复复制冗余前无法抵御第二次存储损坏**；尽快重建备库并验证复制。切换后客户端/Studio 需切到新主的 TLS 入口与发现文件（未实现自动发现）；按原请求 ID 核对中断中的操作。
5. 禁止从落后副本强制提主、清空租约行、重置 epoch、删除待确认决议或在对象不可用时推进位点。

**对象存储故障与缓存：**

- 启动或运行报 `cannot open storage encrypted vault`、`missing or invalid storage secret`、`production object storage requires HTTPS`、`production shared metadata requires TLS verification`、`MySQL TLS requires caCert and serverName` 等，按报错修复证书/地址/vault/权限，**不得**改为明文或把密码写进配置。
- `storage.cache_dir`（默认 `storage-cache`，相对配置目录）与 `plugin-cache`/`checkpoint-cache` 只作可校验、有界（`cache_max_bytes`，默认 64 MiB，最大 16 GiB）的可重建缓存。清空缓存只触发从共享元数据/对象重建；**不要**在未确认共享副本完好时把缓存当唯一副本删除，更不要把本地目录改成权威存储。
- 对象不可用或校验失败时，提交确认/快照会被阻止或显式失败；保留决议、账本与目标状态，恢复对象服务后按原句柄/决定重试并对账。直传命中不能替代共享对象校验。

**可观测与容量：** `resources get sync <id>` 的 `lifecycle.usage/policy/warning`、`resources get snapshot <digest>` 的 `referenceCount/capacity`、监控指标/事件 `lifecycle_sweep`、`lifecycle_sweep_failed`、`lifecycle_history_failed` 用于核对；逻辑字节不含数据库索引、WAL、S3 旧版本和供应商副本，物理容量、数据库与对象配额需独立监控。详见 0.13 与 [P10](p10.md)。

### 0.6 资源隔离：cgroup v2、Job Object 与磁盘配额

Worker 的 `control.resources` 声明容量（`slots` 1–8、`capabilities` 1–8 个唯一名称、`pool`、`labels` ≤8、`cpuMillis` 1–1,000,000、`memoryMiB` 1–1,048,576），作业的 `perUnit` 必须能被实际容量满足。**调度预留必须与 OS 实际限额一致**；预留不匹配时只能拒绝或修正配置，不能只记账超配。原生插件每分配按实际 `cpuMillis`/`memoryMiB` 创建内核限制，CPU 以组实耗补充批间等待。

**Linux（生产签名原生连接器的实测平台）：**

1. 为 Worker 准备**委派的 cgroup v2 子树**（如专用 systemd 单元 `Delegate=yes`），并在委派根启用控制器：`echo "+cpu +memory +io" > <delegated-root>/cgroup.subtree_control`。遵守 cgroup v2 无内部进程约束：把 Worker 进程放入该根下的叶组（参考夹具在 `<delegated-root>/harness` 中运行并写 `cgroup.procs`），委派根本身不直接放进程，再把 `FLOWRA_CGROUP_ROOT` 指向该委派根。默认根为 `/sys/fs/cgroup`；**不要**在开发机主 cgroup 直接运行生产 Worker 或在共享根上与其他服务混跑。
2. 核对内核/cgroup 控制器可用、委派子树可创建子组、块设备可写 `io.max`。磁盘授权 `disk` 必须指向**整块设备**的 `major`/`minor` 与正值 `bytesPerSecond`（例如 `{"major":8,"minor":0,"bytesPerSecond":10485760}`）；分区号会被内核拒绝，需通过 `lsblk`/`findmnt -T <数据目录>` 与 `/sys/dev/block` 解析到整盘。实际值以生产主机为准。
3. Worker 正常取消、超时、插件崩溃或退出时以 `cgroup.kill` 清理整组；Worker 异常退出由同机最小 reaper 清理。**整机掉电/内核崩溃后的残留组治理未由 P01a 验收**，维护窗口后应检查残留 cgroup 与插件进程；不要以手工删除业务数据“清理”。
4. 缺失委派、控制器配置失败、不支持的设备或 `bytesPerSecond=0` 均拒绝启动：策略缺 `disk` 返回 `disk_quota_required`，非 Linux 或零速率返回 `isolation_unavailable`。先修复 cgroup/设备/策略，不要去掉 `disk` 或关闭严格准入。

**Windows：** 通过挂起进程加入 Job Object 再恢复实现 CPU 硬上限、内存硬上限与进程树回收；**当前 Windows 不支持 Job IO 限速**，带 `disk` 的签名策略在 Windows 被拒。0.2 的带磁盘配额生产签名原生 Worker 仅支持 Linux；Windows 可用于 Studio 浏览器、CLI、开发模式或经 P01a 验证的非磁盘宿主场景，不能宣称磁盘配额达标。详见 [P01](p01.md) 与[支持矩阵](support-matrix.md)。

### 0.7 端口、防火墙、启动顺序与客户端入口

**端口与方向（表中端口是 P12c/F14 夹具示例，不是协议默认值；生产必须选具体非零、非回环地址）：**

| 端口示例 | 监听/连接方 | 方向与用途 | 要求 |
| --- | --- | --- | --- |
| `18502/TCP` | 各 Coordinator `control.address`；Worker `control.address`/`alternates` | Worker → Coordinator 控制面 mTLS 长连接 | 仅允许 Worker 网段；最多 5 个候选端点；`server_name`/`server_id` 必须匹配 |
| `18501/TCP` | 各 Coordinator `management.address`；各 Worker 管理地址 | Studio/CLI/采集器 → 管理 API TLS | 仅信任的管理网段；TLS 1.3；Worker 管理口只用于自身运维（`process.health/reload/shutdown`） |
| `18500/TCP` | Worker 数据面 `transfer.peers.*.address` | Worker ↔ Worker 直传 mTLS | 仅数据面 peer 网段；独立数据身份；不得把数据身份加入控制 Worker 允许列表 |
| `9752/TCP`（示例） | Studio `--listen` | 浏览器/自动化 → Studio HTTPS（mTLS） | 仅用户/管理网段；具体非回环地址；不暴露公网；客户端证书受信 |
| `5432/TCP` | PostgreSQL 主/备 | 所有 Flowra 节点 → 主库；备库复制 | TLS `verify_full`；仅集群网段；主库唯一可写 |
| `9000/TCP` 或 `443/TCP` | S3 兼容对象存储 | 所有 Flowra 节点 → 对象存储 | HTTPS + CA 校验；最小权限；桶/前缀隔离 |
| `3306/TCP` | 源/目标 MySQL 8 | Worker → 远程 MySQL | 源、目标实例分离；TLS `verify_full` + CA + 主机名；仅 Worker 网段 |

**防火墙与时间：** 在主机防火墙/安全组仅开放上述必要源/目的；管理 API、控制面、数据库、对象存储、直传端口禁止暴露到不可信网络。所有节点配置可靠 NTP/时钟同步（P11 时钟后移 10 秒被标记无效并抑制延迟；时钟异常会影响延迟、租约与审计判断）。源 MySQL 与元数据存储必须分离，防止元数据 DDL/写入进入源 binlog。

**启动顺序：**

1. 启动 PostgreSQL（确认唯写主）、对象存储、源/目标 MySQL、时间同步；确认 PKI、`pki.json`、vault、主密钥、原生 profile、签名策略与 trust 文件均已就位且权限正确（私钥/主密钥 0600）。
2. （首次部署或 schema 升级）按 0.5 用单个 Coordinator 完成 `migrate` 后改回 `false`。
3. 启动 3 个 Coordinator：等待一个成为 `leader`（`coordinator_elected`），其余保持 `coordinator_standby` 且不对外监听。对**当前主**执行 `invoke process.health` 核对 `leadership.role/epoch/leaseMs` 与 `workers`；备机连接失败属预期，以进程存活与日志 `coordinator_standby` 核对，不要误判为故障。候选在竞选前会检查本地控制/管理凭证（`identity_mismatch`/`cannot open credential` 时不会推进任期）。
4. 启动 Worker：确认 `resources list node` 出现全部 Worker、`health.registered` 正常、插件摘要与资源与预期一致；配置 `alternates` 以在主节点故障时轮换候选地址。
5. 启动 Studio（生产 TLS + `--browser-identities`）、采集器与 CLI。CLI/Studio 依赖各自配置目录下的发现文件（默认 `<node_id>.management.json`）；**使用当前主节点的配置/发现文件**，主节点切换后需手工切换入口或由基础设施提供受验证的健康路由（未在本轮验证）。

**正常停止顺序：** 先暂停/排空业务（见 0.9）→ 停 Studio/采集（可选）→ 停 Worker → 停 Coordinator（主节点走 `process.shutdown` 预览/确认或 SIGTERM 主动让主；备机可直接停）。需要保留草稿、审计、幂等与任务历史时，先按 0.10 备份共享状态；不要删除共享对象/账本/决议。

<a id="config-samples"></a>

### 0.8 可执行配置样例

以下样例与仓库校验结构一致：顶层 snake_case；`control`/`storage` snake_case；`management` camelCase；`transfer` 文件 camelCase。**所有地址、主机名、摘要、秘密名与路径均为示例，必须替换为真实值**；秘密值不写入 JSON（只写 vault 条目名）。样例把生命周期与审计 `dry_run` 设为 `true`，便于按 0.13 先预演，核对备份与候选后再改为 `false`。

**Coordinator（`/etc/flowra/coord-a/coordinator.json`）：**

```json
{
  "role": "coordinator",
  "node_id": "coord-a",
  "mode": "production",
  "coordinator_lease_ms": 9000,
  "max_pending": 1024,
  "control": {
    "address": "192.0.2.11:18502",
    "ca": "pki/ca-bundle.pem",
    "certificate": "pki/nodes/coord-a.der",
    "key": "pki/nodes/coord-a.key",
    "revocations": "pki/pki.json",
    "production": true,
    "workers": {
      "worker-a": "pki/nodes/worker-a.trust.pem",
      "worker-b": "pki/nodes/worker-b.trust.pem",
      "worker-c": "pki/nodes/worker-c.trust.pem",
      "worker-d": "pki/nodes/worker-d.trust.pem"
    },
    "job_store": "jobs.sqlite",
    "plugins": "plugins"
  },
  "management": {
    "address": "192.0.2.11:18501",
    "store": "management.sqlite",
    "checkpointDir": "checkpoints",
    "discovery": "coord-a.management.json",
    "confirmationTtlMs": 60000,
    "apiWorkers": 8,
    "apiQueue": 64,
    "requestTimeoutMs": 5000,
    "syncTickMs": 120,
    "identities": {
      "admin": { "role": "admin", "tokenSecret": "admin-token" },
      "viewer": { "role": "viewer", "tokenSecret": "viewer-token" },
      "monitor": { "role": "viewer", "tokenSecret": "monitor-token" }
    },
    "tls": {
      "ca": "pki/ca-bundle.pem",
      "certificate": "pki/nodes/coord-a.der",
      "key": "pki/nodes/coord-a.key",
      "serverName": "coord-a.internal"
    },
    "vault": "vault.json",
    "vaultKeyFile": "master.key"
  },
  "storage": {
    "metadata": {
      "backend": "postgres",
      "host": "pg-primary.internal",
      "port": 5432,
      "user": "flowra",
      "database": "flowra",
      "password_secret": "metadata-password",
      "ssl_mode": "verify_full",
      "ca_cert": "tls/pg-ca.pem",
      "connect_timeout_ms": 10000
    },
    "objects": {
      "backend": "s3",
      "endpoint": "https://s3.internal:9000",
      "region": "us-east-1",
      "bucket": "flowra-prod",
      "prefix": "cluster-a",
      "access_key_secret": "objects-access",
      "secret_key_secret": "objects-secret",
      "extra_ca_cert": "tls/objects-ca.pem",
      "max_object_bytes": 67108864,
      "multipart_threshold": 8388608,
      "part_size": 8388608,
      "request_timeout_ms": 30000
    },
    "vault": "vault.json",
    "vault_key_file": "master.key",
    "cache_dir": "storage-cache",
    "cache_max_bytes": 67108864,
    "sync_checkpoint_history": 8,
    "lifecycle": {
      "max_bytes": 68719476736,
      "max_items": 65536,
      "grace_seconds": 300,
      "dry_run": true,
      "job_history": 128,
      "generation_history": 2
    },
    "audit": { "hot_events": 100, "max_events": 10000, "dry_run": true },
    "migrate": false
  }
}
```

`coord-b`/`coord-c` 复制该结构，改为各自 `node_id`、地址、证书、`discovery` 与 `cache_dir`，并指向同一数据库、桶/前缀、Worker 允许列表与密钥引用。

**Worker（`/etc/flowra/worker-a/worker.json`）：**

```json
{
  "role": "worker",
  "node_id": "worker-a",
  "mode": "production",
  "control": {
    "address": "192.0.2.11:18502",
    "server_name": "coord-a.internal",
    "server_id": "coord-a",
    "alternates": [
      { "address": "192.0.2.12:18502", "server_name": "coord-b.internal", "server_id": "coord-b" },
      { "address": "192.0.2.13:18502", "server_name": "coord-c.internal", "server_id": "coord-c" }
    ],
    "ca": "pki/ca-bundle.pem",
    "certificate": "pki/nodes/worker-a.der",
    "key": "pki/nodes/worker-a.key",
    "revocations": "pki/pki.json",
    "production": true,
    "plugins": "plugin-cache",
    "native_policy": "policy.json",
    "transfer": "transfer-a.json",
    "resources": {
      "slots": 1,
      "capabilities": ["plugin"],
      "pool": "default",
      "labels": { "zone": "a" },
      "cpuMillis": 2000,
      "memoryMiB": 1024
    }
  },
  "management": {
    "address": "192.0.2.21:18501",
    "store": "management.sqlite",
    "discovery": "worker-a.management.json",
    "identities": {
      "admin": { "role": "admin", "tokenSecret": "admin-token" },
      "viewer": { "role": "viewer", "tokenSecret": "viewer-token" }
    },
    "tls": {
      "ca": "pki/ca-bundle.pem",
      "certificate": "pki/nodes/worker-a.der",
      "key": "pki/nodes/worker-a.key",
      "serverName": "worker-a.internal"
    },
    "vault": "vault.json",
    "vaultKeyFile": "master.key"
  },
  "storage": {
    "metadata": {
      "backend": "postgres",
      "host": "pg-primary.internal",
      "port": 5432,
      "user": "flowra",
      "database": "flowra",
      "password_secret": "metadata-password",
      "ssl_mode": "verify_full",
      "ca_cert": "tls/pg-ca.pem",
      "connect_timeout_ms": 10000
    },
    "objects": {
      "backend": "s3",
      "endpoint": "https://s3.internal:9000",
      "region": "us-east-1",
      "bucket": "flowra-prod",
      "prefix": "cluster-a",
      "access_key_secret": "objects-access",
      "secret_key_secret": "objects-secret",
      "extra_ca_cert": "tls/objects-ca.pem",
      "max_object_bytes": 67108864,
      "multipart_threshold": 8388608,
      "part_size": 8388608,
      "request_timeout_ms": 30000
    },
    "vault": "vault.json",
    "vault_key_file": "master.key",
    "cache_dir": "worker-a-cache",
    "cache_max_bytes": 67108864,
    "sync_checkpoint_history": 8,
    "lifecycle": {
      "max_bytes": 68719476736,
      "max_items": 65536,
      "grace_seconds": 300,
      "dry_run": true,
      "job_history": 128,
      "generation_history": 2
    },
    "audit": { "hot_events": 100, "max_events": 10000, "dry_run": true },
    "migrate": false
  }
}
```

所有 Coordinator/Worker 的 `storage.lifecycle`、`storage.sync_checkpoint_history`、`storage.audit` 必须一致；`cache_dir` 各节点独立；只有迁移节点临时 `migrate:true`。Worker 的服务管理器需设置 `FLOWRA_CGROUP_ROOT`、`FLOWRA_VAULT`、`FLOWRA_VAULT_KEY_FILE`（绝对路径）与 `FLOWRA_NATIVE_PROFILES`（绝对路径；见下）。

**直传文件（`transfer-a.json`，路径相对 Worker 配置；内容路径相对该文件）：**

```json
{
  "node": "data-a",
  "ca": "pki/ca-bundle.pem",
  "certificate": "pki/nodes/data-a.der",
  "key": "pki/nodes/data-a.key",
  "revocations": "pki/pki.json",
  "peers": {
    "data-a": { "address": "192.0.2.21:18500", "serverName": "data-a.internal", "trust": "pki/nodes/data-a.trust.pem" },
    "data-b": { "address": "192.0.2.22:18500", "serverName": "data-b.internal", "trust": "pki/nodes/data-b.trust.pem" }
  },
  "cacheBytes": 67108864,
  "inFlightBytes": 16777216,
  "timeoutMs": 2000,
  "ttlSeconds": 300
}
```

每个 Worker 的 `node` 必须出现在 `peers` 中；只放置互信的数据面节点；数据身份 `data-*` 不进入 Coordinator 的 `control.workers`。`cacheBytes` 64 KiB–1 GiB、`inFlightBytes` 64 KiB–256 MiB、`timeoutMs` 50–30000、`ttlSeconds` 1–3600。

**签名原生策略（`policy.json` + 同目录 `policy.json.sig`、`policy.json.trust`）：**

```json
{
  "format": "flowra.native.v1",
  "dependencyLockSha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "grants": [
    {
      "artifact": {
        "id": "org.flowra.mysql.source",
        "version": "1.3.1",
        "digest": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      },
      "permission": "rust-source-v1",
      "platform": "linux-x86_64",
      "disk": { "major": 8, "minor": 0, "bytesPerSecond": 10485760 }
    },
    {
      "artifact": {
        "id": "org.flowra.mysql.sink",
        "version": "1.3.0",
        "digest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
      },
      "permission": "rust-sink-v1",
      "platform": "linux-x86_64",
      "disk": { "major": 8, "minor": 0, "bytesPerSecond": 10485760 }
    }
  ]
}
```

上例摘要/设备号是占位值：`dependencyLockSha256` 为随制品归档的 `Cargo.lock` 原始字节 SHA-256；`artifact.digest` 为真实制品摘要；`disk` 为实际整盘 `major/minor` 与限速。签名与信任文件不是 JSON：发布方在受控签名环境用 Ed25519 私钥对 `policy.json` 的**完整原始字节**签名，`policy.json.sig` 为 64 字节二进制签名；`policy.json.trust` 为 64 字节 = 32 字节原始 Ed25519 公钥 + 32 字节 `SHA-256(policy.json)`。私钥和信任锚从独立可信渠道取得并固定；**不得**从插件包读取信任锚或把签名私钥放到 Worker。`policy.json` ≤64 KiB，文件及其所在目录必须由部署账户管理、Worker 只读，Worker/插件/普通用户不可写。更换授权前先排空相关分配，再更新策略、重签并与 `.trust` 一起原子切换，逐台 Worker `reload`；换签影响文档内全部在途授权。运行中撤权可在 500 ms 轮询内终止调用，但最坏停机时间不受保证；紧急撤销后在所有 Worker 撤下/替换信任文件，并核对账本与待确认决议。

**原生连接器 profile（`/etc/flowra/profiles/connectors.json`，0600 非秘密，经 `FLOWRA_NATIVE_PROFILES` 指向）：**

```json
{
  "profiles": {
    "orders-source": {
      "mode": "production",
      "mysql": {
        "host": "mysql-source.internal",
        "port": 3306,
        "user_secret": "orders-source-user",
        "password_secret": "orders-source-password",
        "database": "orders",
        "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/tls/mysql-source-ca.pem",
        "server_name": "mysql-source.internal",
        "connect_timeout_ms": 10000
      },
      "state": {
        "backend": "postgres",
        "host": "pg-primary.internal",
        "port": 5432,
        "user_secret": "connector-state-user",
        "password_secret": "connector-state-password",
        "database": "flowra",
        "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/tls/pg-ca.pem",
        "connect_timeout_ms": 10000,
        "migrate": false
      },
      "objects": {
        "endpoint": "https://s3.internal:9000",
        "region": "us-east-1",
        "bucket": "flowra-prod",
        "prefix": "cluster-a",
        "access_key_secret": "objects-access",
        "secret_key_secret": "objects-secret",
        "allow_insecure_http": false,
        "extra_ca_cert": "/etc/flowra/tls/objects-ca.pem",
        "max_object_bytes": 1073741824,
        "multipart_threshold": 8388608,
        "part_size": 8388608,
        "request_timeout_ms": 30000
      }
    },
    "orders-sink": {
      "mode": "production",
      "mysql": {
        "host": "mysql-target.internal",
        "port": 3306,
        "user_secret": "orders-sink-user",
        "password_secret": "orders-sink-password",
        "database": "orders",
        "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/tls/mysql-target-ca.pem",
        "server_name": "mysql-target.internal",
        "connect_timeout_ms": 10000
      },
      "state": {
        "backend": "postgres",
        "host": "pg-primary.internal",
        "port": 5432,
        "user_secret": "connector-state-user",
        "password_secret": "connector-state-password",
        "database": "flowra",
        "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/tls/pg-ca.pem",
        "connect_timeout_ms": 10000,
        "migrate": false
      },
      "objects": {
        "endpoint": "https://s3.internal:9000",
        "region": "us-east-1",
        "bucket": "flowra-prod",
        "prefix": "cluster-a",
        "access_key_secret": "objects-access",
        "secret_key_secret": "objects-secret",
        "allow_insecure_http": false,
        "extra_ca_cert": "/etc/flowra/tls/objects-ca.pem",
        "max_object_bytes": 1073741824,
        "multipart_threshold": 8388608,
        "part_size": 8388608,
        "request_timeout_ms": 30000
      }
    }
  }
}
```

profile 文件只含 vault 条目名与端点，不含秘密值；`mode:"production"` 强制 MySQL/状态库 TLS 校验与非回环主机；源 MySQL 与元数据存储必须为不同实例。`orders-source`/`orders-sink` 为示例名称，需在 `syncs.save` 的 `source.config.profile`/`target.config.profile` 中引用，并把对应摘要的原生插件安装/授权到目标 Worker。旧 F10–F13 Python 插件与 `FLOWRA_SOURCE_POLICY`/`FLOWRA_SINK_POLICY` 不允许进入生产。

**Studio：** 命令与浏览器绑定文件见 [0.3](#studio-identity)。**原生连接器安装：** 将 `flowra-mysql-source`/`flowra-mysql-sink` release 二进制分别改名 `plugin.bin`，与 `connectors/mysql-source-rust`/`connectors/mysql-sink-rust` 的 `plugin.toml`、`schema.json` 组成独立目录，经 `plugins.install` 安装并核对 `resources get plugin <id>@<version>` 的版本与 SHA-256；为产物单独核算摘要并在签名策略中授权，禁止覆盖历史版本或提交二进制。

### 0.9 排空、停止、升级与回滚

**排空（维护窗口）：** 当前没有 Worker 级 `cordon`/`drain` 管理命令，也没有 Coordinator“排空”总开关。排空通过业务操作与观测完成：

1. 停止新提交与新同步创建/启动；对需要维护的同步调用 `syncs.pause`（组父项会传播到成员），等待 `status` 变为 `paused` 且 `progress.checkpoint.pendingOutput=false`。若成员失败且存在待确认输出，先按原决议修复/重试，不要把它当作已排空。

   ```bash
   flowra --config /etc/flowra/coord-a/coordinator.json invoke syncs.pause \
     --request-id pause-orders-1 --json <<< '{"syncId":"orders"}'
   flowra --config /etc/flowra/coord-a/coordinator.json resources get sync orders --json
   ```

2. 核对目标 Worker 的 `resources list node`（Worker 自读）中 `execution.free/reserved/capacity` 与 `tasks`，确认在途任务已结束或按既有规则取消；`resources get sync` 的成员 `activeJobId` 与 `resources get job <id>` 确认无运行作业。不要以“页面已显示暂停”替代无在途批次/无待确认输出。
3. 停止相关 Worker 前再核对一次共享作业、检查点与待确认输出；确认无未完成分配、无待确认输出与外部在途写入后进行（正常停止见 0.7）。被维护的 Worker 如有固定 Worker 同步，暂停后不会自动迁往其他节点；多表动态放置任务可在约束内重调度，但须先确认无待确认输出。
4. 停 Coordinator 主节点前，所有 Coordinator/Worker 升级、配置或策略变更应已完成可回退准备；备机逐个重启，观察 `coordinator_standby`，不要同时停掉全部候选。

**正常停止：** 优先用 `process.shutdown` 预览/确认（管理员；默认确认 TTL 60 秒），或向进程发送 SIGTERM。`--dry-run` 先取得一次性令牌，再用同一身份/输入执行：

```bash
flowra --config /etc/flowra/coord-a/coordinator.json invoke process.shutdown \
  --dry-run --json <<< '{}'
flowra --config /etc/flowra/coord-a/coordinator.json invoke process.shutdown \
  --request-id shutdown-coord-a-1 --confirm '<TOKEN>' --json <<< '{}'
```

主节点正常结束管理与调度后主动释放租约；备机继续待命。Worker 正常停止释放其槽位与会话；阻塞中的本机原生进程由宿主清理（Linux `cgroup.kill`/reaper；Windows Job Object）。需要保留数据时按 0.10 备份；**不得**在停止前删除/覆盖共享对象、账本、决议、审计或租约表。

**升级原则：** 升级前冻结候选二进制与插件制品（记录 SHA-256），备份共享元数据、对象版本/清单、目标表与账本、配置、策略、信任文件、撤销表与密钥材料，保留旧版本二进制、旧插件、旧策略与回退步骤。**跨协议升级不得混跑**：`PLUGIN_PROTOCOL` v6→v7→v8 这类变更（P06b/P06d/P06e）会以 `incompatible_version` 拒绝握手；需暂停同步、排空、停全部旧组件，再启动同版本新组件。`pki-rotate`、vault、schema 与插件升级另有各自顺序（见 0.2/0.4/0.5/0.8）。

**滚动升级（仅适用于控制协议/共享记录兼容的构建，且均已支持 PG 主租约与栅栏）：**

1. 暂停并排空全部同步/活动作业，核对无待确认输出；记录当前 `leader_epoch`、活跃作业与账本序号。
2. 升级两个备用 Coordinator：逐台替换二进制/配置并启动，等待 `coordinator_standby`；核对原主任期、Worker 在线数与业务无变化。不得把不同 `server_id`/证书/节点 ID 混用。
3. 让主：向当前主发送 SIGTERM 或走 `process.shutdown` 预览/确认；等待新主 `coordinator_elected` 且 epoch 递增、全部 Worker 重新注册。旧主退出后再以新版本启动为备机，核对待命。
4. 逐台升级 Worker：暂停其上的固定 Worker 同步并排空 → 停 Worker → 替换二进制/配置（按需安装新插件并更新签名策略）→ 启动 → 核对 `health.registered`、`resources.plugins` 摘要、资源/标签与 `transfer` 指标 → 再升级下一台。Worker 重启会获得新会话；旧分配/旧代次由栅栏拒绝。
5. 恢复前先核对：全部节点版本/摘要、插件摘要与策略、schema 版本、只有一个主节点（其他候选待命）、无 `pendingOutput`、无旧进程；先恢复一个同步并逐键核对，再分批恢复全部。保留旧二进制、旧插件、旧策略与升级前备份至少一个观察窗口。

**插件/连接器升级：** 新版本以新 `id@version` 安装（不可覆盖旧摘要）；为新产物核算摘要、签名并授权（可在同一策略中同时保留旧+新授权）；分发 `policy.json`+`.sig`+`.trust` 并 `reload` Worker；新任务使用新版本，已发布任务继续固定旧摘要运行。旧版本与旧授权保留到不再有固定旧版本的任务；回退时先暂停新任务、确认无待确认输出，恢复旧策略/旧插件并按原决议处理。升级到 `1.3.1`/`1.3.0` 前核对目标库账本/栅栏保留要求；不得删除旧账本或覆盖历史版本。

**升级后核对：** `resources list node` 全部在线且插件摘要正确；`security.status`/`process.health` 显示生产/TLS/vault/主节点角色；`capabilities` 符合候选操作数；一个只读健康检查、一个有界预览或单表小数据同步成功；检查点、账本、审计与直传指标符合预期；待确认输出为零或按原决议处理。未执行这些核对不得宣告升级成功。

**回滚决策树：**

| 情形 | 允许动作 | 禁止 |
| --- | --- | --- |
| 升级前失败或尚未写入新版共享记录/新 schema | 停新进程；恢复旧二进制、旧配置/策略/信任文件与兼容备份；保留原决议与账本 | 清空存储“重来”；用旧主并行写；关闭 TLS/签名 |
| 已写入新版共享记录/schema，且有兼容旧版本 | 排空/停写并隔离写者，保留共享状态与目标账本；按旧版本要求回退二进制/插件；核对无待确认输出；必要时恢复升级前一致备份 | 直接降级二进制读新 schema（`schema newer`）；删运行记录/账本/栅栏；让旧版重放已提交批次 |
| 没有可验证的兼容旧版 | **保持停写**；保留决议、账本、对象、审计与现场；修复后重启或按 P11 恢复流程从匹配备份重建 | 用原型/Python/本地存储/明文/回环回退；手工改 schema/位点/账本；删除审计 |
| 仅需回退插件/策略 | 暂停相关任务、排空；恢复旧制品与旧签名授权并 `reload`；核对旧任务固定摘要与待确认输出 | 覆盖旧版本摘要；在运行中任务上强制换包；撤下全部授权造成在途失败 |
| 证书/令牌轮换失败 | 保留旧/新信任宽限与旧令牌宽限；修复文件或重新签发；新连接验证后 finalize/retire | 关闭校验、跳过吊销、删除 CA/主密钥备份 |

**0.2 兼容基线（以冻结候选为准）：**

| 契约 | 0.2 候选值 | 升级/回退说明 |
| --- | --- | --- |
| 控制面插件协议 | v8（`PLUGIN_PROTOCOL=8`，P06e/P12c） | v7 与 v8 不可混用；握手 `incompatible_version`。工作树 v9 属 F15–F20 开发，不属 0.2，不得据此升级 0.2 生产 |
| 共享元数据 schema | `flowra-store` v3 | `migrate:true` 只前进不降级；运行遇到更新 schema 拒绝启动 |
| 本地管理库/检查点库 schema | 管理 SQLite v4；本地检查点库 v1 | 生产权威在共享后端；本地文件只是开发兼容/可重建缓存；不得把旧本地库迁回生产权威 |
| 检查点格式/状态编码 | `flowra-checkpoint@1` / `flowra-state@1` | 旧代次写被 `stale_generation` 拒绝；不手工编辑快照/决议 |
| 目标账本/栅栏 | `_flowra_sink_state`、`_flowra_sink_batches`、`_flowra_sink_schema`、`_flowra_sink_fences` | 保留当前头与栅栏；只能经原决议重试/校准处理；不删除 |
| 插件制品 | 源 1.3.1 / 目标 1.3.0（`id@version@digest` 固定） | 已发布任务保留旧版本；不能静默替换/覆盖摘要；旧版本与旧授权保留至无任务引用 |
| 签名策略 | `flowra.native.v1` + Ed25519 `.sig`/`.trust` | 换签影响整份文档；回退需保留旧签名文档与授权且仍满足生产校验 |
| PKI/撤销 | 文件后端节点证书、`pki.json` | CA/叶轮换保留宽限；撤销表同步到所有节点；不降级明文 |

滚动升级仅在同时支持 PG 主租约与写入栅栏的构建间验证（P09 `ee1d1dc` 与后续构建；3 Coordinator + 4 Worker、稳定后让主、旧主退出）。**`5f8f1ae` 等无选主基线不可与新主并行**，只能停机切换。跨任意旧版本、跨大版本、数据库 schema 升降级与 F20 保存点迁移未验证，不在 0.2 承诺内。

### 0.10 备份与恢复演练

**当前没有内置生产备份工具或一键恢复 CLI。** 生产备份/恢复由值班方按本节使用 PostgreSQL、对象存储与 MySQL 的原生备份能力执行；仓库的 [P02b 共享存储夹具](p02b.md) 与 [P11 恢复脚本](../scripts/p11_restore.py) 只用于一次性隔离演练，不读取生产归档，不能直接当作生产工具运行。RPO/RTO 是夹具实测值，**不是生产 SLA**。

**已验证的范围（P11/P12c）：** 同镜像一次性 Docker 夹具，PostgreSQL 16、RustFS、目标 MySQL 8 三套数据卷在停写窗口后从备份重建，源、密钥库与配置存续；恢复用时 [p12c/restore.json](evidence/p12c/restore.json) **23.63 秒**（P11 复跑 [ops-recheck.json](evidence/p11/ops-recheck.json) 23.922 秒），已确认批次损失 0（RPO 0），12,000 行逐键差异 0，恢复后新增写入 1 笔对账成功；损坏备份副本被拒绝；首条审计事件一致；监控停机期间写入仍追平；日志缺口停写。**未验证**：跨大版本物理恢复、异地副本、托管服务、在线一致切点、整机全损、密钥丢失、跨区域恢复；72 小时未执行。

**备份步骤（维护窗口）：**

1. 暂停新任务并排空：等待所有同步 `paused`，确认无在途批次；停掉全部 Coordinator/Worker（含备用候选）；隔离写者与物理 GC，确保其他客户端不能写目标与元数据；保留覆盖停机和恢复期的源 binlog。**存在未决提交时保全现场并先按原决议完成**，不得用冷备猜测切点。
2. 在同一停写窗口保存：完整 PostgreSQL 数据与 WAL（或组织批准的物理/逻辑一致备份）、对象存储版本及元数据、目标表与全部 `_flowra_sink_*`/`_flowra_sink_fences`；另存节点配置、签名策略、原制品、镜像摘要、PKI/撤销表、vault 与主密钥、恢复所需授权。记录目标键值核对、对象清单、源实例与位点、检查点清单与各摘要，**清单独立保护**。按服务商支持方式做快照；**严禁**在运行时直接复制活动数据目录。
3. 备份轮换：每次升级前及按恢复目标间隔创建独立代次，至少保留最近两个已复验切点，异地保管并按权限/保留期管理；vault 与解密材料使用独立备份与访问控制。数据库/对象存储的版本清理不得删除仍需恢复的对象或归档。

**恢复步骤（隔离空环境）：**

1. 校验清单、版本与每份摘要；缺失或不符时拒绝启动，保留原副本并核对上一代。
2. 恢复同版本 PostgreSQL、对象存储（含版本/元数据）与目标 MySQL；恢复同版本配置、策略、原制品、PKI/撤销表、vault 与主密钥。**仅启动一个候选**，确认有效 leader 后再加入备机与空缓存 Worker；Worker 本地 `plugin-cache`/`storage-cache`/`checkpoint-cache` 可清空重建。
3. 核对对象可读性、源位点连续性、插件固定版本/摘要、外部目标账本、检查点清单与 `pendingOutput`；先按原决议处理待确认输出，再从确认位点恢复；**禁止覆盖/回滚已提交外部写入**。核对目标全部列、多余行与外部提交次数。
4. 逐步恢复任务并逐键核对；源/目标与审计对账通过前不开放写入，原环境保持隔离。恢复报告与告警时间线留档，重新演练备份轮换。已恢复写入后**禁止直接切回落后副本**。

**恢复后值班核对清单：** 单 leader、epoch/租约正确；Worker 全部注册且插件摘要正确；无旧代次/旧分配残留；源位点、账本序号与已应用头一致；`pendingOutput`、检查点决议与目标外部更新次数一致；审计首条与归档连续；对象/摘要与清单一致；监控/告警已恢复；备份已重新轮换；异常已记录。

### 0.11 监控、告警与审计

**采集部署（P11 已验证形态）：**

1. 为采集器配置**独立 viewer 身份**（如 `monitor`）及独立 vault 凭证，只允许访问该身份可读的最小配置；不要把 admin 密钥库交给采集进程。管理 API 校验服务端证书与名称，不允许降级。
2. 在采集端按节点设置 `FLOWRA_CONFIG`、`FLOWRA_IDENTITY`，指定仅该服务可写的 Node Exporter textfile 目录；每 15 秒运行一次 `ops/collect.sh`（外层定时服务限制并发为 1、设置超时并轮转输出）。每个节点独立文件；主服务地址只指向当前主（备机未持租不监听）；替换主节点时沿用同一文件名；每个节点只采集一次公共序列，超过 16 个同步成员拆成不同抓取标签的采集目标。
3. 采集脚本调用 `flowra invoke process.observe`：输入 `{}` 读节点指标，`{"syncIds":["orders.t0"]}` 读取最多 16 个互异同步（群组先 `resources get sync GROUP` 取成员）；采样响应含 `live`、`ready`、`nodeId`、`sampledAtMs`、`prometheus`、`traces`；只输出限定字段，不导出连接配置、错误正文或行数据。采样会产生审计事件（R24），按 0.13/审计容量规划频率。
4. Prometheus 加载 [ops/flowra.rules.yml](../ops/flowra.rules.yml)（当前 15 条告警 + 4 条记录规则）与 [ops/flowra.rules.test.yml](../ops/flowra.rules.test.yml)；抓取作业名 `flowra`，每个集群独立 `cluster` 标签；导入 [ops/flowra.dashboard.json](../ops/flowra.dashboard.json)（16 面板、28 表达式）并绑定 Prometheus 数据源。**仓库未提供 Alertmanager 路由/值班配置，未实装 Grafana 自动开通**；需按组织接入并验证通知到达。
5. `live` 反映当前健康请求，Worker `ready` 还要求注册有效；Coordinator 要求至少一个 Worker、控制器运行、最近任务扫描成功且最近一轮在 15 秒内。`live/ready` 只用于观测与引流，**不是写入授权或自动提升依据**。

```bash
printf '%s\n' '{"syncIds":["orders.t0"]}' | flowra --config /etc/flowra/coord-a/coordinator.json invoke process.observe --json
bash ops/collect.sh "$TEXTFILE_DIR/leader.prom" orders.t0
(cd ops && promtool check rules flowra.rules.yml && promtool test rules flowra.rules.test.yml)
```

**告警处置入口（当前规则名）：**

| 告警 | 先查 | 处置要点 |
| --- | --- | --- |
| `FlowraScrapeLost`、`FlowraNotReady` | 采集器/Node Exporter textfile 权限与时间戳、主节点切换、`process.observe`、DB 租约/控制器/Worker | 恢复采集/主入口；采样超过 60 秒或 `ready=0` 先停向该端点引流；不得把读数当写权 |
| `FlowraSyncFailed`、`FlowraLogGap`、`FlowraPollStalled` | `syncs.diagnose`、`progress.lastError`、`lastValid`、`SourceBacklog`、Worker/源连接 | 停写；日志缺口找回连续日志或走校准；不要跳过位点；见排障 §11.6 |
| `FlowraCapacity`、`FlowraResources`、`FlowraAuditCapacity` | `lifecycle.usage/warning`、暂存配额、对象存储余量/删除权限、`flowra_audit_*` 容量 | 先停写并核对扩容/回收、配额与删除权限，不删账本/对象；配额恢复后按原位点重试；审计容量到上限会拒新请求（含监测），需提前扩容 |
| `FlowraCommitFailed`、`FlowraPendingChanges` | 检查点决议/待确认输出、目标锁/事务、计费字段；`progress.checkpoint.pendingOutput` | 保留原决议，按原决议重试；禁止校准绕过；核对目标外部副作用 |
| `FlowraSourceBacklog`、`FlowraBackpressure` | 源日志位点差/轮询年龄、Worker 在途/缓存/背压、目标锁与提交耗时、网络 | 先查瓶颈与配额；恢复后追平；持续失败按 §11.10 |
| `FlowraClock`、`FlowraLeadershipChange`、`FlowraManagementPressure` | NTP/节点时间、`process.health` 的 `leadership`/`server.api`、PG 租约与扫描耗时、管理队列 | 时钟异常使延迟为空并抑制；主变更核对 epoch/Worker/待确认输出与数据库复制；管理超时按 P08 值查压力，不能放宽安全边界 |

**审计（P11b/P12b）：** 在**所有共享存储节点**的 `storage` 下配置相同 `audit`：`{"hot_events":100,"max_events":10000,"dry_run":true}` 为演练示例数值（`hot_events≥100`、`max_events-hot_events≥100`）；省略则保持旧行为、不启用限额/归档。按最大采集频率与保留期预留容量（`max_events` 含已归档事件）。`dry_run:true` 仍执行容量限制，只暂停归档迁移；先备份元数据/对象/目标账本，核对 `flowra_audit_*` 容量与审计条目，确认后各节点统一将 `dry_run` 改为 `false` 并滚动重启。到 80% 或热记录超预算触发 `FlowraAuditCapacity`；到上限拒绝新请求（含监测）`audit_capacity_exhausted`，**必须在到限前扩容**；禁止重置序号。最近 24 小时有未确认请求的区段暂缓迁移；`audit_result_unknown` 保留，核对操作状态与外部结果后再决定重试；归档对象缺失/索引损坏时读取失败，需从一致备份恢复并核对最早事件、跨段游标与目标账本。审计记录读取（`events list`/详情）在 TLS 管理入口需 admin；`process.observe` 的归档后只读沿用原权限与游标。详见 [P12b](p12b.md) §R24。

### 0.12 恢复语义与安全停写

**分层栅栏与不变量：**

- **Coordinator 租约/epoch：** PostgreSQL 运行时表专属行、数据库时钟过期、条件续租/让主；未当选连接不能修改 `dispatch.*`/`checkpoint.*`/`management.sync`；失租或续租结果不明即退出，由进程管理器重启后重读共享状态。跨主接管与在途事务按行锁串行化。
- **Worker 分配/同步代次：** Worker 调用前核对调度分配（Worker、会话、分配代次）与同步记录/待确认决议；旧分配 `stale_assignment`/`stale_sync_assignment`，失租 `assignment_expired`；失联后由调度重分配，旧 Worker 的结果不会写回。
- **目标事务栅栏：** 目标插件在 MySQL 事务内以 `_flowra_sink_fences` 单调抢占并锁定复核宿主注入的 `(generation, attempt)` 与 `syncId`；旧代次/旧尝试 `stale_generation`、其他同步 ID `sink_fence_owner_mismatch`，零写入。批次数据、`_flowra_sink_*` 账本、结构历史、栅栏与裁剪同事务提交。
- **原生授权撤销：** 严格模式运行中每 500 ms 复查策略/信任文件；加载失败或授权变化 `native_authorization_revoked`，由宿主终止本次调用；待确认决议保留，按原决议恢复。

**故障时的通用动作：** 先停止推进与新的写入（暂停/停写），保留父句柄、最后提交位点、目标账本、栅栏、检查点决议、共享对象与审计；按原决议重试、找回连续日志或走授权校准；在共享状态恢复后逐键对账。已决定提交的批次只按原决议完成，**绝不回滚已提交外部写入**；未确认输出在 `outputs_pending` 时禁止校准。详细症状处置见[排障手册](troubleshooting.md#prod-troubleshooting)。

**红线（禁止操作）：** 不删除或手改 `_flowra_sink_*` 账本、`_flowra_sink_fences`、检查点决议/清单/快照、共享对象、租约行、审计记录；不清空 `sync_checkpoint_history` 或生命周期索引；不跳过日志缺口、不推进位点、不换同步 ID 抢占旧目标、不重复提交“未知结果”的写入；不通过关闭 TLS/身份/签名/磁盘配额、回退 Python、回环、本地 SQLite/目录来“恢复”；不把双写主或落后副本当恢复方案。应用栅栏不能限制绕开 API 的 DBA 写入，数据库侧变更需走变更审计与停写流程。

### 0.13 容量、保留与清理

**统一步调：** 所有 Coordinator 与 Worker 使用相同 `storage.lifecycle`、`storage.sync_checkpoint_history` 与 `storage.audit`（仅 `cache_dir` 独立）；滚动更新期间以最后写入者报告的上限为准，替换前核对全部节点限额一致。上线前按 P10：先设置 `lifecycle.dry_run:true` 与 `audit.dry_run:true` 观察用量/候选，完成备份与候选核对后再切为 `false`；暂停物理 GC 时将所有候选切回预演并重载，紧急时先撤回专用命名空间的删除授权并停派。

| 配置 | 0.2 默认/范围 | 生产用法 |
| --- | --- | --- |
| `storage.lifecycle.max_bytes` | 默认 64 GiB；1 B–2⁵⁰ | 每个同步成员共享一份限额，计入暂存块、范围计划和句柄（含未结束上传与待删项）；共享算子快照另用全库一份同值限额，按唯一内容计量 |
| `storage.lifecycle.max_items` | 默认 65,536；1–10,000,000 | 按预算与峰值项数设定；配额拒绝时位点不动、告警并可按原位点恢复 |
| `storage.lifecycle.grace_seconds` | 默认 300；1–2,592,000 | 必须覆盖最长上传、重试、节点时钟偏差和备份窗口 |
| `storage.lifecycle.job_history` | 默认 128；32–10,000 | 每个成员保留最近终态作业数；额外保护当前作业及范围子作业 |
| `storage.lifecycle.generation_history` | 默认 2；1–16 | 保留最近代次（含当前）；仅在后继代次输出已确认后归档旧已提交运行与水位 |
| `storage.sync_checkpoint_history` | 默认 8；2–16 | 每次运行最近检查点数；连续中止额外保留最后已提交恢复点；不裁剪待确认/未提交 |
| `storage.objects.max_object_bytes` 等 | 默认 64 MiB；`multipart_threshold`、`part_size` 5 MiB 起 | 按大事务/大快照调整并保持所有节点与插件 profile 一致；对象上限与分段参数影响内存/请求超时，需压测 |
| 目标 `ledger_retention_batches` | 托管任务未指定或 0 → 默认保留 128 批；正数按配置 | 在 `syncs.save` 目标配置或动态表单中设置；保留窗口必须覆盖故障恢复所需最旧父句柄；保留当前头与栅栏；裁剪只覆盖目标批次账本/审计，不是完整生命周期 GC |
| `storage.cache_max_bytes` | 默认 64 MiB；1 B–16 GiB | 本地缓存上限，按节点磁盘预算设置；缓存可重建、非权威 |
| `storage.audit.hot_events` / `max_events` | `hot_events≥100`、`max_events-hot_events≥100` | 按采集频率与保留期预留；到 80% 告警，到上限拒绝请求；不得重置序号 |

**容量预算：** 预留完整基线、切换窗口新旧两代、最大事务、宽限期间峰值与一次失败重试。**逻辑字节不含**数据库索引、WAL、S3 旧版本与供应商副本；物理存储仍需独立监控、配额与版本保留策略。源库 binlog 保留期由 DBA 保证，Flowra 只回收已复制到共享存储的区块。备份独立代次至少保留最近两个已复验切点并异地保管（见 0.10）。

**回收与配额处置：** `resources get sync <id>` 看 `lifecycle.usage/policy/warning`；`resources get snapshot <digest>` 看 `referenceCount/capacity`；监控 `lifecycle_sweep`、`lifecycle_sweep_failed`、`lifecycle_history_failed` 的持续失败与用量趋势。`staging_quota_exceeded`/`snapshot_quota_exceeded` 时核对已确认头/待确认状态、存储余量、删除权限与未结束上传，等待回收或扩容后从原位点重试；`snapshot_lock_timeout` 查看旧读会话与长事务，释放后重试并逐键核对。禁止清账本、直接删除共享对象或跳过缺口。**P10 只验证 600 秒窗口有界；72 小时长期增长、物理容量饱和与跨区域容量未验证。**

### 0.14 生产上线前核对清单（未勾选）

以下为上线/验收核对项，**全部通过且取得独立发布授权前不得宣称生产就绪**；当前 F14 仅通过自评。

- [ ] 候选二进制/插件制品摘要已记录，且与部署实例对应；版本/协议/schema 与 0.2 兼容表一致；P12c 清单与冻结候选的绑定缺口已按 [F14 §6](f14.md#6-验收结论欠缺项与收口步骤) 处理。
- [ ] 非回环、`mode:"production"`、TLS/mTLS、管理 TLS、Studio 浏览器 mTLS + `--browser-identities` 全部生效，错误 CA/名称/身份/过期/吊销负例已复核。
- [ ] PKI 签发/轮换/吊销、`pki.json` 分发、vault 初始化/轮换/备份、主密钥离线保管与恢复步骤演练；无秘密进入配置/日志/仓库。
- [ ] 共享 `storage`、PostgreSQL 唯一写主/备库提升流程、S3 兼容对象存储（HTTPS、私有 CA、桶/前缀隔离）与缓存重建已核对；`lifecycle`/`audit`/`sync_checkpoint_history` 在所有节点一致。
- [ ] Linux 委派 cgroup v2、整盘设备 `io.max`、CPU/内存/Job Object/Windows 拒绝行为符合预期；调度 `resources` 与 `perUnit` 匹配。
- [ ] 签名策略 `.sig`/`.trust`、依赖锁摘要、制品摘要、平台与 `disk` 授权正确；`reload`、运行中撤权、`disk_quota_required`/`isolation_unavailable` 负例已核对。
- [ ] 监控采集（独立 monitor 身份）、Prometheus 规则/仪表盘、`FlowraCapacity` 外部通知、审计容量与归档演练；值班路由与升级流程已落到组织运行体系（仓库外）。
- [ ] 备份/恢复演练在隔离环境完成并记录 RPO/RTO、清单/摘要、审计首条、逐键对账；明确未验证范围；备份轮换与异地保管就绪。
- [ ] 升级/回退演练：备用先升、让主、Worker 逐台、插件固定摘要、旧版兼容边界与回滚决策已演练；跨协议升级不混跑。
- [ ] P01b 1.424×/P99 84.3%、P08 +17.086%、F24 72 小时未执行、F15–F23 不属 0.2、Windows 无磁盘限速等限制已按[支持矩阵](support-matrix.md)随评审/发布披露；没有把未验证项写成已验证。
- [ ] 独立用户验收完成（非实现者、冻结候选、最终运行手册、环境/步骤/结果/问题/结论）；F14 验收与发布授权分别记录。

<a id="local-dev"></a>

## 1. 本地开发模式：已验证环境与前置条件

| 项目 | 要求 / 0.1 实测 |
| --- | --- |
| 操作系统 | Windows x64（Windows 11 10.0.26300 本地验收）；Ubuntu 24.04（Studio CI）。控制与数据通道限定 IPv4 回环 |
| Rust | stable 1.98.0，`edition = "2024"`；使用仓库 `Cargo.lock` 的 `--locked` 构建 |
| 构建工具 | C/C++ 编译工具链与 CMake（`aws-lc-rs` 需要）；从源码重建示例插件另需 `wasm32-unknown-unknown` 目标与 Python 3；仓库已提交 `examples/plugins/*/plugin.wasm`，日常部署无需重建 |
| Node.js | 仅浏览器 E2E 需要；本地验收为 Node 24.22.0、Playwright 1.60.0 Chromium；CI 使用 Node 22 |
| 网络 | 本机回环 TCP 端口；生成的开发证书有效期为一天。不需要外网、数据库、账号或外部凭证 |
| 磁盘 | 构建目录 `target/`（数 GB）以及运行目录 `run/cluster/`；运行数据为本地 SQLite 与插件文件 |

同一台主机只运行本手册描述的开发集群；不要复用生产数据、真实账号或真实连接串。运行的配置、证书、令牌和 SQLite 文件不要提交到版本库。

## 2. 组件与拓扑

```text
浏览器 ──HTTP 127.0.0.1:9752──▶ flowra-studio（只代理 /api/v1/*）
                                      │ 回环管理 API（令牌只在代理进程内）
                                      ▼
flowra CLI ──回环管理 API──▶ flowra-coordinator ──TLS 1.3 控制长连接──▶ flowra-worker × N
   │                              │ jobs.sqlite / management.sqlite / plugins/（本地共享目录）
   └──回环管理 API──▶ 各 Worker（可读自身 execution、reload、shutdown 等）

Worker A ⇄ Worker B：独立的有界数据通道（F04 合成记录直传），业务记录不经过 Coordinator。
```

| 可执行文件 | 角色与职责 | 监听 / 连接 | 持久化与共享 |
| --- | --- | --- | --- |
| `flowra-coordinator` | 唯一调度器；排队、分配、资源预留、幂等操作、目录与审计 | `control.address` 为 Worker 接入监听；`management.address` 为回环管理监听 | `control.job_store` → `jobs.sqlite`；`management.store` → `management.sqlite`；`control.plugins` → 共享插件目录 |
| `flowra-worker` | 在不少于一个独立进程中执行 probe、exchange、插件作业 | 主动连接 `control.address`；`management.address` 读取自身状态 | 与 Coordinator 指向同一个 `control.plugins` 目录；不写 `jobs.sqlite` |
| `flowra-studio` | 嵌入式 Studio 页面与同源 HTTP(S) 代理；不执行插件、不直接改库 | 开发显式 `--development` 回环，默认 `127.0.0.1:9752`；非开发须 `--listen` 非回环+TLS | 读取 Coordinator 配置中的 `management` TLS、令牌/vault 与发现文件；草稿由管理 API 保存在 `management.sqlite` |
| `flowra` | 非交互 JSON CLI；能力发现、读取、`invoke`、校验/提交、运行状态与取消 | 依 `--config` 找对应进程的 `management` 发现文件 | 不保存业务数据；幂等、操作记录与审计由目标进程保存 |

只有 Coordinator 可以被多个 Worker 与控制台访问；Studio 和 CLI 都依赖同一套管理 API 与权限模型。**没有 Worker 时作业只能等待，不会在 Coordinator 内执行。**

## 3. 从空环境初始化

以下以仓库位于 `D:\flowra`（Windows）为例；Linux/macOS 将可执行文件后缀和路径分隔符换为对应形式。

### 3.1 构建

```powershell
Set-Location D:\flowra
$env:CARGO_BUILD_JOBS = "1"   # 内存有限的机器可限制并行度；不是必需
cargo build --locked --workspace --bins --examples
```

生成的二进制在 `target\debug\`：`flowra-coordinator.exe`、`flowra-worker.exe`、`flowra-studio.exe`、`flowra.exe`；初始化示例在 `target\debug\examples\dev_cluster.exe`。Linux/macOS 无 `.exe`。

验证构建：

```powershell
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

### 3.2 生成隔离的开发凭据与配置

```powershell
D:\flowra\target\debug\examples\dev_cluster.exe
```

在**当前工作目录**下生成 `run/cluster/`（不覆盖已有目录，已存在时失败退出）。不要把该目录生成在已有生产或验收现场上。内容如下：

| 文件 | 用途 |
| --- | --- |
| `coordinator.json`、`worker-a.json`、`worker-b.json` | 三个进程的配置；`worker-a`/`worker-b` 的节点 ID、标签、槽位与直传对端各不相同 |
| `pki/`、`ca.der`、`*.der`、`*.key`、`*.trust.pem` | 一天有效的开发 CA、带节点身份 SAN 的证书/私钥与 trust bundle；兼容副本供旧开发配置使用。私钥 0600，只用于本地开发 |
| `admin.token`、`viewer.token` | 32 字节随机的管理身份令牌（只写进对应进程可读的配置引用，不进入页面或日志） |
| `plugins/` | 共享插件目录（启动时不存在则创建；安装后放入内容寻址产物） |
| 运行时生成：`coordinator.management.json`、`worker-a.management.json`、`worker-b.management.json` | 各进程实际管理地址、角色与 PID；不含令牌 |
| 运行时生成：`jobs.sqlite`、`management.sqlite` | 作业与调度账本；管理请求幂等、操作、审计、草稿与确认 |

若需放在其他运行目录，从该目录执行同一 `dev_cluster` 可执行文件即可；后续把 `--config` 指向其真实路径。生成器使用固定控制端口 `127.0.0.1:9751`。端口被占用或要从零重建时：

1. 停止该目录的全部进程并做好需要保留的备份。
2. 将旧 `run/cluster` 移走（不要在有活动进程时删除）；在空闲端口上重新生成，或复制一套新目录后把三个配置的 `control.address` 统一改成同一空闲回环端口。
3. 不同集群不要共用令牌、证书、节点 ID、数据库或插件目录。

也可在仓库根直接运行 `cargo run --locked --example dev_cluster`，结果同样是仓库根的 `run/cluster`。`dev_cluster` 只用于本地开发并显式写入 `mode:"development"`；跨主机 PKI、加密 vault、证书签发/轮换/吊销见 [P03](p03.md)，认证助手例如 `flowra security pki-issue/rotate/revoke`。

## 4. 启动、验证与停止

### 4.1 启动顺序

在仓库根目录（与生成的 `run/cluster` 对应）打开独立终端：

```powershell
# 终端 1：Coordinator（必须最先启动；--console 从标准输入读取开发命令）
D:\flowra\target\debug\flowra-coordinator.exe --config run\cluster\coordinator.json --console

# 终端 2、3：两个独立 Worker 进程
D:\flowra\target\debug\flowra-worker.exe --config run\cluster\worker-a.json --console
D:\flowra\target\debug\flowra-worker.exe --config run\cluster\worker-b.json --console

# 终端 4：Studio 页面与代理
D:\flowra\target\debug\flowra-studio.exe --development --config run\cluster\coordinator.json --listen 127.0.0.1:9752
```

进程启动后标准输出先打印一行 `event:"started"` JSON 日志；Worker 随后在约 200 ms 内自动注册并通过心跳续租（租约 3 秒）。`--console` 只用于开发手测；不使用 `--console` 时进程不监听标准输入，适合后台运行。Studio 打印 `studio_started` 后浏览器打开 `http://127.0.0.1:9752`。**先启动协调端/Worker，再打开 Studio 或 CLI**：在线管理接口只在进程运行期间可用。

### 4.2 最小健康检查

将构建出的 `target\debug` 加入 `PATH`（或使用其绝对路径）后，以下只读命令应返回退出码 0 与单个 JSON 对象：

```sh
flowra --config run/cluster/coordinator.json capabilities --json
flowra --config run/cluster/coordinator.json --identity viewer capabilities --json
flowra --config run/cluster/coordinator.json resources list node --json
flowra --config run/cluster/coordinator.json resources list process --json
flowra --config run/cluster/worker-a.json resources list node --json
flowra --config run/cluster/coordinator.json invoke process.health --json
flowra --config run/cluster/coordinator.json config validate --json
```

预期：`capabilities` 列出 10 个资源类型与 16 个操作（含 F08 的 `operator`/`plan` 与 `plans.validate`/`plans.publish`/`plans.shards`），并返回 `streamOperators` 与 `planningDefaults`；`resources list node` 返回 `worker-a` 与 `worker-b`，各有 `session`/`seq`/`resources`；Worker 自读节点时出现 `execution.capacity/reserved/free`。如果返回退出码 4 和 `service_unavailable`，按[排障手册](troubleshooting.md#2-先判断哪一层不可用)逐层检查。F08 的计划校验、发布与分片试算只在 Coordinator 可用，详见 [F08 指南](f08.md)。

### 4.3 安装示例插件并让 Worker 使用

仓库已带可安装的示例插件目录：`examples/plugins/normalize`（0.1.0）、`examples/plugins/normalize-v2`（0.2.0）、`examples/plugins/synthetic-source`。安装路径由 **Coordinator 进程按自己的工作目录解析**，推荐传绝对路径。

准备 `install.json`（路径按实际仓库位置替换）：

```json
{ "path": "D:\\flowra\\examples\\plugins\\normalize" }
```

```powershell
Get-Content install.json -Raw | flowra --config run\cluster\coordinator.json invoke plugins.install --request-id install-normalize --json
flowra --config run\cluster\coordinator.json plugins list --json
flowra --config run\cluster\coordinator.json --identity viewer plugins list --json
```

- 安装会校验清单/表单/schema/产物摘要、保存不可变版本并递增目录修订号；同 `--request-id` 同输入重放返回原响应，修改输入返回 `request_conflict`。
- 新安装或启停插件后，**运行中的 Worker 不会自动更新已注册快照**。在 Worker 控制台输入 `reload`，或以管理员身份调用 Worker 的管理接口：`flowra --config run/cluster/worker-a.json invoke process.reload --request-id reload-a --json`。等待其重新连接并注册插件摘要。未 reload 的作业会以 `plugin_unavailable` 等待，不会换版本或绕过约束。
- Studio 点“刷新目录”或用 `GET /api/v1/plugins` 读取同一目录；在页面完成节点表单、草稿保存、运行设置、试算与受限预览。完整的交互见 [Studio 指南](f06.md)、[F06a 运行设置](f06a.md)。

F10–F13 的 MySQL 可信进程插件不是 WASM 示例：源插件 `org.flowra.mysql.snapshot@0.3.0` 需要 Worker 私有源连接别名文件与 `FLOWRA_SOURCE_POLICY`，目标插件 `org.flowra.mysql.sink@0.2.0`（F12 验收版本为 0.1.0，F13 增加只读 `test` 与校准 `rebase` 后升版）需要独立的目标别名文件与 `FLOWRA_SINK_POLICY`（条目中 `sourceStage` 指向同一 Worker 的源暂存目录）。两份授权文件只在 Worker 私有目录保存，安装后分别核对 `plugin.py` 摘要并 `reload`。配置、所需数据库权限与回退见 [F10](f10.md)、[F11](f11.md)、[F12](f12.md) 与 [F13](f13.md)。未授权的 Worker 不会通告对应插件，也不得使用生产账号或共享/生产数据。

F13 的连续同步在 Studio“同步”页面由五步向导创建并由同一 Coordinator/Worker 编排；本机开发与验收应为源、目标使用两个独立隔离的 MySQL 8.0 实例。源实例需要 ROW/FULL 行镜像、`binlog_row_metadata=FULL`、CRC32、至少 3600 秒日志保留和 `REPLICATION CLIENT/SLAVE`；目标实例只需目标库写权限与独立目标别名，不应与源共用该实例，否则目标账本 DDL 可能进入源 binlog 导致同步按源端契约停止。F13 不新增部署进程或依赖；`FLOWRA_F13_TARGET_PORT` 只是集成脚本选择第二隔离实例端口的测试环境变量，不是 Coordinator/Worker 配置。

### 4.4 正常停止

按 **先 Studio（可选）→ Worker → Coordinator** 的顺序停止：

- 控制台输入 `shutdown` 或发送 Ctrl+C；进程打印 `stopped` 后退出（正常退出码 0）。
- 或用管理 CLI 的受确认操作（需要管理员）：先 `flowra --config run/cluster/coordinator.json invoke process.shutdown --dry-run --json`，从 `result.confirmation.token` 读取一次性令牌，再 `flowra ... invoke process.shutdown --request-id stop-1 --confirm TOKEN --json`。令牌绑定身份、操作、输入指纹与时长（默认 60 秒；配置项 `management.confirmationTtlMs`）；完整字段见 [F05a 接口](f05a.md)。
- 强制终止进程（任务管理器/`kill -9`）可模拟故障：Worker 的租约会在最多约 3 秒后过期并在 Coordinator 节点列表消失；重启会建立新 `session`。但强杀不会执行清理逻辑，可能有残留发现文件或未落盘数据，仅用于故障演练。

不要在停止前删除或覆盖 `jobs.sqlite`、`management.sqlite` 或 `plugins/`；需要保留草稿、幂等结果、审计与任务历史时先按第 6 节备份。

## 5. 配置参考

配置必须为 UTF-8 JSON，大小不超过 16 KiB，未知字段会被拒绝。顶层字段：

| 字段 | 适用角色 | 说明 |
| --- | --- | --- |
| `role` | 两者 | `coordinator` 或 `worker`，必须与可执行文件一致 |
| `node_id` | 两者 | 1–64 字符 `[A-Za-z0-9._-]`；也是默认发现文件名与日志身份 |
| `max_pending` | Coordinator | 排队上限，默认 `1024`，范围 `1..=65536`；Worker 不允许设置 |
| `control` | 两者 | 可选；省略即 F01 无控制/无调度器模式（只适合兼容性验证，不是 0.1 完整功能） |
| `management` | 两者 | 可选；省略则该进程不提供管理 API，CLI 只能对其做本地 `config validate` |

`control` 内的 `ca`、`certificate`、`key`、`job_store`、`plugins` 以及 `management` 的 `store`、`tokenFile`、`discovery` 都相对**配置文件所在目录**解析。不要只复制 JSON 而漏掉同目录的证书/令牌。

### 5.1 `control`

| 字段 | 说明 |
| --- | --- |
| `address`、`advertise_address` | 顶层 `mode:"production"`（默认）要求 Coordinator 监听具体非回环地址与非零端口（通配监听须同时配 `advertise_address`），Worker 的 `address` 是 Coordinator 的非回环可达地址；`mode:"development"` 只允许回环端口。Worker 还需 `server_name` 与 `server_id` 校验 Coordinator 证书 DNS/IP SAN 与节点身份（Production 必填） |
| `ca`、`certificate`、`key`、`revocations` | CA 信任包（单个 DER 或 PEM bundle，轮换宽限期可含新旧 CA）、节点叶/私钥文件；Production 还须配置 `revocations` 撤销序列号文件（`pki.json`）。私钥文件 0600，不进配置/镜像/日志/仓库；可用 `flowra security` vault 封存与受控导出 |
| `workers` | 仅 Coordinator；映射 Worker ID → 该节点有效叶证书的 trust bundle（可含轮换中的新旧叶，1–32 个 ID）。TLS 握手校验 CA 链、节点身份 SAN、允许列表、过期与吊销；新增 Worker 必须先签发证书并同步 trust bundle |
| `job_store` | 仅 Coordinator 可设。使用共享 `storage` 时作业持久化到共享元数据后端。无共享存储的开发环境可用 `jobs.sqlite` |
| `plugins` | 开启插件目录，Worker 还需 `resources.capabilities` 含 `"plugin"`。使用共享 `storage` 时目录和产物从共享后端读取，各节点只使用可重建的缓存。无共享存储的开发进程需指向同一实际目录 |
| `production`、`native_policy` | P07 起，顶层 `mode:"production"` 强制 Coordinator 和 Worker 执行严格插件准入，省略或关闭 `control.production` 都不能绕过。开发环境可以显式开启相同策略。仅 Worker 可配置 `native_policy`，逐个授权原生产物的版本、摘要、权限、平台和磁盘配额 |
| `resources` | 仅 Worker。配置 `slots` 1–8、`capabilities` 1–8 个唯一能力名、`pool`（默认 `default`）、`labels` 最多 8 个键值对、`cpuMillis` 1–1000000、`memoryMiB` 1–1048576。调度预留必须匹配实际可用资源。原生插件按每单元规格实施 CPU 和内存硬隔离，严格策略还要求 Linux cgroup v2 整盘 IO 配额，见 [P01](p01.md) |
| `transfer` | 仅 Worker，可选的 [P07 数据块直传配置文件](p07-transfer.md)。需要共享存储、原生策略、专用数据身份和双向 TLS。使用 `process.health` 核对 `transfer.remoteHits`、`remoteBytes` 和 `peakInFlightBytes` |
| `exchange` | 可选，仅需要 F04 直传的 Worker；含 `peers`（对端 ID → trust bundle）、`batch_records`、`consume_delay_ms`。Production 须配置非回环 `listen` 与每个 peer 的 `peer_addresses`（Development 默认回环）；两端互列 `peers` 并持有可用于数据服务端的证书。直传仍只承载当前有界合成流/插件契约，不是生产多表 CDC 数据面；详见 [F04](f04.md) 与 [P03](p03.md) |

`resources.plugins`、`resources.exchangePeers` 是运行派生字段，不能直接写在配置中。节点的资源、标签、能力和插件摘要会进入注册快照；`reload` 或重启后才会刷新。修改静态配置须重启对应进程，同时遵守证书、数据目录和版本兼容要求。

### 5.2 `management`

```json
{
  "management": {
    "address": "127.0.0.1:0",
    "store": "management.sqlite",
    "checkpointDir": "checkpoints",
    "confirmationTtlMs": 60000,
    "apiWorkers": 8,
    "apiQueue": 64,
    "requestTimeoutMs": 5000,
    "syncTickMs": 120,
    "identities": {
      "admin": { "role": "admin", "tokenFile": "admin.token" },
      "viewer": { "role": "viewer", "tokenFile": "viewer.token" }
    }
  }
}
```

- `address` 按顶层 `mode` 校验：开发模式只允许回环，Production 要求非回环具体地址；`advertise_address` 可指定通配监听对外公布的地址，发现文件带实际地址、`tls` 与 `serverName`。写端口 `0` 仅开发模式使用。
- `store` 为本地 SQLite 文件（默认 `management.sqlite`），集中保存幂等请求、操作记录、审计事件、确认令牌、草稿、计划与同步任务记录；不要与 `job_store` 混用同一文件。本地管理库当前 schema 版本为 4（F08 引入 v3 `plans`，F13 引入 v4 `sync_tasks`；旧库受控迁移）。**显式配置 `storage` 后权威状态在共享后端**，本地 SQLite 不再是生产权威，只是兼容/可重建缓存；禁止删除 `storage` 回退本地继续生产写入。
- `checkpointDir` 可选，默认 `checkpoints`（相对配置文件所在目录解析；必须是非空、非 `:memory:`、最多 8 级路径的文件路径），仅供 Coordinator 使用：本地开发时为 F09 检查点库 `checkpoints.sqlite`（schema v1）与 `snapshots/<sha256>.json` 状态快照及临时上传文件；**共享存储模式下检查点决议/清单/快照以共享后端为准**，本地目录只是缓存。该目录是本地开发用共享存储模拟，不能放到不可靠或不受保护的共享盘；Worker 忽略它，所有检查点操作经 Coordinator 管理 API 完成。备份/恢复与回退须连同此目录一起处理，旧二进制不读取它。
- `identities` 1–8 个、至少一个 `admin`；名称与 `node_id` 规则一致。开发模式可用 `tokenFile`（普通文件、拒绝符号链接、16–256 个 ASCII 图形字符、≤4 KiB）；`tokenSecret` 从加密 vault 读取，Production 要求 `tls`、`vault`、`vaultKeyFile`（或 `FLOWRA_VAULT_KEY_FILE`）且所有身份使用 `tokenSecret`，拒绝明文 tokenFile。vault 中令牌可用 `flowra security vault-rotate` 保留明确 previous 宽限窗口，`vault-finalize` 关闭；管理服务在新连接重载，旧令牌按窗口失效，不写配置/日志/审计。密钥库文件 0600，主密钥来自外部文件或密钥服务；格式见 [P03](p03.md)。
- `tls { ca, certificate, key, serverName }`：Production 必填，提供 TLS 1.3 管理 API 与证书/服务器名校验；CLI/Studio 按配置验证。开发模式可省略以下发回环明文。
- `discovery` 可选，相对文件名；默认 `<node_id>.management.json`。文件由进程以临时文件+重命名发布，包含实际 `address`、`nodeId`、`role`、`pid`、`startedAtMs`，不含令牌；CLI/Studio 依它连接管理 API。
- `confirmationTtlMs` 默认 60000，范围 10–3,600,000；目前仅 `process.shutdown` 声明需要确认。
- P08 管理 API 使用固定请求线程池（`apiWorkers` 默认 8、范围 1–64）与有界队列（`apiQueue` 默认 64、范围 1–4096）。[每连接总时限](p08-deadlines.md) `requestTimeoutMs` 默认 5000，范围 100–60000 毫秒，从接收连接起计算，覆盖排队、TLS 握手与全部网络读写。队列满时开发明文连接尽力返回 `server_busy`，TLS 连接直接关闭。已提交的变更不会随网络超时撤回，重试前核对原请求和持久状态。
- 同步控制循环运行于独立 `sync-controller` 线程，间隔 `syncTickMs`（默认 120、范围 20–5000 毫秒），使用独立的 Store 连接。版本接口 `server.api` 暴露 `rejectedBusy`、`deadlineExceeded`、在途与峰值请求数、控制器 tick 指标。
- 开发模式的 `viewer` 可以读资源和调用只读操作。TLS 管理入口的 `viewer` 仅有[运维读取权限](p12c.md)。写操作均返回 `permission_denied`。Studio 生产入口须为每人配置独立证书和身份。

<a id="storage-fields"></a>

### 5.3 `storage`（P02b 共享存储切换）

顶层可选 `storage`：显式配置后，Coordinator/Worker 的管理草稿、幂等请求、操作/事件、计划/同步任务、调度作业、插件目录/制品、检查点决议/清单与快照使用共享后端；`management.store`、`checkpointDir`、`control.job_store` 的本地文件不再是权威状态，`storage.cache_dir` 与 `plugin-cache` 等本地目录只是可删除重建的缓存。示例（字段为 snake_case；凭证名不是凭证值）：

```json
{
  "storage": {
    "metadata": {
      "backend": "postgres",
      "host": "pg.internal",
      "port": 5432,
      "user": "flowra",
      "database": "flowra",
      "password_secret": "metadata-password",
      "ssl_mode": "verify_full",
      "ca_cert": "tls/pg-ca.pem",
      "connect_timeout_ms": 10000
    },
    "objects": {
      "backend": "s3",
      "endpoint": "https://s3.internal:9000",
      "region": "us-east-1",
      "bucket": "flowra",
      "prefix": "prod",
      "access_key_secret": "objects-access",
      "secret_key_secret": "objects-secret",
      "max_object_bytes": 67108864,
      "multipart_threshold": 8388608,
      "part_size": 8388608,
      "request_timeout_ms": 30000
    },
    "vault": "vault.json",
    "vault_key_file": "master.key",
    "cache_dir": "storage-cache",
    "cache_max_bytes": 67108864,
    "migrate": false
  }
}
```

- `metadata.backend` 支持 `postgres`/`mysql`；所有数据库/S3 凭证只通过 `flowra security vault-set` 写入加密 vault，用 `*_secret` 名称引用（名称不是密码），主密钥来自外部 `vaultKeyFile`/`FLOWRA_STORAGE_VAULT_KEY_FILE`（或 `FLOWRA_VAULT_KEY_FILE`，也可继承 `management.vaultKeyFile`）。不要把密码、访问密钥或真实连接串写进配置/仓库/日志。
- Production 配置要求数据库 `ssl_mode:"verify_full"`（MySQL 还需 `ca_cert` 与 `server_name`）和 HTTPS endpoint；`ssl_mode:"disable"`/`allow_insecure_http:true` 只允许显式 development 隔离夹具。`metadata.host` 与 endpoint 由 `mode` 校验，回环/明文开发配置不得带入生产。vault 文件权限 0600，主密钥不随 vault 同处明文分发。
- 首次启用共享存储须按 [P02a 迁移契约](p02.md) 建 schema。当前 `flowra-store` schema 为 **v3**；`migrate:true` 仅在显式运维授权下允许启动时把旧 schema 前进到当前版本，永不降级更新版本；运行时发现更新 schema 会拒绝启动。生产迁移步骤、唯一写主与备份要求见 §0.5；禁止双写或删掉 `storage` 回退到本地 SQLite/目录来继续生产写入。
- 本地 `cache_dir`/`plugin-cache`/`checkpoint-cache` 只作可校验重建缓存（默认 `storage-cache`，`cache_max_bytes` 有界）；清空后必须从共享对象存储与元数据恢复。运行时对象层为 S3 兼容适配器（RustFS 实测）；Flowra 内置 Blob/HDFS 仅适配器验证，未接入 0.2 生产运行时。生命周期与审计策略字段见 §0.13 与 [P10](p10.md)、[P12b](p12b.md)。

### 5.4 Rust MySQL 源/目标连接器（0.2 候选：源 1.3.1 / 目标 1.3.0）

实现、限制与真实服务验证见 [P04](p04.md)、[P05](p05.md)、[P06f](p06f.md)、[P07](p07.md)、[P12c](p12c.md)。**生产完整样例（profile、签名策略与安装）见 [§0.8](#config-samples)**；下面是字段约束与历史版本说明：

1. 使用 `cargo build --release --locked -p flowra-mysql-source -p flowra-mysql-sink --bins` 构建本平台 Rust 产物。将 `flowra-mysql-source`、`flowra-mysql-sink` 分别复制到两个独立打包目录，改名为 `plugin.bin`，与各自 `connectors/mysql-*-rust` 的 `plugin.toml` 和 `schema.json` 一同安装。**0.2 候选使用源 `org.flowra.mysql.source@1.3.1` 与目标 `org.flowra.mysql.sink@1.3.0`**；[P07 范围分片](p07-shards.md) 首轮验收的 `1.1.0` 与 [P06f](p06f.md) 的 `1.0.2` 为历史版本，不得覆盖已发布任务的固定摘要。为新产物单独核算摘要并授权，不要提交二进制或覆盖历史版本。
2. Worker 控制配置仍需 `plugins` 目录与 `native_policy` 路径；**生产严格模式**要求 `native_policy` 指向已签名 `flowra.native.v1` 文档（同目录 `.sig`/`.trust`，见 [§0.8](#config-samples) 与 [P12c](p12c.md) §R14），策略条目包含完整 `artifact`（id/version/digest）、`permission`（`rust-source-v1`/`rust-sink-v1`）、平台与 `disk`。仅开发模式才接受裸授权数组。Worker 进程（或服务管理器）还需提供三个绝对路径环境变量：`FLOWRA_NATIVE_PROFILES`（0600 非秘密 profile JSON）、`FLOWRA_VAULT`（P03 加密 vault）、`FLOWRA_VAULT_KEY_FILE`（0600 密钥文件）。宿主不继承其它环境变量；对经核验的托管同步目标步骤，宿主还会注入非秘密 `FLOWRA_NATIVE_SYNC_FENCE`（`syncId/generation/attempt` JSON）供目标插件执行事务内栅栏，见 [P06e](p06e.md)。口令/S3 密钥在 vault 中设置（`flowra security vault-set ...`），profile 只引用名称；不要把栅栏变量写入 Worker 配置或镜像。
3. profile 示例（`mode` 默认 production；本地夹具用 `development`，生产必须 `verify_full` + `ca_cert` + `server_name`，S3 端点必须 HTTPS；`state` 支持独立 PostgreSQL/MySQL 元数据存储，`migrate` 仅在受控迁移时显式设为 true）：

```json
{
  "profiles": {
    "source-p04": {
      "mode": "production",
      "mysql": {
        "host": "mysql.internal", "port": 3306,
        "user_secret": "p04-mysql-user", "password_secret": "p04-mysql-password",
        "database": "flowra_source", "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/mysql-ca.pem", "server_name": "mysql.internal",
        "connect_timeout_ms": 10000
      },
      "state": {
        "backend": "postgres", "host": "metadata.internal", "port": 5432,
        "user_secret": "p04-pg-user", "password_secret": "p04-pg-password",
        "database": "flowra_runtime", "ssl_mode": "verify_full",
        "ca_cert": "/etc/flowra/pg-ca.pem", "connect_timeout_ms": 10000,
        "migrate": false
      },
      "objects": {
        "endpoint": "https://objects.internal:9000", "region": "us-east-1",
        "bucket": "flowra-runtime", "prefix": "p04",
        "access_key_secret": "p04-s3-access", "secret_key_secret": "p04-s3-secret",
        "allow_insecure_http": false, "max_object_bytes": 1073741824,
        "multipart_threshold": 8388608, "part_size": 8388608,
        "request_timeout_ms": 30000
      }
    }
  }
}
```

4. **源 MySQL 与元数据存储必须分离**：若元数据与源共用同一 MySQL 实例/binlog 流，句柄写入自身会触发增量位点推进；P04 实测/推荐使用独立 PostgreSQL 16 或独立 MySQL 实例作为共享元数据。
5. 原生连接器当前只支持 InnoDB 单表、单一非空整数主键与受支持标量列；增量模式拒绝生成列/外键，要求 MySQL 8.0、ROW/FULL/FULL 元数据、CRC32、未压缩/未加密 binlog；`follow_seconds` 只接受 `0`。Worker 单次分配时限在 P06b 起由任务 `timeoutMs` 配置（默认 60000，范围 1000–86400000）；跨批常驻会话、自动分段与大表连续追平仍归 P06/P08；`scripts/test_p04_mysql_source.py` 只能在 WSL/Linux 一次性 Docker 服务上运行，不能替代多主机生产验收。

6. 使用私有 CA 时，节点 `storage.objects.extra_ca_cert` 指向相对于配置目录的 PEM 文件，连接器 profile 同步设置 `objects.extra_ca_cert`。升级先分发信任包。回退至不支持此字段的二进制前需要恢复原受信存储配置，不能关闭 HTTPS 验证。
7. P07 将多表组拆成单表提交单元。按 [分片契约](p07-shards.md) 设置 `rangeShards`，并给每个可调度的 Worker 安装相同源、目标版本及授权。启用 [数据块直传](p07-transfer.md) 时，Worker 自动向经核验的托管分配注入 `FLOWRA_TRANSFER_CONFIG` 和 `FLOWRA_TRANSFER_MODE`。不得从任务或表单传入证书、私钥、节点地址或这些宿主变量。严格准入要求策略条目中的 `disk` 包含实际整盘 `major`、`minor` 与正值 `bytesPerSecond`。无法落实硬隔离时拒绝启动。

### 5.5 Studio 进程选项

```text
flowra-studio --development [--config PATH] [--identity NAME] [--listen ADDR] [--timeout-ms N]
flowra-studio --config PATH --listen ADDR --tls-cert FILE --tls-key FILE
              --tls-ca FILE --browser-identities FILE [--timeout-ms N]
```

`--config` 默认 `run/cluster/coordinator.json`（或 `FLOWRA_CONFIG`）。仅开发模式使用 `--identity`（默认 `admin` 或 `FLOWRA_IDENTITY`）与回环监听，默认 `127.0.0.1:9752`。生产模式要求具体非回环地址、TLS 管理服务、**同时提供 `--tls-ca` 与 `--browser-identities`** 的浏览器双向 TLS，并拒绝 `--identity`；`--tls-cert`/`--tls-key` 为 Studio HTTPS 服务端证书/私钥，`--tls-ca` 为客户端证书信任包。按 [P12c 配置证书映射与原生签名](p12c.md)，为每位用户单独签发客户端证书并将叶证书 DER 的 SHA-256 映射到管理身份（见 [§0.3](#studio-identity)）。`--timeout-ms` 范围 1–600000。浏览器不持有管理令牌。

### 5.6 CLI 全局选项与退出码

`flowra [--config PATH] [--identity NAME] [--timeout-ms N] [--json] <command>`；默认配置为 `run/cluster/coordinator.json`，默认身份 `admin`，默认超时 10 秒。退出码：

| 退出码 | 含义 |
| --- | --- |
| 0 | 成功（包括提交/查询返回合法 `Pending`） |
| 2 | 输入、配置、未知字段、算法版本等校验错误 |
| 3 | 无权限、确认缺失/无效/过期 |
| 4 | 服务离线、超时、暂时不可用（如无调度器） |
| 1 | 其他失败（请求/任务冲突、资源不存在、存储失败等） |

完整命令、错误信封、幂等与确认语义见 [AI CLI 文档](ai-cli.md)、[F05a](f05a.md)；真实覆盖核对见 [F07](f07.md)。

## 6. 备份、升级与回退（本地开发）

0.1 开发夹具默认持久状态就是本地文件，没有远程元数据库、迁移工具或自动备份。**若配置了 P02b `storage`**，权威状态在外部 PostgreSQL/MySQL 与 S3 兼容对象存储；此时备份必须覆盖共享数据库与对象（本地 `management.sqlite`/`checkpoints/`/`plugin-cache` 不能作为恢复依据）。P02b 的域隔离脚本演示了停写后 `pg_dump` 恢复到第二个主库并清空本地缓存重建，但不是生产备份方案；生产备份/恢复步骤、已验证范围与限制见 [§0.10](#production) 与 [P11](p11.md)、[P12c](p12c.md)，详见 [P02b 边界与回退](p02b.md#生产影响风险与限制)。下面步骤仅适用于本地开发/验收环境：

1. **停写**：正常停止 Studio、所有 Worker、Coordinator。不要在运行中复制 SQLite 或 vault。
2. **备份**：复制整个 `run/cluster` 目录（配置、`pki/` CA/叶/trust bundle/撤销状态、开发令牌、加密 vault 与外部主密钥、`plugins/`、`jobs.sqlite`、`management.sqlite`、F09 `checkpoints/` 与发现文件）；备份包含开发私钥/令牌，按秘密妥善保管且不提交。P03 生产形态下备份/轮换/吊销的密钥必须在离线管理员环境单独受控保存，主密钥不与 vault 同处明文分发；详见 [P03 回退与限制](p03.md#已知限制与交接)。
3. **升级**：用同一版本、同一次构建的二进制替换 Coordinator 与全部 Worker；不要混用不同控制协议版本（F05 插件协议为 v5，[F10](f10.md) 携带插件列表时要求 v6，F04 数据通道要求对应证书用途与对端配置）。启动后检查健康、节点注册与插件摘要，再验证一个小作业。替换二进制前保留旧版本及原数据备份。
4. **回退**：停止全部进程，切回旧二进制并使用与其匹配的备份数据。**不要假定旧版本能直接读新数据库**：管理库 schema、`jobs.sqlite` 的作业记录以及草稿/策略字段均可能在里程碑间变化；F05a/F06/F06a/F08/F09 的文档记录了不兼容情况。特别是 F08 把管理库升级到 schema 版本 3（新增 `plans` 表）后，F07 及更早二进制会以 `unsupported management store version` 拒绝启动；回退前必须恢复升级前的管理库备份，不要手工改版本号。F09 保持管理库 schema 3，但其 `management.checkpointDir` 是新增可选字段：F08 二进制会拒绝配置中显式写出的 `checkpointDir`，回退到 F08 前需停止 Coordinator 并从配置移除该字段（使用原配置备份即可）；`checkpoints/` 目录不被 F08 读取，若要保留 F09 检查点或之后再次前进，请与配置一起备份/保留该目录，不要手工改版本号或删除快照。最稳妥的方式是恢复升级前的完整 `run/cluster` 备份；若只是回退插件，停写后恢复 `plugins/` 与相应数据库备份并重启/`reload`。
5. **重新生成/轮换证书**：开发证书一天有效；P03 后使用 `flowra security pki-rotate-node` 保留旧/新叶 trust bundle 宽限，`pki-revoke` 撤销旧序列号并向所有节点同步 `pki.json`；`pki-rotate-ca` 把新 CA 加入 bundle，所有节点叶迁移后再 `pki-retire-previous-ca`，不能只替换单节点或只更新单机撤销表。证书过期或私钥泄漏立即停写、吊销并重新签发；不得以关闭 TLS、降级明文或回环恢复服务。作业/管理库是否沿用取决于二进制版本兼容性，不能默认跨集群复用。

生产级升级、备份恢复和密钥轮换属于后续里程碑；详见 [F05a 回退说明](f05a.md#6-限制回退与下一步)、[F06 持久化说明](f06.md#持久化兼容与回退)、[F06a 回退](f06a.md#复现与回退)、[F08 边界与回退](f08.md#边界未验证项与交接) 与 [F09 边界与回退](f09.md#边界未验证项与交接)。

## 7. 本地开发验收清单

- [ ] 从锁定依赖构建出 `flowra-coordinator`、`flowra-worker`、`flowra-studio`、`flowra` 与示例初始化器。
- [ ] 在一个全新目录生成独立 CA、令牌和三个配置；没有覆盖旧目录或复用生产材料。
- [ ] 同时运行 1 个 Coordinator 与至少 2 个 Worker，`resources list node` 返回两台独立 `instance/session`；无 Worker 时作业保持 `Pending`（可用无控制模式或停掉 Worker 核对）。
- [ ] 安装示例插件后未 `reload` 的 Worker 保持旧快照、作业等待 `plugin_unavailable`；`reload` 后同一作业在匹配 Worker 完成。
- [ ] `viewer` 能读目录/节点/队列/草稿并试算，但写插件、草稿、预览、取消、关闭都被拒绝；管理员在确认后可以关闭进程。
- [ ] Studio 能看到同一目录、草稿与节点快照；修改草稿后 CLI 读到同一内容；受限预览只读且无目标写入。
- [ ] 按 [F07 验收记录](f07.md) 运行自动验收，核对 AI 覆盖清单、资源争用、优先级、节点约束、断连重连、四种算法和资源释放。
- [ ] 停止顺序与数据备份、凭据保护符合团队要求；不要把 `run/`、`*.token`、`*.key` 或真实样本提交进仓库。

故障定位、等待原因与恢复路径见[排障手册](troubleshooting.md)。
