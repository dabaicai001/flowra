# T03 全站命名与引导实现记录

[展示字典](glossary.md) · [T03 交接记录](../records/T03.md) · [Studio 设计规范](../../studio.md#t03-全站命名与引导2026-12-30) · [AI CLI](../../ai-cli.md) · [进度表](../progress.md)

## 1. 范围与边界

- 本轮只处理 T03。基线 `ee8981c`（含 T02 已验收成果），分支 `codex/v02-t03`；未进入 T04，不操作其他卡。
- 机器 ID、`connectors/*/plugin.toml` 历史插件清单、版本/摘要、API 字段、协议、权限、调度、持久化、登录策略、旧 hash 与旧草稿格式全部保持不变；移动专项继续延期；未合并、发布、创建 PR 或改写历史。
- 展示字典与错误/阻塞指引集中在 `studio/app.js`，不引入框架、外链或新页面入口；帮助使用节点库内折叠说明与同步向导/详情内说明。

## 2. 实现摘要

### 2.1 展示字典与兼容检索

- `studio/app.js` 新增 `NAMING`（目标短语、插件展示名/描述/流向/限制/别名、禁用主词）、`ERROR_GUIDANCE` 与 `BLOCKER_GUIDANCE`。
- `pluginPresentation()` 以插件 ID 为键输出统一展示名、流向与限制，不修改后端返回的清单原始 `name`/`description`/摘要；旧清单名保留在 `pluginSearchText()` 与“查看引用与摘要”中的“原清单名称（兼容检索）”。
- 节点类型主词改为“数据源 / 处理插件 / 行动插件 / 写入目标”；旧“转换算子”“行动算子”仍可作为搜索别名命中对应插件。节点卡“等待 Worker 加载”改为“Worker 尚未注册”，并注明“注册不代表运行时已加载”。
- 兼容别名覆盖旧插件清单名（Kafka CDC 批量写入、Kafka 分区变更读取、Kafka → MySQL / PostgreSQL 按键镜像、MySQL 8 Rust 源连接器、MySQL 8 Rust 幂等批写等）、旧状态词“目标提交待确认”（保留为 `title`、检索关键词与文档别名）及旧类型词；同步列表搜索仍可按旧状态词命中待确认任务。

### 2.2 按目标搜索与选型指引

- 节点库新增“按目标找”快捷短语：`将订单发到 Kafka`、`消费后写回数据库`，以及“术语与流向说明（帮助）”折叠说明。
- 搜索时若命中目标短语，显示 `intent-guidance` 选型卡（目标、流向标签、摘要、匹配插件选项、边界限制），并同步过滤插件卡。
  - “将订单发到 Kafka”：匹配 `org.flowra.kafka.sink@0.1.0`，展示名“写入 Kafka（数据库变更）”、流向“MySQL / PostgreSQL 数据库变更 → Kafka 主题”、限制含“仅写入变更事件，不写回数据库；单表单分区；至少一次，按事件 ID 去重”，指引提示需搭配数据库数据源且不读取 Kafka。
  - “消费后写回数据库”：匹配 `org.flowra.kafka.source@0.1.0` 与 `org.flowra.kafka.mirror@0.1.0`，指引说明先读后写，限制含“仅独立作业，尚未接入托管同步；仅消费 Flowra JSON v1；专用镜像表仅保留最新值；不是任意业务表复制，也不是完整审计日志；至少一次、按事件 ID/主键去重”。
- 插件卡新增“流向 / 限制”两行，卡片高度随内容增长但保持桌面全宽行布局与无横向溢出（1280/1366/1440/1920 矩阵验证，暗色 1366 复核）。

### 2.3 同步向导选型一致

- 第 1 步来源/写入目标下拉选项使用 `pluginPresentation()` 展示名，可同时看到 `id@version` 与运行时；新增 `sync-source-guidance` / `sync-target-guidance` 显示所选插件的流向与限制。
- 新增 `syncFlowWarning()`：数据库数据源 + `org.flowra.kafka.mirror` 展示“流向不匹配，需要从 Kafka 读取”的提示；Kafka 数据源 + 镜像目标展示当前流向与“仅保留最新值，仅消费 Flowra JSON v1”；不改变服务端校验或权限。
- 确认页显示来源/写入目标展示名与原始 `id@version` 配置；确认页、详情页、暂停提示与退役范围面板增加“暂停、排空与停止的区别（哪些批次还会提交）”折叠帮助。暂停请求后不再拉取新批次，但已读取并在途的批次仍先完成目标提交再进入“已暂停”；排空并停止只在无在途批次、无输出待确认时可用，不提交新批次并保留目标数据、目标账本、检查点、栅栏与审计。
- 共享暂存容量与新说明标注“持久暂存，不是可丢缓存”；目标账本标注“用于幂等去重 / 去重依据”，不可按时间猜测清理；待确认主词统一为“输出待确认”（旧称保留）。

### 2.4 错误对象 / 影响 / 下一步与原错误码复制

- `errorNotice()` 统一渲染标题、可见原错误码、`复制错误码` 按钮（`navigator.clipboard`，失败回退 `execCommand`，成功 toast “已复制错误码：…”）、消息（仅在消息不同于错误码时单列，避免重复）、路径、对象/影响/下一步事实表与可展开原始 JSON 详情；`tone` 支持 error/warn，未知错误码走通用兜底。
- 覆盖页面：同步列表/详情/向导步骤阻塞与连接检查、群组错误、诊断问题、编辑器校验与字段错误、预览失败/查询失败、节点与队列加载、离线页、登录失败；同步向导/详情错误保留原始 `code/path/message`（如 `required_field`、`/source/config/profile`、`target_database_error`）以兼容既有回归。
- 登录错误展示原始错误码与复制按钮，并写明对象/影响/下一步；错误码为 `resource_not_found` 等真实后端码，不伪造或替换为前端自造码。

### 2.5 帮助与 CLI 说明

- `docs/v02/design/glossary.md` 更新为正式 [T03 展示字典](glossary.md)（用户用语 / English / 技术含义 / 使用位置 / 禁用歧义词 / 兼容别名），包含 Kafka 三条链路、暂停/排空/停止表、共享暂存/账本说明、错误规范与兼容别名清单。
- `docs/studio.md` 增加 T03 章节；`docs/ai-cli.md` 增加 T03 术语、排空/账本、Kafka 镜像与错误码说明；`README.md` / `README.en.md` 增加三条 Kafka 链路与排空/账本说明。
- `crates/flowra/src/cli.rs` 的 `--help` 增加英文 Terminology 段（`sync`、`output pending`、`pause`、`drain / stop`、`shared staging`、`target ledger`、`Kafka write/read/mirror`、原错误码保留在 `error.code`）；`catalog.rs` 同步资源与 `syncs.save/test/start/pause/resume/stop/delete/takeover/calibrate` 说明（保留机器 ID 与 schema 不变）。

## 3. 验证与证据

### 3.1 新增 T03 隔离浏览器用例

- 脚本：`studio-e2e/t03-guidance.mjs`（`npm --prefix studio-e2e run t03`）。
- 环境：Windows，Node `v24.22.0`，Playwright `1.60.0` / Chromium `148.0.7778.96` 无头；隔离 `dev_cluster`（1 Coordinator + 2 Worker + 临时 admin 账号）与本地已构建插件包（`normalize` WASM + `flowra-kafka-sink`、`flowra-kafka-source`、`flowra-kafka-mirror`、`flowra-mysql-source` 真实二进制拷贝为 `plugin.bin` 后经 `plugins.install` 安装；清单 `plugin.toml`/`schema.json` 未改）；测试结束停止进程并删除临时目录。
- 事实：`docs/v02/design/screenshots/t03/report.json` `ok:true`、39 条断言、8 张桌面截图、`pageErrors=[]`、`seriousConsoleErrors=[]`。当前开发集群未配置原生插件签名/授权，Worker 仅注册示例 WASM 插件（`workerRegisteredPlugins=false`），因此插件卡显示“Worker 尚未注册”；T03 只核对目录展示、搜索/选型与错误/帮助，不执行原生 Kafka 插件，不把目录存在写成运行时已加载。
- 关键断言：`catalog.raw-machine-names-unchanged`（原始清单名保持）、两个目标短语（按钮与手工输入）搜索结果与流向/限制、旧清单名/旧术语“转换算子”兼容检索、`wizard.option-display-names`、`wizard.db-to-kafka-flow-consistent`、`wizard.mirror-source-mismatch-warning`、`wizard.kafka-to-mirror-flow-consistent`、`error.sync-not-found-structured`、`error.copy-original-code-clipboard`（剪贴板等于 `resource_not_found`）、`error.list-structured-and-actionable`（`shared_storage_required` 含 `storage.metadata`/`storage.objects`）、`error.list-copy-code`、`error.list-retry-recovers-and-terms`、`error.validation-structured`（`unknown_column`/`/config/column`/对象/影响/下一步）、`error.validation-copy-code`、`help.flows-drain-and-staging`、`help.drain-explains-inflight-batches`、1280/1366/1440/1920 布局矩阵与暗色 1366、文档/CLI 语法与 `flowra --help`、`capabilities describe syncs.stop/syncs.save` 实际输出。

### 3.2 回归

- `npm --prefix studio-e2e run check` 退出 0。
- `T02_EVIDENCE_DIR=<target 临时目录> node studio-e2e/t02-framework.mjs`：`ok:true`、136 条断言、20 张临时截图（不覆盖 T02 历史证据）。
- `T02_VISUAL_EVIDENCE_DIR=<target 临时目录> node studio-e2e/t02-visual.mjs`：`ok:true`、64 组矩阵、9 张临时截图；骨架/列表几何仍一致（filterBarHeight 36/36、colHeight 38/38、rowHeight 68/68、headerTop 222/222、firstRowTop 260/260，差值 0），1366 节点搜索提示完整，`http401` 仍只来自匿名启动 `GET /api/v1/studio`。`t02-visual.mjs` 仅新增环境变量以便临时证据目录，不改变断言。
- `node studio-e2e/run.mjs`：`ok:true`（F06a 既有浏览器断言）。
- `T01_WALKTHROUGH_SHOTS=<target 临时目录> T01_WALKTHROUGH_REPORT=<target 临时目录> node studio-e2e/t01-walkthrough.mjs`：`ok:true`（22 截图、8 观察、9 源码缺口；临时证据不覆盖 T01 历史证据）。
- Rust：`cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked --workspace -j 2`（见交接记录的最终汇总）。

### 3.3 失败历史（保留，不删断言或降低门槛）

1. 首轮 `t03-guidance.mjs` 安装 `mysql-sink` 包时 CLI 返回 `service_unavailable: management API closed without a response`；移除 T03 不需要的 `mysql-sink` 安装并将 `plugins.install` CLI 超时提高到 30000ms，保留 `mysql-source` 用于来源选型；未修改产品代码。
2. 第二轮在同步向导修改表单后直接跳转 `#/sync?syncId=t03-missing`，被未保存离开确认弹窗拦住，属于正确保护；测试改为确认“放弃修改并离开”后继续，验证了未保存保护仍生效。
3. 第三轮真实缺失同步返回后端码 `resource_not_found`（不是前端预期的 `sync_not_found`）；新增 `resource_not_found` 错误字典并更正测试期望，保留真实原码与复制断言，不放宽门槛。
4. 第四轮列表读取错误测试中，通用上下文覆盖了 `shared_storage_required` 的专用下一步，导致页面没有提示 `storage.metadata`/`storage.objects`；移除列表错误处对已知码的上下文覆盖后重跑通过。
5. 第五轮编辑器校验错误摘要中，测试期望串联“对象：…”但结构化列表实际为 `dt/dd` 分行；同时“下一步”曾直接复用错误消息，不构成可执行下一步，改为固定的“修正配置后重新校验”；测试按实际结构化文本核对对象/影响/下一步并保留原码/路径检查。
6. 第六轮校验错误复制按钮 testid 与统一 `error-copy-code` 不一致，测试找不到按钮；统一为 `error-copy-code` 后通过。
7. 第七轮文档断言失败：`docs/ai-cli.md` 写入“Kafka 专用镜像表”而测试要求英文 CLI 术语“Kafka mirror”；文档补齐中英文术语后通过。
8. 第八轮 `catalog.rs` 缺少“用于幂等去重”的账本用途说明；补充资源与 `syncs.stop` 说明后通过（不改变机器 ID/标题断言）。
9. 视觉复核发现错误详情重复显示错误码、截图残留 toast、镜像警告截图未包含流向提示；已抑制与错误码相同的消息、测试等待 toast 隐藏并将第 5 张改为整页拍摄，重拍通过。

## 4. 未做与边界

- 不实现插件中心离线导入、内存加载/卸载或容量（T10–T13）；不实现真实 Kafka 消息收发（T03 只做名称/流向/限制与选型，历史 K01/K02 证据另见 [Kafka 导出](../kafka-export.md)）；不修改 Rust 运行时逻辑、协议、权限、持久化或 CI。
- 未覆盖生产 HTTPS/mTLS 证书身份下的登录错误与浏览器证书流程（沿用历史证据）；未跑真实 MySQL 同步外部夹具（本地 `f13.mjs`/`p06.mjs`/`kafka-wizard.mjs` 需要隔离 MySQL/PostgreSQL/Kafka 环境）；移动端专项延期，不作为本轮门槛。
- 远端 CI 延至全部任务完成后统一验证；本轮中间提交带 `[skip ci]`，未发起/查询/等待/重跑远端 CI。
