# T03 全站命名与引导实现记录

[展示字典](glossary.md) · [T03 交接记录](../records/T03.md) · [Studio 设计规范](../../studio.md#t03-全站命名与引导2026-12-30) · [AI CLI](../../ai-cli.md) · [进度表](../progress.md)

> 2026-12-30 返工：Codex 只读复核 REVISE 指出最新实拍中目标说明/指南/结果重复限制、向导下拉与下方指引重复完整插件名和机器 ID、流向警告远离选择控件，以及交接未展示 `unknown_column` 具体下一步。本轮在既有命名与错误框架上重做上述桌面呈现并补充去重断言与同视角明暗实拍；上一轮实现提交 `47ecf70` 与 39 断言证据保留为历史。
> 2026-12-30 第二轮返工：Codex 只读复核 REVISE 指出最新图标要求未落实（01–08 左下角仍为字母 A 头像、01–04 引导仍有“点 +”与文字方向徽标、05–07 返回同步任务仍使用文本箭头、多处展开控件仍显示三角，缺少 SVG 实现核验与账号菜单/折叠侧栏实拍）。本轮在既有 T03 成果上复用本地 `icon()` SVG 替换上述图形、改写引导操作名、补充图标/焦点/折叠侧栏断言与实拍；前两轮实现、证据与失败历史保留。

## 1. 范围与边界

- 本轮只处理 T03。基线 `ee8981c`（含 T02 已验收成果），返工前记录提交 `7700e28`（实现 `47ecf70`），分支 `codex/v02-t03`；未进入 T04，不操作其他卡。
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
- 搜索时若命中目标短语，显示简短的 `intent-guidance` 选型卡：目标标题、流向徽标与一句方向/操作步骤（来源先选什么、到下方结果选“添加节点”把哪个插件加入草稿），并保留切换到另一目标短语的提示；不再嵌套展示插件流向/限制，也不再在说明底部重复限制。语义上仍以 `NAMING.intents` 的 `badge` 原文（含 `→`）参与检索与兼容；显示时由 `flowBadge()` 渲染为本地 `#i-arrow-right` SVG，提供可访问流向名称，不显示字符箭头；同步过滤插件卡。
  - “将订单发到 Kafka”：匹配 `org.flowra.kafka.sink@0.1.0`；指引只说“来源先选数据库数据源（如 MySQL 数据源），再到下方结果选‘添加节点’把目标插件加入草稿”，并提示“消费后写回数据库”改用另一短语。
  - “消费后写回数据库”：匹配 `org.flowra.kafka.source@0.1.0` 与 `org.flowra.kafka.mirror@0.1.0`；指引只说下方两个结果分别用于读取与写入（来源选“添加节点”加入读取插件，写入目标选“添加节点”加入镜像表插件）。
- 每个插件结果卡只保留一处“流向”与一处“限制”：主限制含关键边界和去重保证（写入 Kafka：不写回数据库、单表单分区、至少一次按事件 ID 去重；读取 Kafka：仅独立作业尚未接入托管同步、必须指定分区与序号、跨分区不保证全局顺序、不写回数据库；镜像表：仅独立作业尚未接入托管同步、不是任意业务表复制也不是完整审计日志、至少一次按事件 ID/主键去重）。格式、协议/运行时、机器 ID、摘要与原清单名收在新增的“查看格式、协议与引用” `details` 中按需展开（写入 Kafka：Flowra JSON v1 / Canal JSON / Debezium JSON；镜像表：仅 Flowra JSON v1）；`pluginSearchText()` 仍检索格式/协议/旧别名，保留版本 `v0.1.0` 可辨性与兼容检索。
- 卡片高度随内容收敛，保持桌面全宽行布局与无横向溢出（1280/1366/1440/1920 矩阵验证，暗色 1366 复核）；新增 `dedup.to-kafka-visible-once`、`dedup.consume-db-guidance-concise`、`dedup.consume-db-visible-once` 与按需展开断言。

### 2.3 同步向导选型一致

- 第 1 步来源/写入目标下拉选项使用 `pluginPresentation()` 展示名，格式为“展示名 · v版本 · 运行时”（如“写入 Kafka（数据库变更） · v0.1.0 · Rust 原生”），保留版本可辨性，不再在下拉中显示 `id@version` 机器 ID（选项 value 仍为机器键，历史固定版本回退项保留）。
- `sync-source-guidance` / `sync-target-guidance` 不再重复完整展示名与机器 ID：只显示所选插件的流向与主限一次；格式、协议/运行时与 `id@version` 收在“查看格式、协议与引用” `details` 按需展开。
- `syncFlowWarning()` 收敛为 actionable 提示：数据库数据源 + 镜像目标显示“流向不匹配：镜像表目标需要从 Kafka 读取，请把来源改为‘读取 Kafka 变更’”；Kafka 数据源 + 写 Kafka 目标显示“流向不匹配：Kafka 读取结果应写入数据库镜像表…”；Kafka 源 + 镜像目标等匹配组合不再弹出重复流向提示（流向与限制由目标指引说明一次）。提示直接渲染在写入目标选择框与指引下方、目标插件配置字段上方；实测距目标 `<select>` 底部 `124px`，且位于目标端 `.sync-endpoint` 内、字段上方。
- 确认页显示来源/写入目标展示名与原始 `id@version` 配置；确认页、详情页、暂停提示与退役范围面板增加“暂停、排空与停止的区别（哪些批次还会提交）”折叠帮助。暂停请求后不再拉取新批次，但已读取并在途的批次仍先完成目标提交再进入“已暂停”；排空并停止只在无在途批次、无输出待确认时可用，不提交新批次并保留目标数据、目标账本、检查点、栅栏与审计。
- 共享暂存容量与新说明标注“持久暂存，不是可丢缓存”；目标账本标注“用于幂等去重 / 去重依据”，不可按时间猜测清理；待确认主词统一为“输出待确认”（旧称保留）。

### 2.4 错误对象 / 影响 / 下一步与原错误码复制

- `errorNotice()` 统一渲染标题、可见原错误码、`复制错误码` 按钮（`navigator.clipboard`，失败回退 `execCommand`，成功 toast “已复制错误码：…”）、消息（仅在消息不同于错误码时单列，避免重复）、路径、对象/影响/下一步事实表与可展开原始 JSON 详情；`tone` 支持 error/warn，未知错误码走通用兜底。
- 覆盖页面：同步列表/详情/向导步骤阻塞与连接检查、群组错误、诊断问题、编辑器校验与字段错误、预览失败/查询失败、节点与队列加载、离线页、登录失败；同步向导/详情错误保留原始 `code/path/message`（如 `required_field`、`/source/config/profile`、`target_database_error`）以兼容既有回归。
- 新增 `ERROR_GUIDANCE.unknown_column`：对象“节点配置引用的列”、影响“配置中指定的列在源表或上游结果中不存在，当前节点无法校验或预览；尚未写入目标”、下一步“按路径 `/config/...` 找到列名字段，从上游列清单中重新选择或填写实际存在的列名（核对拼写、大小写和上游别名），再点‘重新校验’”。编辑器校验摘要与字段级错误优先使用该具体指引（字段级用短句 `fieldNext`：“从上游列清单选择或填写实际存在的列名后重新校验。”），不再用通用“修正配置”覆盖。
- 登录错误展示原始错误码与复制按钮，并写明对象/影响/下一步；错误码为 `resource_not_found` 等真实后端码，不伪造或替换为前端自造码。

### 2.5 帮助与 CLI 说明

- `docs/v02/design/glossary.md` 更新为正式 [T03 展示字典](glossary.md)（用户用语 / English / 技术含义 / 使用位置 / 禁用歧义词 / 兼容别名），包含 Kafka 三条链路、暂停/排空/停止表、共享暂存/账本说明、错误规范与兼容别名清单。
- `docs/studio.md` 增加 T03 章节；`docs/ai-cli.md` 增加 T03 术语、排空/账本、Kafka 镜像与错误码说明；`README.md` / `README.en.md` 增加三条 Kafka 链路与排空/账本说明。
- `crates/flowra/src/cli.rs` 的 `--help` 增加英文 Terminology 段（`sync`、`output pending`、`pause`、`drain / stop`、`shared staging`、`target ledger`、`Kafka write/read/mirror`、原错误码保留在 `error.code`）；`catalog.rs` 同步资源与 `syncs.save/test/start/pause/resume/stop/delete/takeover/calibrate` 说明（保留机器 ID 与 schema 不变）。

### 2.6 图标与展开控件规范（第二轮返工）

- 本地图标库 `studio/index.html` 新增 Lucide 风格 `#i-user`、`#i-arrow-left`、`#i-arrow-right` SVG symbol；所有图标仍由 `icon(name, size)` 生成 `<svg class="icon" aria-hidden="true" focusable="false"><use href="#i-…"/></svg>`，不引入外链、字体图标或新框架。
- 账号入口与账号菜单身份摘要头像改为 `icon("user")` 用户轮廓 SVG，移除首字母占位；保留 `aria-label="账号菜单：<用户名>（<角色>）"`、menuitem 角色、方向键/Home/End/Esc/Tab 与焦点回归，菜单项继续使用 `icon("info")`、`icon("log-out")`，装饰头像/图标 `aria-hidden="true"` 不重复朗读。
- 新增 `backLink()`：同步向导“返回同步任务”、群组仪表盘/单任务详情“返回同步任务”、子任务“返回群组 <id>”统一使用 `icon("arrow-left", 14)` + 文本，不再含 `←` 字符；可访问名称由 SVG（隐藏）+ 可见文本组成。
- 新增 `disclosureIcon()` / `disclosureSummary()`：统一为所有 `details` 的 `summary` 注入 `#i-chevron-down` SVG，移除浏览器原生三角（`list-style: none` + `::-webkit-details-marker { display: none; }`）与 `.settings > summary::after` 手写 CSS 边框箭头；展开时指示旋转 180°，沿用 `--motion-fast` 且受 `prefers-reduced-motion` 禁用。同步列表“阶段”摘要仍由 `setSyncText` 原地更新内部 `.summary-label` 文本，不替换指示图标。
- 方向徽标 `flowBadge()` 将 `NAMING.intents[].badge` 拆为起点/终点文本 + `#i-arrow-right` SVG，使用 `role="img"` 与“流向：… 到 …”可访问名称；业务方向说明、术语名、历史别名中的 `→` 作为语义文本保留，不改机器数据或检索兼容。
- 引导“点 +”改为实际按钮名称“添加节点”，插件卡添加按钮继续复用 `icon("add")` SVG；`docs/studio.md` 图标规范与展示字典同步。

## 3. 验证与证据

### 3.1 新增 T03 隔离浏览器用例

- 脚本：`studio-e2e/t03-guidance.mjs`（`npm --prefix studio-e2e run t03`）。
- 环境：Windows，Node `v24.22.0`，Playwright `1.60.0` / Chromium `148.0.7778.96` 无头；隔离 `dev_cluster`（1 Coordinator + 2 Worker + 临时 admin 账号）与本地已构建插件包（`normalize` WASM + `flowra-kafka-sink`、`flowra-kafka-source`、`flowra-kafka-mirror`、`flowra-mysql-source` 真实二进制拷贝为 `plugin.bin` 后经 `plugins.install` 安装；清单 `plugin.toml`/`schema.json` 未改）；测试结束停止进程并删除临时目录。
- 事实（第二轮返工后重跑）：`docs/v02/design/screenshots/t03/report.json` `ok:true`、57 条断言、16 张桌面截图（含 01–08 同视角明暗配对与具体错误/向导证据，新增 13–16 账号菜单/折叠侧栏明暗实拍）、`pageErrors=[]`、`seriousConsoleErrors=[]`；唯一控制台资源错误为匿名启动 401 及测试注入的 404/503/400。当前开发集群未配置原生插件签名/授权，Worker 仅注册示例 WASM 插件（`workerRegisteredPlugins=false`），因此插件卡显示“Worker 尚未注册”；T03 只核对目录展示、搜索/选型与错误/帮助，不执行原生 Kafka 插件，不把目录存在写成运行时已加载。
- 关键断言：`catalog.raw-machine-names-unchanged`（原始清单名保持）、`catalog.intent-to-kafka-selection`、`catalog.intent-consume-db-selection`、旧清单名/旧术语“转换算子”兼容检索；去重 `dedup.to-kafka-visible-once`（可见区域“不写回数据库/至少一次/按事件 ID 去重/单分区/展示名”各 1 次，“Flowra JSON”与机器 ID 0 次）、`catalog.to-kafka-format-and-id-on-demand`、`dedup.consume-db-guidance-concise`、`dedup.consume-db-visible-once`（共享“仅独立作业”按两张结果卡各 1 次，去重/镜像限制/最新值各 1 次，格式与机器 ID 可见 0 次）、`catalog.mirror-format-on-demand`；向导 `wizard.option-display-names`（含 `v版本` 与运行时、无 `org.flowra.`/`@`）、`wizard.db-to-kafka-flow-consistent`（指引无重复名称/ID/格式）、`wizard.flow-format-and-id-on-demand`、`wizard.mirror-source-mismatch-warning`（`warningInTarget=true`、`distanceFromSelect=124px`、`warningBeforeFields=true`）、`wizard.kafka-to-mirror-flow-consistent`（无重复流向警告）、`wizard.mirror-format-on-demand`、`wizard.kafka-source-to-sink-mismatch-warning`（`distanceFromSelect=124px`）；`error.sync-not-found-structured`、`error.copy-original-code-clipboard`（剪贴板等于 `resource_not_found`）、`error.list-structured-and-actionable`（`shared_storage_required` 含 `storage.metadata`/`storage.objects`）、`error.list-copy-code`、`error.list-retry-recovers-and-terms`、`error.validation-structured`（`unknown_column`/`/config/column`/对象/影响/下一步）、`error.unknown-column-concrete-next`、`error.validation-copy-code`、`help.flows-drain-and-staging`、`help.drain-explains-inflight-batches`、1280/1366/1440/1920 布局矩阵与暗色 1366、文档/CLI 语法与 `flowra --help`、`capabilities describe syncs.stop/syncs.save` 实际输出；第二轮新增 `icons.account-avatar-svg`（`#i-user`、无字母文本、`aria-hidden`/`focusable=false`）、`icons.intent-flow-badge-svg`/`icons.intent-flow-badge-consume-svg`（`#i-arrow-right`、无字符 `→`、可访问名称）、`icons.disclosure-svg-indicators`（全部 summary 含 `#i-chevron-down` SVG、无三角字符、原生 marker `none`、展开旋转）、`icons.group-parent-back-svg`/`icons.wizard-back-svg`（`#i-arrow-left`、无文字箭头）、`icons.account-menu-svg-and-focus`（头像/菜单项 SVG、菜单 role、首项焦点、Esc 焦点回归）、`icons.collapsed-sidebar-avatar-svg`（折叠侧栏 64px 内可见用户图标）与 `docs.studio-icon-policy`。
- 截图（当前版本）：`01-kafka-write-search-light.png`/`02-kafka-write-search-dark.png`（1440 同视角）、`03-kafka-mirror-search-light.png`/`04-kafka-mirror-search-dark.png`（1440 同视角）、`05-sync-wizard-flow-light.png`/`06-sync-wizard-flow-dark.png`（1440 同视角，含 SVG 返回控件与选型）、`07-sync-wizard-mirror-warning-light.png`（提示贴近目标选择控件）、`08-error-unknown-column-light.png`（具体下一步可见）；额外 `09-error-resource-not-found-light.png`、`10-naming-help-light.png`、`11-drain-help-light.png`、`12-kafka-mirror-search-dark-1366.png`；第二轮新增 `13-account-menu-light.png`/`14-account-menu-dark.png`（账号菜单展开）、`15-sidebar-collapsed-light.png`/`16-sidebar-collapsed-dark.png`（折叠侧栏）。

### 3.2 回归

- `npm --prefix studio-e2e run check` 退出 0。
- `cargo build --locked --bin flowra-studio -j 1` 退出 0（Studio 将 `studio/app.js`、`app.css` 通过 `include_str!` 嵌入二进制，修改前端后必须重编译，避免测到旧资产）。
- `T02_EVIDENCE_DIR=<target 临时目录> node studio-e2e/t02-framework.mjs`：`ok:true`、136 条断言、20 张临时截图（不覆盖 T02 历史证据）。
- `T02_VISUAL_EVIDENCE_DIR=<target 临时目录> node studio-e2e/t02-visual.mjs`：`ok:true`、64 组矩阵、9 张临时截图；骨架/列表几何仍一致（filterBarHeight 36/36、colHeight 38/38、rowHeight 68/68、headerTop 222/222、firstRowTop 260/260，差值 0），1366 节点搜索提示完整，`http401` 仍只来自匿名启动 `GET /api/v1/studio`。
- `node studio-e2e/run.mjs`：`ok:true`（F06a 既有浏览器断言）。
- `T01_WALKTHROUGH_SHOTS=<target 临时目录> T01_WALKTHROUGH_REPORT=<target 临时目录> node studio-e2e/t01-walkthrough.mjs`：`ok:true`（23 截图、8 观察、9 源码缺口；临时证据不覆盖 T01 历史证据）。
- Rust：`cargo fmt --all -- --check` 退出 0；`cargo clippy --locked --workspace --all-targets -- -D warnings` 退出 0；`cargo test --locked --workspace -j 1` 退出 0，63 套件、389 通过、0 失败、51 忽略。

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
10. 返工第一次运行仍看到旧说明与旧下拉文本：根因是 `flowra-studio` 通过 `include_str!` 嵌入 `studio/app.js`/`app.css`，仅改源文件未重编译；按上述构建命令重编译后页面呈现新版本。
11. 返工第二次运行 `error.validation-structured` 失败：校验摘要与字段错误仍用上下文通用影响/下一步覆盖 `ERROR_GUIDANCE.unknown_column`；改为优先使用错误码专属对象外的影响/下一步，字段级用较短 `fieldNext`，重跑 48 条断言通过。
12. 第二轮图标返工首次 T03 运行即 56 条断言通过（后补充 `docs.studio-icon-policy` 一条并重跑为 57 条）；此前已构建 `flowra-studio` 嵌入资产，未出现旧资产回退。未删除任何旧断言；保留上述全部历史失败。

## 4. 未做与边界

- 不实现插件中心离线导入、内存加载/卸载或容量（T10–T13）；不实现真实 Kafka 消息收发（T03 只做名称/流向/限制与选型，历史 K01/K02 证据另见 [Kafka 导出](../kafka-export.md)）；不修改 Rust 运行时逻辑、协议、权限、持久化或 CI。
- 未覆盖生产 HTTPS/mTLS 证书身份下的登录错误与浏览器证书流程（沿用历史证据）；未跑真实 MySQL 同步外部夹具（本地 `f13.mjs`/`p06.mjs`/`kafka-wizard.mjs` 需要隔离 MySQL/PostgreSQL/Kafka 环境）；移动端专项延期，不作为本轮门槛。`unknown_column` 具体指引用隔离请求模拟响应验证，未连接真实外部数据库夹具；`p06.mjs` 的下拉选项断言仍可由“Rust 原生”文本满足，未在无外部夹具环境运行。
- 远端 CI 延至全部任务完成后统一验证；本轮中间提交带 `[skip ci]`，未发起/查询/等待/重跑远端 CI。
