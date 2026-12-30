# T02 导航、页面框架与设计系统实现记录

> 实现者自评（DSH），2026-12-30。分支 `codex/v02-t02`，基线 `17f0826`（含 T01 成果）。本文件是 [UI-01 设计语言](../../ui-01.md) 与 [T02 评审输入](review.md) 的继任实现记录，并同步更新 [Studio 交互设计](../../studio.md)。仅本地开发验证，不等于生产就绪；远端 CI 延至全部任务完成后统一验证。2026-12-30 修订：按 Codex REVISE 意见统一验收口径，并以真实断言替换两条占位断言，补充草稿返回滚动、队列直达刷新、侧栏键盘导航与弹窗关闭焦点返回实测（80→84 项断言）。

## 1. 输入、边界与静态打包核对

- 输入：T01 [页面树](page-tree.md)、[入口与缺口](entry-gap-matrix.md)、[角色动作表](roles-actions.md)、[评审](review.md)；[Studio 设计规范](../../studio.md)、[UI-02](../../ui02.md)、`crates/flowra/src/studio.rs`、`crates/flowra/src/studio/auth.rs`、`studio/index.html`、`studio/app.css`、`studio/app.js`、`studio-e2e/workflow.mjs`。
- 静态资源打包：`crates/flowra/src/studio.rs` 继续用 `include_str!` 内嵌 `studio/index.html`、`studio/app.css`、`studio/app.js`，`serve_static` 仅响应 `/`、`/index.html`、`/assets/app.css`、`/assets/app.js`、`favicon.ico`；保留严格 CSP（`default-src 'self'; script-src 'self'; style-src 'self'`）、`no-cache`、`nosniff`、`DENY`。本卡未拆分资源、未引入 CDN/外链字体/外部依赖，未改登录、证书、mTLS 身份或管理代理边界。
- 登录与升级：保留 `--auth-file` / 密码 / OIDC / 浏览器证书映射、会话 Cookie 与原有 `/api/v1/auth/*` 行为。前端新增“登录失效”处理：401 时清空用户态内存与 DOM 数据、停止轮询、显示重新登录提示，登录成功后整页重载；不把上一账号的草稿、同步或节点数据留在页面。
- 旧链接与草稿：`#/builder`、`#/drafts`、`#/syncs`、`#/queue`、`#/nodes`、`#/sync?syncId=…&step=…` 与 `draft`、`node`、`newGroup` 参数保持可用；旧草稿缺失 `position`、`edges`、`scheduling`、`nodes[].config` 时在前端归一化打开，保留已有配置与修订，不静默重置。隐藏的 SQL 入口保持 `SQL_ENTRY_ENABLED=false`，所有页面均不渲染。

## 2. 导航与信息架构

- 主导航仅发布已实现入口，按分组顺序为：**工作流**（创建工作流 `#/builder`、草稿 `#/drafts`）→ **运行任务**（同步任务 `#/syncs`、调度队列 `#/queue`）→ **集群**（集群节点 `#/nodes`）。
- **个人**入口独立于主导航：侧栏底部 `<section class="personal" aria-label="个人">` 内含 `#session`（身份、角色、我的权限、退出），与主导航分离；移动端在顶部栏右侧显示。
- **未实现入口不发布**：数据连接管理（T06）、插件中心（T10–T13）、系统管理/账号与审计（T14–T18）当前不生成导航链接、按钮或占位页面；导航分组结构已为后续卡预留同组插槽。不发布隐藏链接、不伪造页面。
- 无权限不再是无声回退：`viewAllowed()` 不通过的显式路由显示“无权访问该页面”说明（`data-testid="permission-denied"`），解释缺失的读取权限与服务端最终判定，提供可访问页面入口；未知路由显示“页面不存在”（`data-testid="not-found"`）并可返回工作区。仅初始 `/` 依据角色默认落到首个可读页面（如 operator 落同步任务）。

## 3. 路由、上下文与恢复

| 场景 | URL / 状态契约 | 实现与验证 |
| --- | --- | --- |
| 同步列表筛选/搜索/分页 | `#/syncs?status=<filter>&q=<搜索>&page=<n>` | 状态写入地址；筛选切换、搜索、翻页使用 `history.replaceState`，进入详情后浏览器返回或详情“← 同步任务”保留筛选与页码 |
| 草稿搜索/分页 | `#/drafts?q=<搜索>&page=<n>` | 每页 12；搜索为空不写入参数；刷新回到原页；从第 2 页进入草稿再返回恢复页码与滚动 |
| 节点筛选/分页 | `#/nodes?status=online&q=<搜索>&page=<n>` | 状态筛选 + 搜索 + 每页 12 |
| 调度队列分页 | `#/queue?cursor=<c>&page=<n>` | 服务端 cursor 入 URL，游标栈存 sessionStorage；翻页/刷新保留位置；直达带查询地址刷新仍保留队列页与游标 |
| 草稿深链 | `#/builder?draft=<id>&node=<nodeId>` | 节点选择、删除/添加节点后同步 hash；刷新回到同一草稿与节点 |
| 同步草稿深链 | `#/sync?syncId=<id>&step=1..5` | 刷新回到同一草稿与步骤；向导提供“← 返回同步任务”并沿用列表返回地址 |
| 返回保留滚动 | 以当前 hash 为键在内存/sessionStorage 记录 `scrollY`；`popstate` 触发时手动恢复，不使用浏览器自动滚动 | 同步列表筛选+第 2 页滚动后进入详情再返回，筛选、页码、滚动恢复（容差见测试报告）；`history.scrollRestoration="manual"` |
| 未保存离开 | 当前草稿 `state.dirty` 或同步表单 `state.syncFormDirty` | 离开当前对象（导航链接、内部 `go`、浏览器返回）弹出可访问确认；取消回退 URL 并保留输入/焦点；确认后离开；`beforeunload` 同步触发浏览器离开确认 |
| 未知路由 | 任意其他 hash | 显示“页面不存在”，不静默伪装成首页 |

所有新增页面动作仍走既有同源管理 API；本卡未增删后端操作或资源，`docs/ai-coverage.json` 的动作/资源覆盖不变；页面未新增需要 AI CLI 同步的动作。

## 4. 共享组件与无障碍基线

- **令牌与主题**：沿用 `:root` / `[data-mode="dark"]` / `[data-theme]` 语义令牌、明暗、四套强调色、系统字体、本地 Lucide symbol、6/8px 圆角、本地资源；新增组件只用语义令牌，无写死颜色。
- **页面框架**：`pageHead()`、`.page-subtitle`、`.detail-head`、`.detail-grid`、`.section-card`；同步详情头统一为详情头样式。
- **表格**：`.data-table-wrap`/`.data-table`（队列改用语义 `<table>`，含 `caption.sr-only`、表头、可展开运行详情）；预览/映射表沿用既有表样式并统一容器。
- **筛选与分页**：`.filter-bar`、`.filter-tabs`、`.filter-search`、`.filter-select`、`pager()`（上一页/下一页、`第 x / y 页 · 共 n 项`、focus 保留）；同步、草稿、节点共享。
- **消息与错误详情**：`notice()`、`errorNotice()`（`role="alert"`、错误码、路径、下一步/重试、可展开 JSON 错误详情）用于同步列表、节点、队列；同步详情错误增加可展开错误详情；toast/banner 保留 `role=status`/`aria-live`。
- **表单校验与危险操作**：保留字段级 `.field.invalid`、`aria-invalid`、`field-error`；点击危险操作进入**模态确认**（标题、说明、取消/确认、Esc/遮罩关闭、danger 样式与初始焦点落在取消），不再使用原生 `confirm()`。
- **弹窗无障碍**：`openModal()` 使用原生 `<dialog>` + `showModal()`，`aria-labelledby`/`aria-label`，显式 Tab 焦点循环（过滤 SVG 等非 HTML 控件），关闭（按钮/Esc/确认）销毁并**焦点返回触发控件**；“我的权限”、未保存离开、退出、新建/删除草稿确认复用同一组件；实测 Esc 与关闭按钮均返回触发按钮。
- **键盘导航**：首元素“跳到主内容”链接（`#skip-main`，键盘聚焦可见，激活后聚焦 `main#view`）；Tab 可依次到达侧栏链接并用 Enter 进入“同步任务”；导航、筛选、分页、表格展开可键盘操作；移动端保留底部导航与顶部个人入口。
- **响应式**：1440 桌面、1024 中间宽度、390 窄屏明暗截图与 `scrollWidth <= innerWidth+1` 断言；`prefers-reduced-motion` 继续关闭动画。

## 5. 逐条对照 T01 评审承接

| T01 评审项 | T02 处理 | 证据 |
| --- | --- | --- |
| 1 导航/首页信息架构 | 已实现分组导航与个人独立入口；未实现入口不发布；角色默认落点保留 | 导航断言、`01-navigation-desktop.png` |
| 2 筛选/分页/滚动不持久、无 404 | 同步/草稿/节点/队列查询入 URL，返回恢复筛选/分页/滚动；未知路由显示不存在页 | `report.json` 深链/返回/刷新断言 |
| 5 错误定位与详情 | 统一 `errorNotice`/错误详情/重试，字段级错误保留，弹窗焦点统一 | `report.json`、`06-unsaved-dialog.png` |
| 6 向导无返回入口（缺连接管理仍归 T06） | 同步向导补“← 返回同步任务”并保留列表上下文；连接生命周期仍由 T06 承接 | `05-sync-draft-detail.png` |
| 7 无权限仅回退/无说明 | 显式“无权访问该页面”说明 + 可访问入口，导航仍按 `readable` 隐藏，服务端为准 | `12-designer-permission-denied.png` |
| 8 术语统一 | 未在 T02 大规模替换文案（归 T03）；导航分组使用工作流/运行任务/集群/个人 | 本文件第 2 节 |
| 11 空集/离线/加载失败 | 保留并统一错误/空状态样式；队列、节点新增搜索无结果空状态与清除入口；离线重连/`server_busy` 保持 | 既有 `run.mjs` 与 T02 报告 |

## 6. 未验证范围、回退与证据

- 本地证据：`docs/v02/design/screenshots/t02/` 下 `report.json`（`ok:true`、84 项断言、12 张截图）与截图；测试脚本 `studio-e2e/t02-framework.mjs` 在隔离 `dev_cluster`（1 Coordinator + 2 Worker + Studio 账号文件，无外部数据库）用无头 Chromium 实测旧草稿/深链、草稿与同步列表筛选分页滚动及返回恢复、未保存离开、危险/权限弹窗焦点与关闭返回、跳转主内容与侧栏键盘导航、节点/队列 URL、390/1024/1440 与明暗、登录失效清空与设计者受拒页。测试后临时目录、账号、进程与端口均已清理。
- 既有回归（2026-12-30 修订轮重新实测）：`npm --prefix studio-e2e run check`、`npm --prefix studio-e2e run test`（F06a `run.mjs`，`ok:true`）、`cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked -p flowra --lib studio:: -j 2`（6 项）、`cargo test --locked --workspace -j 2`（63 个测试目标：389 通过、0 失败、51 忽略外部环境用例）均通过。此前第一次完整工作区测试使用默认并行度时 Windows `rustc` 出现 `STATUS_STACK_BUFFER_OVERRUN` 编译崩溃（未改动 Rust 源码）；限定 `CARGO_BUILD_JOBS=2` 重跑通过，两次结果均保留。`workflow.mjs` 的删除确认已适配模态对话框（`node --check` 通过）；其完整运行需要预构建 MySQL 源/目标与 11 个算子包，本卡未重新启动，四角色核心流程的历史结果保留于 UI-02/T01 记录，T02 实测覆盖 admin/designer 会话切换与隔离。未改动 Rust 运行时/协议；远端 CI 延至 T41 后统一运行。
- 回退：整套回切本次提交的 `studio/index.html`、`studio/app.css`、`studio/app.js` 与测试/文档；静态路由、CSP、登录策略、旧草稿格式和旧 hash 均保持兼容，无数据或协议迁移。未实现入口继续由后续卡承接，不因回退丢失已保存草稿/同步/审计。
- 生产影响：无持久化、权限模型、插件、调度或协议改动；T02 仅本地开发范围界面与浏览器测试，不代表生产就绪。安全边界仍由服务端权限、Studio 代理和 TLS/会话测试负责。
