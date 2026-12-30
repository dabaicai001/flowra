# T02 导航、页面框架与设计系统实现记录

> 实现者自评（DSH），2026-12-30。分支 `codex/v02-t02`，基线 `17f0826`（含 T01 成果）。本文件是 [UI-01 设计语言](../../ui-01.md) 与 [T02 评审输入](review.md) 的继任实现记录，并同步更新 [Studio 交互设计](../../studio.md)。仅本地开发验证，不等于生产就绪；远端 CI 延至全部任务完成后统一验证。2026-12-30 首轮修订按 Codex REVISE 统一验收口径并以真实断言替换两条占位断言（80→84 项断言）；同日第二轮 Codex REVISE 按用户 UI 返工要求重做账号弹出菜单与整页视觉，补充长用户名、轮询、会话失效、移动筛选与视口遮挡实测（84→111 项断言），并新增同视角改前/改后截图。历史断言、截图与失败记录保留在 Git 历史与 `t02/before/`；第二轮细节见第 7 节。

## 1. 输入、边界与静态打包核对

- 输入：T01 [页面树](page-tree.md)、[入口与缺口](entry-gap-matrix.md)、[角色动作表](roles-actions.md)、[评审](review.md)；[Studio 设计规范](../../studio.md)、[UI-02](../../ui02.md)、`crates/flowra/src/studio.rs`、`crates/flowra/src/studio/auth.rs`、`studio/index.html`、`studio/app.css`、`studio/app.js`、`studio-e2e/workflow.mjs`。
- 静态资源打包：`crates/flowra/src/studio.rs` 继续用 `include_str!` 内嵌 `studio/index.html`、`studio/app.css`、`studio/app.js`，`serve_static` 仅响应 `/`、`/index.html`、`/assets/app.css`、`/assets/app.js`、`favicon.ico`；保留严格 CSP（`default-src 'self'; script-src 'self'; style-src 'self'`）、`no-cache`、`nosniff`、`DENY`。本卡未拆分资源、未引入 CDN/外链字体/外部依赖，未改登录、证书、mTLS 身份或管理代理边界。
- 登录与升级：保留 `--auth-file` / 密码 / OIDC / 浏览器证书映射、会话 Cookie 与原有 `/api/v1/auth/*` 行为。前端新增“登录失效”处理：401 时清空用户态内存与 DOM 数据、停止轮询、显示重新登录提示，登录成功后整页重载；不把上一账号的草稿、同步或节点数据留在页面。
- 旧链接与草稿：`#/builder`、`#/drafts`、`#/syncs`、`#/queue`、`#/nodes`、`#/sync?syncId=…&step=…` 与 `draft`、`node`、`newGroup` 参数保持可用；旧草稿缺失 `position`、`edges`、`scheduling`、`nodes[].config` 时在前端归一化打开，保留已有配置与修订，不静默重置。隐藏的 SQL 入口保持 `SQL_ENTRY_ENABLED=false`，所有页面均不渲染。

## 2. 导航与信息架构

- 主导航仅发布已实现入口，按分组顺序为：**工作流**（创建工作流 `#/builder`、草稿 `#/drafts`）→ **运行任务**（同步任务 `#/syncs`、调度队列 `#/queue`）→ **集群**（集群节点 `#/nodes`）。
- **个人**入口独立于主导航：侧栏底部 `<section class="personal" aria-label="个人">` 内含 `#session`，默认仅渲染单行账号按钮（头像、截断用户名、展开指示），角色及“我的权限”“退出登录”位于账号弹出菜单；移动端按钮位于顶部右侧并向下弹出。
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
- **筛选与分页**：`.filter-bar`、`.filter-tabs`、`.filter-search`、`.filter-select`、`pager()`（上一页/下一页、`第 x / y 页 · 共 n 项`、focus 保留）；同步、草稿、节点共享。2026-12-30 返工后筛选为带计数的紧凑胶囊按钮，零计数状态隐藏（当前选中除外），移动端单行横向滚动且当前项自动滚入视区；草稿页搜索与总数合并到同一工具栏。
- **消息与错误详情**：`notice()`、`errorNotice()`（`role="alert"`、错误码、路径、下一步/重试、可展开 JSON 错误详情）用于同步列表、节点、队列；同步详情错误增加可展开错误详情；toast/banner 保留 `role=status`/`aria-live`。
- **表单校验与危险操作**：保留字段级 `.field.invalid`、`aria-invalid`、`field-error`；点击危险操作进入**模态确认**（标题、说明、取消/确认、Esc/遮罩关闭、danger 样式与初始焦点落在取消），不再使用原生 `confirm()`。
- **弹窗无障碍**：`openModal()` 使用原生 `<dialog>` + `showModal()`，`aria-labelledby`/`aria-label`，显式 Tab 焦点循环（过滤 SVG 等非 HTML 控件），关闭（按钮/Esc/确认）销毁并**焦点返回触发控件**；“我的权限”、未保存离开、退出、新建/删除草稿确认复用同一组件。账号菜单项“我的权限”先关闭菜单再以账号按钮为 trigger 打开弹窗，实测 Esc 与关闭按钮均返回 `#session-account`。
- **键盘导航**：首元素“跳到主内容”链接（`#skip-main`，键盘聚焦可见，激活后聚焦 `main#view`）；Tab 可依次到达侧栏链接并用 Enter 进入“同步任务”；账号按钮支持 Enter/Space 开关、ArrowDown/ArrowUp 打开并聚焦首/末项，菜单内方向键/Home/End 移动、Esc 关闭并归还焦点、Tab 关闭菜单且不困住焦点；导航、筛选、分页、表格展开可键盘操作；移动端保留底部导航与顶部账号入口。
- **响应式**：1440 桌面、1024 中间宽度、390 窄屏明暗、展开/折叠状态真实视口截图与 `scrollWidth <= innerWidth+1` 断言；390px 账号菜单向下且不越界，底部导航不遮挡列表末尾与分页（`elementFromPoint` 命中分页按钮）；`prefers-reduced-motion` 继续关闭动画。

## 5. 逐条对照 T01 评审承接

| T01 评审项 | T02 处理 | 证据 |
| --- | --- | --- |
| 1 导航/首页信息架构 | 已实现分组导航与个人独立入口（单行账号按钮+弹出菜单）；未实现入口不发布；角色默认落点保留 | 导航断言、`desktop-1440-home-light-menu-open.png` |
| 2 筛选/分页/滚动不持久、无 404 | 同步/草稿/节点/队列查询入 URL，返回恢复筛选/分页/滚动；未知路由显示不存在页 | `report.json` 深链/返回/刷新断言 |
| 5 错误定位与详情 | 统一 `errorNotice`/错误详情/重试，字段级错误保留，弹窗焦点统一 | `report.json`、`06-unsaved-dialog.png` |
| 6 向导无返回入口（缺连接管理仍归 T06） | 同步向导补“← 返回同步任务”并保留列表上下文；连接生命周期仍由 T06 承接 | `05-sync-draft-detail.png` |
| 7 无权限仅回退/无说明 | 显式“无权访问该页面”说明 + 可访问入口，导航仍按 `readable` 隐藏，服务端为准 | `12-designer-permission-denied.png` |
| 8 术语统一 | 未在 T02 大规模替换文案（归 T03）；导航分组使用工作流/运行任务/集群/个人 | 本文件第 2 节 |
| 11 空集/离线/加载失败 | 保留并统一错误/空状态样式；工作流首页空插件分组合并提示；队列、节点保留搜索无结果空状态与清除入口；离线重连/`server_busy` 保持 | 既有 `run.mjs`、T02 报告与 `desktop-1440-home-light.png` |

## 6. 未验证范围、回退与证据

- 本地证据：`docs/v02/design/screenshots/t02/` 下 `report.json`（`ok:true`、111 项断言、18 张 `fw-*.png` 截图，`pageErrors=[]`，`seriousConsoleErrors=[]`）、`visual-report.json` 与 17 张当前版视口截图；`before/` 保留同视角改前截图与基线指标。测试脚本 `studio-e2e/t02-framework.mjs` 在隔离 `dev_cluster`（1 Coordinator + 2 Worker + Studio 账号文件，含长用户名管理身份，无外部数据库）用无头 Chromium 实测旧草稿/深链、草稿与同步列表筛选分页滚动及返回恢复、未保存离开、危险/权限弹窗焦点与关闭返回、账号弹出菜单（默认隐藏、点击/键盘、Tab、Esc、外部点击、权限弹窗焦点返回、退出登录、轮询重绘、会话失效卸载、长用户名、移动端/折叠侧栏定位）、移动筛选单行与键盘可达、实际视口底部导航遮挡、节点/队列 URL、390/1024/1440 与明暗、登录失效清空与设计者受拒页。测试后临时目录、账号、进程与端口均已清理。
- 既有回归（2026-12-30 第二轮返工重新实测）：`npm --prefix studio-e2e run check`、`npm --prefix studio-e2e run test`（F06a `run.mjs`，`ok:true`）、`node studio-e2e/t01-walkthrough.mjs`（隔离临时证据目录，`ok:true`、23 图、8 观察问题、9 源码缺口）、`cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked --workspace -j 2`（退出 0）均通过。此前首轮默认并行度下 Windows `rustc` 出现 `STATUS_STACK_BUFFER_OVERRUN` 编译崩溃（未改动 Rust 源码），限定 `CARGO_BUILD_JOBS=2` 后通过，历史记录保留。`workflow.mjs` 已适配账号菜单（登录等待 `session-account`、默认菜单隐藏、经菜单退出登录）并通过 `node --check`；其完整运行仍需预构建 MySQL 源/目标与 11 个算子包，本次未启动外部夹具，四角色核心流程历史结果保留于 UI-02/T01 记录，T02 实测覆盖 admin/designer/编辑中/长用户名账号与隔离。未改动 Rust 运行时/协议；远端 CI 延至 T41 后统一运行，本卡未运行远程 CI。
- 回退：整套回切本次提交的 `studio/index.html`、`studio/app.css`、`studio/app.js` 与测试/文档；静态路由、CSP、登录策略、旧草稿格式和旧 hash 均保持兼容，无数据或协议迁移。未实现入口继续由后续卡承接，不因回退丢失已保存草稿/同步/审计。
- 生产影响：无持久化、权限模型、插件、调度或协议改动；T02 仅本地开发范围界面与浏览器测试，不代表生产就绪。安全边界仍由服务端权限、Studio 代理和 TLS/会话测试负责。

## 7. 2026-12-30 第二轮 UI 返工（Codex REVISE）

- **账号弹出菜单**：`studio/index.html` 移除 `.personal` 内可见“个人”标题，保留 `aria-label="个人"`；新增 `chevron-down`/`chevron-up`/`log-out` 本地 Lucide 符号。`studio/app.js` 新增 `buildAccountMenu`、`openAccountMenu`/`closeAccountMenu`、`positionAccountMenu` 与文档级监听管理：默认只渲染 `#session-account`，`#session-menu` 置 `hidden`；`role="menu"` 内为身份摘要（头像、完整用户名、角色、节点与目录修订）、分隔线、“我的权限”“退出登录”两个 `role="menuitem"`（仅 `loginEnabled` 时渲染退出）。菜单使用 `position: fixed` 计算坐标：空间足够优先向上，桌面展开贴账号按钮左缘，折叠侧栏贴图标栏右侧，≤760px 右对齐于顶部账号按钮并向下，所有方向按视口 12px 边距钳制并限制最大高度滚动。Esc 关闭并归还焦点到账号按钮；Tab 关闭菜单且不困在隐藏菜单中；点击外部/再次点击关闭；方向键/Home/End 与 Enter/Space 可用；点击“我的权限”先关闭菜单，再以账号按钮为 trigger 打开原 `<dialog>`；轮询 `render()` 调用 `updateSession()` 时按身份 key 原地复用菜单、不重建/关闭，会话失效或登出在 `teardownAccountMenu()` 卸载菜单并解除全局监听；同步列表/详情轮询在 `state.expired` 或 `state.boot` 为空时不再续约定时器。
- **整页视觉修正（改前 → 改后）**：
  - 侧栏底栏：改前显示“个人”标题、头像、身份、角色徽标、“我的权限”“退出”多行拥挤；改后仅一行 42px 账号按钮（头像 28px、截断用户名、展开指示），角色与操作收进菜单；折叠侧栏仅头像+指示，`aria-label` 保留完整身份与角色，弹出菜单向右上避让不裁切。
  - 390px 同步页：改前顶栏右侧常驻“我的权限/退出”文字按钮，筛选 5 项换行为 4+1，“草稿”孤立第二行；改后顶部统一账号按钮，菜单向下不越界（`menuTop=56, menuRight=378 < 390`）；状态筛选改为单行胶囊（当前筛选含 `全部 25 / 草稿 25`，零计数隐藏，群组 `scrollWidth=366=clientWidth`，单行、触控高度 40px），多状态横向滚动时自动将当前项滚入视区；卡片移动端改为名称/状态、执行节点/延迟、阶段三行网格，减少散乱。
  - 底部导航遮挡：改前全页截图因 `position: fixed` 把底栏定格在视口中段而穿过列表行，实际 390px 视口改前已可滚到末尾；改后主视图底部留白增至 `98px + safe-area`，`scroll-padding-bottom` 96px，并用实际视口截图 `mobile-390-dark-syncs-list-end.png` 与 `elementFromPoint` 命中“下一页”断言锁定（改后 `navTop=777`、`pagerBottom=746`、`lastRowBottom=663`，改前 `navTop=781`、`pagerBottom=756`、`lastRowBottom=679`）。
  - 工作流首页：改前数据源/行动算子/写入目标三个空分组各重复一句“尚未安装…Worker 重新加载”；改后空类型合并为一条“尚未安装 数据源、行动算子、写入目标 插件…”提示，保留非空分组。
  - 草稿页：改前搜索框与“共 N 个草稿”分别位于筛选条与列表工具条；改后同一 `.drafts-toolbar` 内桌面左右排列（总数 `margin-left:auto`），390px 上下排列间距 10px、卡片间距 ≥12px；卡片内边距/操作区间距统一。
  - 节点卡片：改前 44px 图标与 15–16px 标题仅靠行高居中，长“已注册插件 1 / 256”标签与插件徽标挤在 92px 标签列中折成两行；改后图标与标题同高 40px 对齐（实测 `avatarTop/Bottom 266/306`、`titleTop/Bottom 266/306`），插件计数与徽标改为独占整行的 `.node-plugins` 区块，插件 ID 单行完整显示。
  - 统一导航分组间距/链接高度、卡片内边距、标题正文层级、图标文字居中、胶囊筛选、按钮/图标点击区与明暗色令牌；保留既有业务范围、SQL 隐藏、无新入口。
- **测试适配与新增断言**：`t02-framework.mjs` 84→111 项断言（新增默认菜单隐藏、账号按钮可访问名、菜单打开/点击外部/再次点击/Esc/Tab/方向键/Enter、权限弹窗返回账号按钮、轮询重绘保持菜单与焦点、390px 菜单向下越界、筛选单行/键盘/激活、底部导航实际视口命中、草稿搜索计数间距、折叠侧栏菜单、会话失效卸载菜单、设计者/长用户名菜单身份、长用户名桌面/移动截断）；`run.mjs` 适配 `#session-account` 目录修订与默认菜单隐藏；`t01-walkthrough.mjs` 适配账号菜单打开权限弹窗与退出登录（隔离临时目录实测 `ok:true`）；`workflow.mjs` 适配登录等待与菜单退出并过语法检查。旧 `01`–`12` 截图与历史记录保留；新证据文件前缀为 `fw-` 与 `visual-report.json`。修正过程失败记录：首次断言因 `position: fixed` 元素 `offsetParent===null` 误判菜单不可见，改为 `getClientRects().length` 后通过；轮询测试首次 POST 缺少 `expectedRevision` 返回 409，改为先 GET 取修订并用“修订 2”进度文本等待重绘后通过；均未删除或放宽断言。
