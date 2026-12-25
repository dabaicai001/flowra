# Studio 交互设计

[P01a](p01.md) 的原生插件沿用目录与动态表单（已通过本地与远端 CI 验收，仅宿主侧）。编辑器只提供受限预览；F13 同步向导使用历史进程协议，[P06c](p06c.md) 已在同一向导接入 Rust 原生插件配对、检查点与待确认重试（仅本地开发范围验收，不代表生产就绪）。P03、P06 共同验收逐用户认证、连接和预览权限、撤权与审计（R16）尚未完成。

[首页](../README.md) · [插件契约](plugins.md) · [运行语义](streaming-cdc.md)

Studio 是计划中的默认操作入口。用户完成首次同步时无需终端、SQL 或手写配置文件。首屏优先展示需要处理的异常和创建任务入口，已有任务按异常、等待资源、运行中、已暂停、已完成筛选。

[F06](f06.md) 已交付本地节点编辑、插件目录、草稿、受限数据预览和集群节点列表。[F06a](f06a.md) 新增运行设置、只读分配试算和调度队列。[F07](f07.md) 已在真实 Chromium 中复核页面流程、页面与 AI 的双向一致性、只读身份和断连恢复；组件部署与界面故障定位见[部署手册](deployment.md)和[排障手册](troubleshooting.md)。[F13](f13.md) 已交付本机单表同步的五步向导、进度与延迟、暂停恢复、校准范围预览与诊断；凭证管理、画布、多表任务中心与更完整的停止/删除流程仍在规划中。

## Material You 设计语言（Studio 前端强制规范）

Studio 前端采用 **Material You（Material 3）设计语言**。现有实现是 [studio/app.css](../studio/app.css) 中一套原生 CSS 设计令牌与组件，配合 [studio/index.html](../studio/index.html) 和 [studio/app.js](../studio/app.js) 的内联 Material 图标；不是官方 Material Components Web 依赖，也不使用外部 CDN 字体或图标。后续向导、画布和任务中心等 Studio 页面必须沿用下列令牌与组件规则，不再引入另一套视觉语言或按页面写死颜色。

### 颜色角色与配色

页面只使用 **角色令牌**，不直接使用十六进制颜色；组件通过 `var(--md-sys-color-*)` 取色，以保证浅色/深色、状态和对比度调整集中在一处。

| 角色组 | 令牌 | 用途 |
| --- | --- | --- |
| 主色 | `primary`、`on-primary`、`primary-container`、`on-primary-container` | 主操作（保存、运行预览、添加节点）、品牌图形、焦点、选中态和强调图标 |
| 次色 | `secondary`、`on-secondary`、`secondary-container`、`on-secondary-container` | 导航选中指示器、默认 tonal 按钮、节点胶囊选中态、主题图标悬停 |
| 第三色 | `tertiary`、`on-tertiary`、`tertiary-container`、`on-tertiary-container` | 信息提示、节点身份图标、类型 chip 和辅助视觉层次 |
| 错误 | `error`、`on-error`、`error-container`、`on-error-container` | 校验错误、字段边框/提示、拒绝与危险操作文案 |
| 表面与容器 | `surface`、`surface-container-lowest/low/container/high/highest`、`on-surface`、`on-surface-variant`、`outline`、`outline-variant` | 页面底色、目录/内容卡片、输入填充、表头、预览面板、分隔线和次级文本；用 tonal elevation 替代厚阴影/重边框 |
| 反色与状态 | `inverse-surface`、`inverse-on-surface`、`inverse-primary`、`scrim`，以及扩展的 `success`/`warning` 及各自 container | Snackbar、原始 JSON 代码块；成功/等待状态用语义容器色 |

Material You 的动态配色以 **种子色派生的调色板**体现：`html[data-theme]` 当前提供 `teal`（青瓷，默认）、`iris`（鸢尾，紫色基线）和 `amber`（琥珀）三套角色齐全的浅色方案。顶栏调色板图标按钮在浏览器本地切换配色并以 `localStorage` 的 `flowra-studio-theme` 记住选择（失败时自动回到默认 `teal`，不阻塞页面），对应 `data-theme` 和 `aria-label` 随主题更新。后续若接入更多种子色或壁纸取色，应生成完整色调角色并对所有角色做对比度测试，而不是只换主色。

当前仅实现浅色方案；深色方案、系统 `prefers-color-scheme` 自动切换、壁纸/用户主色动态采样的 HCT 生成器和官方动态取色服务未交付，不能声明“完整动态取色”。状态色是 Material 角色之外的扩展语义令牌，保持与 error 区分；信息、警告、成功和普通文本必须成对使用容器色与 `on-*` 前景色。

### 形状、层级与字体

| 类别 | 规范（`app.css` 令牌） |
| --- | --- |
| 形状 | `--md-shape-xs` 4px、`sm` 8px、`md` 12px、`lg` 16px、`xl` 28px、`full` 999px。大卡片/空状态/面板 28px；内容卡片 20–24px；输入框 12px（多行 JSON 16px）；Chip 8px；按钮、搜索条、导航胶囊为 full pill；品牌标记和空状态图标使用 Material You 的表达性不对称圆角（如 `16 16 16 6`） |
| 表面层级 | 外框使用 `surface-container-low`，工作区使用 `surface`，最近草稿和首页图形底板使用 `secondary-container`，目录和设置使用 `surface-container`；主体编辑面板/插件卡 `surface-container-lowest`；输入框与表头 `surface-container-high/highest`；预览容器 `surface-container-low`；成功/错误/提示分别用对应 tonal container；卡片默认无重边框、无厚阴影，浮层 Snackbar 使用 `elevation-3` |
| 字体 | 字体栈 `Roboto → Noto Sans SC → PingFang SC → Microsoft YaHei → Segoe UI → system-ui`；代码/JSON 用 `Roboto Mono → Cascadia Code → Consolas`。页面标题 32px、页面副标题 14px、面板标题 22–25px、卡片标题 17–19px、正文 14px、辅助文本 12px、控件标签 13px；通用字重 400/500，关键状态可用 600，避免大面积粗黑 |
| 重点与可访问性 | 焦点统一使用 3px `primary` `:focus-visible` 外轮廓；错误字段同时使用 `error-container` 填充、2px `error` 内边框、`error` 标签/错误文本和可读错误路径，不能只靠颜色；正常/悬停/按下/禁用/`aria-busy` 状态均保留 |

### 组件规范

- **导航与布局**。顶栏只保留双叶品牌、调色板和当前身份，目录修订与服务信息按需查看。宽屏使用 92px 导航栏，图标下方是文字，选中胶囊使用 secondary-container。760px 及以下改用带安全区的底部导航。选中项标注 `aria-current=page`。首页只放新建、最近三份草稿和可搜索的插件目录，品牌返回首页。
- **编辑器**。宽屏并排放置插件、配置与预览，1240px 及以下将已有节点的目录收起，980px 及以下预览移到配置下方。运行设置收起时仍可核对策略。主界面不放开发编号、实现原理、安装命令或大段规则。插件权限在添加前展示，字段键、摘要、会话和作业 ID 放进可键盘展开的详情，错误只在相关操作附近说明恢复方式。
- **按钮**：默认 `.btn` 是 **tonal**（secondary-container）；`.btn.primary` 是 **filled**（primary/on-primary）；`.btn.outlined`、`.btn.ghost` 是 outlined/text 变体，危险操作使用 error-container 或 error 文本；全部为 pill 形状，高 40px（small 32px），带 Material 图标与文字间距、悬停 tonal 变化、按下轻微弹性缩放、禁用降低不透明度，支持键盘焦点。编辑器中运行预览为 filled，保存和试算为 tonal，校验为 text。
- **Chip 与状态**：`.badge` 是 8px 圆角的 tonal status chip，`accent` 用 primary-container、`ok` 用 success-container、`warn` 用 warning-container、`danger` 用 error-container、`info` 用 tertiary-container；可带 Material 图标。节点胶囊是 filter chip 形态，激活态用 secondary-container。
- **搜索与输入**：目录搜索是 pill filled search bar（`surface-container-highest` + 搜索图标 + 聚焦 2px primary 内描边）；草稿名称/表单字段用 filled text field 形状（无边框底色，聚焦出现 primary 内描边，错误出现 error-container 底色/error 内描边）；数字、选择、多行 JSON 使用相同的形状和状态词汇；Secret 引用字段禁用并说明凭证库未启用。
- **卡片与空状态**：插件卡、草稿卡、节点卡、预览结果和表单面板使用大圆角 tonal 容器；空状态包含 72px 的 container 色不对称圆角图标（照片/插件、添加、节点、草稿等分别使用语义图标），标题 22px/500，说明最多 560px 居中，并提供首选 tonal/filled 动作和次选 text 动作。
- **反馈与错误**：通知/提示用 tonal `.notice`（info=tertiary、warn=warning、error=error、ok=success）；校验摘要是 20px 圆角 tonal block，同时显示错误码 chip、JSON Pointer 和消息；Snackbar 使用反色 surface，3px 左边色条区分成功/错误；预览等待、完成、失败均在预览面板内以 tonal 状态块呈现，不能只靠颜色。
- **表格与代码**：结果表用 `surface-container-lowest` 背景、16px 圆角外框、`surface-container-high` 表头和细分隔线；原始 JSON `<pre>` 用 inverse-surface/inverse-on-surface、16px 圆角；长内容有界滚动/折叠。
- **动效**。导航指示器用 360ms 弹性过渡，页面和设置内容用 280ms 淡入上移，结果表用 300ms 缩放淡入，按压带状态层反馈。首页图形进入时旋转、连线流动一次。配色切换用角色色过渡。轮询状态不变时保持焦点，避免反复播放动画。使用 `--md-motion-standard` 和 `--md-motion-spring`，系统 `prefers-reduced-motion: reduce` 关闭元素和伪元素的过渡与动画。

### 实现位置与验证

- 令牌与所有组件样式：[studio/app.css](../studio/app.css)（`[data-theme]` 角色方案、`--md-shape-*`、`--md-elevation-*`、`--md-motion-*`）。
- Material 图标路径表与 `icon(name, size)`（使用 SVG DOM API，`aria-hidden="true"`、`focusable="false"`，不信任任何外部图标文本）、配色切换 `applyMaterialTheme` / `cycleMaterialTheme`：[studio/app.js](../studio/app.js)。
- 顶部应用栏、导航栏、首页矢量图、调色板 icon button 和品牌语义：[studio/index.html](../studio/index.html)。
- 回归：`npm --prefix studio-e2e run check`、`npm --prefix studio-e2e test`。浏览器验收断言默认 `data-theme=teal`，点击切换为 `iris` 后刷新页面仍保留，继续循环到 `amber` 再回到 `teal`；F06 的全部交互、错误定位、预览恢复与截图验收仍通过。
- F13 同步页面：`studio/app.js` 的 `/* Sync */` 区块、`studio/app.css` 的 `Sync wizard, task dashboard and calibration` 区块；使用现有颜色角色/形状/tonal/反馈令牌，不新增色值。同步列表、五步向导（`sync-stepper`、`sync-endpoint-grid`、`sync-mode-card`、`sync-confirm-check`、动态字段错误）、任务详情（`sync-dashboard`、`sync-metric-grid`、`sync-lag-block`）及校准范围预览（`sync-calibration`）的截图与真实浏览器用例见 [F13](f13.md)。`studio-e2e/f13.mjs` 由 `scripts/test_mysql_sync.py` 在 `FLOWRA_F13_BROWSER=yes` 时调用。
- P06c 原生同步页面：复用 `/* Sync */` 区块与既有 Material You 组件（`card`、`card-pad`、`notice warn/info/error`、`badge warn/ok/info/muted`、`btn primary`、`kv`），不新增 CSS 文件、颜色令牌或页面专属色值。`studio-e2e/p06.mjs` 由 `scripts/test_p06_sync.py` 在 `FLOWRA_P06_BROWSER=yes` 时调用：创建阶段走完五步向导并暂停，待确认阶段在 1440px 视口与 390×844 窄视口核对无横向溢出，截图见 [待确认输出](evidence/p06c/pending-output.png)、[已恢复仪表盘](evidence/p06c/recovered-dashboard.png) 与 [暂停仪表盘](evidence/p06c/paused-dashboard.png)。
- 设计语言变更必须同时更新本节、[F06 证据](f06.md) 中的截图/验证说明和浏览器用例；不得只改 CSS 而不更新规范或回归截图。

## F10 本地源预览

[MySQL 单表快照](f10.md) 复用编辑器的插件卡片、动态表单、运行设置与只读预览。填入 Worker 管理员配置的连接别名，留空表名用 `discover` 列表，指定表名查看字段，切换 `read` 读取样本。没有匹配摘要时显示等待，管理员检查授权并 reload。错误路径指向别名、表名或输入，详细预检可展开原始结果 JSON。整表暂存通过正式作业提交，下面的同步向导仍为后续设计。

[F11 增量配置](f11.md) 由源插件的动态表单提供（F12 起当前版本 0.3.0，F11 原为 0.2.0）。增量字段留空仅做快照，`start` 建立基线，续读填入上次成功句柄。订阅秒数默认 0。可保存草稿并重开，选择单台指定 Worker 后用 `discover` 检查表、日志配置及续读位置。缺失句柄检查 Worker 与暂存目录，断档需先核对日志和最后成功作业。预览不会建立基线或推进位点，正式提交仍使用管理 API/CLI。见[预览截图](evidence/f11/preview.png)。

[F12 目标插件](f12.md) 交付 `placement=outputs` 的 `sink` 类型、目录元数据与 `profile/schema_policy` 动态表单；本任务不修改 Studio 前端，编辑器仍只为 source/transform 提供预览，sink 的目标节点、只读 `inspect` 预览与向导由 F13 接入页面。当前通过 CLI/管理 API 提交目标作业并读取 `result.sink` 与结构变化错误；Studio 预览的“无目标写入”边界保持不变。

[F13](f13.md) 已把可信进程源/目标接入 Studio 的“同步”页面：主导航新增“同步”（`#/syncs`、`#/sync?id=…&step=…`）。五步向导从动态插件表单选择来源与目标并执行只读连接测试，选表后读取源字段与目标表结构，选择仅快照或全量加实时增量，核对自动映射/类型收窄/目标已有数据与账本冲突，并在确认页查看固定插件版本、输出等级、Worker 覆盖删除提示与日志预检后启动。执行中的详情页展示全量行数/分片（提交后精确值，明确标识估算范围）、目标账本序号与累计写入/删除、增量事务/变更/空闲批次、源位点、延迟状态与最近非空延迟；暂停等待安全批次边界，恢复从最后提交句柄继续；暂停/失败状态可打开校准范围预览，只有明确确认才提交带令牌的重新校准。诊断按错误/警告/信息分层，列出受影响表、最后有效位点/句柄、修复动作与可折叠历史/配置。页面只通过 `flowra-studio` 代理调用管理 API，不执行插件、不做目标写入；当前单表、同名列一对一映射，不支持改目标名、脱敏、自动建表或删除同步任务。

## 新建同步

**[P06c](p06c.md) 已把 Rust 原生同步接入 Studio 五步向导（本地开发范围验收，不代表生产就绪；P06 父项未验收）。**

- 连接：插件候选按权限识别 Rust 原生（`rust-source-v1`/`rust-sink-v1`）与历史进程（`python-source-v1`/`python-sink-v1`）两族；默认优先选择能成对的原生源/目标，目标候选只列与来源同运行时的插件，切换来源时自动对齐目标并重置目标动态配置。选项显示运行时标签，历史任务保留已固定插件。原生表单继续完全由目录 `form.fields` 动态渲染，向导只隐藏由任务管理的源字段 `table`/`cdc`/`follow_seconds`；确认页显示运行时与单次插件时限。
- 缺少共享存储：保存或测试返回 `shared_storage_required` 时，除错误码与路径外指出 `storage.metadata`/`storage.objects` 配置位置与重启提示；混用运行时显示 `mixed_sync_runtime` 说明。页面不探测、不修改 Coordinator 配置。
- 列表与详情：列表摘要返回并显示 `pendingOutput` 徽标；详情新增“检查点决议”卡片，展示 `runId`、检查点编号（`#0` 尚无决议）、计划摘要、结果清单摘要和“输出待确认/输出已确认/尚无决议/未启用”徽标。轮询仅在状态与待确认标志不变时就地更新这些值。
- 待确认输出：失败且 `pendingOutput=true` 时展示说明通知和“按原决议重试”主操作；隐藏头部与诊断快捷的校准入口，`openSyncCalibration` 也拒绝并提示 `outputs_pending`。重试沿用 `syncs.resume` 的相同决议、句柄、目标表与账本，目标确认后才恢复校准入口。
- 只读身份可以读取相同的检查点信息，但不显示重试或校准操作；页面只通过 `flowra-studio` 代理调用管理接口，不执行插件、不写目标。

| 步骤 | 用户操作 | 系统反馈与保护 |
| --- | --- | --- |
| 连接 | 选择来源和目标，或从插件目录新增 | 测试网络、凭证权限与版本，标出失败的一端 |
| 选表 | 搜索库表、勾选或按规则匹配 | 显示当前命中表，显式选择是否包含未来新表 |
| 方式 | 默认全量加实时增量，可选仅快照或指定位点 | 展示日志保留、读取范围和预计影响 |
| 映射 | 检查自动匹配、修改目标名、选择脱敏 | 标出类型缩窄、主键冲突、目标已有数据及计划执行的 DDL |
| 确认 | 查看预检报告和可靠性等级，保存或启动 | 给每个阻塞项提供修复入口；重复点击不会创建两个实例 |

默认推荐参数并解释影响，资源、并行度、重试和快照设置放在高级选项。预检和预览不执行目标写入。覆盖目标、删列、删除多余记录等动作单独展示范围并要求明确确认。

## 作业运行设置

F06a 在节点配置下方提供草稿共享的运行设置，每次数据预览执行一个节点、一个单元。默认 1 槽、1000 毫核、1024 MiB。管理员可保存和执行，只读身份可查询与试算。队列显示最近一次查询时的等待顺序，点击刷新更新。CPU 和内存按账本预留。以下向导、画布、独立优先级授权和发布流程仍是目标设计。

同步向导最后一步、画布发布面板和 SQL 工作台共享「运行设置」。默认折叠并显示“自动选择 Worker · 自动规格 · 普通优先级 · 负载均衡”。展开后可以为当前作业单独修改以下选项。

| 控件 | 操作与反馈 |
| --- | --- |
| 资源池与 Worker | 按标签筛选，多选节点。切换“自动”“仅限指定节点”“优先指定节点”，直观说明离线时等待还是允许同池备选 |
| 资源规格 | 选择推荐规格或填写每个执行单元的 CPU 核数、内存与槽位。显示单元数、作业合计、可用额度和单节点缺口 |
| 作业优先级 | 低、普通、高、紧急。无权使用的等级禁用并说明原因。提示高优先级不会停止运行中的任务 |
| 调度算法 | 负载均衡、分散部署、集中部署、轮询。每项显示适用场景、版本和参数，切换后刷新分片预估 |

「预览分配」按当前资源快照展示候选、排除原因和预计分片布局。该操作不会预留资源。实际启动时重新核验，若结果变化可查看原因。示例提示为“仅允许 worker-a，当前内存还差 1 GiB。可以等待资源或修改执行范围”。不得自动解除限制。

任务详情展示生效策略、原始和有效优先级、等待时长、实际 Worker 与资源用量。编辑时回显已保存的版本和参数，升级须明确确认。具体规则与异常场景见[作业调度](scheduling.md)。

## 画布和插件回显

左侧提供可搜索的节点，中央展示连线，右侧展示当前节点配置，下方提供预览与诊断。键盘操作可通过列表添加节点和选择上游，错误同时使用图标与文字提示。

1. 读取当前用户有权访问的插件目录。按 `placement` 分配页面入口，按 `category` 分组。
2. 表单按 `form.fields` 渲染，现有值按稳定的 `key` 恢复。保留 `0`、空串和 false 等显式值，只有字段缺失时才应用默认值。
3. `column-select` 从上游模式获取选项，字段消失时标记失效并阻止发布。`secret-ref` 仅返回凭证标识和可见名称。
4. 保存时写入节点 ID、插件 ID、版本、参数和边。切换插件版本时先预览配置变化；未知字段或缺失插件保持原草稿可读，禁止静默重置。
5. 新插件启用后按目录修订刷新列表。编辑中的任务保留已选版本，避免后台安装改变当前配置。

### F06、F06a 与 F13 已交付的本地 Studio API

[F05a 的 AI 与自动化 CLI](ai-cli.md) 和 Studio 共用同一管理服务。页面只访问本地 `flowra-studio` 的同源 HTTP 代理；代理固定白名单读取配置中的令牌后调用 Coordinator 的 F05a 单行 JSON 管理协议。AI/脚本仍用 `flowra` 的 `resources`/`invoke` 访问同一资源、权限、幂等与审计，执行和预览不在 Coordinator 或 Studio 内运行。实现、字段与限制见 [f06.md](f06.md)。

| 请求 | 用途 | 约束 |
| --- | --- | --- |
| `GET /api/v1/plugins`、`GET /api/v1/plugins/{id@version}` | 获取插件摘要、目录 `revision` 与表单字段 | 条目沿用插件目录协议；目录描述读取不执行插件代码 |
| `GET /api/v1/nodes` | 集群 Worker 节点列表 | 展示资源池、标签、能力、资源与已注册插件快照 |
| `GET /api/v1/drafts`、`POST /api/v1/drafts`、`GET/PUT /api/v1/drafts/{id}` | 列出、新建、读取、保存草稿 | 通过 `resources.list/get draft` 与 `invoke drafts.save`；`PUT` 必须带 `expectedRevision`，冲突返回 `draft_conflict` |
| `POST /api/v1/jobs/validate` | 校验插件作业草稿与当前调度约束 | 不创建作业、不占用资源；错误码和 `/config/...` / `/input/records/...` 路径回显到表单字段 |
| `POST /api/v1/jobs/preview` | 提交受限只读预览作业 | 服务端分配 `preview-*` jobId；`transform` 输入最多 100 条；仅启用且已注册 Worker 的 source/transform 经调度执行；无目标写入 |
| `GET /api/v1/jobs/{id}`、`GET /api/v1/runs/{runId}` | 查询预览/运行状态与等待原因 | 页面轮询；Worker 恢复后等待作业可继续，不静默放宽节点约束 |
| `POST /api/v1/runs/{runId}/cancel` | 取消指定运行/预览 | 走 `jobs.cancel` 的权限、幂等与审计；只作用于指定运行 |
| `POST /api/v1/jobs/placement-preview` | 与 `jobs.validate` 共用调度器试算，返回候选、排除原因和分配 | 不预留、不启动，正式执行重新匹配 |
| `GET /api/v1/scheduling/queue` | `jobs.queue` 按实际尝试顺序给出待调度快照 | 每页 25 条，可传 `cursor` |
| `GET /api/v1/syncs`、`POST /api/v1/syncs`、`GET /api/v1/syncs/{id}` | 列出/保存同步草稿/读取完整同步任务 | 经 `resources.list/get sync` 与 `syncs.save`；`POST` 可传 `requestId`、缺省生成随机 `syncId`，不执行插件 |
| `POST /api/v1/syncs/{id}/test`、`start`、`pause`、`resume`、`diagnose` | 触发只读连接/表检查、启动、暂停、恢复、刷新诊断 | 经 `syncs.test/start/pause/resume/diagnose`；浏览器只传 `requestId`，权限、幂等、确认与审计沿用管理 API |
| `POST /api/v1/syncs/{id}/calibrate` | 校准确认流程：`{"dryRun":true}` 取得范围与令牌；`{"requestId":"…","confirm":"<token>"}` 执行 | 经 `syncs.calibrate`；非 dryRun 请求体不带 `confirm` 不会跳过确认；到期/错误/已消费令牌由管理 API 拒绝 |
| `GET /api/v1/studio` | 读取 Coordinator、身份、角色、默认策略、算法与优先级 | Coordinator 离线时返回 `service_unavailable`，静态页面仍可打开并显示重试入口 |

**本地开发与传输边界**：开发模式须显式传 `--development --listen 127.0.0.1:…`，只允许回环明文 HTTP 并使用配置中的开发令牌；非开发模式必须同时传 `--tls-cert` 与 `--tls-key` 监听具体非回环地址（可选 `--tls-ca` 要求浏览器客户端证书），经 TLS 1.3 提供页面与代理，代理按 `management.tls` 校验 Coordinator CA、服务器名和证书，支持加密 vault 令牌与宽限轮换。Studio 仍以进程配置的单一身份代理，浏览器不保存管理令牌，尚无登录会话和多用户 ACL；不能用开发模式跨主机暴露。严格 CSP 与不信任文本只作文本节点渲染，是所有动态内容的默认处理规则。

### 后续里程碑计划中的 API

以下接口属于后续设计，未在 F06a 交付；字段和语义届时应与 AI 覆盖清单同步更新。

| 请求 | 用途 | 约束 |
| --- | --- | --- |
| `POST /api/v1/connections/test` | 测试连接 | 使用凭证引用、限制目标和超时 |
| `POST /api/v1/jobs/{id}/runs` | 启动发布版本 | 幂等请求键绑定任务与版本 |
| `GET /api/v1/runs/{id}/events` | 订阅进度和运行事件 | 断线重连后可重新获取状态快照 |

## Worker 管理

集群页显示 Worker 标识、在线状态、资源槽、插件版本和最后心跳。点击任务可定位承载分片的 Worker。容量不足时展示等待原因，例如“缺少已授权并安装目标插件版本的 Worker”。引导用户分发插件或添加节点，资源恢复后再调度。下线前先排空任务，展示迁移进度和阻塞原因。

## 任务中心

F13 已交付其中面向单个本机同步任务的部分：列表、五步向导、全量/增量进度、源位点、空闲/追平/健康延迟、暂停恢复、校准范围预览与诊断详情。以下关于多任务筛选、订阅事件、多节点分片详情和停止/回滚操作仍是完整任务中心的目标设计。

全量阶段展示分片进度和已读取行数，估算值单独标识。增量阶段展示源位置、最后提交时间、积压与端到端延迟。没有新事件时标记空闲，不能把空闲时长直接当作积压。详情页显示每个节点的吞吐、背压、最近恢复点和运行版本。

发生故障时按影响、原因、可选操作和技术详情分层展示。例如日志断档时，明确指出最后有效位置、受影响表、重新校准范围及是否会修改目标行。暂停要等恢复点完成后再显示成功。停止、回滚任务版本与恢复数据分别操作，回滚任务不会自动撤销目标端已提交的写入。
