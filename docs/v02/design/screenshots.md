# T01 截图与浏览器证据索引（已实测）

> 状态（2026-12-30，DSH）：**已在隔离环境真实执行并生成截图与报告**。原型 15 张截图 + `report.json`；真实 Studio 走查 23 张截图 + `walkthrough-report.json`。所有文件均由无头 Chromium 实际产出，未使用占位图或伪造数据。返回 [T01 记录](../records/T01.md) · [设计说明](README.md)。

## 1. 实际执行的命令与结果

在 `D:\flowra-v02`（分支 `codex/v02-t01`，基线 `32cfeee`）实际执行：

```sh
node --check docs/v02/design/prototype/app.js
node --check studio-e2e/t01-prototype.mjs
node --check studio-e2e/t01-walkthrough.mjs
npm --prefix studio-e2e run check
node studio-e2e/t01-prototype.mjs
node studio-e2e/t01-walkthrough.mjs
```

- 语法与 `npm run check`：退出码 0，原 `check` 脚本未修改。
- `t01-prototype.mjs`：退出码 0，输出 `ok:true`、15 张截图、`workerChainClicks:4`、`mappingChainClicks:11`。
- `t01-walkthrough.mjs`：退出码 0，输出 `ok:true`、23 张截图、`observedIssues:9`、`sourceOnlyGaps:9`；退出时已清理临时集群与一次性账号。
- 环境：Windows，Node `v24.22.0`，Playwright Chromium `148.0.7778.96`，`target/debug` 真实构建的 Coordinator/Worker/Studio/CLI 与 `examples/dev_cluster`。
- 原型脚本只读取 `docs/v02/design/prototype/` 静态文件，绑定临时 `127.0.0.1` 端口；真实走查在系统临时目录使用随机回环端口与一次性测试账号，未连接生产或用户现有服务。
- 报告不含密码、令牌或临时路径；截图仅含隔离演示数据与登录后页面。

## 2. 原型浏览器证据（`screenshots/prototype/`）

报告：[`report.json`](screenshots/prototype/report.json)（`ok:true`、`pageErrors:[]`、`consoleErrors:[]`）。

| 文件 | 覆盖场景 | 实测断言 / 记录 |
| --- | --- | --- |
| `01-cluster-light-1440.png` | 1440 浅色 Worker 列表首屏 | 渲染 Worker 卡、无横向溢出、表单标签可读 |
| `02-worker-detail.png` | Worker 详情 | 已注册插件与运行时已加载插件分区显示 |
| `03-task-detail.png` | 运行任务详情 | Worker / 插件版本 / 检查点字段 |
| `04-plugin-version.png` | 插件版本详情 | ID/版本/注册与加载状态/关联任务 |
| `05-cluster-returned-filters.png` | 返回 Worker 列表 | 恢复 `status=online`、`pool=default`、`q=worker`，URL 与筛选一致 |
| `06-mapping-errors.png` | 映射校验失败 | 2 个错误：必填 `order_id` 未映射、`amount` 类型收窄；含对象/原因/下一步/定位 |
| `07-error-field-focused.png` | 点击定位错误 | 焦点落到 `map-order_id`，`aria-invalid`、行高亮 |
| `08-preview-result.png` | 修正后预览 | 第 5 步只读预览、2 行样例、`只读预览 · 不写入目标`、0 错误 |
| `09-permission-denied-designer.png` | 设计者无权限 | 说明角色与所需权限，不渲染写表单 |
| `10-access-create-user.png` | 管理员创建子账号（原型） | 空账号名校验通过、创建 `carol` 行 |
| `11-empty-state.png` | 空集 | Worker 空状态可见、0 张卡片 |
| `12-offline.png` | 离线 | 离线页与“重新连接”，重连恢复原视图 |
| `13-load-error.png` | 加载失败 | 错误页与“重试加载”，重试恢复列表 |
| `14-cluster-390-dark.png` | 390 窄屏 + 暗色 | 无文档级横向溢出 |
| `15-preview-390-dark.png` | 390 窄屏 + 暗色预览 | 映射表格内部滚动、无文档级溢出 |
| `report.json` | 全量结果 | 两链路点击序列与步数、溢出检查、键盘/读屏名称、浏览器版本 |

关键结果：`paths.workerToTaskToPluginBack.returnedFilters` 为 `{"status":"online","pool":"default","q":"worker"}`；`paths.newSyncMappingPreview` 为 `errorsFound:2`、`focusedField:"map-order_id"`、`previewRows:2`、`previewLabel:"只读预览 · 不写入目标"`、`persistedAfterBack:true`、`demoDraftSaved:true`；键盘序言链接、跳主内容且保留路由，读屏名称检查通过。

## 3. 真实 Studio 现状走查证据（`screenshots/walkthrough/`）

报告：[`walkthrough-report.json`](screenshots/walkthrough/walkthrough-report.json)（`ok:true`、`pageErrors:[]`；`consoleErrors` 仅为故意触发的 401/400 负向场景资源响应，无未预期错误）。

| 文件 | 覆盖场景 | 实测观察 / 证据 |
| --- | --- | --- |
| `00-login.png` | 登录工作台（空表单） | 账号/密码输入与登录按钮 |
| `01-admin-builder.png` | 管理员登录后默认 `#/builder` | 默认落点仍为创建工作流 |
| `02-admin-syncs-empty.png` | 初始同步列表空状态 | 空态可见 |
| `03-admin-nodes.png` | 集群节点卡（已注册插件，无下钻） | 节点卡无链接/按钮，仅“已注册插件” |
| `04-admin-queue.png` | 调度队列页 | 页面可达 |
| `05-admin-my-permissions.png` | “我的权限”对话框 14 项 | 只读对话框；无账号/角色/授权入口 |
| `06-operator-landing.png` | 运维员登录后落点 | 落在同步任务页 |
| `07-operator-sync-wizard-step1.png` | 新建同步向导第 1 步 | 无可用源/目标同步插件，下一步禁用，路径 A 中断 |
| `08-operator-syncs-draft.png` | 同步草稿列表 | 新建后出现草稿；刷新后筛选重置为“全部” |
| `09-operator-nodes.png` | 运维员节点页 | 无告警入口、无 Worker 下钻 |
| `10-designer-builder.png` | 设计者登录后首页 | `#/builder`，导航仅工作流/草稿/队列/节点 |
| `11-designer-syncs-permission.png` | 设计者直链 `#/syncs` 回退观察 | 导航隐藏同步；直链落到“集群节点”，hash 仍为 `#/syncs` |
| `12-designer-editor.png` | 草稿编辑器与动态表单 | 动态表单可填写 |
| `13-designer-validation-error.png` | 错误样例的字段级错误定位 | `unknown_column` 显示在字段与错误条，预览按钮禁用 |
| `14-designer-preview-result.png` | 修正后真实 Worker 预览 | 输出 `clean_name id name Ada 1 Ada`，只读无目标写入 |
| `15-designer-reopened.png` | 保存后刷新重开保留字段 | 重开后 `name` / `clean_name` 保留 |
| `16-viewer-landing.png` | 只读角色登录落点 | 导航可见，写入口受控 |
| `17-viewer-syncs-readonly.png` | 只读提示与禁用 | 只读提示可见，“新建同步”禁用 |
| `18-390-dark-builder.png`、`19-390-dark-syncs.png`、`20-390-dark-nodes.png` | 390 窄屏暗色三页 | `scrollWidth=390`、`innerWidth=390`，无横向溢出 |
| `21-load-failure-syncs.png` | 同步列表接口 500 错误 | 显示 `internal_error`，刷新后恢复 |
| `22-offline-busy.png` | 连续 `server_busy` 后的离线页 | 显示离线提示与“重新连接”，重连后回到登录 |
| `walkthrough-report.json` | 全量结果 | 四路径点击/回退/重复填写/中断、角色权限与导航、观察项、源码缺口、溢出与错误 |

### 四条现状路径实测摘要

- **路径 A 新人建同步**（operator）：登录落同步页 → `新建同步` → 返回列表 → 筛选草稿；**点击 3、回退 1、重复填写 0**；中断于第 1 步源/目标插件均不可用，`下一步` 禁用；刷新后草稿筛选重置为“全部”。
- **路径 B 开发者改映射**（designer）：同步导航隐藏且直链回退无解释；进入创建工作流 → 新建草稿 → 添加节点 → 校验错误 → 修正 → 运行真实 Worker 预览 → 保存后刷新重开保留字段；**点击 7、回退 0、重复填写 1**（示例输入 2 次）；中断：无独立映射编辑器，同步第 4 步因缺同步插件仅源码核对。
- **路径 C 值班员追 Worker/插件**（operator）：无告警/事件入口、无失败同步夹具；节点卡无 Worker/运行任务/插件版本下钻；**点击 2、回退 0、重复填写 0**。
- **路径 D 管理员开子账号**（admin）：仅只读“我的权限”对话框（`focusAfterDialogClose:"我的权限"`），无账号/角色/项目授权入口；**点击 2、回退 0、重复填写 0**。

## 4. 复核要求与结果

- 已核对两个报告的 `ok`、`error`（无）、`pageErrors`（均为空）、`consoleErrors`、`observedIssues` 与截图；未发现失败或中断后未恢复的场景。
- 本轮无脚本失败与重跑；若后续修改脚本或原型，需重跑并保留旧证据与差异说明。
- 截图与报告已随本卡证据提交（体积约 3 MB，均为脱敏隔离数据）；未提交测试密码、令牌或临时目录路径。
