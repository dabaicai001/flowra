# T01 可点击原型（隔离评审）

> **隔离原型 · 仅评审**：这是 `docs/v02/design/prototype/` 内的独立静态原型，不替换正式前端（正式资源仍为 `studio/`），不调用真实 API、数据库、Coordinator、Worker 或插件。演示数据全部内嵌在 `app.js` 与 `index.html` 中，仅用于隔离评审。已由 `studio-e2e/t01-prototype.mjs` 在无头 Chromium 实测通过（15 张截图与报告见 [截图索引](../screenshots.md)）。返回 [设计说明](../README.md) · [T01 记录](../../records/T01.md)。

## 打开与验证

- 直接评审：用静态服务器打开本目录（或执行下方无头测试脚本，它会在临时回环端口提供本目录）。
- 隔离浏览器验证（不改正式测试）：

```sh
cd studio-e2e
node --check t01-prototype.mjs
node t01-prototype.mjs
```

实测结果（2026-12-30，DSH）：退出码 0，stdout `{"ok":true,"flow":"T01 prototype browser verification","screenshots":15,"workerChainClicks":4,"mappingChainClicks":11}`；在 `docs/v02/design/screenshots/prototype/` 生成 15 张截图与 `report.json`，无页面异常或控制台错误。可用环境变量 `T01_PROTOTYPE_SHOTS`、`T01_PROTOTYPE_REPORT` 改目录，`CHROME_PATH` 指定 Chromium；`T01_PROTOTYPE_KEEP_SHOTS=0` 跳过截图但仍写报告。

## 可点击链路

1. **Worker → 运行任务 → 插件版本 → 返回原筛选**
   - 默认页 `集群与 Worker`：设置状态“在线”、资源池 `default`、搜索 `worker`（当前筛选写入 URL 查询）。
   - 点击 `worker-a` 卡片 → Worker 详情（已注册插件与运行时已加载插件分开显示）→ 点击运行任务“订单同步” → 任务详情 → 点击插件版本 `org.flowra.mysql.source@1.3.1` → 插件版本详情。
   - 点击“返回 Worker 列表（保留原筛选）”：状态、资源池、搜索词、URL 与滚动位置恢复。
2. **新建 → 映射 → 错误定位 → 修正 → 预览**
   - 左侧“同步任务” → “新建同步” → 依次点击“下一步”到第 4 步“字段映射”（连接/选表/方式为隔离演示步骤）。
   - 点击“校验映射并预览”：预设两个错误——必填字段 `order_id` 未映射、`amount` 类型收窄（DECIMAL(18,2) → BIGINT）。
   - 错误面板列出对象（`映射.<字段>`）、原因与下一步；点击“定位字段”将焦点移到对应输入/下拉并标红行。
   - 将 `order_id` 目标列填为 `order_id`，把 `amount` 目标类型改为 `DECIMAL(18,2)`，再次点击“校验映射并预览”。
   - 第 5 步显示“只读预览 · 不写入目标”、映射字段与隔离样例输出（2 行）。可“保存草稿（演示）”到本浏览器 localStorage，或返回修改映射。

## 原型评审工具条

- **角色**：`admin` / `operator` / `designer` / `viewer`。模拟页面级权限（仅演示，不是正式授权模型）：`designer` 与 `viewer` 打开新建同步显示“无权限”；`viewer` 打开“账号与权限”显示“无权限”。
- **演示状态**：正常 / 空集（Worker 等列表空状态）/ 离线（可“重新连接”恢复原页面与筛选）/ 加载失败（可“重试加载”恢复）。
- **切换明暗**、**重置演示**。暗色与明暗偏好仅保存在本原型 localStorage（`t01.prototype.*`），清除后恢复默认。
- 无障碍：跳主内容链接（不改变路由）、语义表单标签、错误播报区、`aria-invalid` 与焦点定位、键盘可达的原生控件、`prefers-reduced-motion`、无外部资源。

## 原型明确不覆盖

- 不实现真实同步、连接测试、映射保存、Worker 资源采样、插件离线导入/加载管理、账号/角色/项目授权或任何服务端 API；这些分别是 T06、T07、T10–T13、T14–T18、T21–T24 等后续卡的范围。
- “已注册 / 运行时已加载”演示的是目标区分方式；正式页面当前仍只显示“已注册插件”，需按 T04/T12 实现真实查询。
- 所有角色与权限说明均在页面标注为原型演示；正式权限以服务端校验为准。

## 文件

- `index.html`：壳层、本地 Lucide 图标子集（来自 `studio/index.html` 的 ISC 许可子集）、评审工具条。
- `app.js`：路由、内嵌演示数据、两条主链路与状态演示；无 `fetch`/XHR 调用。
- `app.css`：沿用 `studio/app.css` 的语义色令牌、明暗模式、6–8px 圆角与系统字体；桌面 1440 与窄屏 390 布局。
