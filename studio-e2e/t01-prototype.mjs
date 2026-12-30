#!/usr/bin/env node
// T01 可点击原型的隔离浏览器验证。只读取 docs/v02/design/prototype/ 静态文件，
// 绑定临时回环端口；不启动正式服务、不连接数据库、不修改正式 studio/。
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "..");
const protoDir = path.join(repoRoot, "docs", "v02", "design", "prototype");
const shotsDir = path.resolve(
  repoRoot,
  process.env.T01_PROTOTYPE_SHOTS || path.join("docs", "v02", "design", "screenshots", "prototype"),
);
const reportPath = path.resolve(
  repoRoot,
  process.env.T01_PROTOTYPE_REPORT || path.join(shotsDir, "report.json"),
);
const retainShots = process.env.T01_PROTOTYPE_KEEP_SHOTS !== "0";

assert.ok(fs.existsSync(path.join(protoDir, "index.html")), "missing prototype index.html");
if (retainShots) fs.mkdirSync(shotsDir, { recursive: true });
fs.mkdirSync(path.dirname(reportPath), { recursive: true });

const MIME = {
  ".html": "text/html; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
};

const server = http.createServer((request, response) => {
  const url = new URL(request.url || "/", "http://127.0.0.1");
  if (url.pathname === "/favicon.ico") {
    response.writeHead(204);
    response.end();
    return;
  }
  let relative = decodeURIComponent(url.pathname);
  if (relative === "/") relative = "/index.html";
  const file = path.resolve(protoDir, `.${relative}`);
  if (!file.startsWith(protoDir + path.sep) && file !== protoDir) {
    response.writeHead(403);
    response.end("forbidden");
    return;
  }
  try {
    const body = fs.readFileSync(file);
    response.writeHead(200, {
      "content-type": MIME[path.extname(file)] || "application/octet-stream",
      "cache-control": "no-store",
    });
    response.end(body);
  } catch {
    response.writeHead(404);
    response.end("not found");
  }
});
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const base = `http://127.0.0.1:${server.address().port}/`;

const report = {
  ok: false,
  scope: "T01 isolated clickable prototype; local static files only",
  base,
  browser: null,
  prototype: path.relative(repoRoot, protoDir).replaceAll("\\", "/"),
  screenshots: [],
  paths: {},
  scenarios: {},
  consoleErrors: [],
  pageErrors: [],
};

let browser;
let page;
try {
  browser = await chromium.launch({
    headless: true,
    executablePath: process.env.CHROME_PATH || undefined,
  });
  report.browser = browser.version();
  const context = await browser.newContext({
    viewport: { width: 1440, height: 960 },
    locale: "zh-CN",
    reducedMotion: "reduce",
  });
  page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", (error) => report.pageErrors.push(error.message));
  page.on("console", (message) => {
    if (message.type() === "error") report.consoleErrors.push(message.text());
  });

  const shots = [];
  async function shot(name) {
    if (!retainShots) return;
    const file = path.join(shotsDir, name);
    await page.screenshot({ path: file, fullPage: true, animations: "disabled" });
    const relative = path.relative(repoRoot, file).replaceAll("\\", "/");
    shots.push(relative);
    report.screenshots.push(relative);
  }
  const clicks = {};
  let clickBucket = "init";
  async function click(locator, label) {
    await locator.click();
    clicks[clickBucket] ||= [];
    clicks[clickBucket].push(label);
  }
  function bucket(name) {
    clickBucket = name;
    clicks[name] ||= [];
  }
  async function noOverflow(label) {
    const sizes = await page.evaluate(() => ({
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
    }));
    assert.ok(
      sizes.scrollWidth <= sizes.innerWidth + 1,
      `${label}: horizontal overflow ${sizes.scrollWidth} > ${sizes.innerWidth}`,
    );
  }
  const testId = (id) => page.getByTestId(id);
  const waitHash = (expected) =>
    page.waitForFunction((value) => location.hash === value, expected);
  const hashQuery = async () => Object.fromEntries(new URLSearchParams((await page.evaluate(() => location.hash)).split("?")[1] || ""));

  await page.goto(base, { waitUntil: "domcontentloaded" });
  await testId("worker-card-worker-a").waitFor();
  await noOverflow("cluster-1440-light");
  assert.equal(await page.locator(".worker-card").count(), 3, "initial worker card count");
  assert.equal(await page.getByLabel("状态", { exact: true }).count(), 1, "aria label 状态");
  assert.equal(await page.getByLabel("搜索 Worker").count(), 1, "aria label 搜索 Worker");
  assert.equal(await page.getByLabel("角色").count(), 1, "aria label 角色");
  await shot("01-cluster-light-1440.png");

  // 链路 1：Worker → 运行任务 → 插件版本 → 返回原筛选
  bucket("workerChain");
  const statusFilter = testId("worker-status-filter");
  const poolFilter = testId("worker-pool-filter");
  const searchFilter = testId("worker-search-filter");
  await statusFilter.selectOption("online");
  await poolFilter.selectOption("default");
  await searchFilter.fill("worker");
  await page.waitForFunction(() => document.getElementById("worker-count")?.textContent?.includes("共 1 个 Worker"));
  assert.equal(await page.locator(".worker-card").count(), 1, "filtered worker count");
  assert.deepEqual(await hashQuery(), { status: "online", pool: "default", q: "worker" });
  await click(testId("worker-card-worker-a"), "打开 Worker worker-a");
  await waitHash("#/cluster/worker-a");
  await testId("worker-summary").waitFor();
  assert.ok((await testId("worker-plugins").innerText()).includes("已注册插件"));
  assert.ok((await testId("worker-plugins").innerText()).includes("运行时已加载插件"));
  assert.ok((await testId("worker-plugins").innerText()).includes("注册与加载分离"));
  await shot("02-worker-detail.png");

  await click(testId("task-link-sync-orders"), "打开运行任务 sync-orders");
  await waitHash("#/tasks/sync-orders");
  await testId("task-plugin-link").waitFor();
  assert.ok((await page.locator("body").innerText()).includes("worker-a"));
  assert.ok((await testId("task-plugin-link").getAttribute("href")).includes("org.flowra.mysql.source%401.3.1"));
  await shot("03-task-detail.png");

  await click(testId("task-plugin-link"), "打开插件版本 source@1.3.1");
  await page.waitForFunction(() => location.hash.startsWith("#/plugins/"));
  await testId("plugin-summary").waitFor();
  const pluginRef = decodeURIComponent((await page.evaluate(() => location.hash)).replace("#/plugins/", ""));
  assert.equal(pluginRef, "org.flowra.mysql.source@1.3.1");
  assert.ok((await testId("plugin-usage").innerText()).includes("运行时已加载"));
  await shot("04-plugin-version.png");

  await click(testId("return-workers"), "返回 Worker 列表（保留原筛选）");
  await page.waitForFunction(() => location.hash.startsWith("#/cluster?"));
  await testId("worker-card-worker-a").waitFor();
  assert.equal(await statusFilter.inputValue(), "online", "status restored");
  assert.equal(await poolFilter.inputValue(), "default", "pool restored");
  assert.equal(await searchFilter.inputValue(), "worker", "search restored");
  assert.deepEqual(await hashQuery(), { status: "online", pool: "default", q: "worker" });
  assert.equal(await page.locator(".worker-card").count(), 1, "returned filtered list");
  assert.ok((await page.locator("#worker-count").innerText()).includes("共 1 个 Worker"));
  await shot("05-cluster-returned-filters.png");
  report.paths.workerToTaskToPluginBack = {
    clicks: clicks.workerChain,
    clickCount: clicks.workerChain.length,
    returnedHash: await page.evaluate(() => location.hash),
    returnedFilters: {
      status: await statusFilter.inputValue(),
      pool: await poolFilter.inputValue(),
      q: await searchFilter.inputValue(),
    },
    filteredWorkerCount: await page.locator(".worker-card").count(),
  };

  // 链路 2：新建 → 映射 → 错误定位 → 修正 → 预览
  bucket("mappingChain");
  await click(page.locator('[data-nav="syncs"]'), "进入同步任务（保留筛选上下文）");
  await testId("new-sync").waitFor();
  await click(testId("new-sync"), "新建同步");
  await waitHash("#/syncs/new");
  await testId("sync-step-body-1").waitFor();
  await click(testId("wizard-next"), "第 1 步 → 选表");
  await testId("sync-step-body-2").waitFor();
  await click(testId("wizard-next"), "第 2 步 → 方式");
  await testId("sync-step-body-3").waitFor();
  await click(testId("wizard-next"), "第 3 步 → 映射");
  await testId("mapping-table").waitFor();
  assert.equal(await page.getByLabel("目标列：order_id").count(), 1, "mapping target aria label");
  assert.equal(await page.getByLabel("目标类型：amount").count(), 1, "mapping type aria label");
  await click(testId("validate-preview"), "校验映射并预览（首次，存在错误）");
  await testId("mapping-errors").waitFor();
  const errorText = await testId("mapping-errors").innerText();
  assert.ok(errorText.includes("字段 order_id"), "missing required mapping error");
  assert.ok(errorText.includes("类型收窄"), "type narrowing mapping error");
  assert.ok(errorText.includes("映射."), "error includes object path");
  assert.ok(errorText.includes("下一步"), "error includes next step");
  assert.equal(await page.locator(".error-item").count(), 2, "two mapping errors");
  assert.equal(await testId("preview-result").count(), 0, "no preview before fixing errors");
  await shot("06-mapping-errors.png");

  await click(testId("focus-error-order_id"), "定位到错误字段 order_id");
  await page.waitForFunction(() => document.activeElement?.id === "map-order_id");
  assert.equal(await page.evaluate(() => document.activeElement?.id), "map-order_id");
  assert.equal(await testId("map-target-order_id").getAttribute("aria-invalid"), "true");
  assert.ok(await page.locator("#mapping-row-order_id").evaluate((el) => el.classList.contains("field-focus")));
  await shot("07-error-field-focused.png");

  await testId("map-target-order_id").fill("order_id");
  await testId("map-type-amount").selectOption("DECIMAL(18,2)");
  await click(testId("validate-preview"), "修正后重新校验并预览");
  await testId("sync-step-body-5").waitFor();
  await testId("preview-result").waitFor();
  assert.equal(await testId("mapping-errors").count(), 0, "errors cleared after fix");
  assert.equal(await testId("preview-heading").innerText(), "只读预览 · 不写入目标");
  const previewText = await testId("preview-result").innerText();
  assert.ok(previewText.includes("目标端零写入"), "preview states no target write");
  assert.ok(previewText.includes("demo_orders.orders"), "preview shows isolated source");
  assert.ok(previewText.includes("订单"), "preview keeps dataset label");
  assert.equal(await page.locator('[data-testid="preview-table"] tbody tr').count(), 2, "preview row count");
  const previewTableText = await testId("preview-table").innerText();
  assert.ok(previewTableText.includes("order_id"), "preview maps order_id");
  assert.ok(previewTableText.includes("1001"), "preview row value");
  assert.ok(previewTableText.includes("99.5"), "preview decimal preserved");
  await page.waitForFunction(() => document.activeElement?.id === "preview-heading");
  await shot("08-preview-result.png");

  await click(testId("save-draft"), "保存草稿（隔离演示）");
  await page.waitForFunction(() => {
    const node = document.getElementById("toast");
    return node && !node.hidden && node.textContent.includes("已保存到隔离演示草稿");
  });
  const draftStored = await page.evaluate(() => JSON.parse(localStorage.getItem("t01.prototype.draft") || "null"));
  assert.ok(draftStored?.mapping?.some((row) => row.source === "order_id" && row.target === "order_id"), "draft saved with fixed mapping");
  assert.ok(draftStored?.mapping?.some((row) => row.source === "amount" && row.targetType === "DECIMAL(18,2)"), "draft saved with fixed type");

  await click(testId("back-to-mapping"), "返回修改映射");
  await testId("mapping-table").waitFor();
  assert.equal(await testId("map-target-order_id").inputValue(), "order_id", "mapping edit persisted");
  assert.equal(await testId("map-type-amount").inputValue(), "DECIMAL(18,2)", "type edit persisted");
  await click(testId("validate-preview"), "再次校验并预览");
  await testId("preview-result").waitFor();
  await testId("mapping-table").waitFor({ state: "detached" });
  report.paths.newSyncMappingPreview = {
    clicks: clicks.mappingChain,
    clickCount: clicks.mappingChain.length,
    errorsFound: 2,
    focusedField: "map-order_id",
    previewRows: 2,
    previewLabel: await testId("preview-heading").innerText(),
    persistedAfterBack: true,
    demoDraftSaved: true,
  };

  // 角色与无权限
  bucket("permissions");
  await testId("role-select").selectOption("designer");
  await testId("permission-denied").waitFor();
  await page.waitForFunction(() => document.querySelector('[data-testid="permission-denied"]')?.innerText.includes("设计者 designer"));
  assert.ok((await testId("permission-denied").innerText()).includes("设计者 designer"));
  assert.equal(await testId("sync-wizard").count(), 0, "designer sees no wizard");
  await shot("09-permission-denied-designer.png");
  await testId("role-select").selectOption("admin");
  await testId("preview-result").waitFor();

  await testId("role-select").selectOption("viewer");
  await testId("permission-denied").waitFor();
  await page.waitForFunction(() => document.querySelector('[data-testid="permission-denied"]')?.innerText.includes("只读 viewer"));
  assert.ok((await testId("permission-denied").innerText()).includes("只读 viewer"));
  await click(page.locator('[data-nav="access"]'), "只读身份打开账号与权限");
  await waitHash("#/access");
  await page.waitForFunction(() => document.querySelector('[data-testid="permission-denied"]')?.innerText.includes("管理身份 admin"));
  assert.ok((await testId("permission-denied").innerText()).includes("管理身份 admin"));
  report.scenarios.permissionDenied = {
    designerOnSyncWizard: true,
    viewerOnAccess: true,
    note: "原型仅验证页面交互与说明，不代表服务端授权实现",
  };

  await testId("role-select").selectOption("admin");
  await testId("create-user-card").waitFor();
  await click(testId("create-user"), "创建子账号（空账号名校验）");
  await testId("user-form-error").waitFor({ state: "visible" });
  assert.ok((await testId("user-form-error").innerText()).includes("账号名需为"));
  assert.equal(await testId("user-name").getAttribute("aria-invalid"), "true");
  assert.equal(await page.evaluate(() => document.activeElement?.id), "new-user-name");
  await testId("user-name").fill("carol");
  await testId("user-role").selectOption("operator");
  await testId("user-scope").selectOption("项目 B（演示）");
  await click(testId("create-user"), "创建子账号 carol（operator）");
  await testId("user-row-carol").waitFor();
  assert.ok((await testId("user-row-carol").innerText()).includes("operator"));
  assert.ok((await testId("user-row-carol").innerText()).includes("项目 B"));
  await shot("10-access-create-user.png");
  report.scenarios.adminCreateSubaccount = {
    emptyValidation: true,
    createdUserRow: true,
    scope: "原型演示，不创建真实账号",
  };

  // 空集、离线、加载失败
  bucket("states");
  await click(page.locator('[data-nav="cluster"]'), "返回集群与 Worker");
  await testId("worker-card-worker-a").waitFor();
  await testId("scene-select").selectOption("empty");
  await testId("workers-empty").waitFor();
  assert.equal(await page.locator(".worker-card").count(), 0);
  await shot("11-empty-state.png");
  report.scenarios.emptyState = { workerCardCount: 0, emptyStateVisible: true };
  await testId("scene-select").selectOption("normal");
  await testId("worker-card-worker-a").waitFor();

  await testId("scene-select").selectOption("offline");
  await testId("offline-page").waitFor();
  assert.ok((await testId("offline-page").innerText()).includes("重新连接"));
  await shot("12-offline.png");
  await click(testId("reconnect"), "离线后重新连接");
  await testId("worker-card-worker-a").waitFor();
  assert.equal(await testId("offline-page").count(), 0);
  report.scenarios.offline = { reconnectRestoredView: true };

  await testId("scene-select").selectOption("load-error");
  await testId("load-error").waitFor();
  assert.ok((await testId("load-error").innerText()).includes("重试加载"));
  await shot("13-load-error.png");
  await click(testId("retry-load"), "加载失败后重试");
  await testId("worker-card-worker-a").waitFor();
  assert.equal(await testId("load-error").count(), 0);
  report.scenarios.loadError = { retryRestoredView: true };

  // 窄屏与暗色
  bucket("responsive");
  await testId("worker-filters-reset").click();
  await page.waitForFunction(() => document.querySelectorAll(".worker-card").length === 3);
  await testId("proto-mode-toggle").click();
  assert.equal(await page.evaluate(() => document.documentElement.dataset.mode), "dark");
  assert.equal(await page.evaluate(() => localStorage.getItem("t01.prototype.mode")), "dark");
  await page.setViewportSize({ width: 390, height: 844 });
  await noOverflow("cluster-390-dark");
  await shot("14-cluster-390-dark.png");
  await testId("worker-card-worker-a").click();
  await waitHash("#/cluster/worker-a");
  await testId("worker-summary").waitFor();
  await noOverflow("worker-detail-390-dark");
  await testId("task-link-sync-orders").click();
  await testId("task-plugin-link").waitFor();
  await noOverflow("task-detail-390-dark");
  await testId("task-plugin-link").click();
  await testId("plugin-summary").waitFor();
  await noOverflow("plugin-detail-390-dark");
  await testId("return-workers").click();
  await testId("worker-card-worker-a").waitFor();
  await click(page.locator('[data-nav="syncs"]'), "390 暗色下进入同步任务");
  await testId("new-sync").click();
  await testId("sync-step-body-1").waitFor();
  await noOverflow("wizard-step1-390-dark");
  for (let step = 2; step <= 4; step += 1) {
    await testId("wizard-next").click();
    await testId(`sync-step-body-${step}`).waitFor();
    await noOverflow(`wizard-step${step}-390-dark`);
  }
  await testId("validate-preview").click();
  await testId("mapping-errors").waitFor();
  await noOverflow("mapping-errors-390-dark");
  await testId("map-target-order_id").fill("order_id");
  await testId("map-type-amount").selectOption("DECIMAL(18,2)");
  await testId("validate-preview").click();
  await testId("preview-result").waitFor();
  await noOverflow("preview-390-dark");
  await shot("15-preview-390-dark.png");
  assert.equal(await page.evaluate(() => document.documentElement.dataset.mode), "dark");

  report.scenarios.responsive = {
    widths: [1440, 390],
    modes: ["light", "dark"],
    overflowChecks: [
      "cluster-1440-light",
      "cluster-390-dark",
      "worker-detail-390-dark",
      "task-detail-390-dark",
      "plugin-detail-390-dark",
      "wizard-step1-390-dark",
      "wizard-step2-390-dark",
      "wizard-step3-390-dark",
      "wizard-step4-390-dark",
      "mapping-errors-390-dark",
      "preview-390-dark",
    ],
  };

  // 键盘与读屏名称
  bucket("keyboard");
  await testId("proto-mode-toggle").click();
  assert.equal(await page.evaluate(() => document.documentElement.dataset.mode), "light");
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.goto(base, { waitUntil: "domcontentloaded" });
  await testId("worker-card-worker-a").waitFor();
  await page.evaluate(() => document.activeElement?.blur?.());
  await page.keyboard.press("Tab");
  assert.equal(await page.evaluate(() => document.activeElement?.className), "skip-link", "first Tab reaches skip link");
  await page.keyboard.press("Enter");
  assert.equal(await page.evaluate(() => document.activeElement?.id), "main-view", "skip link focuses main content");
  assert.equal(await page.evaluate(() => location.hash), "#/cluster", "skip link does not change route");
  await page.goto(base, { waitUntil: "domcontentloaded" });
  await testId("worker-card-worker-a").waitFor();
  await page.keyboard.press("Tab");
  await page.keyboard.press("Tab");
  const secondFocus = await page.evaluate(() => document.activeElement?.id);
  assert.equal(secondFocus, "role-select", "keyboard reaches role select");
  report.scenarios.keyboard = {
    skipLinkFirstTab: true,
    skipLinkFocusesMain: true,
    skipLinkPreservesRoute: true,
    secondTabFocus: secondFocus,
    ariaLabelsChecked: ["状态", "搜索 Worker", "角色", "目标列：order_id", "目标类型：amount"],
  };

  // 所有截图完成后再清理原型草稿存储，避免影响后续手动评审者首屏。
  await page.evaluate(() => {
    try { localStorage.removeItem("t01.prototype.draft"); } catch { /* ignore */ }
  });
  assert.deepEqual(report.pageErrors, [], "page errors");
  const seriousConsoleErrors = report.consoleErrors.filter((text) => !text.includes("Failed to load resource"));
  assert.deepEqual(seriousConsoleErrors, [], "browser console errors");
  report.ok = true;
  report.clicks = clicks;
  fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`);
  console.log(JSON.stringify({
    ok: true,
    flow: "T01 prototype browser verification",
    report: path.relative(repoRoot, reportPath).replaceAll("\\", "/"),
    screenshots: report.screenshots.length,
    workerChainClicks: report.paths.workerToTaskToPluginBack.clickCount,
    mappingChainClicks: report.paths.newSyncMappingPreview.clickCount,
  }));
} catch (error) {
  report.error = error?.stack || String(error);
  if (page && retainShots) {
    try {
      await page.screenshot({ path: path.join(shotsDir, "failure.png"), fullPage: true });
    } catch { /* best effort */ }
  }
  try { fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`); } catch { /* ignore */ }
  console.error(`T01 prototype verification failed: ${error?.stack || error}`);
  process.exitCode = 1;
} finally {
  if (browser) await browser.close().catch(() => {});
  await new Promise((resolve) => server.close(resolve));
}
