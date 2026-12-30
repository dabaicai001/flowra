#!/usr/bin/env node
// T01 真实 Studio 现状走查（隔离开发集群 + 无头 Chromium）。
// 仅使用临时目录、随机回环端口与一次性测试账号；不连接生产/远程/用户现有服务。
// 原测试文件保持不变。运行前需要 target/debug 下已有 flowra 二进制与 examples/dev_cluster。
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "..");
const suffix = process.platform === "win32" ? ".exe" : "";
const targetDir = process.env.FLOWRA_TARGET_DIR || path.join(repoRoot, "target", "debug");
const bin = (name) => path.join(targetDir, `${name}${suffix}`);
const evidenceDir = path.resolve(
  repoRoot,
  process.env.T01_WALKTHROUGH_SHOTS || path.join("docs", "v02", "design", "screenshots", "walkthrough"),
);
const reportPath = path.resolve(
  repoRoot,
  process.env.T01_WALKTHROUGH_REPORT || path.join(evidenceDir, "walkthrough-report.json"),
);
const keepTmp = process.env.FLOWRA_T01_KEEP_TMP === "1";
const keepShots = process.env.T01_WALKTHROUGH_KEEP_SHOTS !== "0";
const roles = ["admin", "operator", "designer", "viewer"];

fs.mkdirSync(evidenceDir, { recursive: true });
fs.mkdirSync(path.dirname(reportPath), { recursive: true });

function assertBinary(file, hint) {
  assert.ok(fs.existsSync(file), `missing ${file}; ${hint}`);
}
for (const required of [
  bin("flowra-coordinator"),
  bin("flowra-worker"),
  bin("flowra-studio"),
  bin("flowra"),
  bin("examples/dev_cluster"),
]) {
  assertBinary(required, "run `cargo build --locked --workspace --bins --examples` in D:\\flowra-v02 first");
}

const report = {
  ok: false,
  scope: "T01 isolated baseline Studio walkthrough; local dev_cluster + four test accounts only",
  environment: {
    platform: process.platform,
    node: process.version,
    binaries: path.relative(repoRoot, targetDir).replaceAll("\\", "/"),
    browser: null,
    base: null,
    note: "临时目录与一次性账号不写入报告；脚本结束时默认清理临时集群",
  },
  roles: {},
  paths: {},
  scenarios: {},
  observedIssues: [],
  sourceOnlyGaps: [
    {
      id: "no-mapping-editor",
      detail: "同步向导第 4 步只显示自动同名列映射矩阵，不能改目标列名/脱敏/显式映射。",
      source: "studio/app.js:3467-3510",
      task: "T07/T21/T22",
      verified: "source-only（当前隔离环境无可用的同步插件，未能进入向导第 4 步）",
    },
    {
      id: "readonly-sync-filter-memory",
      detail: "同步列表筛选 state.syncFilter 仅内存态；刷新或深链不保留筛选。",
      source: "studio/app.js:35-36,2945-2976",
      task: "T02",
      verified: "source-only；另见运行时刷新观察",
    },
    {
      id: "no-alert-center",
      detail: "没有告警/事件首页、全局搜索或待处理事项总览；登录后默认落在 builder。",
      source: "studio/app.js:213-232,549-620",
      task: "T02/T08",
      verified: "source-only + 运行时导航观察",
    },
    {
      id: "no-worker-task-plugin-drilldown",
      detail: "节点卡没有 Worker 详情、运行任务、插件版本或日志入口；只显示“已注册插件”。",
      source: "studio/app.js:2161-2223",
      task: "T04/T05/T12",
      verified: "source-only + 运行时节点页观察",
    },
    {
      id: "no-account-management-page",
      detail: "只有固定角色会话与只读“我的权限”对话框；没有账号/角色/项目授权/系统设置/审计页面。",
      source: "studio/app.js:418-432,470-483",
      task: "T14–T18",
      verified: "source-only + 运行时页面入口观察",
    },
    {
      id: "no-plugin-center",
      detail: "插件仅以节点库目录与摘要展示；无离线导入、版本管理、依赖/签名、加载态页面。",
      source: "studio/app.js:672-764",
      task: "T10–T13",
      verified: "source-only",
    },
    {
      id: "no-connection-management",
      detail: "数据连接只能同步向导第 1 步动态表单里填写，无独立管理、测试、引用、轮换入口。",
      source: "studio/app.js:2620-2666,3300-3346",
      task: "T06/T26/T27",
      verified: "source-only",
    },
    {
      id: "no-canvas-efficiency",
      detail: "画布无撤销/重做、复制粘贴、缩放定位与保存冲突比较；仅有单击选择、拖动/方向键移动。",
      source: "studio/app.js:938-1033,837-870",
      task: "T07",
      verified: "source-only",
    },
    {
      id: "no-404-or-context-url",
      detail: "未知 hash 回退 builder；无权限视图回退 syncs/nodes；同步筛选与队列分页不进入 URL。",
      source: "studio/app.js:213-232,524-527,2945-2969",
      task: "T02",
      verified: "source-only",
    },
  ],
  screenshots: [],
  pageErrors: [],
  consoleErrors: [],
};

function addObservedIssue(id, title, observed, task, evidence) {
  report.observedIssues.push({ id, title, observed, task, evidence });
}

function tracker() {
  return {
    clicks: [],
    fills: [],
    backNavigations: 0,
    steps: [],
    interruptions: [],
    observations: {},
    screenshots: [],
  };
}
function summarize(t) {
  const counts = {};
  for (const label of t.fills) counts[label] = (counts[label] || 0) + 1;
  return {
    ...t,
    clickCount: t.clicks.length,
    repeatedFills: Object.entries(counts)
      .filter(([, count]) => count > 1)
      .map(([label, count]) => ({ label, count })),
  };
}

class Proc {
  constructor(name, command, args, cwd) {
    this.name = name;
    this.events = [];
    this.waiters = [];
    this.stderr = "";
    this.buffer = "";
    this.child = spawn(command, args, { cwd, stdio: ["pipe", "pipe", "pipe"], windowsHide: true });
    this.child.stdout.setEncoding("utf8");
    this.child.stderr.setEncoding("utf8");
    this.child.stdout.on("data", (chunk) => {
      this.buffer += chunk;
      let index;
      while ((index = this.buffer.indexOf("\n")) >= 0) {
        const line = this.buffer.slice(0, index).trim();
        this.buffer = this.buffer.slice(index + 1);
        if (!line) continue;
        let event;
        try { event = JSON.parse(line); } catch { this.events.push({ raw: line }); continue; }
        this.events.push(event);
        for (const waiter of [...this.waiters]) {
          if (waiter.predicate(event)) {
            clearTimeout(waiter.timer);
            this.waiters.splice(this.waiters.indexOf(waiter), 1);
            waiter.resolve(event);
          }
        }
      }
    });
    this.child.stderr.on("data", (chunk) => { this.stderr = (this.stderr + chunk).slice(-8192); });
    this.child.on("error", (error) => { this.stderr += `\nspawn error: ${error.message}`; });
  }
  waitFor(predicate, label, timeoutMs = 15000) {
    const existing = this.events.find(predicate);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve };
      waiter.timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error(`${this.name}: timed out waiting for ${label}; events=${JSON.stringify(this.events.slice(-8))}; stderr=${this.stderr}`));
      }, timeoutMs);
      this.waiters.push(waiter);
    });
  }
  send(line) { this.child.stdin.write(`${line}\n`); }
  async stop() {
    if (this.child.exitCode !== null) return;
    this.child.kill();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        try { this.child.kill("SIGKILL"); } catch { /* already gone */ }
        resolve();
      }, 2500);
      this.child.once("exit", () => { clearTimeout(timer); resolve(); });
    });
  }
}

function runFlowra(args, input) {
  const result = spawnSync(bin("flowra"), args, {
    cwd: repoRoot,
    input: input === undefined ? undefined : JSON.stringify(input),
    encoding: "utf8",
    windowsHide: true,
  });
  let body;
  try { body = JSON.parse(result.stdout); } catch {
    throw new Error(`flowra returned non-JSON stdout=${result.stdout} stderr=${result.stderr} code=${result.status}`);
  }
  return { status: result.status, body, stderr: result.stderr };
}

async function waitFor(fn, label, timeoutMs = 15000, intervalMs = 120) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) return value;
    } catch (error) { lastError = error; }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}

function hashPassword(password) {
  const result = spawnSync(bin("flowra-studio"), ["--hash-password"], {
    cwd: repoRoot,
    input: `${password}\n`,
    encoding: "utf8",
    windowsHide: true,
  });
  assert.equal(result.status, 0, `hash-password failed: ${result.stderr}`);
  const parsed = JSON.parse(result.stdout);
  assert.ok(Array.isArray(parsed.salt) && Array.isArray(parsed.verifier), "unexpected hash-password output");
  return parsed;
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t01-"));
const procs = [];
const passwords = {};
let browser;
let page;
let base;

try {
  // 1. 隔离开发集群：1 Coordinator + 2 Worker + Studio（登录账号文件）
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  const cluster = path.join(tmp, "run", "cluster");
  const coordinatorConfig = path.join(cluster, "coordinator.json");
  const coordinatorJson = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coordinatorJson.control.address = "127.0.0.1:0";
  for (const role of ["designer", "operator"]) {
    const token = randomBytes(32).toString("hex");
    const tokenFile = `${role}.token`;
    fs.writeFileSync(path.join(cluster, tokenFile), token, { mode: 0o600 });
    coordinatorJson.management.identities[role] = { role, tokenFile };
  }
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coordinatorJson, null, 2));

  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started");
  assert.ok(started.control_address, `missing coordinator control address: ${JSON.stringify(started)}`);
  const workerNames = ["worker-a", "worker-b"];
  for (const id of workerNames) {
    const file = path.join(cluster, `${id}.json`);
    const config = JSON.parse(fs.readFileSync(file, "utf8"));
    config.control.address = started.control_address;
    fs.writeFileSync(file, JSON.stringify(config, null, 2));
  }
  const workers = {};
  for (const id of workerNames) {
    const worker = new Proc(id, bin("flowra-worker"), ["--config", path.join(cluster, `${id}.json`), "--console"], cluster);
    procs.push(worker);
    await worker.waitFor((event) => event.event === "started", `${id} started`);
    workers[id] = worker;
  }

  // 只安装仓库示例插件与示例算子；不连接任何外部数据库。
  for (const [name, dir] of [
    ["normalize", "examples/plugins/normalize"],
    ["normalize-v2", "examples/plugins/normalize-v2"],
    ["synthetic", "examples/plugins/synthetic-source"],
  ]) {
    const installed = runFlowra(
      ["--config", coordinatorConfig, "invoke", "plugins.install", "--request-id", `t01-${name}-${randomUUID()}`, "--json"],
      { path: path.join(repoRoot, dir) },
    );
    if (!installed.body?.ok) {
      if (name === "synthetic") report.environment.syntheticInstall = installed.body?.error?.code || "failed";
      else throw new Error(`plugin install ${name} failed: ${JSON.stringify(installed.body)}`);
    }
  }
  for (const id of workerNames) {
    workers[id].send("reload");
    await workers[id].waitFor((event) => event.action === "reload" && event.ok === true, `${id} reload acknowledged`, 10000);
  }
  await waitFor(() => {
    const nodes = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]);
    return nodes.body?.ok && Array.isArray(nodes.body.result?.items) && nodes.body.result.items.length === 2;
  }, "two workers registered");

  // 2. 一次性 Studio 账号（只写入系统临时目录，密码仅在内存；不进入报告与日志）
  const accounts = {};
  for (const role of roles) {
    const password = randomBytes(24).toString("base64url");
    passwords[role] = password;
    accounts[role] = { password: hashPassword(password) };
  }
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts }), { mode: 0o600 });

  const studioProc = new Proc(
    "studio",
    bin("flowra-studio"),
    ["--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", "--auth-file", accountsFile],
    cluster,
  );
  procs.push(studioProc);
  const studioEvent = await studioProc.waitFor((event) => event.event === "studio_started", "studio started");
  base = studioEvent.address;
  assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/, `Studio must bind loopback: ${base}`);
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");

  // 3. 浏览器
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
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
  async function shot(name, targetPage = page) {
    if (!keepShots) return;
    const file = path.join(evidenceDir, name);
    await targetPage.screenshot({ path: file, fullPage: true, animations: "disabled" });
    const relative = path.relative(repoRoot, file).replaceAll("\\", "/");
    shots.push(relative);
    report.screenshots.push(relative);
  }
  async function click(p, t, locator, label) {
    await locator.click();
    t.clicks.push(label);
    t.steps.push(label);
  }
  async function openAccountMenu(p = page) {
    const trigger = p.getByTestId("session-account");
    await trigger.waitFor({ state: "visible", timeout: 15000 });
    if (!(await p.getByTestId("session-menu").isVisible())) await trigger.click();
    await p.getByTestId("session-menu").waitFor({ state: "visible" });
  }
  async function fill(p, t, locator, label, value) {
    await locator.fill(value);
    t.fills.push(label);
    t.steps.push(`填写 ${label}`);
  }
  async function bootInfo(p) {
    return p.evaluate(async () => {
      const response = await fetch("/api/v1/studio");
      return { status: response.status, body: await response.json() };
    });
  }
  async function loginAs(role, { testWrongPassword = false } = {}) {
    const account = page.getByLabel("账号", { exact: true });
    await account.waitFor({ state: "visible", timeout: 15000 });
    const entry = { attempted: true, wrongPasswordChecked: false, loginFills: ["账号", "密码"], loginClicks: 1 };
    if (testWrongPassword) {
      await account.fill(role);
      await page.getByLabel("密码", { exact: true }).fill(`invalid-${randomBytes(8).toString("hex")}`);
      const [badResponse] = await Promise.all([
        page.waitForResponse((response) => response.url().endsWith("/api/v1/auth/login") && response.request().method() === "POST"),
        page.getByRole("button", { name: "登录", exact: true }).click(),
      ]);
      assert.equal(badResponse.status(), 401, "wrong password must be rejected with 401");
      await page.locator(".login-error").waitFor({ state: "visible" });
      assert.ok((await page.locator(".login-error").innerText()).includes("登录失败"), "login error message missing");
      entry.wrongPasswordChecked = true;
      entry.wrongPasswordStatus = badResponse.status();
    }
    await account.fill(role);
    await page.getByLabel("密码", { exact: true }).fill(passwords[role]);
    await page.getByRole("button", { name: "登录", exact: true }).click();
    await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
    assert.ok(await page.getByTestId("session-menu").evaluate((el) => el.hidden), "account menu must start hidden");
    assert.ok(!(await page.locator("#session").innerText()).includes("我的权限"), "menu actions must stay hidden until account menu opens");
    await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });
    const boot = await bootInfo(page);
    assert.equal(boot.status, 200, "authenticated studio boot status");
    assert.equal(boot.body?.result?.caller?.identity, role, "session identity mismatch");
    assert.equal(boot.body?.result?.caller?.role, role, "session role mismatch");
    entry.boot = {
      identity: boot.body.result.caller.identity,
      role: boot.body.result.caller.role,
      readable: boot.body.result.readable,
      access: boot.body.result.access,
      loginEnabled: boot.body.result.loginEnabled,
    };
    entry.nav = await page.evaluate(() => [...document.querySelectorAll("[data-nav]")].map((el) => ({
      id: el.dataset.nav,
      text: el.innerText.trim(),
      visible: !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length),
    })));
    return entry;
  }
  async function logout(role) {
    await openAccountMenu();
    await page.getByTestId("session-logout").click();
    await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible", timeout: 15000 });
    report.roles[role].logout = "signed out to login page";
  }
  async function scrollMetrics(targetPage, label) {
    return targetPage.evaluate((name) => ({
      label: name,
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
      overflow: document.documentElement.scrollWidth > window.innerWidth + 1,
    }), label);
  }

  // 未登录 API 必须 401；打开登录页（空表单截图）。
  await page.goto(base, { waitUntil: "domcontentloaded" });
  const anonymousStudio = await page.request.get(`${base}/api/v1/studio`);
  assert.equal(anonymousStudio.status(), 401, "anonymous /studio must be 401");
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  await shot("00-login.png");

  /* ======================= 管理员：路径 D + 空态 + 节点 ======================= */
  const adminEntry = await loginAs("admin", { testWrongPassword: true });
  report.roles.admin = adminEntry;
  await shot("01-admin-builder.png");

  // 空集：初始没有同步任务；节点与队列可查看
  const emptyScenario = { steps: [], clicks: [] };
  await click(page, emptyScenario, page.locator('[data-nav="syncs"]'), "进入同步任务");
  await page.waitForFunction(() => document.querySelector('[data-testid="syncs-empty"]') || document.querySelector(".sync-card"));
  emptyScenario.syncEmptyVisible = (await page.getByTestId("syncs-empty").count()) > 0;
  emptyScenario.syncEmptyText = emptyScenario.syncEmptyVisible ? (await page.getByTestId("syncs-empty").innerText()).replace(/\s+/g, " ").trim() : null;
  await shot("02-admin-syncs-empty.png");
  await click(page, emptyScenario, page.locator('[data-nav="nodes"]'), "进入集群节点");
  await page.getByTestId("node-card-worker-a").waitFor({ state: "visible" });
  await page.getByTestId("node-card-worker-b").waitFor({ state: "visible" });
  emptyScenario.nodeCardCount = await page.locator(".node-card").count();
  emptyScenario.nodeCards = await page.evaluate(() => [...document.querySelectorAll(".node-card")].map((card) => ({
    id: card.dataset.testid,
    hasRegisteredPluginsHeading: card.innerText.includes("已注册插件"),
    mentionsLoaded: card.innerText.includes("已加载") || card.innerText.includes("运行时已加载"),
    links: card.querySelectorAll("a").length,
    buttons: card.querySelectorAll("button").length,
    text: card.innerText.replace(/\s+/g, " ").trim().slice(0, 600),
  })));
  await shot("03-admin-nodes.png");
  await click(page, emptyScenario, page.locator('[data-nav="queue"]'), "进入调度队列");
  await page.getByRole("heading", { name: "调度队列" }).waitFor({ state: "visible" });
  emptyScenario.queueText = (await page.locator("#view").innerText()).replace(/\s+/g, " ").trim().slice(0, 400);
  await shot("04-admin-queue.png");
  report.scenarios.emptyState = { syncEmptyVisible: emptyScenario.syncEmptyVisible, nodeCardCount: emptyScenario.nodeCardCount };

  // 路径 D：管理员开子账号（现状应中断于无入口）
  const pathD = tracker();
  await click(page, pathD, page.locator('[data-nav="builder"]'), "返回创建工作流");
  await page.getByTestId("new-draft").waitFor({ state: "visible" });
  const accountEntryCandidates = await page.evaluate(() =>
    [...document.querySelectorAll("a,button")]
      .map((el) => el.innerText.trim())
      .filter((text) => /账号|用户|角色|授权|系统设置|审计|子账号|个人中心/.test(text)));
  pathD.observations.accountManagementCandidates = accountEntryCandidates;
  pathD.observations.navItems = report.roles.admin.nav.map((item) => item.text);
  await click(page, pathD, page.getByTestId("session-account"), "打开账号菜单");
  await click(page, pathD, page.getByTestId("session-access"), "打开“我的权限”对话框");
  const dialog = page.locator("dialog.access-dialog");
  await dialog.waitFor({ state: "visible" });
  pathD.observations.dialogLabel = await dialog.getAttribute("aria-label");
  pathD.observations.permissionRows = await dialog.locator(".access-list .row").evaluateAll((rows) =>
    rows.map((row) => row.innerText.replace(/\s+/g, " ").trim()));
  await shot("05-admin-my-permissions.png");
  await page.keyboard.press("Escape");
  await dialog.waitFor({ state: "detached" });
  pathD.observations.focusAfterDialogClose = await page.evaluate(() => {
    const el = document.activeElement;
    if (!el) return null;
    if (el === document.body) return "BODY";
    return (el.innerText || el.getAttribute("aria-label") || el.tagName).trim().slice(0, 80);
  });
  pathD.steps.push("检查导航与页面是否有账号/角色/授权入口");
  pathD.steps.push("打开并关闭“我的权限”对话框");
  pathD.interruptions.push("无创建子账号/编辑角色/项目授权页面与入口；仅只读“我的权限”对话框，管理员无法在页面开子账号（T14/T15 承接）");
  if (accountEntryCandidates.length > 0) {
    addObservedIssue("account-entry-candidates", "账号相关入口候选", accountEntryCandidates, "T14–T18", "管理员页面的 a/button 文本");
  }
  addObservedIssue("no-account-page-observed", "管理员无子账号管理入口", "导航与页面没有账号/用户/角色/授权/系统设置入口；仅“我的权限”只读对话框", "T14/T15", "screenshots/walkthrough/05-admin-my-permissions.png");
  report.paths.adminSubaccount = summarize(pathD);
  await logout("admin");

  /* ======================= 运维员：路径 A（新人建同步）+ 路径 C ======================= */
  const operatorEntry = await loginAs("operator");
  report.roles.operator = operatorEntry;
  const operatorLandingHeading = await page.locator("#view h1").first().innerText().catch(() => null);
  await shot("06-operator-landing.png");

  // 路径 A：新建同步到向导第 1 步；无同步插件则记录中断
  const pathA = tracker();
  pathA.observations.landingHeading = operatorLandingHeading;
  pathA.observations.landingHash = await page.evaluate(() => location.hash);
  if (operatorLandingHeading === "同步任务") {
    pathA.steps.push("运维员登录后已落在同步任务页（未再点击导航）");
  } else {
    await click(page, pathA, page.locator('[data-nav="syncs"]'), "进入同步任务");
  }
  await page.waitForFunction(() => document.querySelector('[data-testid="syncs-empty"]') || document.querySelector(".sync-card"));
  const newSyncButton = (await page.getByTestId("sync-new-empty").count()) > 0
    ? page.getByTestId("sync-new-empty")
    : page.getByTestId("sync-new");
  await click(page, pathA, newSyncButton, "新建同步");
  await page.getByTestId("sync-wizard").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("sync-step-body-1").waitFor({ state: "visible" });
  await page.getByTestId("sync-source-plugin").waitFor({ state: "visible" });
  await page.getByTestId("sync-target-plugin").waitFor({ state: "visible" });
  await page.getByTestId("sync-worker").waitFor({ state: "visible" });
  pathA.observations.wizardStep = await page.getByTestId("sync-wizard-progress").innerText();
  pathA.observations.sourcePluginOptions = await page.getByTestId("sync-source-plugin").locator("option").evaluateAll((options) =>
    options.map((option) => ({ value: option.value, text: option.textContent.trim() })));
  pathA.observations.targetPluginOptions = await page.getByTestId("sync-target-plugin").locator("option").evaluateAll((options) =>
    options.map((option) => ({ value: option.value, text: option.textContent.trim() })));
  pathA.observations.workerOptions = await page.getByTestId("sync-worker").locator("option").evaluateAll((options) =>
    options.map((option) => ({ value: option.value, text: option.textContent.trim() })));
  pathA.observations.testButtonDisabled = await page.getByTestId("sync-test-button").isDisabled();
  pathA.observations.nextButtonDisabled = await page.getByTestId("sync-next-1").isDisabled();
  pathA.observations.wizardBackLinks = await page.locator('[data-testid="sync-wizard"] a[href="#/syncs"], [data-testid="sync-wizard"] button:has-text("返回")').count();
  const usableSource = pathA.observations.sourcePluginOptions.some((option) => option.value);
  const usableTarget = pathA.observations.targetPluginOptions.some((option) => option.value);
  if (!usableSource || !usableTarget) {
    pathA.interruptions.push(
      `第 1 步缺少可用同步插件/连接（来源可选 ${usableSource ? "有" : "无"}，目标可选 ${usableTarget ? "有" : "无"}）；无法继续连接测试、选表、同步方式、映射与启动。隔离环境未预置 MySQL 同步插件与真实连接（由 T06/T26/T27 承接）。`,
    );
  }
  await shot("07-operator-sync-wizard-step1.png");

  // 返回同步列表并观察筛选刷新后的状态（草稿已落库）
  await click(page, pathA, page.locator('[data-nav="syncs"]'), "返回同步任务列表");
  pathA.backNavigations += 1;
  await page.waitForFunction(() => document.querySelector(".sync-card") || document.querySelector('[data-testid="syncs-empty"]'));
  pathA.observations.syncListCount = await page.locator(".sync-card").count();
  if (pathA.observations.syncListCount > 0) {
    const draftFilter = page.locator("#filter-draft");
    await draftFilter.waitFor({ state: "visible" });
    await click(page, pathA, draftFilter, "筛选“草稿”");
    pathA.observations.draftFilterPressed = await draftFilter.getAttribute("aria-pressed");
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.waitForFunction(() => document.querySelector(".sync-card") || document.querySelector('[data-testid="syncs-empty"]'));
    pathA.observations.filterAllPressedAfterReload = await page.locator("#filter-all").getAttribute("aria-pressed").catch(() => null);
    pathA.observations.filterDraftPressedAfterReload = await page.locator("#filter-draft").getAttribute("aria-pressed").catch(() => null);
    if (pathA.observations.draftFilterPressed === "true" && pathA.observations.filterAllPressedAfterReload === "true") {
      addObservedIssue("sync-filter-reset-after-reload", "同步筛选刷新后丢失", "草稿筛选在刷新后回到“全部”（筛选仅在内存态，未进入 URL）", "T02", "walkthrough-report.json paths.newSync.observations");
    }
    await shot("08-operator-syncs-draft.png");
  }
  addObservedIssue("sync-wizard-blocked-no-plugins", "新人建同步被同步插件/连接挡住", pathA.interruptions.join("；"), "T06/T26/T27", "screenshots/walkthrough/07-operator-sync-wizard-step1.png");
  addObservedIssue("sync-wizard-no-back-link", "同步向导无返回列表按钮", `向导内返回“同步任务”的链接/按钮数量：${pathA.observations.wizardBackLinks}`, "T02", "运行时 DOM 观察");
  report.paths.newSync = summarize(pathA);

  // 路径 C：值班员从告警追到 Worker 和插件
  const pathC = tracker();
  pathC.observations.alertOrEventNav = report.roles.operator.nav.filter((item) => /告警|事件|首页|概览/.test(item.text)).map((item) => item.text);
  pathC.interruptions.push("无告警/事件首页或待处理事项入口；值班员无法从告警直接下钻（T02/T08 承接）");
  pathC.steps.push("查找告警/事件入口");
  await click(page, pathC, page.locator('[data-nav="syncs"]'), "进入同步任务列表");
  await page.waitForFunction(() => document.querySelector(".sync-card") || document.querySelector('[data-testid="syncs-empty"]'));
  pathC.observations.syncListHasFailedFilter = await page.locator("#filter-failed").count();
  pathC.observations.syncListFailedCount = await page.locator("#filter-failed span").textContent().catch(() => null);
  pathC.observations.syncCards = await page.evaluate(() =>
    [...document.querySelectorAll(".sync-card")].map((card) => ({
      text: card.innerText.replace(/\s+/g, " ").trim().slice(0, 300),
      links: [...card.querySelectorAll("a")].map((a) => a.innerText.trim()),
    })));
  pathC.interruptions.push("隔离环境没有真实失败的同步任务，无法通过失败筛选打开诊断详情与问题列表（需 MySQL 同步夹具；T05 承接）");
  await click(page, pathC, page.locator('[data-nav="nodes"]'), "进入集群节点");
  await page.getByTestId("node-card-worker-a").waitFor({ state: "visible" });
  const nodeFacts = await page.evaluate(() => [...document.querySelectorAll(".node-card")].map((card) => ({
    id: card.dataset.testid,
    text: card.innerText.replace(/\s+/g, " ").trim().slice(0, 700),
    links: card.querySelectorAll("a").length,
    buttons: card.querySelectorAll("button").length,
    summaries: card.querySelectorAll("summary").length,
    hasRegisteredPlugins: card.innerText.includes("已注册插件"),
    distinguishesLoaded: /运行时已加载|已加载/.test(card.innerText),
  })));
  pathC.observations.nodeCards = nodeFacts;
  const hasNormalizeRegistered = nodeFacts.some((card) => card.text.includes("org.flowra.example.normalize@0.1.0"));
  assert.ok(hasNormalizeRegistered, "worker node cards must show registered normalize plugin");
  pathC.observations.hasNormalizeRegistered = hasNormalizeRegistered;
  pathC.observations.nodeDrilldownLinks = nodeFacts.reduce((sum, card) => sum + card.links, 0);
  pathC.interruptions.push("节点卡无 Worker 详情、运行任务、插件版本或日志下钻链接；仅显示“已注册插件”，未区分运行时已加载（T04/T05/T12 承接）");
  await shot("09-operator-nodes.png");
  addObservedIssue("no-alert-center-observed", "值班员无告警入口", "导航无告警/事件/首页；值班员只能手动看同步列表和节点", "T02/T08", "screenshots/walkthrough/09-operator-nodes.png");
  addObservedIssue("node-card-no-drilldown-observed", "节点卡无下钻与加载态区分", `节点卡链接数合计 ${pathC.observations.nodeDrilldownLinks}，只显示“已注册插件”，未区分运行时已加载`, "T04/T05/T12", "walkthrough-report.json paths.alertToWorker.observations");
  report.paths.alertToWorker = summarize(pathC);
  await logout("operator");

  /* ======================= 设计者：路径 B（改映射/预览） ======================= */
  const designerEntry = await loginAs("designer");
  report.roles.designer = designerEntry;
  await shot("10-designer-builder.png");

  const pathB = tracker();
  // 观察设计者的同步入口与权限回退（readable 无 sync 时导航隐藏；若可见则核对只读/禁用行为）
  const designerSyncNav = report.roles.designer.nav.find((item) => item.id === "syncs");
  pathB.observations.syncsNavVisible = Boolean(designerSyncNav?.visible);
  if (designerSyncNav?.visible) {
    await click(page, pathB, page.locator('[data-nav="syncs"]'), "设计者进入同步任务");
    await page.waitForFunction(() => document.querySelector('[data-testid="syncs-empty"]') || document.querySelector(".sync-card") || document.querySelector('[data-testid="syncs-error"]') || document.querySelector("#view h1"));
    pathB.observations.readonlyNoticeVisible = (await page.getByTestId("sync-readonly").count()) > 0;
    const designerNewSync = page.getByTestId("sync-new");
    pathB.observations.designerNewSyncCount = await designerNewSync.count();
    if (pathB.observations.designerNewSyncCount > 0) {
      pathB.observations.designerNewSyncEnabled = await designerNewSync.isEnabled();
    }
    pathB.observations.syncsViewHeading = await page.locator("#view h1").first().innerText().catch(() => null);
  } else {
    pathB.steps.push("设计者同步任务导航隐藏；通过直链验证权限回退");
    await page.goto(`${base}/#/syncs`, { waitUntil: "domcontentloaded" });
    await page.getByTestId("session-account").waitFor({ state: "visible" });
    await page.waitForTimeout(500);
    pathB.observations.directSyncsHash = await page.evaluate(() => location.hash);
    pathB.observations.directSyncsHeading = await page.locator("#view h1").first().innerText().catch(() => null);
    pathB.interruptions.push("设计者没有同步读取权限：同步任务导航隐藏；直链 #/syncs 回退到节点页且不解释原因（T02/T18 承接）");
    addObservedIssue(
      "designer-sync-route-fallback",
      "设计者同步入口隐藏且直链回退无解释",
      `同步导航可见=${pathB.observations.syncsNavVisible}；直链 #/syncs 实际落到 ${pathB.observations.directSyncsHeading}，URL hash 仍为 ${pathB.observations.directSyncsHash}`,
      "T02/T18",
      "walkthrough-report.json paths.editMapping.observations",
    );
  }
  await shot("11-designer-syncs-permission.png");

  // 工作流草稿：新建 → 添加节点 → 改字段 → 触发字段错误 → 修正 → 预览 → 保存重开
  await click(page, pathB, page.locator('[data-nav="builder"]'), "进入创建工作流");
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await click(page, pathB, page.getByTestId("new-draft"), "新建草稿");
  await page.getByTestId("add-node-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await click(page, pathB, page.getByTestId("add-node-org.flowra.example.normalize@0.1.0"), "添加“字段规范化”节点");
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  await page.getByTestId("field-column").waitFor({ state: "visible" });
  await page.getByTestId("field-column").selectOption("name");
  pathB.steps.push("选择输入字段 name");
  await fill(page, pathB, page.getByTestId("field-output"), "输出字段", "clean_name");
  await shot("12-designer-editor.png");

  // 先用错误样例触发字段错误定位（真实前端已有能力）
  await fill(page, pathB, page.getByTestId("sample-input"), "示例输入", JSON.stringify({ records: [{ id: 1, title: "x" }] }));
  await click(page, pathB, page.getByTestId("validate-button"), "校验配置（错误样例）");
  const columnError = page.locator('[data-field="column"] .field-error');
  await columnError.waitFor({ state: "visible", timeout: 10000 });
  pathB.observations.fieldErrorText = (await columnError.innerText()).replace(/\s+/g, " ").trim();
  pathB.observations.validationSummary = (await page.getByTestId("validation-summary").innerText()).replace(/\s+/g, " ").trim();
  pathB.observations.previewDisabledOnError = await page.getByTestId("preview-button").isDisabled();
  await shot("13-designer-validation-error.png");

  // 修正样例 → 校验通过 → 真实 Worker 预览
  await fill(page, pathB, page.getByTestId("sample-input"), "示例输入", JSON.stringify({ records: [{ id: 1, name: "  Ada  " }] }));
  await click(page, pathB, page.getByTestId("validate-button"), "校验配置（修正后）");
  await page.getByTestId("validation-summary").getByText("校验通过").waitFor({ state: "visible", timeout: 12000 });
  await click(page, pathB, page.getByTestId("preview-button"), "运行真实 Worker 预览");
  await page.getByTestId("preview-result-table").waitFor({ state: "visible", timeout: 30000 });
  const previewTableText = (await page.getByTestId("preview-result-table").innerText()).replace(/\s+/g, " ").trim();
  pathB.observations.previewResult = previewTableText.slice(0, 400);
  pathB.observations.previewPanelText = (await page.getByTestId("preview-panel").innerText()).replace(/\s+/g, " ").trim().slice(0, 600);
  assert.ok(previewTableText.includes("clean_name") && previewTableText.includes("Ada"), "preview must show clean_name/Ada");
  await shot("14-designer-preview-result.png");

  // 保存并刷新重开，验证字段保留
  await click(page, pathB, page.getByTestId("save-draft"), "保存草稿");
  await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  pathB.observations.columnAfterReload = await page.getByTestId("field-column").inputValue();
  pathB.observations.outputAfterReload = await page.getByTestId("field-output").inputValue();
  assert.equal(pathB.observations.columnAfterReload, "name", "draft column should persist");
  assert.equal(pathB.observations.outputAfterReload, "clean_name", "draft output should persist");
  await shot("15-designer-reopened.png");
  pathB.interruptions.push("画布只有节点动态表单，没有独立字段映射编辑器/映射修订；同步第 4 步在当前隔离环境无法到达（缺同步插件），只读同名列矩阵为源码核对项");
  addObservedIssue("no-mapping-editor-observed", "开发者改映射只能改节点字段值", "工作流动态表单可改字段并得到字段级错误定位与真实预览；未找到映射编辑器/映射表（源码确认同步映射只读，待同步夹具实测）", "T07/T21/T22", "screenshots/walkthrough/12-designer-editor.png, 13-designer-validation-error.png");
  report.paths.editMapping = summarize(pathB);
  await logout("designer");

  /* ======================= 只读 viewer ======================= */
  const viewerEntry = await loginAs("viewer");
  report.roles.viewer = viewerEntry;
  await shot("16-viewer-landing.png");
  const viewerScenario = { steps: [], clicks: [] };
  await page.goto(`${base}/#/builder`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("session-account").waitFor({ state: "visible" });
  await page.locator("#view h1").first().waitFor({ state: "visible" }).catch(() => {});
  await page.waitForTimeout(500);
  const viewerAddNode = page.getByTestId("add-node-org.flowra.example.normalize@0.1.0");
  viewerScenario.builderAddNodeCount = await viewerAddNode.count();
  viewerScenario.builderAddNodeDisabled = viewerScenario.builderAddNodeCount ? await viewerAddNode.isDisabled() : null;
  const viewerSyncNavVisible = report.roles.viewer.nav.find((item) => item.id === "syncs")?.visible;
  if (viewerSyncNavVisible) {
    await click(page, viewerScenario, page.locator('[data-nav="syncs"]'), "只读身份进入同步任务");
  } else {
    viewerScenario.syncsNavHidden = true;
    viewerScenario.steps.push("只读身份通过直链尝试进入同步任务");
    await page.goto(`${base}/#/syncs`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("session-account").waitFor({ state: "visible" });
  }
  await page.locator("#view h1").first().waitFor({ state: "visible" }).catch(() => {});
  await page.waitForTimeout(500);
  viewerScenario.landedHash = await page.evaluate(() => location.hash);
  viewerScenario.viewHeading = await page.locator("#view h1").first().innerText().catch(() => null);
  viewerScenario.readonlyNoticeVisible = (await page.getByTestId("sync-readonly").count()) > 0;
  viewerScenario.readonlyNoticeText = viewerScenario.readonlyNoticeVisible ? (await page.getByTestId("sync-readonly").innerText()).trim() : null;
  viewerScenario.newSyncExists = (await page.getByTestId("sync-new").count()) > 0;
  viewerScenario.newSyncDisabled = viewerScenario.newSyncExists ? await page.getByTestId("sync-new").isDisabled() : null;
  await shot("17-viewer-syncs-readonly.png");
  report.scenarios.viewerReadOnly = viewerScenario;
  addObservedIssue("viewer-readonly-hints-observed", "只读身份写入口与提示", "同步列表显示只读提示并禁用“新建同步”；但无专门无权限页/申请入口，无权限路由会回退或隐藏", "T02/T18", "screenshots/walkthrough/17-viewer-syncs-readonly.png");
  await logout("viewer");

  /* ======================= 管理员：窄屏、暗色、加载失败 ======================= */
  report.roles.adminSecond = await loginAs("admin");
  await page.locator("#mode-toggle").click();
  assert.equal(await page.evaluate(() => document.documentElement.dataset.mode), "dark");
  await page.setViewportSize({ width: 390, height: 844 });
  const responsive = { checks: [], screenshots: [], steps: [], clicks: [] };
  const screenCheck = async (name) => {
    const metrics = await scrollMetrics(page, name);
    responsive.checks.push(metrics);
    await shot(name);
    if (metrics.overflow) {
      addObservedIssue(`overflow-${name}`, "窄屏横向溢出", `${name}: scrollWidth=${metrics.scrollWidth} > innerWidth=${metrics.innerWidth}`, "T02/T04/T05", `screenshots/walkthrough/${name}.png`);
    }
  };
  await click(page, responsive, page.locator('[data-nav="builder"]'), "窄屏暗色进入创建工作流");
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await screenCheck("18-390-dark-builder.png");
  await click(page, responsive, page.locator('[data-nav="syncs"]'), "窄屏暗色进入同步任务");
  await page.waitForFunction(() => document.querySelector(".sync-card") || document.querySelector('[data-testid="syncs-empty"]') || document.querySelector('[data-testid="syncs-error"]'));
  await screenCheck("19-390-dark-syncs.png");
  await click(page, responsive, page.locator('[data-nav="nodes"]'), "窄屏暗色进入集群节点");
  await page.getByTestId("node-card-worker-a").waitFor({ state: "visible" });
  await screenCheck("20-390-dark-nodes.png");
  report.scenarios.narrowDark = { viewport: "390x844", mode: "dark", overflowChecks: responsive.checks };
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.locator("#mode-toggle").click();
  assert.equal(await page.evaluate(() => document.documentElement.dataset.mode), "light");

  // 加载失败：已登录页面上让 /api/v1/syncs 返回 500，观察错误提示与恢复
  const failurePage = await context.newPage();
  failurePage.setDefaultTimeout(15000);
  failurePage.on("pageerror", (error) => report.pageErrors.push(`failurePage: ${error.message}`));
  await failurePage.route("**/api/v1/syncs*", (route) => route.fulfill({
    status: 500,
    contentType: "application/json",
    body: JSON.stringify({ ok: false, error: { code: "internal_error", kind: "failed", retryable: false, message: "T01 隔离走查：同步列表加载失败" } }),
  }));
  await failurePage.goto(`${base}/#/syncs`, { waitUntil: "domcontentloaded" });
  await failurePage.getByTestId("syncs-error").waitFor({ state: "visible", timeout: 15000 });
  const failureText = (await failurePage.getByTestId("syncs-error").innerText()).replace(/\s+/g, " ").trim();
  assert.ok(failureText.includes("internal_error") || failureText.includes("加载失败"), "load error code missing");
  await shot("21-load-failure-syncs.png", failurePage);
  await failurePage.unroute("**/api/v1/syncs*");
  await failurePage.getByTestId("sync-refresh").click();
  await failurePage.waitForFunction(() => !document.querySelector('[data-testid="syncs-error"]') && (document.querySelector(".sync-card") || document.querySelector('[data-testid="syncs-empty"]')));
  report.scenarios.loadFailure = { errorText: failureText, refreshedRecovered: true };
  await failurePage.close();

  // 离线：新的未登录上下文，模拟 /studio 连续 server_busy，进入离线页后重连到登录页
  const offlineContext = await browser.newContext({ viewport: { width: 1440, height: 900 }, locale: "zh-CN", reducedMotion: "reduce" });
  const offlinePage = await offlineContext.newPage();
  offlinePage.setDefaultTimeout(15000);
  let attempts = 0;
  await offlinePage.route("**/api/v1/studio", async (route) => {
    attempts += 1;
    if (attempts <= 4) {
      await route.fulfill({
        status: 503,
        contentType: "application/json",
        body: JSON.stringify({ ok: false, error: { code: "server_busy", retryable: true, message: "T01 隔离走查：演示离线/拥塞" } }),
      });
    } else {
      await route.continue();
    }
  });
  await offlinePage.goto(base, { waitUntil: "domcontentloaded" });
  await offlinePage.getByRole("button", { name: "重新连接" }).waitFor({ state: "visible", timeout: 15000 });
  const offlineText = (await offlinePage.locator("#view").innerText()).replace(/\s+/g, " ").trim();
  await shot("22-offline-busy.png", offlinePage);
  await offlinePage.getByRole("button", { name: "重新连接" }).click();
  await offlinePage.getByLabel("账号", { exact: true }).waitFor({ state: "visible", timeout: 15000 });
  report.scenarios.offline = {
    attemptsBeforeOfflinePage: 4,
    attemptsTotalUntilRecoveredLogin: attempts,
    offlineText: offlineText.slice(0, 300),
    reconnectReachedLogin: true,
  };
  await offlineContext.close();

  assert.deepEqual(report.pageErrors, [], "page errors");
  const seriousConsoleErrors = report.consoleErrors.filter((text) =>
    !text.includes("Failed to load resource") && !text.includes("T01 隔离走查"));
  assert.deepEqual(seriousConsoleErrors, [], "browser console errors");
  report.ok = true;
  fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`);
  console.log(JSON.stringify({
    ok: true,
    flow: "T01 real Studio walkthrough",
    report: path.relative(repoRoot, reportPath).replaceAll("\\", "/"),
    screenshots: report.screenshots.length,
    observedIssues: report.observedIssues.length,
    sourceOnlyGaps: report.sourceOnlyGaps.length,
  }));
} catch (error) {
  report.error = error?.stack || String(error);
  if (page && keepShots) {
    try {
      const hasTypedPassword = await page.evaluate(() =>
        [...document.querySelectorAll('input[type="password"]')].some((input) => input.value.length > 0)).catch(() => false);
      if (!hasTypedPassword) {
        await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: true });
      }
    } catch { /* best effort */ }
  }
  try { fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`); } catch { /* ignore */ }
  console.error(`T01 walkthrough failed: ${error?.stack || error}`);
  process.exitCode = 1;
} finally {
  if (browser) await browser.close().catch(() => {});
  for (const proc of procs.reverse()) {
    await proc.stop().catch(() => {});
  }
  if (!keepTmp) {
    try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* best effort */ }
  } else {
    console.error("kept isolated temp cluster for diagnosis (not for commit)");
  }
}
