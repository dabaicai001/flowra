// T02 local browser acceptance: real isolated dev_cluster + four accounts.
// No external services, no production credentials, disposable temp cluster only.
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
const bin = (name) => path.join(repoRoot, "target", "debug", `${name}${suffix}`);
const evidenceDir = path.resolve(repoRoot, process.env.T02_EVIDENCE_DIR || "docs/v02/design/screenshots/t02");
const roles = ["admin", "designer", "operator", "viewer"];
const roleNames = { admin: "管理员", designer: "设计者", operator: "运维员", viewer: "只读" };
const longUser = "operator.very.long.account.name.for.sidebar.test";

const report = {
  ok: false,
  flow: "T02 navigation, routing, framework and accessibility baseline",
  scope: "isolated local dev_cluster with disposable accounts; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1440x960", "1024x768", "390x844"] },
  assertions: {},
  screenshots: [],
  pageErrors: [],
  consoleErrors: [],
  notes: [],
};

function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail);
}
function note(text) { report.notes.push(text); }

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
        reject(new Error(`${this.name}: timed out waiting for ${label}; events=${JSON.stringify(this.events.slice(-6))}; stderr=${this.stderr}`));
      }, timeoutMs);
      this.waiters.push(waiter);
    });
  }
  send(line) { this.child.stdin.write(`${line}\n`); }
  async stop() {
    if (this.child.exitCode !== null) return;
    this.child.kill();
    await new Promise((resolve) => {
      const timer = setTimeout(() => { try { this.child.kill("SIGKILL"); } catch { /* gone */ } resolve(); }, 2500);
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
    throw new Error(`flowra non-JSON stdout=${result.stdout} stderr=${result.stderr} code=${result.status}`);
  }
  return { status: result.status, body, stderr: result.stderr };
}
function hashPassword(password) {
  const result = spawnSync(bin("flowra-studio"), ["--hash-password"], {
    cwd: repoRoot, input: `${password}\n`, encoding: "utf8", windowsHide: true,
  });
  assert.equal(result.status, 0, `hash-password failed: ${result.stderr}`);
  return JSON.parse(result.stdout);
}
async function waitFor(fn, label, timeoutMs = 15000, intervalMs = 100) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try { const value = await fn(); if (value) return value; } catch (error) { lastError = error; }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t02-"));
const procs = [];
const passwords = {};
let browser;
let page;
let base;

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  // 1. Disposable cluster: 1 Coordinator + 2 Workers, only local example plugin.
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
  const longToken = randomBytes(32).toString("hex");
  fs.writeFileSync(path.join(cluster, "long-user.token"), longToken, { mode: 0o600 });
  coordinatorJson.management.identities[longUser] = { role: "admin", tokenFile: "long-user.token" };
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coordinatorJson, null, 2));

  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started");
  ok("cluster.started", Boolean(started.control_address));
  for (const id of ["worker-a", "worker-b"]) {
    const file = path.join(cluster, `${id}.json`);
    const config = JSON.parse(fs.readFileSync(file, "utf8"));
    config.control.address = started.control_address;
    fs.writeFileSync(file, JSON.stringify(config, null, 2));
  }
  const workers = {};
  for (const id of ["worker-a", "worker-b"]) {
    const worker = new Proc(id, bin("flowra-worker"), ["--config", path.join(cluster, `${id}.json`), "--console"], cluster);
    procs.push(worker);
    await worker.waitFor((event) => event.event === "started", `${id} started`);
    workers[id] = worker;
  }
  const installed = runFlowra(
    ["--config", coordinatorConfig, "invoke", "plugins.install", "--request-id", `t02-${randomUUID()}`, "--json"],
    { path: path.join(repoRoot, "examples", "plugins", "normalize") },
  );
  assert.ok(installed.body?.ok, `plugin install failed: ${JSON.stringify(installed.body)}`);
  for (const worker of Object.values(workers)) {
    worker.send("reload");
    await worker.waitFor((event) => event.action === "reload" && event.ok === true, "worker reload", 10000);
  }
  await waitFor(async () => {
    const nodes = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]);
    return nodes.body?.ok && nodes.body.result?.items?.length === 2;
  }, "two workers registered");

  // 2. Disposable accounts; only hashes are written to the temp directory.
  const accounts = {};
  for (const role of roles) {
    const password = randomBytes(24).toString("base64url");
    passwords[role] = password;
    accounts[role] = { password: hashPassword(password) };
  }
  const longPassword = randomBytes(24).toString("base64url");
  passwords[longUser] = longPassword;
  accounts[longUser] = { password: hashPassword(longPassword) };
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts }), { mode: 0o600 });

  const studioProc = new Proc("studio", bin("flowra-studio"), [
    "--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", "--auth-file", accountsFile,
  ], cluster);
  procs.push(studioProc);
  const studioEvent = await studioProc.waitFor((event) => event.event === "studio_started", "studio started");
  base = studioEvent.address;
  assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");

  // 3. Headless browser.
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({
    baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce",
  });
  page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", (error) => report.pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });

  const shot = async (name, { fullPage = false } = {}) => {
    const file = path.join(evidenceDir, `fw-${name}`);
    await page.screenshot({ path: file, fullPage, animations: "disabled" });
    report.screenshots.push(path.relative(repoRoot, file).replaceAll("\\", "/"));
  };
  const shotViewport = async (name) => shot(name, { fullPage: false });
  const assertNoOverflow = async (label) => {
    const metrics = await page.evaluate(() => ({ scrollWidth: document.documentElement.scrollWidth, innerWidth: window.innerWidth }));
    ok(`overflow:${label}`, metrics.scrollWidth <= metrics.innerWidth + 1, JSON.stringify(metrics));
  };
  const api = async (method, url, body, expected = 200) => {
    const options = { method, headers: {} };
    if (body !== undefined) { options.data = body; options.headers["Content-Type"] = "application/json"; }
    const response = await page.request.fetch(`/api/v1/${url}`, options);
    const data = await response.json();
    assert.equal(response.status(), expected, `${method} ${url}: ${JSON.stringify(data.error || data).slice(0, 240)}`);
    return data;
  };
  const fillLogin = async (role) => {
    await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    await page.getByLabel("账号", { exact: true }).fill(role);
    await page.getByLabel("密码", { exact: true }).fill(passwords[role]);
    await page.getByRole("button", { name: "登录", exact: true }).click();
    await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
    await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });
  };
  const accountMenuState = () => page.evaluate(() => {
    const trigger = document.querySelector('[data-testid="session-account"]');
    const menu = document.querySelector('[data-testid="session-menu"]');
    if (!trigger || !menu) return { exists: false };
    const t = trigger.getBoundingClientRect();
    const m = menu.getBoundingClientRect();
    const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
    const view = document.querySelector("#view")?.getBoundingClientRect();
    return {
      exists: true,
      menuVisible: !menu.hidden && menu.getClientRects().length > 0,
      expanded: trigger.getAttribute("aria-expanded"),
      triggerText: trigger.innerText.replace(/\s+/g, " ").trim(),
      triggerLabel: trigger.getAttribute("aria-label"),
      triggerTitle: trigger.title,
      menuText: menu.innerText.replace(/\s+/g, " ").trim(),
      menuItems: [...menu.querySelectorAll('[role="menuitem"]')].map((el) => el.innerText.replace(/\s+/g, " ").trim()),
      triggerRect: { top: t.top, bottom: t.bottom, left: t.left, right: t.right },
      menuRect: { top: m.top, bottom: m.bottom, left: m.left, right: m.right },
      inViewport: m.left >= -1 && m.top >= -1 && m.right <= innerWidth + 1 && m.bottom <= innerHeight + 1,
      menuWithinSidebar: Boolean(sidebar) && m.left >= sidebar.left - 1 && m.right <= sidebar.right + 1,
      menuOverlapsContent: Boolean(view) && m.right > view.left + 1,
      placement: menu.dataset.placement || null,
      activeTestId: document.activeElement?.dataset?.testid || null,
      activeRole: document.activeElement?.getAttribute("role") || null,
    };
  });
  const openAccountMenu = async () => {
    const stateNow = await accountMenuState();
    if (!stateNow.menuVisible) await page.getByTestId("session-account").click();
    await page.getByTestId("session-menu").waitFor({ state: "visible" });
  };
  const closeAccountMenuByEsc = async () => {
    if ((await accountMenuState()).menuVisible) {
      await page.keyboard.press("Escape");
      await page.getByTestId("session-menu").waitFor({ state: "hidden" });
    }
  };
  const assertSqlHidden = async (label) => {
    const sqlState = await page.evaluate(() => ({
      text: document.body.innerText.includes("用 SQL 创建聚合计划"),
      controls: [...document.querySelectorAll("button, a, summary")].filter((el) => /\bSQL\b|SQL 计划|SQL 工作台/.test(el.textContent || "")).length,
      editor: Boolean(document.querySelector("#sql-editor, [data-testid=sql-editor]")),
    }));
    ok(`sql-hidden:${label}`, !sqlState.text && !sqlState.controls && !sqlState.editor, JSON.stringify(sqlState));
  };
  const visibleSyncRows = () => page.locator(".sync-card:not([hidden])").count();
  const visibleDraftCards = () => page.locator('[data-testid^="draft-card-"]:visible').count();
  const visibleNodeCards = () => page.locator('[data-testid^="node-card-"]:visible').count();

  /* ---------- Anonymous and static packaging ---------- */
  await api("GET", "studio", undefined, 401);
  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  for (const [asset, needle] of [["/assets/app.js", "account-menu"], ["/assets/app.css", "account-trigger"], ["/assets/app.js", "modal-dialog"], ["/assets/app.css", ".data-table"], ["/", "skip-main"]]) {
    const response = await page.request.get(asset);
    const text = await response.text();
    ok(`static:${asset}`, response.status() === 200 && text.includes(needle), `${response.status()} ${text.length}`);
  }
  note("static assets remain embedded single-page files served with existing CSP; old hashes unchanged");

  /* ---------- Admin: navigation, unimplemented entries, SQL hidden ---------- */
  await fillLogin("admin");
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor();
  const navInfo = await page.evaluate(() => ({
    groups: [...document.querySelectorAll(".tabs .nav-group")].map((el) => el.textContent.trim()),
    items: [...document.querySelectorAll(".tabs a[data-nav]")].map((el) => ({
      id: el.dataset.nav, text: el.textContent.trim(), href: el.getAttribute("href"),
    })),
    personalOutsideNav: !document.querySelector(".tabs #session") && Boolean(document.querySelector(".personal #session")),
    personalLabel: document.querySelector(".personal")?.getAttribute("aria-label"),
    personalGroupHeadings: [...document.querySelectorAll(".personal .nav-group")].map((el) => el.textContent.trim()),
    visiblePersonalButtons: [...document.querySelectorAll(".personal button")].filter((el) => el.offsetParent !== null).map((el) => el.textContent.replace(/\s+/g, " ").trim()),
    sessionText: document.querySelector("#session")?.innerText.replace(/\s+/g, " ").trim() || "",
    menuHidden: Boolean(document.querySelector('#session-menu')?.hidden),
    menuItems: [...document.querySelectorAll('#session-menu [role="menuitem"]')].map((el) => ({ text: el.textContent.trim(), visible: el.offsetParent !== null })),
    accountTrigger: {
      text: document.querySelector('[data-testid="session-account"]')?.innerText.replace(/\s+/g, " ").trim() || "",
      label: document.querySelector('[data-testid="session-account"]')?.getAttribute("aria-label") || "",
      title: document.querySelector('[data-testid="session-account"]')?.getAttribute("title") || "",
      expanded: document.querySelector('[data-testid="session-account"]')?.getAttribute("aria-expanded"),
    },
    forbidden: [...document.querySelectorAll("a, button")].map((el) => el.textContent.trim())
      .filter((text) => /系统管理/.test(text)),
    navHtml: document.querySelector(".tabs")?.innerHTML || "",
  }));
  // T08 added the operations group (workbench home, alerts, event search);
  // T10 delivered the plugin center, so its nav entry is now published.
  ok("nav.groups", JSON.stringify(navInfo.groups) === JSON.stringify(["运维", "工作流", "运行任务", "数据", "集群", "插件"]), JSON.stringify(navInfo.groups));
  ok("nav.items", JSON.stringify(navInfo.items.map((item) => item.id)) === JSON.stringify(["home", "alerts", "events", "builder", "drafts", "syncs", "queue", "connections", "nodes", "plugins"]), JSON.stringify(navInfo.items));
  ok("nav.old-hashes", navInfo.items.every((item) => item.href === `#/${item.id}`));
  ok("nav.personal-independent", navInfo.personalOutsideNav && navInfo.personalLabel === "个人"
    && navInfo.personalGroupHeadings.length === 0 && (await page.getByRole("region", { name: "个人" }).count()) === 1, JSON.stringify(navInfo));
  ok("nav.account-default-hidden", navInfo.menuHidden && navInfo.menuItems.length === 2
    && navInfo.menuItems.every((item) => !item.visible) && navInfo.visiblePersonalButtons.length === 1
    && navInfo.sessionText.includes("admin") && !/管理员|我的权限|退出|个人/.test(navInfo.sessionText),
    JSON.stringify({ hidden: navInfo.menuHidden, items: navInfo.menuItems, buttons: navInfo.visiblePersonalButtons, text: navInfo.sessionText }));
  ok("nav.account-trigger-accessible", navInfo.accountTrigger.label.includes("账号菜单") && navInfo.accountTrigger.label.includes("admin")
    && navInfo.accountTrigger.label.includes("管理员") && navInfo.accountTrigger.title.includes("目录修订 1")
    && navInfo.accountTrigger.expanded === "false" && !navInfo.accountTrigger.text.includes("管理员"),
    JSON.stringify(navInfo.accountTrigger));
  ok("nav.no-unimplemented", navInfo.forbidden.length === 0 && !/plugins-center|settings/.test(navInfo.navHtml), JSON.stringify(navInfo.forbidden));
  await assertSqlHidden("builder-home");
  await openAccountMenu();
  let menuState = await accountMenuState();
  ok("menu.open-click", menuState.menuVisible && menuState.expanded === "true"
    && JSON.stringify(menuState.menuItems) === JSON.stringify(["我的权限", "退出登录"])
    && menuState.menuText.includes("管理员") && !menuState.menuText.includes("目录修订")
    && !/coordinator/i.test(menuState.menuText)
    && menuState.placement === "top" && menuState.menuRect.bottom <= menuState.triggerRect.top
    && menuState.menuWithinSidebar && !menuState.menuOverlapsContent
    && menuState.inViewport && menuState.activeTestId === "session-access" && menuState.activeRole === "menuitem",
    JSON.stringify(menuState));
  await shotViewport("14-account-menu-desktop.png");
  await page.getByTestId("session-account").click();
  menuState = await accountMenuState();
  ok("menu.toggle-close", !menuState.menuVisible && menuState.expanded === "false"
    && menuState.activeTestId === "session-account", JSON.stringify(menuState));
  await page.getByTestId("session-account").focus();
  await page.keyboard.press("ArrowDown");
  menuState = await accountMenuState();
  ok("menu.keyboard-arrow-open", menuState.menuVisible && menuState.activeTestId === "session-access", JSON.stringify(menuState));
  await page.keyboard.press("ArrowDown");
  ok("menu.keyboard-arrow-cycle", (await accountMenuState()).activeTestId === "session-logout");
  await page.keyboard.press("ArrowUp");
  ok("menu.keyboard-arrow-up", (await accountMenuState()).activeTestId === "session-access");
  await page.keyboard.press("Escape");
  menuState = await accountMenuState();
  ok("menu.escape-close-focus", !menuState.menuVisible && menuState.activeTestId === "session-account", JSON.stringify(menuState));
  await page.getByTestId("session-account").focus();
  await page.keyboard.press("Enter");
  ok("menu.keyboard-enter-open", (await accountMenuState()).menuVisible);
  await page.keyboard.press("Tab");
  menuState = await accountMenuState();
  const afterTab = await page.evaluate(() => ({
    menuHidden: document.querySelector('[data-testid="session-menu"]')?.hidden,
    activeId: document.activeElement?.id || null,
    activeTestId: document.activeElement?.dataset?.testid || null,
    insideMenu: Boolean(document.querySelector('[data-testid="session-menu"]')?.contains(document.activeElement)),
  }));
  ok("menu.tab-closes-not-trapped", !menuState.menuVisible && afterTab.menuHidden && !afterTab.insideMenu && afterTab.activeId !== "session-account", JSON.stringify({ menuState, afterTab }));
  await page.getByTestId("session-account").click();
  await page.locator("#view h1").first().click();
  ok("menu.click-outside-closes", !(await accountMenuState()).menuVisible);
  await shot("01-navigation-desktop.png");
  await page.goto("/#/missing-page");
  await page.getByTestId("not-found").waitFor({ state: "visible" });
  ok("route.unknown-not-found", (await page.getByTestId("not-found").innerText()).includes("页面不存在"));
  await page.getByTestId("not-found-home").click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });

  // Seed deterministic fixtures through the same authenticated API.
  for (let i = 1; i <= 25; i += 1) {
    const syncId = `t02-sync-${String(i).padStart(2, "0")}`;
    await api("POST", "syncs", { syncId, name: `T02 批量任务 ${String(i).padStart(2, "0")}` });
  }
  for (let i = 1; i <= 15; i += 1) {
    await api("POST", "drafts", { name: `T02 草稿 ${String(i).padStart(2, "0")}`, nodes: [], edges: [] });
  }
  await api("POST", "drafts", { id: "t02-secret", name: "管理员机密草稿", nodes: [], edges: [] });
  const deleteDraft = await api("POST", "drafts", { name: "T02 删除测试", nodes: [], edges: [] });
  const deleteDraftId = deleteDraft.result.id;
  await api("POST", "drafts", {
    id: "t02-legacy",
    name: "T02 旧草稿",
    nodes: [{
      id: "legacy-n1",
      plugin: { id: "org.flowra.example.normalize", version: "0.1.0" },
      config: { column: "name", output: "clean_name" },
    }],
    edges: [],
  });
  const legacy = await api("GET", "drafts/t02-legacy");
  ok("legacy.seeded", legacy.result.resource.nodes.length === 1 && !("position" in legacy.result.resource.nodes[0]));

  /* ---------- Old draft deep link, refresh, save ---------- */
  await page.goto("/#/builder?draft=t02-legacy&node=legacy-n1");
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  ok("deep-link.draft-field", (await page.getByTestId("field-column").inputValue()) === "name");
  ok("deep-link.draft-node-selected", (await page.locator(".node-pill.active").count()) === 1);
  await assertNoOverflow("1440-draft");
  await shot("02-old-draft-deep-link.png");
  await page.reload();
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  ok("deep-link.reload-draft", (await page.getByTestId("field-column").inputValue()) === "name" && page.url().includes("draft=t02-legacy") && page.url().includes("node=legacy-n1"));
  await page.getByTestId("field-output").fill("clean_name_legacy");
  await page.getByTestId("save-draft").click();
  await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");
  const legacyAfter = await api("GET", "drafts/t02-legacy");
  ok("legacy.save-preserves-fields", legacyAfter.result.resource.nodes[0].config.output === "clean_name_legacy" && legacyAfter.result.resource.revision >= 2, JSON.stringify(legacyAfter.result.resource.nodes[0].config));
  await assertSqlHidden("draft");

  /* ---------- Drafts search, pagination, deep-link refresh ---------- */
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.locator('[data-testid^="draft-card-"]').first().waitFor();
  ok("drafts.page1-count", (await visibleDraftCards()) === 12, String(await visibleDraftCards()));
  await page.getByTestId("pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelector('[data-testid="pager-info"]')?.textContent.includes("第 2 / 2 页"));
  ok("drafts.page2-count", (await visibleDraftCards()) === 6, String(await visibleDraftCards()));
  await page.reload();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  ok("drafts.reload-page", (await visibleDraftCards()) === 6 && (await page.getByTestId("drafts-search").inputValue()) === "");
  await page.getByTestId("drafts-search").fill("旧草稿");
  await page.waitForFunction(() => document.querySelector('[data-testid="drafts-total"]')?.textContent.includes("1 个草稿"));
  ok("drafts.search-filter", (await visibleDraftCards()) === 1 && await page.getByTestId("draft-card-t02-legacy").isVisible());
  await page.reload();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  ok("drafts.deep-link-search", (await page.getByTestId("drafts-search").inputValue()) === "旧草稿" && (await visibleDraftCards()) === 1);
  await assertSqlHidden("drafts");
  await shot("03-drafts-search.png");
  await page.getByTestId("drafts-search").fill("");
  await page.waitForFunction(() => document.querySelector('[data-testid="drafts-total"]')?.textContent.includes("18 个草稿"));

  /* ---------- Drafts return restores query, page and scroll ---------- */
  await page.setViewportSize({ width: 1440, height: 520 });
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.getByTestId("pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelector('[data-testid="pager-info"]')?.textContent.includes("第 2 / 2 页"));
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
  await page.waitForTimeout(220);
  const draftsScroll = await page.evaluate(() => window.scrollY);
  const draftFirstId = await page.locator('[data-testid^="draft-card-"]:visible').first().getAttribute("data-testid");
  await page.locator('[data-testid^="draft-card-"]:visible a').first().click();
  await page.getByTestId("save-draft").waitFor({ state: "visible" });
  await page.goBack();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.waitForTimeout(300);
  const draftsRestored = await page.evaluate(() => ({ hash: location.hash, y: window.scrollY }));
  const draftsRestoredFirst = await page.locator('[data-testid^="draft-card-"]:visible').first().getAttribute("data-testid");
  ok("drafts.back-restores-page-scroll", draftsRestored.hash.includes("page=2")
    && draftsRestoredFirst === draftFirstId && draftsRestored.y >= Math.min(draftsScroll * 0.6, 40),
    JSON.stringify({ draftsScroll, draftsRestored, draftFirstId, draftsRestoredFirst }));
  await page.setViewportSize({ width: 1440, height: 960 });

  /* ---------- Sync list filter, pagination, scroll, back, detail refresh ---------- */
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  ok("syncs.page1", (await visibleSyncRows()) === 20, String(await visibleSyncRows()));
  await page.locator("#filter-draft").click();
  await page.waitForFunction(() => location.hash.includes("status=draft"));
  ok("syncs.filter-url", (await page.locator("#filter-draft").getAttribute("aria-pressed")) === "true" && (await visibleSyncRows()) === 20);
  await page.getByTestId("pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelector('[data-testid="pager-info"]')?.textContent.includes("第 2 / 2 页 · 共 25 项"));
  ok("syncs.page2", (await visibleSyncRows()) === 5, String(await visibleSyncRows()));
  await assertNoOverflow("1440-syncs");
  await shot("04-syncs-filter-page2.png");
  await page.setViewportSize({ width: 1440, height: 520 });
  await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
  await page.waitForTimeout(220);
  const savedScroll = await page.evaluate(() => window.scrollY);
  ok("syncs.scrollable", savedScroll > 40, String(savedScroll));
  const firstVisibleId = await page.locator(".sync-card:not([hidden]) a").first().getAttribute("data-testid");
  await page.locator(".sync-card:not([hidden]) a").first().click();
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  ok("deep-link.sync-wizard", page.url().includes("syncId=") && (await page.locator("#sync-name").inputValue()).startsWith("T02 批量任务"));
  await assertSqlHidden("sync-wizard");
  await shot("05-sync-draft-detail.png");
  await page.goBack();
  await page.waitForFunction(() => location.hash.includes("status=draft") && location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelectorAll(".sync-card:not([hidden])").length === 5);
  await page.waitForTimeout(300);
  const restored = await page.evaluate(() => ({ y: window.scrollY, pressed: document.querySelector("#filter-draft")?.getAttribute("aria-pressed") }));
  ok("syncs.back-restores-filter-page-scroll", restored.pressed === "true" && restored.y >= Math.min(savedScroll * 0.6, 40), JSON.stringify({ savedScroll, restored }));
  await page.reload();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll(".sync-card:not([hidden])").length === 5);
  ok("syncs.refresh-preserves-filter-page", page.url().includes("status=draft") && page.url().includes("page=2") && (await page.locator("#filter-draft").getAttribute("aria-pressed")) === "true");
  await page.locator(".sync-card:not([hidden]) a").first().click();
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  await page.getByTestId("sync-name").fill("T02 未保存名称");
  await page.getByTestId("sync-wizard-back").click();
  await page.getByTestId("unsaved-dialog").waitFor({ state: "visible" });
  await page.getByTestId("unsaved-dialog-cancel").click();
  await page.getByTestId("unsaved-dialog").waitFor({ state: "detached" });
  ok("unsaved.sync-cancel-keeps-form", page.url().includes("syncId=") && (await page.getByTestId("sync-name").inputValue()) === "T02 未保存名称");
  await page.getByTestId("sync-wizard-back").click();
  await page.getByTestId("unsaved-dialog").waitFor({ state: "visible" });
  await page.getByTestId("unsaved-dialog-confirm").click();
  await page.waitForFunction(() => location.hash.includes("status=draft") && location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelectorAll(".sync-card:not([hidden])").length === 5);
  await page.waitForTimeout(300);
  const backScroll = await page.evaluate(() => window.scrollY);
  ok("syncs.detail-back-restores-scroll", backScroll >= Math.min(savedScroll * 0.6, 40), JSON.stringify({ savedScroll, backScroll }));
  const restoredFirstId = await page.locator(".sync-card:not([hidden]) a").first().getAttribute("data-testid");
  ok("syncs.detail-back-preserves-context", restoredFirstId === firstVisibleId
    && page.url().includes("status=draft") && page.url().includes("page=2") && (await visibleSyncRows()) === 5,
    `${firstVisibleId} -> ${restoredFirstId}`);
  await page.setViewportSize({ width: 1440, height: 960 });

  /* ---------- Reusable skeleton on real async first load ---------- */
  const syncsListPattern = /\/api\/v1\/syncs\?limit=200/;
  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
  await page.addInitScript(() => {
    window.__skeletonSeen = false;
    const watch = () => {
      if (window.__skeletonSeen) return;
      if (document.querySelector('[data-testid="syncs-skeleton"]')) window.__skeletonSeen = true;
    };
    const start = () => {
      new MutationObserver(watch).observe(document.documentElement, { childList: true, subtree: true });
      watch();
    };
    if (document.documentElement) start();
    else document.addEventListener("DOMContentLoaded", start, { once: true });
  });
  await page.route(syncsListPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await sleep(25);
    await route.continue();
  });
  await page.goto(`${base}/?case=fast-syncs#/syncs`);
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  await page.unroute(syncsListPattern);
  const fastSyncLoad = await page.evaluate(() => ({
    skeletonSeen: window.__skeletonSeen,
    skeletonExists: Boolean(document.querySelector('[data-testid="syncs-skeleton"]')),
    ariaBusy: document.querySelector('[data-testid="syncs-region"]')?.getAttribute("aria-busy"),
    rows: document.querySelectorAll(".sync-card:not([hidden])").length,
    loadedRows: document.querySelectorAll(".sync-card").length,
  }));
  ok("skeleton.fast-request-no-flash", fastSyncLoad.skeletonSeen === false && !fastSyncLoad.skeletonExists
    && fastSyncLoad.ariaBusy === "false" && fastSyncLoad.rows === 20 && fastSyncLoad.loadedRows === 25, JSON.stringify(fastSyncLoad));

  let releaseSlowSyncs;
  const slowSyncsGate = new Promise((resolve) => { releaseSlowSyncs = resolve; });
  await page.route(syncsListPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await slowSyncsGate;
    await route.continue();
  });
  await page.goto(`${base}/?case=slow-syncs#/syncs`);
  await page.getByTestId("syncs-skeleton").waitFor({ state: "visible", timeout: 10000 });
  const skeletonState = await page.evaluate(() => {
    const region = document.querySelector('[data-testid="syncs-region"]');
    const skeleton = document.querySelector('[data-testid="syncs-skeleton"]');
    const row = skeleton?.querySelector(".skeleton-row");
    const cols = skeleton?.querySelector(".sync-columns");
    const filterBar = skeleton?.querySelector(".skeleton-filter-bar");
    const blocks = [...(skeleton?.querySelectorAll(".skeleton-block") || [])];
    const firstBlock = blocks[0];
    return {
      skeletonSeen: Boolean(window.__skeletonSeen),
      ariaBusy: region?.getAttribute("aria-busy"),
      rows: skeleton?.querySelectorAll(".skeleton-row").length || 0,
      decorative: blocks.length > 0 && blocks.every((el) => el.getAttribute("aria-hidden") === "true"),
      hasFilterToolbar: Boolean(filterBar),
      hasSearchPlaceholder: Boolean(skeleton?.querySelector(".skeleton-search")),
      filterBarHeight: Math.round(filterBar?.getBoundingClientRect().height || 0),
      rowHeight: Math.round(row?.getBoundingClientRect().height || 0),
      colHeight: Math.round(cols?.getBoundingClientRect().height || 0),
      headerTop: Math.round(cols?.getBoundingClientRect().top || 0),
      firstRowTop: Math.round(row?.getBoundingClientRect().top || 0),
      regionTop: Math.round(region?.getBoundingClientRect().top || 0),
      regionMinHeight: Math.round(region?.getBoundingClientRect().height || 0),
      animationName: firstBlock ? getComputedStyle(firstBlock).animationName : null,
      transitionDuration: firstBlock ? getComputedStyle(firstBlock).transitionDuration : null,
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  ok("skeleton.slow-initial-load-shows", skeletonState.skeletonSeen && skeletonState.ariaBusy === "true"
    && skeletonState.rows >= 3 && skeletonState.decorative && skeletonState.regionMinHeight >= 300
    && skeletonState.hasFilterToolbar && skeletonState.hasSearchPlaceholder && skeletonState.filterBarHeight > 0
    && skeletonState.scrollWidth <= skeletonState.innerWidth + 1, JSON.stringify(skeletonState));
  ok("skeleton.reduced-motion-static", skeletonState.animationName === "none"
    && skeletonState.transitionDuration === "0s", JSON.stringify(skeletonState));
  const reducedMotionStyles = await page.evaluate(() => ({
    sidebar: getComputedStyle(document.querySelector(".sidebar")).transitionDuration,
    button: getComputedStyle(document.querySelector(".btn")).transitionDuration,
    viewChild: getComputedStyle(document.querySelector("#view > *") || document.querySelector("#view")).animationName,
  }));
  ok("motion.reduced-motion-styles", reducedMotionStyles.sidebar === "0s"
    && reducedMotionStyles.button === "0s" && reducedMotionStyles.viewChild === "none",
    JSON.stringify(reducedMotionStyles));
  await shot("19-skeleton-syncs.png");
  releaseSlowSyncs();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  await page.unroute(syncsListPattern);
  const loadedSyncState = await page.evaluate(() => {
    const card = document.querySelector(".sync-card");
    const cols = document.querySelector(".sync-list .sync-columns");
    const filterBar = document.querySelector(".filter-bar");
    const region = document.querySelector('[data-testid="syncs-region"]');
    return {
      skeletonGone: !document.querySelector('[data-testid="syncs-skeleton"]'),
      ariaBusy: region?.getAttribute("aria-busy"),
      rows: document.querySelectorAll(".sync-card:not([hidden])").length,
      loadedRows: document.querySelectorAll(".sync-card").length,
      filterBarHeight: Math.round(filterBar?.getBoundingClientRect().height || 0),
      rowHeight: Math.round(card?.getBoundingClientRect().height || 0),
      colHeight: Math.round(cols?.getBoundingClientRect().height || 0),
      headerTop: Math.round(cols?.getBoundingClientRect().top || 0),
      firstRowTop: Math.round(card?.getBoundingClientRect().top || 0),
      regionTop: Math.round(region?.getBoundingClientRect().top || 0),
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  ok("skeleton.exit-and-geometry-match", loadedSyncState.skeletonGone && loadedSyncState.ariaBusy === "false"
    && loadedSyncState.rows === 20 && loadedSyncState.loadedRows === 25
    && Math.abs(loadedSyncState.filterBarHeight - skeletonState.filterBarHeight) <= 2
    && Math.abs(loadedSyncState.rowHeight - skeletonState.rowHeight) <= 2
    && Math.abs(loadedSyncState.colHeight - skeletonState.colHeight) <= 2
    && Math.abs(loadedSyncState.headerTop - skeletonState.headerTop) <= 2
    && Math.abs(loadedSyncState.firstRowTop - skeletonState.firstRowTop) <= 2
    && Math.abs(loadedSyncState.regionTop - skeletonState.regionTop) <= 2,
    JSON.stringify({ skeletonState, loadedSyncState }));
  ok("skeleton.desktop-no-overflow", loadedSyncState.scrollWidth <= loadedSyncState.innerWidth + 1,
    JSON.stringify(loadedSyncState));
  await shot("20-syncs-loaded.png");

  await page.route(syncsListPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await sleep(450);
    await route.fulfill({ status: 200, contentType: "application/json",
      body: JSON.stringify({ ok: true, result: { items: [], hasMore: false, nextCursor: null } }) });
  });
  await page.goto(`${base}/?case=empty-syncs#/syncs`);
  await page.getByTestId("syncs-skeleton").waitFor({ state: "visible", timeout: 10000 });
  await page.getByTestId("syncs-empty").waitFor({ state: "visible" });
  await page.unroute(syncsListPattern);
  const emptySyncState = await page.evaluate(() => ({
    skeletonGone: !document.querySelector('[data-testid="syncs-skeleton"]'),
    ariaBusy: document.querySelector('[data-testid="syncs-region"]')?.getAttribute("aria-busy"),
    cards: document.querySelectorAll(".sync-card").length,
    emptyText: document.querySelector('[data-testid="syncs-empty"]')?.innerText || "",
  }));
  ok("skeleton.empty-exits", emptySyncState.skeletonGone && emptySyncState.ariaBusy === "false"
    && emptySyncState.cards === 0 && emptySyncState.emptyText.includes("还没有同步任务"), JSON.stringify(emptySyncState));

  await page.route(syncsListPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await sleep(450);
    await route.fulfill({ status: 500, contentType: "application/json",
      body: JSON.stringify({ ok: false, error: { code: "injected_failure", kind: "failed", message: "隔离测试故障", retryable: true } }) });
  });
  await page.goto(`${base}/?case=fail-syncs#/syncs`);
  await page.getByTestId("syncs-skeleton").waitFor({ state: "visible", timeout: 10000 });
  await page.getByTestId("syncs-error").waitFor({ state: "visible" });
  const failedSyncState = await page.evaluate(() => ({
    skeletonGone: !document.querySelector('[data-testid="syncs-skeleton"]'),
    ariaBusy: document.querySelector('[data-testid="syncs-region"]')?.getAttribute("aria-busy"),
    cards: document.querySelectorAll(".sync-card").length,
    errorText: document.querySelector('[data-testid="syncs-error"]')?.innerText || "",
  }));
  ok("skeleton.failure-exits", failedSyncState.skeletonGone && failedSyncState.ariaBusy === "false"
    && failedSyncState.cards === 0 && failedSyncState.errorText.includes("injected_failure")
    && failedSyncState.errorText.includes("隔离测试故障"), JSON.stringify(failedSyncState));
  await page.unroute(syncsListPattern);
  await page.getByTestId("syncs-error").getByRole("button", { name: "重试" }).click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  const retrySyncState = await page.evaluate(() => ({
    errorGone: !document.querySelector('[data-testid="syncs-error"]'),
    skeletonGone: !document.querySelector('[data-testid="syncs-skeleton"]'),
    ariaBusy: document.querySelector('[data-testid="syncs-region"]')?.getAttribute("aria-busy"),
    rows: document.querySelectorAll(".sync-card:not([hidden])").length,
  }));
  ok("skeleton.failure-retry-recovers", retrySyncState.errorGone && retrySyncState.skeletonGone
    && retrySyncState.ariaBusy === "false" && retrySyncState.rows === 20, JSON.stringify(retrySyncState));

  /* Background poll must keep current rows, filter, focus and scroll. */
  await page.setViewportSize({ width: 1440, height: 520 });
  await page.locator("#filter-draft").click();
  await page.waitForFunction(() => location.hash.includes("status=draft"));
  await page.getByTestId("sync-search").focus();
  await page.evaluate(() => window.scrollTo(0, 250));
  await page.waitForTimeout(120);
  const backgroundBefore = await page.evaluate(() => {
    window.__skeletonSeen = false;
    window.__refreshMarker = document.querySelector(".sync-card:not([hidden])");
    return { scrollY: Math.round(window.scrollY), active: document.activeElement?.dataset?.testid || null,
      filterPressed: document.querySelector("#filter-draft")?.getAttribute("aria-pressed"),
      rows: document.querySelectorAll(".sync-card:not([hidden])").length };
  });
  let pollReached;
  const pollArrived = new Promise((resolve) => { pollReached = resolve; });
  let releasePoll;
  const pollGate = new Promise((resolve) => { releasePoll = resolve; });
  await page.route(syncsListPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    pollReached();
    await pollGate;
    await route.continue();
  });
  await Promise.race([pollArrived, sleep(6000).then(() => { throw new Error("background poll did not arrive"); })]);
  await sleep(100);
  const backgroundDuring = await page.evaluate(() => ({
    skeletonExists: Boolean(document.querySelector('[data-testid="syncs-skeleton"]')),
    skeletonSeen: window.__skeletonSeen,
    ariaBusy: document.querySelector('[data-testid="syncs-region"]')?.getAttribute("aria-busy"),
    markerConnected: Boolean(window.__refreshMarker?.isConnected),
    active: document.activeElement?.dataset?.testid || null,
    scrollY: Math.round(window.scrollY),
    filterPressed: document.querySelector("#filter-draft")?.getAttribute("aria-pressed"),
    rows: document.querySelectorAll(".sync-card:not([hidden])").length,
  }));
  ok("skeleton.background-refresh-preserves-ui", !backgroundDuring.skeletonExists && !backgroundDuring.skeletonSeen
    && backgroundDuring.ariaBusy === "false" && backgroundDuring.markerConnected
    && backgroundDuring.active === "sync-search" && backgroundDuring.filterPressed === "true"
    && backgroundDuring.scrollY === backgroundBefore.scrollY && backgroundDuring.rows === backgroundBefore.rows,
    JSON.stringify({ backgroundBefore, backgroundDuring }));
  releasePoll();
  await sleep(220);
  await page.unroute(syncsListPattern);
  const backgroundAfter = await page.evaluate(() => ({
    skeletonExists: Boolean(document.querySelector('[data-testid="syncs-skeleton"]')),
    skeletonSeen: window.__skeletonSeen,
    markerConnected: Boolean(window.__refreshMarker?.isConnected),
    active: document.activeElement?.dataset?.testid || null,
    scrollY: Math.round(window.scrollY),
    filterPressed: document.querySelector("#filter-draft")?.getAttribute("aria-pressed"),
    rows: document.querySelectorAll(".sync-card:not([hidden])").length,
  }));
  ok("skeleton.background-refresh-no-flicker", !backgroundAfter.skeletonExists && !backgroundAfter.skeletonSeen
    && backgroundAfter.markerConnected && backgroundAfter.active === "sync-search"
    && backgroundAfter.filterPressed === "true" && backgroundAfter.scrollY === backgroundBefore.scrollY
    && backgroundAfter.rows === backgroundBefore.rows, JSON.stringify({ backgroundBefore, backgroundAfter }));
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.goto(`${base}/#/syncs`);
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();

  /* ---------- Queue and nodes ---------- */
  await page.locator('[data-nav="queue"]').click();
  await page.locator("#view h1").getByText("调度队列").waitFor();
  await page.waitForFunction(() => !document.querySelector("#view").innerText.includes("正在读取队列"));
  await assertSqlHidden("queue");
  await page.goto("/#/queue?page=2&cursor=0");
  await page.locator("#view h1").getByText("调度队列").waitFor();
  await page.waitForFunction(() => !document.querySelector("#view").innerText.includes("正在读取队列"));
  await page.reload();
  await page.locator("#view h1").getByText("调度队列").waitFor();
  await page.waitForFunction(() => !document.querySelector("#view").innerText.includes("正在读取队列"));
  const queueState = await page.evaluate(() => ({
    hash: location.hash,
    heading: document.querySelector("#view h1")?.textContent,
    body: document.querySelector("#view")?.innerText || "",
  }));
  ok("deep-link.queue-refresh", queueState.hash === "#/queue?page=2&cursor=0"
    && queueState.heading === "调度队列" && !queueState.body.includes("正在读取队列"), JSON.stringify(queueState));
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.getByTestId("node-card-worker-a").waitFor();
  ok("nodes.initial", (await visibleNodeCards()) === 2, String(await visibleNodeCards()));
  await page.setViewportSize({ width: 1366, height: 768 });
  const nodeSearchFit = await page.evaluate(() => {
    const input = document.querySelector('[data-testid="nodes-search"]');
    const style = input ? getComputedStyle(input) : null;
    let placeholderWidth = 0;
    if (input && style) {
      const ctx = document.createElement("canvas").getContext("2d");
      ctx.font = style.font;
      placeholderWidth = Math.ceil(ctx.measureText(input.placeholder).width);
    }
    return { placeholderWidth, clientWidth: input?.clientWidth || 0, fits: Boolean(input && placeholderWidth <= input.clientWidth + 1) };
  });
  ok("nodes.search-hint-1366", nodeSearchFit.fits, JSON.stringify(nodeSearchFit));
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.getByTestId("nodes-search").fill("worker-a");
  await page.waitForFunction(() => location.hash.includes("q=worker-a"));
  ok("nodes.search", (await visibleNodeCards()) === 1 && await page.getByTestId("node-card-worker-a").isVisible());
  await page.reload();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  ok("nodes.deep-link-search", (await page.getByTestId("nodes-search").inputValue()) === "worker-a" && (await visibleNodeCards()) === 1);
  await assertSqlHidden("nodes");
  await page.getByTestId("nodes-search").fill("");
  await page.getByTestId("nodes-filter-online").click();
  await page.waitForFunction(() => location.hash.includes("status=online"));
  ok("nodes.status-filter", (await page.getByTestId("nodes-filter-online").getAttribute("aria-pressed")) === "true" && (await visibleNodeCards()) === 2);
  await page.getByTestId("nodes-filter-all").click();

  /* ---------- Unsaved leave: in-page modal, cancel, confirm, beforeunload ---------- */
  await page.goto("/#/builder?draft=t02-legacy&node=legacy-n1");
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  await page.getByTestId("field-output").fill("unsaved_output");
  ok("unsaved.dirty-state", (await page.locator("#save-state").innerText()).includes("未保存"));
  ok("unsaved.beforeunload-blocked", await page.evaluate(() => {
    const event = new Event("beforeunload", { cancelable: true });
    window.dispatchEvent(event);
    return event.defaultPrevented;
  }));
  await page.locator('[data-nav="syncs"]').click();
  const leaveDialog = page.getByTestId("unsaved-dialog");
  await leaveDialog.waitFor({ state: "visible" });
  ok("unsaved.dialog-visible", page.url().includes("draft=t02-legacy") && (await page.getByTestId("field-output").inputValue()) === "unsaved_output");
  await shot("06-unsaved-dialog.png");
  for (let i = 0; i < 3; i += 1) {
    await page.keyboard.press("Tab");
    const inside = await page.evaluate(() => Boolean(document.querySelector('[data-testid="unsaved-dialog"]')?.contains(document.activeElement)));
    ok(`unsaved.focus-trap-${i}`, inside);
  }
  await leaveDialog.getByTestId("unsaved-dialog-cancel").click();
  await leaveDialog.waitFor({ state: "detached" });
  ok("unsaved.cancel-keeps-work", page.url().includes("draft=t02-legacy") && (await page.getByTestId("field-output").inputValue()) === "unsaved_output");
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("unsaved-dialog").waitFor({ state: "visible" });
  await page.getByTestId("unsaved-dialog-confirm").click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  ok("unsaved.confirm-leaves", page.url().endsWith("#/syncs"));

  /* ---------- Access dialog keyboard and focus return ---------- */
  await openAccountMenu();
  await page.getByTestId("session-access").click();
  const accessDialog = page.getByTestId("access-dialog");
  await accessDialog.waitFor({ state: "visible" });
  ok("dialog.access-label", (await accessDialog.getAttribute("aria-label")) === "我的权限");
  const accessMeta = await page.getByTestId("access-meta").innerText();
  ok("dialog.access-meta-details", /coordinator/i.test(accessMeta) && accessMeta.includes("目录修订 1"), accessMeta);
  ok("dialog.access-opened-from-menu-closes-menu", !(await accountMenuState()).menuVisible
    && await page.getByTestId("session-menu").evaluate((el) => el.hidden));
  ok("dialog.access-initial-focus", await page.evaluate(() => Boolean(document.querySelector("dialog[open]")?.contains(document.activeElement))));
  for (let i = 0; i < 6; i += 1) {
    await page.keyboard.press("Tab");
    const focusState = await page.evaluate(() => {
      const dialog = document.querySelector("dialog[open]");
      const active = document.activeElement;
      return { inside: Boolean(dialog?.contains(active)), active: active ? `${active.tagName}#${active.id}.${active.className}|${active.dataset?.testid || ""}` : "none" };
    });
    ok(`dialog.access-focus-trap-${i}`, focusState.inside, JSON.stringify(focusState));
  }
  await shot("07-access-dialog.png");
  await page.keyboard.press("Escape");
  await accessDialog.waitFor({ state: "detached" });
  ok("dialog.access-focus-return", await page.evaluate(() => document.activeElement?.dataset?.testid === "session-account"));
  await openAccountMenu();
  await page.getByTestId("session-access").click();
  await accessDialog.waitFor({ state: "visible" });
  await accessDialog.getByRole("button", { name: "关闭" }).click();
  await accessDialog.waitFor({ state: "detached" });
  ok("dialog.access-close-return", await page.evaluate(() => document.activeElement?.dataset?.testid === "session-account"));

  /* ---------- Danger dialog: escape returns focus, confirm deletes ---------- */
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.getByTestId("drafts-search").fill("T02 删除测试");
  await page.getByTestId(`delete-draft-${deleteDraftId}`).waitFor();
  await page.getByTestId(`delete-draft-${deleteDraftId}`).click();
  const removeDialog = page.getByTestId("delete-draft-dialog");
  await removeDialog.waitFor({ state: "visible" });
  ok("dialog.danger-styled", await removeDialog.evaluate((el) => el.classList.contains("danger")));
  ok("dialog.danger-initial-focus", await page.evaluate(() => document.activeElement?.dataset?.testid === "delete-draft-dialog-cancel"));
  await page.keyboard.press("Escape");
  await removeDialog.waitFor({ state: "detached" });
  ok("dialog.danger-focus-return", await page.evaluate((id) => document.activeElement?.dataset?.testid === `delete-draft-${id}`, deleteDraftId));
  await page.getByTestId(`delete-draft-${deleteDraftId}`).click();
  await page.getByTestId("delete-draft-dialog").waitFor({ state: "visible" });
  await page.getByTestId("delete-draft-dialog-confirm").click();
  await page.getByTestId("delete-draft-dialog").waitFor({ state: "detached" });
  await page.getByTestId(`draft-card-${deleteDraftId}`).waitFor({ state: "detached" });
  await api("GET", `drafts/${deleteDraftId}`, undefined, 404);
  ok("dialog.danger-confirm-deletes", true);

  /* ---------- Keyboard skip link ---------- */
  await page.goto("/#/nodes");
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.evaluate(() => { if (document.activeElement instanceof HTMLElement) document.activeElement.blur(); });
  await page.keyboard.press("Tab");
  ok("keyboard.skip-link-focus", await page.evaluate(() => document.activeElement?.id === "skip-main"));
  await page.keyboard.press("Enter");
  ok("keyboard.skip-link-target", await page.evaluate(() => document.activeElement?.id === "view"));
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.evaluate(() => { if (document.activeElement instanceof HTMLElement) document.activeElement.blur(); });
  let reachedSyncs = false;
  for (let i = 0; i < 12; i += 1) {
    await page.keyboard.press("Tab");
    if (await page.evaluate(() => document.activeElement?.dataset?.nav === "syncs")) { reachedSyncs = true; break; }
  }
  ok("keyboard.nav-focus", reachedSyncs);
  await page.keyboard.press("Enter");
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  ok("keyboard.nav-enter", page.url().endsWith("#/syncs"));

  /* ---------- Polling/re-render keeps account menu open and focused ---------- */
  await page.goto("/#/sync?syncId=t02-sync-01&step=1");
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  await openAccountMenu();
  await page.getByTestId("session-access").focus();
  const beforePoll = await accountMenuState();
  const syncBeforePoll = await api("GET", "syncs/t02-sync-01");
  const syncRevision = (syncBeforePoll.result.resource || syncBeforePoll.result).revision;
  await api("POST", "syncs", { syncId: "t02-sync-01", name: "T02 批量任务 01 轮询更新", expectedRevision: syncRevision });
  await page.waitForFunction((next) => document.querySelector('[data-testid="sync-wizard-progress"]')?.textContent.includes(`修订 ${next}`),
    syncRevision + 1, { timeout: 9000 });
  await page.waitForTimeout(200);
  const afterPoll = await accountMenuState();
  ok("menu.polling-keeps-open-focus", beforePoll.menuVisible && afterPoll.menuVisible
    && afterPoll.activeTestId === "session-access" && afterPoll.menuText.includes("管理员")
    && (await page.locator('[data-testid="session-menu"]').count()) === 1,
    JSON.stringify({ beforePoll, afterPoll }));
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });

  /* ---------- Responsive and dark theme ---------- */
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator("#filter-draft").click();
  await page.waitForFunction(() => location.hash.includes("status=draft"));
  await page.locator("#mode-toggle").click();
  await page.locator("html[data-mode=dark]").waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  await assertNoOverflow("390-syncs-dark");
  const mobileFilters = await page.evaluate(() => {
    const group = document.querySelector(".sync-filters");
    const buttons = [...group.querySelectorAll("button:not([hidden])")].filter((el) => el.offsetParent !== null);
    const rects = buttons.map((el) => {
      const r = el.getBoundingClientRect();
      return { id: el.id, text: el.innerText.replace(/\s+/g, " ").trim(), top: Math.round(r.top), left: Math.round(r.left), right: Math.round(r.right), height: Math.round(r.height), pressed: el.getAttribute("aria-pressed") };
    });
    return { rows: [...new Set(rects.map((r) => r.top))].length, rects, viewport: innerWidth, clientWidth: group.clientWidth, scrollWidth: group.scrollWidth };
  });
  ok("syncs.mobile-filter-single-row", mobileFilters.rows === 1 && mobileFilters.rects.length >= 2
    && mobileFilters.rects.every((r) => r.height >= 40) && mobileFilters.rects.some((r) => r.id === "filter-draft" && r.pressed === "true")
    && mobileFilters.rects.every((r) => r.left >= 0 && r.right <= mobileFilters.viewport + 1),
    JSON.stringify(mobileFilters));
  await page.locator("#filter-all").focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => !location.hash.includes("status="));
  await page.keyboard.press("Tab");
  ok("syncs.mobile-filter-keyboard-reach", await page.evaluate(() => document.activeElement?.id === "filter-draft"));
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => location.hash.includes("status=draft"));
  ok("syncs.mobile-filter-keyboard-activate", (await page.locator("#filter-draft").getAttribute("aria-pressed")) === "true");
  await shot("08-mobile-dark-syncs.png");
  await page.getByTestId("session-account").click();
  const mobileMenu = await accountMenuState();
  ok("menu.mobile-below-in-viewport", mobileMenu.menuVisible && mobileMenu.placement === "bottom"
    && mobileMenu.inViewport && mobileMenu.menuRect.top >= mobileMenu.triggerRect.bottom - 1
    && mobileMenu.menuRect.right <= 390 + 1 && mobileMenu.menuRect.left >= -1, JSON.stringify(mobileMenu));
  await shotViewport("15-mobile-account-menu.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  await page.waitForTimeout(250);
  const mobileBottom = await page.evaluate(() => {
    const nav = document.querySelector(".tabs")?.getBoundingClientRect();
    const pager = document.querySelector("#sync-pager .pager")?.getBoundingClientRect();
    const rows = [...document.querySelectorAll(".sync-card:not([hidden])")];
    const last = rows[rows.length - 1]?.getBoundingClientRect();
    const next = document.querySelector('#sync-pager [data-testid="pager-next"]');
    const nextRect = next?.getBoundingClientRect();
    const hit = nextRect ? document.elementFromPoint(nextRect.left + nextRect.width / 2, nextRect.top + nextRect.height / 2) : null;
    return {
      scrollY: Math.round(scrollY), navTop: nav?.top, pagerBottom: pager?.bottom,
      lastBottom: last?.bottom, nextHit: hit === next || Boolean(next?.contains(hit)),
      nextDisabled: Boolean(next?.disabled), viewport: innerHeight,
    };
  });
  ok("syncs.mobile-bottom-nav-not-covering", mobileBottom.navTop != null
    && mobileBottom.pagerBottom <= mobileBottom.navTop - 4
    && mobileBottom.lastBottom <= mobileBottom.navTop - 4
    && mobileBottom.nextHit === true && mobileBottom.nextDisabled === false,
    JSON.stringify(mobileBottom));
  await shotViewport("09-mobile-dark-syncs-end.png");
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.locator('[data-testid^="draft-card-"]').first().waitFor();
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.waitForTimeout(120);
  await assertNoOverflow("390-drafts-dark");
  const draftsSpacing = await page.evaluate(() => {
    const search = document.querySelector(".drafts-toolbar .filter-search")?.getBoundingClientRect();
    const count = document.querySelector('[data-testid="drafts-total"]')?.getBoundingClientRect();
    const card = document.querySelector('[data-testid^="draft-card-"]')?.getBoundingClientRect();
    return search && count && card ? {
      searchBottom: Math.round(search.bottom), countTop: Math.round(count.top),
      gap: Math.round(count.top - search.bottom), countToCard: Math.round(card.top - count.bottom),
      countRight: Math.round(count.right), viewport: innerWidth,
    } : null;
  });
  ok("drafts.mobile-search-count-spacing", Boolean(draftsSpacing)
    && draftsSpacing.gap >= 8 && draftsSpacing.countToCard >= 8
    && draftsSpacing.countRight <= draftsSpacing.viewport - 12, JSON.stringify(draftsSpacing));
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.waitForTimeout(80);
  await shot("09-mobile-dark-drafts.png");
  await page.goto("/#/builder?draft=t02-legacy&node=legacy-n1");
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  await assertNoOverflow("390-draft-dark");
  await shot("10-mobile-dark-draft.png");
  await page.setViewportSize({ width: 1024, height: 768 });
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await assertNoOverflow("1024-nodes-dark");
  if (!(await page.evaluate(() => document.documentElement.classList.contains("collapsed")))) {
    await page.locator("#panel-toggle").click();
    await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  }
  const collapsedTrigger = await page.evaluate(() => {
    const trigger = document.querySelector('[data-testid="session-account"]');
    const identity = document.querySelector(".account-trigger .identity");
    const avatar = document.querySelector(".account-trigger .avatar");
    const tr = trigger?.getBoundingClientRect();
    const ar = avatar?.getBoundingClientRect();
    return { label: trigger?.getAttribute("aria-label"), text: trigger?.innerText.replace(/\s+/g, " ").trim(),
      identityDisplay: identity ? getComputedStyle(identity).display : null,
      avatarVisible: Boolean(ar && ar.width > 0 && ar.height > 0 && ar.left >= 0 && ar.right <= 66),
      triggerWidth: Math.round(tr?.width || 0) };
  });
  ok("sidebar.collapsed-account-accessible", collapsedTrigger.label.includes("admin")
    && collapsedTrigger.label.includes("管理员") && collapsedTrigger.identityDisplay === "none"
    && collapsedTrigger.avatarVisible && collapsedTrigger.triggerWidth <= 56, JSON.stringify(collapsedTrigger));
  await openAccountMenu();
  const collapsedMenu = await accountMenuState();
  ok("menu.collapsed-sidebar-in-viewport", collapsedMenu.menuVisible && collapsedMenu.inViewport
    && collapsedMenu.placement === "top" && collapsedMenu.menuWithinSidebar && !collapsedMenu.menuOverlapsContent
    && collapsedMenu.menuRect.left >= 8 - 1
    && collapsedMenu.menuRect.bottom <= collapsedMenu.triggerRect.top, JSON.stringify(collapsedMenu));
  await shotViewport("16-collapsed-sidebar-menu.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  const collapsedRestored = await page.evaluate(() => Math.round(document.querySelector(".sidebar")?.getBoundingClientRect().width || 0));
  ok("menu.collapsed-sidebar-restores", collapsedRestored <= 65, String(collapsedRestored));
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  await page.locator("#mode-toggle").click();
  await page.setViewportSize({ width: 1440, height: 960 });

  /* ---------- Session expiry and account isolation ---------- */
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  ok("session.admin-data-present", (await page.locator("body").innerText()).includes("T02 批量任务"));
  await openAccountMenu();
  ok("session.menu-open-before-expiry", (await accountMenuState()).menuVisible
    && (await accountMenuState()).menuItems.length === 2);
  await page.request.post("/api/v1/auth/logout", { data: {} });
  await page.getByTestId("login-notice").waitFor({ state: "visible", timeout: 12000 });
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  const expiredBody = await page.locator("body").innerText();
  ok("session.expired-clears-admin-data", !expiredBody.includes("T02 批量任务") && !expiredBody.includes("管理员机密草稿"), expiredBody.slice(0, 120));
  ok("session.expired-login-notice", (await page.getByTestId("login-notice").innerText()).includes("登录已失效"));
  const expiredAccount = await page.evaluate(() => ({
    account: document.querySelector('[data-testid="session-account"]'),
    menu: document.querySelector('[data-testid="session-menu"]'),
    sessionChildren: document.querySelector("#session")?.children.length,
    bodyHasOldAdminMenu: document.body.innerText.includes("我的权限") || document.body.innerText.includes("退出登录"),
  }));
  ok("session.expired-removes-account-menu", expiredAccount.account === null && expiredAccount.menu === null
    && expiredAccount.sessionChildren === 0 && !expiredAccount.bodyHasOldAdminMenu, JSON.stringify(expiredAccount));
  await shot("11-session-expired-login.png");
  await fillLogin("designer");
  await page.getByTestId("permission-denied").waitFor({ state: "visible" });
  const designerBody = await page.locator("body").innerText();
  ok("session.designer-denied-old-deep-link", designerBody.includes("无权访问该页面") && !designerBody.includes("T02 批量任务") && !designerBody.includes("管理员机密草稿"));
  ok("session.designer-nav-hidden", await page.locator('[data-nav="syncs"]').evaluate((el) => el.hidden));
  await openAccountMenu();
  const designerMenu = await accountMenuState();
  ok("session.designer-menu-identity", designerMenu.menuText.includes("designer") && designerMenu.menuText.includes("设计者")
    && !designerMenu.menuText.includes("admin") && !designerMenu.menuText.includes("管理员")
    && designerMenu.triggerLabel.includes("设计者"), JSON.stringify(designerMenu));
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  await assertSqlHidden("designer-denied");
  await shot("12-designer-permission-denied.png");
  await page.getByTestId("denied-home").click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  ok("session.designer-allowed-home", page.url().endsWith("#/builder"));
  await openAccountMenu();
  await page.getByTestId("session-logout").click();
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible", timeout: 15000 });
  await api("GET", "studio", undefined, 401);
  note("session expiry cleared in-memory/DOM data and open account menu; designer login on old admin deep link landed on explicit permission-denied page");

  /* ---------- Long username and boundaries ---------- */
  await fillLogin(longUser);
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  const longDesktop = await page.evaluate((expected) => {
    const trigger = document.querySelector('[data-testid="session-account"]');
    const identity = document.querySelector(".account-trigger .identity");
    const personal = document.querySelector(".personal")?.getBoundingClientRect();
    const tr = trigger?.getBoundingClientRect();
    return {
      triggerText: trigger?.innerText.replace(/\s+/g, " ").trim(),
      identityTruncated: Boolean(identity && identity.scrollWidth > identity.clientWidth + 1),
      overflowX: document.documentElement.scrollWidth > innerWidth + 1,
      accessible: trigger?.getAttribute("aria-label")?.includes(expected) && trigger?.getAttribute("aria-label")?.includes("管理员"),
      personalRight: Math.round(personal?.right || 0), triggerRight: Math.round(tr?.right || 0), viewport: innerWidth,
    };
  }, longUser);
  ok("menu.long-username-desktop-truncates", longDesktop.identityTruncated && !longDesktop.overflowX
    && longDesktop.accessible && longDesktop.triggerRight <= longDesktop.viewport, JSON.stringify(longDesktop));
  await openAccountMenu();
  const longMenuDesktop = await accountMenuState();
  const longMenuSummary = await page.evaluate(() => {
    const name = document.querySelector(".account-summary-name");
    const menu = document.querySelector('[data-testid="session-menu"]');
    const rect = name?.getBoundingClientRect();
    return {
      nameHeight: Math.round(rect?.height || 0),
      nameTruncated: Boolean(name && name.scrollWidth > name.clientWidth + 1),
      nameTitle: name?.getAttribute("title") || "",
      menuHeight: Math.round(menu?.getBoundingClientRect().height || 0),
      menuHasMeta: /coordinator|目录修订/i.test(menu?.innerText || ""),
    };
  });
  ok("menu.long-username-desktop-menu-compact", longMenuDesktop.inViewport && longMenuDesktop.menuWithinSidebar
    && longMenuDesktop.menuText.includes(longUser) && longMenuDesktop.menuText.includes("管理员")
    && !longMenuDesktop.menuText.includes("目录修订")
    && longMenuSummary.nameHeight <= 24 && longMenuSummary.nameTruncated
    && longMenuSummary.menuHeight <= 200 && longMenuSummary.nameTitle === longUser
    && !longMenuSummary.menuHasMeta, JSON.stringify({ longMenuDesktop, longMenuSummary }));
  await shotViewport("17-long-username-menu-desktop.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  await page.setViewportSize({ width: 390, height: 844 });
  await assertNoOverflow("390-long-username");
  await openAccountMenu();
  const longMenuMobile = await accountMenuState();
  ok("menu.long-username-mobile-fits", longMenuMobile.inViewport && longMenuMobile.placement === "bottom"
    && longMenuMobile.menuText.includes(longUser) && longMenuMobile.menuText.includes("管理员"), JSON.stringify(longMenuMobile));
  await shotViewport("18-long-username-menu-mobile.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  await page.setViewportSize({ width: 1440, height: 960 });
  await openAccountMenu();
  await page.getByTestId("session-logout").click();
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible", timeout: 15000 });
  await api("GET", "studio", undefined, 401);

  /* ---------- Desktop motion timing, interruptibility and collapsed avoidance ---------- */
  const motionContext = await browser.newContext({
    baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference",
  });
  const motionPage = await motionContext.newPage();
  motionPage.setDefaultTimeout(15000);
  const motionErrors = [];
  motionPage.on("pageerror", (error) => motionErrors.push(`pageerror:${error.message}`));
  motionPage.on("console", (message) => {
    if (message.type() === "error" && !/Failed to load resource/.test(message.text())) motionErrors.push(`console:${message.text()}`);
  });
  const motionReport = { ok: false, environment: { browser: browser.version(), reducedMotion: "no-preference" }, computed: {}, sidebar: {}, menu: {}, dialog: {}, collapsedMenu: null };
  const sampleAnimation = (target, selector, ms) => target.evaluate(({ selector, ms }) => new Promise((resolve) => {
    const start = performance.now();
    const samples = [];
    const tick = () => {
      const el = document.querySelector(selector);
      if (el) {
        const rect = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        samples.push({
          t: Math.round(performance.now() - start),
          width: Number(rect.width.toFixed(1)),
          left: Number(rect.left.toFixed(1)),
          right: Number(rect.right.toFixed(1)),
          opacity: Number(Number(style.opacity).toFixed(3)),
          hidden: el.hidden,
        });
      }
      if (performance.now() - start < ms) requestAnimationFrame(tick);
      else resolve(samples);
    };
    requestAnimationFrame(tick);
  }), { selector, ms });
  const firstDuration = (value) => parseFloat(String(value).split(",")[0]);
  await motionPage.goto("/");
  await motionPage.getByLabel("账号", { exact: true }).fill("admin");
  await motionPage.getByLabel("密码", { exact: true }).fill(passwords.admin);
  await motionPage.getByRole("button", { name: "登录", exact: true }).click();
  await motionPage.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible", timeout: 20000 });
  const computedMotion = await motionPage.evaluate(() => {
    const style = (selector) => getComputedStyle(document.querySelector(selector));
    const root = getComputedStyle(document.documentElement);
    const viewChild = document.querySelector("#view > *") || document.querySelector("#view");
    return {
      tokens: {
        fast: root.getPropertyValue("--motion-fast").trim(),
        base: root.getPropertyValue("--motion-base").trim(),
        slow: root.getPropertyValue("--motion-slow").trim(),
        ease: root.getPropertyValue("--ease").trim(),
      },
      sidebarTransition: style(".sidebar").transitionDuration,
      appTransition: style("#app").transitionDuration,
      menuTransition: style(".account-menu").transitionDuration,
      buttonTransition: style(".btn").transitionDuration,
      viewChildAnimation: getComputedStyle(viewChild).animationName,
    };
  });
  motionReport.computed = computedMotion;
  ok("motion.tokens-and-durations", computedMotion.tokens.fast === "120ms"
    && computedMotion.tokens.base === "160ms" && computedMotion.tokens.slow === "200ms"
    && firstDuration(computedMotion.sidebarTransition) >= 0.18 && firstDuration(computedMotion.sidebarTransition) <= 0.22
    && firstDuration(computedMotion.menuTransition) >= 0.12 && firstDuration(computedMotion.menuTransition) <= 0.22
    && firstDuration(computedMotion.buttonTransition) >= 0.12 && firstDuration(computedMotion.buttonTransition) <= 0.22
    && computedMotion.viewChildAnimation === "none", JSON.stringify(computedMotion));

  if (await motionPage.evaluate(() => document.documentElement.classList.contains("collapsed"))) {
    await motionPage.locator("#panel-toggle").click();
    await motionPage.waitForTimeout(280);
  }
  const collapsePromise = sampleAnimation(motionPage, ".sidebar", 340);
  await motionPage.waitForTimeout(30);
  await motionPage.locator("#panel-toggle").click();
  const collapseSamples = await collapsePromise;
  const collapseWidths = collapseSamples.map((sample) => sample.width);
  const collapseStart = collapseSamples.findIndex((sample) => sample.width < 207.5);
  const collapseEnd = collapseSamples.findIndex((sample) => sample.width <= 65.5);
  const collapseDurationMs = collapseStart >= 0 && collapseEnd >= collapseStart
    ? collapseSamples[collapseEnd].t - collapseSamples[collapseStart].t : null;
  const collapseIntermediate = collapseWidths.filter((width) => width > 66 && width < 206).length;
  motionReport.sidebar.collapse = { durationMs: collapseDurationMs, samples: collapseSamples };
  ok("motion.sidebar-collapse-timing", collapseWidths[0] >= 207 && collapseWidths[collapseWidths.length - 1] <= 65
    && collapseIntermediate >= 2 && collapseDurationMs !== null && collapseDurationMs >= 140 && collapseDurationMs <= 300,
    JSON.stringify(motionReport.sidebar.collapse));

  await motionPage.waitForTimeout(80);
  const interruptPromise = sampleAnimation(motionPage, ".sidebar", 500);
  await motionPage.waitForTimeout(20);
  await motionPage.evaluate(() => document.getElementById("panel-toggle").click());
  await motionPage.waitForTimeout(70);
  await motionPage.evaluate(() => document.getElementById("panel-toggle").click());
  await motionPage.waitForTimeout(50);
  await motionPage.evaluate(() => document.getElementById("panel-toggle").click());
  const interruptSamples = await interruptPromise;
  const interruptWidths = interruptSamples.map((sample) => sample.width);
  const interruptIntermediate = interruptWidths.filter((width) => width > 66 && width < 206).length;
  let directionChanges = 0;
  let lastDirection = 0;
  for (let i = 1; i < interruptSamples.length; i += 1) {
    const delta = interruptSamples[i].width - interruptSamples[i - 1].width;
    if (Math.abs(delta) < 0.2) continue;
    const direction = Math.sign(delta);
    if (lastDirection && direction !== lastDirection) directionChanges += 1;
    lastDirection = direction;
  }
  const interruptFinal = await motionPage.evaluate(() => ({
    width: Math.round(document.querySelector(".sidebar").getBoundingClientRect().width),
    collapsed: document.documentElement.classList.contains("collapsed"),
  }));
  motionReport.sidebar.interrupt = { intermediate: interruptIntermediate, directionChanges, final: interruptFinal, samples: interruptSamples };
  ok("motion.sidebar-interruptible", interruptIntermediate >= 3 && directionChanges >= 2
    && interruptFinal.width >= 207 && !interruptFinal.collapsed, JSON.stringify(motionReport.sidebar.interrupt));

  const menuOpenPromise = sampleAnimation(motionPage, '[data-testid="session-menu"]', 240);
  await motionPage.waitForTimeout(20);
  await motionPage.getByTestId("session-account").click();
  const menuOpenSamples = await menuOpenPromise;
  const menuOpenIntermediate = menuOpenSamples.filter((sample) => !sample.hidden && sample.opacity > 0 && sample.opacity < 1).length;
  const menuOpenFinal = await motionPage.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    const view = document.querySelector("#view")?.getBoundingClientRect();
    const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
    const rect = menu?.getBoundingClientRect();
    return {
      visible: Boolean(menu && !menu.hidden), opacity: Number(getComputedStyle(menu).opacity),
      withinSidebar: Boolean(menu && sidebar && rect.left >= sidebar.left - 1 && rect.right <= sidebar.right + 1),
      overlapsContent: Boolean(menu && view && rect.right > view.left + 1),
      textHasTech: /coordinator|目录修订/i.test(menu?.innerText || ""),
      menuHeight: Math.round(rect?.height || 0),
    };
  });
  motionReport.menu.open = { intermediateOpacity: menuOpenIntermediate, final: menuOpenFinal, samples: menuOpenSamples };
  ok("motion.menu-open-animation", menuOpenIntermediate >= 1 && menuOpenFinal.visible
    && menuOpenFinal.opacity === 1 && menuOpenFinal.withinSidebar && !menuOpenFinal.overlapsContent
    && !menuOpenFinal.textHasTech, JSON.stringify(motionReport.menu.open));
  const closeStarted = Date.now();
  await motionPage.keyboard.press("Escape");
  const closingState = await motionPage.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    return { hidden: menu?.hidden, closing: menu?.dataset.closing || null, expanded: document.querySelector('[data-testid="session-account"]')?.getAttribute("aria-expanded") };
  });
  await motionPage.getByTestId("session-menu").waitFor({ state: "hidden" });
  const closeElapsedMs = Date.now() - closeStarted;
  motionReport.menu.close = { elapsedMs: closeElapsedMs, closingState };
  ok("motion.menu-close-animation", closingState.hidden === false && closingState.closing === "true"
    && closingState.expanded === "false" && closeElapsedMs >= 80 && closeElapsedMs <= 600,
    JSON.stringify(motionReport.menu.close));

  await motionPage.getByTestId("session-account").click();
  await motionPage.waitForTimeout(40);
  await motionPage.keyboard.press("Escape");
  await motionPage.waitForTimeout(30);
  await motionPage.getByTestId("session-account").click();
  await motionPage.waitForTimeout(220);
  const menuReopened = await motionPage.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    return { visible: Boolean(menu && !menu.hidden), open: menu?.classList.contains("open"),
      closing: menu?.dataset.closing || null, opacity: Number(getComputedStyle(menu).opacity),
      expanded: document.querySelector('[data-testid="session-account"]')?.getAttribute("aria-expanded") };
  });
  motionReport.menu.reopen = menuReopened;
  ok("motion.menu-interruptible", menuReopened.visible && menuReopened.open && !menuReopened.closing
    && menuReopened.opacity === 1 && menuReopened.expanded === "true", JSON.stringify(menuReopened));
  await motionPage.keyboard.press("Escape");
  await motionPage.getByTestId("session-menu").waitFor({ state: "hidden" });

  const dialogOpenStart = Date.now();
  await motionPage.getByTestId("session-account").click();
  await motionPage.getByTestId("session-access").click();
  const dialogOpenMotion = await motionPage.evaluate(() => {
    const dialog = document.querySelector("dialog[open]");
    if (!dialog) return { exists: false };
    const style = getComputedStyle(dialog);
    return {
      exists: true,
      animationName: style.animationName,
      animationDuration: style.animationDuration,
      running: dialog.getAnimations().map((animation) => ({
        duration: animation.effect?.getTiming?.().duration ?? null,
        playState: animation.playState,
      })),
      menuHidden: Boolean(document.querySelector('[data-testid="session-menu"]')?.hidden),
    };
  });
  await motionPage.waitForTimeout(230);
  const dialogMeta = await motionPage.getByTestId("access-meta").innerText();
  motionReport.dialog.open = { ...dialogOpenMotion, elapsedToMeasuredMs: Date.now() - dialogOpenStart, meta: dialogMeta };
  ok("motion.dialog-open-animation", dialogOpenMotion.exists && dialogOpenMotion.animationName === "dialog-in"
    && firstDuration(dialogOpenMotion.animationDuration) >= 0.14 && firstDuration(dialogOpenMotion.animationDuration) <= 0.22
    && dialogOpenMotion.menuHidden && /coordinator/i.test(dialogMeta) && dialogMeta.includes("目录修订 1"),
    JSON.stringify(motionReport.dialog.open));
  const dialogCloseStart = Date.now();
  await motionPage.keyboard.press("Escape");
  const dialogClosingState = await motionPage.evaluate(() => {
    const dialog = document.querySelector("dialog[open]");
    return { connected: Boolean(dialog), closing: Boolean(dialog?.classList.contains("closing")) };
  });
  await motionPage.getByTestId("access-dialog").waitFor({ state: "detached" });
  const dialogCloseElapsedMs = Date.now() - dialogCloseStart;
  const dialogFocusReturn = await motionPage.evaluate(() => document.activeElement?.dataset?.testid === "session-account");
  motionReport.dialog.close = { elapsedMs: dialogCloseElapsedMs, state: dialogClosingState, focusReturn: dialogFocusReturn };
  ok("motion.dialog-close-animation", dialogClosingState.connected && dialogClosingState.closing
    && dialogCloseElapsedMs >= 70 && dialogCloseElapsedMs <= 600 && dialogFocusReturn,
    JSON.stringify(motionReport.dialog.close));

  await motionPage.locator("#panel-toggle").click();
  await motionPage.waitForTimeout(300);
  const collapsedBeforeMenu = await motionPage.evaluate(() => Math.round(document.querySelector(".sidebar").getBoundingClientRect().width));
  await motionPage.getByTestId("session-account").click();
  await motionPage.waitForTimeout(280);
  const collapsedMenuState = await motionPage.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
    const view = document.querySelector("#view")?.getBoundingClientRect();
    const rect = menu?.getBoundingClientRect();
    return {
      sidebarWidth: Math.round(sidebar?.width || 0),
      menuRect: rect ? { left: Math.round(rect.left), right: Math.round(rect.right), top: Math.round(rect.top), bottom: Math.round(rect.bottom) } : null,
      viewLeft: Math.round(view?.left || 0),
      withinSidebar: Boolean(menu && sidebar && rect.left >= sidebar.left - 1 && rect.right <= sidebar.right + 1),
      overlapsContent: Boolean(menu && view && rect.right > view.left + 1),
      visible: Boolean(menu && !menu.hidden && Number(getComputedStyle(menu).opacity) === 1),
      textHasTech: /coordinator|目录修订/i.test(menu?.innerText || ""),
    };
  });
  motionReport.collapsedMenu = { beforeWidth: collapsedBeforeMenu, ...collapsedMenuState };
  ok("motion.collapsed-menu-avoids-content", collapsedBeforeMenu <= 65 && collapsedMenuState.visible
    && collapsedMenuState.sidebarWidth >= 205 && collapsedMenuState.withinSidebar
    && !collapsedMenuState.overlapsContent && !collapsedMenuState.textHasTech,
    JSON.stringify(motionReport.collapsedMenu));
  await motionPage.keyboard.press("Escape");
  await motionPage.getByTestId("session-menu").waitFor({ state: "hidden" });
  await motionPage.waitForTimeout(320);
  const collapsedAfterMenu = await motionPage.evaluate(() => Math.round(document.querySelector(".sidebar").getBoundingClientRect().width));
  motionReport.collapsedMenu.restoredWidth = collapsedAfterMenu;
  ok("motion.collapsed-menu-restores", collapsedAfterMenu <= 65, JSON.stringify(motionReport.collapsedMenu));

  let releaseExpireGate;
  const expireGate = new Promise((resolve) => { releaseExpireGate = resolve; });
  await motionPage.route(syncsListPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await expireGate;
    await route.continue();
  });
  await motionPage.goto(`${base}/?case=expire-skeleton#/syncs`);
  await motionPage.getByTestId("syncs-skeleton").waitFor({ state: "visible", timeout: 10000 });
  await motionPage.request.post("/api/v1/auth/logout", { data: {} });
  releaseExpireGate();
  await motionPage.getByTestId("login-notice").waitFor({ state: "visible", timeout: 12000 });
  const expiredSkeleton = await motionPage.evaluate(() => ({
    skeleton: Boolean(document.querySelector('[data-testid="syncs-skeleton"]')),
    region: Boolean(document.querySelector('[data-testid="syncs-region"]')),
    rows: Boolean(document.querySelector(".sync-card")),
    oldData: document.body.innerText.includes("T02 批量任务"),
    notice: document.querySelector('[data-testid="login-notice"]')?.textContent || "",
    loginForm: Boolean(document.querySelector('input[name="username"]')),
  }));
  await motionPage.unroute(syncsListPattern);
  ok("skeleton.session-expiry-exits", !expiredSkeleton.skeleton && !expiredSkeleton.region
    && !expiredSkeleton.rows && !expiredSkeleton.oldData
    && expiredSkeleton.notice.includes("登录已失效") && expiredSkeleton.loginForm, JSON.stringify(expiredSkeleton));
  for (const error of motionErrors) {
    if (error.startsWith("pageerror:")) report.pageErrors.push(error.slice("pageerror:".length));
    else report.consoleErrors.push(error);
  }
  motionReport.checks = Object.fromEntries(Object.entries(report.assertions).filter(([key]) => key.startsWith("motion.")));
  motionReport.ok = !motionErrors.length;
  fs.writeFileSync(path.join(evidenceDir, "motion-report.json"), JSON.stringify(motionReport, null, 2) + "\n");
  await motionContext.close();

  await page.waitForTimeout(200);
  const seriousConsole = report.consoleErrors.filter((text) => !/Failed to load resource/.test(text));
  ok("browser.no-page-errors", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  ok("browser.no-unexpected-console-errors", seriousConsole.length === 0, JSON.stringify(seriousConsole.slice(0, 5)));
  report.ok = true;
  console.log(JSON.stringify({
    ok: true,
    flow: report.flow,
    report: path.relative(repoRoot, path.join(evidenceDir, "report.json")).replaceAll("\\", "/"),
    screenshots: report.screenshots.length,
    assertions: Object.keys(report.assertions).length,
  }));
} catch (error) {
  report.error = error.message;
  if (page) {
    try {
      await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: true, animations: "disabled" });
      report.failureUrl = page.url();
      report.failureBody = (await page.locator("body").innerText()).slice(0, 1200);
    } catch { /* best effort */ }
  }
  console.error(`T02 E2E failed: ${error.stack || error}`);
  if (report.failureUrl) console.error(`URL: ${report.failureUrl}\nBODY: ${report.failureBody}`);
  process.exitCode = 1;
} finally {
  report.seriousConsoleErrors = report.consoleErrors.filter((text) => !/Failed to load resource/.test(text));
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2) + "\n");
  if (browser) await browser.close().catch(() => {});
  for (const proc of procs.reverse()) await proc.stop().catch(() => {});
  fs.rmSync(tmp, { recursive: true, force: true });
}
