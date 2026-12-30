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

  const shot = async (name) => {
    await page.screenshot({ path: path.join(evidenceDir, name), fullPage: true, animations: "disabled" });
    report.screenshots.push(path.relative(repoRoot, path.join(evidenceDir, name)).replaceAll("\\", "/"));
  };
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
    await page.locator("#session").getByText(roleNames[role], { exact: true }).waitFor({ state: "visible", timeout: 20000 });
    await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });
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
  for (const [asset, needle] of [["/assets/app.js", "modal-dialog"], ["/assets/app.css", ".data-table"], ["/", "skip-main"]]) {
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
    personalLabel: document.querySelector(".personal .nav-group")?.textContent.trim(),
    personalButtons: [...document.querySelectorAll(".personal button")].map((el) => el.textContent.trim()),
    forbidden: [...document.querySelectorAll("a, button")].map((el) => el.textContent.trim())
      .filter((text) => /数据连接|插件中心|系统管理/.test(text)),
    navHtml: document.querySelector(".tabs")?.innerHTML || "",
  }));
  ok("nav.groups", JSON.stringify(navInfo.groups) === JSON.stringify(["工作流", "运行任务", "集群"]), JSON.stringify(navInfo.groups));
  ok("nav.items", JSON.stringify(navInfo.items.map((item) => item.id)) === JSON.stringify(["builder", "drafts", "syncs", "queue", "nodes"]), JSON.stringify(navInfo.items));
  ok("nav.old-hashes", navInfo.items.every((item) => item.href === `#/${item.id}`));
  ok("nav.personal-independent", navInfo.personalOutsideNav && navInfo.personalLabel === "个人", JSON.stringify(navInfo));
  ok("nav.personal-actions", navInfo.personalButtons.includes("我的权限") && navInfo.personalButtons.includes("退出"));
  ok("nav.no-unimplemented", navInfo.forbidden.length === 0 && !/connections|plugins-center|settings/.test(navInfo.navHtml), JSON.stringify(navInfo.forbidden));
  await assertSqlHidden("builder-home");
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
  await page.getByTestId("session-access").click();
  const accessDialog = page.getByTestId("access-dialog");
  await accessDialog.waitFor({ state: "visible" });
  ok("dialog.access-label", (await accessDialog.getAttribute("aria-label")) === "我的权限");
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
  ok("dialog.access-focus-return", await page.evaluate(() => document.activeElement?.dataset?.testid === "session-access"));
  await page.getByTestId("session-access").click();
  await accessDialog.waitFor({ state: "visible" });
  await accessDialog.getByRole("button", { name: "关闭" }).click();
  await accessDialog.waitFor({ state: "detached" });
  ok("dialog.access-close-return", await page.evaluate(() => document.activeElement?.dataset?.testid === "session-access"));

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

  /* ---------- Responsive and dark theme ---------- */
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator("#filter-draft").click();
  await page.waitForFunction(() => location.hash.includes("status=draft"));
  await page.locator("#mode-toggle").click();
  await page.locator("html[data-mode=dark]").waitFor();
  await page.setViewportSize({ width: 390, height: 844 });
  await assertNoOverflow("390-syncs-dark");
  await shot("08-mobile-dark-syncs.png");
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await assertNoOverflow("390-drafts-dark");
  await shot("09-mobile-dark-drafts.png");
  await page.goto("/#/builder?draft=t02-legacy&node=legacy-n1");
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  await assertNoOverflow("390-draft-dark");
  await shot("10-mobile-dark-draft.png");
  await page.setViewportSize({ width: 1024, height: 768 });
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await assertNoOverflow("1024-nodes-dark");
  await page.locator("#mode-toggle").click();
  await page.setViewportSize({ width: 1440, height: 960 });

  /* ---------- Session expiry and account isolation ---------- */
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  ok("session.admin-data-present", (await page.locator("body").innerText()).includes("T02 批量任务"));
  await page.request.post("/api/v1/auth/logout", { data: {} });
  await page.getByTestId("sync-refresh").click();
  await page.getByTestId("login-notice").waitFor({ state: "visible", timeout: 15000 });
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  const expiredBody = await page.locator("body").innerText();
  ok("session.expired-clears-admin-data", !expiredBody.includes("T02 批量任务") && !expiredBody.includes("管理员机密草稿"), expiredBody.slice(0, 120));
  ok("session.expired-login-notice", (await page.getByTestId("login-notice").innerText()).includes("登录已失效"));
  await shot("11-session-expired-login.png");
  await fillLogin("designer");
  await page.getByTestId("permission-denied").waitFor({ state: "visible" });
  const designerBody = await page.locator("body").innerText();
  ok("session.designer-denied-old-deep-link", designerBody.includes("无权访问该页面") && !designerBody.includes("T02 批量任务") && !designerBody.includes("管理员机密草稿"));
  ok("session.designer-nav-hidden", await page.locator('[data-nav="syncs"]').evaluate((el) => el.hidden));
  await assertSqlHidden("designer-denied");
  await shot("12-designer-permission-denied.png");
  await page.getByTestId("denied-home").click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  ok("session.designer-allowed-home", page.url().endsWith("#/builder"));
  await page.getByTestId("session-logout").click();
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible", timeout: 15000 });
  await api("GET", "studio", undefined, 401);
  note("session expiry cleared in-memory/DOM data; designer login on old admin deep link landed on explicit permission-denied page");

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
