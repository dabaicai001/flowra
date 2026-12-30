// T02 visual evidence: isolated local dev_cluster fixtures, viewport screenshots.
// Usage: node studio-e2e/t02-visual.mjs before|after
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const mode = process.argv[2] === "before" ? "before" : "after";
const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "..");
const suffix = process.platform === "win32" ? ".exe" : "";
const bin = (name) => path.join(repoRoot, "target", "debug", `${name}${suffix}`);
const evidenceRoot = path.resolve(repoRoot, "docs/v02/design/screenshots/t02");
const evidenceDir = mode === "before" ? path.join(evidenceRoot, "before") : evidenceRoot;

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
  }
  waitFor(predicate, label, timeoutMs = 15000) {
    const existing = this.events.find(predicate);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve };
      waiter.timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error(`${this.name}: timed out waiting for ${label}; stderr=${this.stderr}`));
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
async function waitFor(fn, label, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try { const value = await fn(); if (value) return value; } catch (error) { lastError = error; }
    await new Promise((resolve) => setTimeout(resolve, 120));
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t02-visual-"));
const procs = [];
let browser;
const report = { mode, ok: false, screenshots: [], metrics: {}, pageErrors: [], consoleErrors: [] };

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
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
    ["--config", coordinatorConfig, "invoke", "plugins.install", "--request-id", `t02-visual-${randomUUID()}`, "--json"],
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
  const adminPassword = randomBytes(24).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(adminPassword) } } }), { mode: 0o600 });
  const studioProc = new Proc("studio", bin("flowra-studio"), [
    "--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", "--auth-file", accountsFile,
  ], cluster);
  procs.push(studioProc);
  const studioEvent = await studioProc.waitFor((event) => event.event === "studio_started", "studio started");
  const base = studioEvent.address;

  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  const context = await browser.newContext({
    baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN",
    colorScheme: "light", reducedMotion: "reduce",
  });
  const page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", (error) => report.pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).fill("admin");
  await page.getByLabel("密码", { exact: true }).fill(adminPassword);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible", timeout: 20000 });

  // Deterministic fixtures through the real authenticated API.
  const api = async (method, url, body) => {
    const options = { method, headers: {} };
    if (body !== undefined) { options.data = body; options.headers["Content-Type"] = "application/json"; }
    const response = await page.request.fetch(`/api/v1/${url}`, options);
    const data = await response.json();
    assert.equal(response.status(), 200, `${method} ${url}: ${JSON.stringify(data.error || data)}`);
    return data;
  };
  for (let i = 1; i <= 25; i += 1) {
    const syncId = `t02-sync-${String(i).padStart(2, "0")}`;
    await api("POST", "syncs", { syncId, name: `T02 批量任务 ${String(i).padStart(2, "0")}` });
  }
  for (let i = 1; i <= 15; i += 1) {
    await api("POST", "drafts", { name: `T02 草稿 ${String(i).padStart(2, "0")}`, nodes: [], edges: [] });
  }
  await api("POST", "drafts", { id: "t02-secret", name: "管理员机密草稿", nodes: [], edges: [] });
  await api("POST", "drafts", {
    id: "t02-legacy", name: "T02 旧草稿",
    nodes: [{ id: "legacy-n1", plugin: { id: "org.flowra.example.normalize", version: "0.1.0" }, config: { column: "name", output: "clean_name" } }],
    edges: [],
  });

  const shot = async (name) => {
    const file = path.join(evidenceDir, `${name}.png`);
    await page.screenshot({ path: file, fullPage: false, animations: "disabled" });
    report.screenshots.push(path.relative(repoRoot, file).replaceAll("\\", "/"));
  };
  const isNewAccountUi = async () => (await page.getByTestId("session-account").count()) > 0;
  const openMenu = async () => {
    if (await isNewAccountUi()) {
      if (!(await page.getByTestId("session-menu").isVisible().catch(() => false))) await page.getByTestId("session-account").click();
      await page.getByTestId("session-menu").waitFor({ state: "visible" });
    }
  };
  const closeMenu = async () => {
    if (await isNewAccountUi()) {
      const menu = page.getByTestId("session-menu");
      if (await menu.isVisible().catch(() => false)) {
        await page.keyboard.press("Escape");
        await menu.waitFor({ state: "hidden" });
      }
    }
  };
  const openAccess = async () => {
    if (await isNewAccountUi()) {
      await openMenu();
      await page.getByTestId("session-access").click();
    } else {
      await page.getByTestId("session-access").click();
    }
    await page.getByTestId("access-dialog").waitFor({ state: "visible" });
  };
  const setMode = async (modeName) => {
    const current = await page.evaluate(() => document.documentElement.dataset.mode);
    if (current !== modeName) {
      await page.locator("#mode-toggle").click();
      await page.waitForFunction((wanted) => document.documentElement.dataset.mode === wanted, modeName);
    }
  };
  const setCollapsed = async (collapsed) => {
    const now = await page.evaluate(() => document.documentElement.classList.contains("collapsed"));
    if (now !== collapsed) {
      await page.locator("#panel-toggle").click();
      await page.waitForFunction((wanted) => document.documentElement.classList.contains("collapsed") === wanted, collapsed);
    }
  };

  // ---- 1440 light expanded ----
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.goto("/#/builder");
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await page.waitForTimeout(250);
  await shot("desktop-1440-home-light");
  await openMenu();
  await shot("desktop-1440-home-light-menu-open");
  await closeMenu();
  await openAccess();
  await shot("desktop-1440-home-light-access-dialog");
  await page.keyboard.press("Escape");
  await page.getByTestId("access-dialog").waitFor({ state: "detached" });
  await setCollapsed(true);
  await shot("desktop-1440-home-light-collapsed");
  await openMenu();
  await shot("desktop-1440-home-light-collapsed-menu-open");
  await closeMenu();
  await setCollapsed(false);

  // ---- 1440 dark expanded/collapsed ----
  await setMode("dark");
  await shot("desktop-1440-home-dark");
  await setCollapsed(true);
  await shot("desktop-1440-home-dark-collapsed");
  await setCollapsed(false);
  await setMode("light");

  // ---- 1440 other primary pages ----
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  await page.waitForTimeout(200);
  await shot("desktop-1440-syncs-light");
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.locator('[data-testid^="draft-card-"]').first().waitFor();
  await page.waitForTimeout(200);
  await shot("desktop-1440-drafts-light");
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.getByTestId("node-card-worker-a").waitFor();
  await page.waitForTimeout(200);
  await shot("desktop-1440-nodes-light");
  report.metrics.nodeCardAlignment = await page.evaluate(() => {
    const card = document.querySelector('[data-testid="node-card-worker-a"]');
    if (!card) return null;
    const avatar = card.querySelector(".node-avatar")?.getBoundingClientRect();
    const title = card.querySelector(".node-head h3")?.getBoundingClientRect();
    return avatar && title ? {
      avatarTop: Math.round(avatar.top), avatarBottom: Math.round(avatar.bottom),
      titleTop: Math.round(title.top), titleBottom: Math.round(title.bottom),
      centerDelta: Math.round(((title.top + title.bottom) / 2) - ((avatar.top + avatar.bottom) / 2)),
    } : null;
  });

  // ---- 1024 dark nodes and light collapsed syncs ----
  await page.setViewportSize({ width: 1024, height: 768 });
  await setMode("dark");
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.waitForTimeout(200);
  await shot("tablet-1024-dark-nodes");
  await setMode("light");
  await setCollapsed(true);
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.waitForTimeout(200);
  await shot("tablet-1024-light-syncs-collapsed");
  await setCollapsed(false);

  // ---- 390 dark syncs: menu closed/open, filter row, list end viewport ----
  await page.setViewportSize({ width: 390, height: 844 });
  await setMode("dark");
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.waitForTimeout(250);
  await shot("mobile-390-dark-syncs-menu-closed");
  report.metrics.mobileFilters = await page.evaluate(() => {
    const buttons = [...document.querySelectorAll("#filter-all, #filter-pending, #filter-running, #filter-paused, #filter-draft")]
      .filter((el) => el && !el.hidden && el.offsetParent !== null)
      .map((el) => { const r = el.getBoundingClientRect(); return { id: el.id, top: Math.round(r.top), left: Math.round(r.left), right: Math.round(r.right), height: Math.round(r.height) }; });
    const group = document.querySelector(".sync-filters");
    return { buttons, groupScrollWidth: group?.scrollWidth, groupClientWidth: group?.clientWidth, rows: [...new Set(buttons.map((b) => b.top))].length };
  });
  await openMenu();
  report.metrics.mobileMenu = await page.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    const trigger = document.querySelector('[data-testid="session-account"]');
    if (!menu || !trigger) return null;
    const m = menu.getBoundingClientRect();
    const t = trigger.getBoundingClientRect();
    return {
      menuTop: Math.round(m.top), menuBottom: Math.round(m.bottom), menuLeft: Math.round(m.left), menuRight: Math.round(m.right),
      triggerBottom: Math.round(t.bottom), viewportWidth: innerWidth, viewportHeight: innerHeight,
      inViewport: m.left >= 0 && m.top >= 0 && m.right <= innerWidth && m.bottom <= innerHeight,
      opensDown: m.top >= t.bottom - 1,
    };
  });
  await shot("mobile-390-dark-syncs-menu-open");
  await closeMenu();
  await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  await page.waitForTimeout(250);
  report.metrics.mobileListEnd = await page.evaluate(() => {
    const nav = document.querySelector(".tabs");
    const pager = document.querySelector("#sync-pager .pager");
    const rows = [...document.querySelectorAll(".sync-card:not([hidden])")];
    const last = rows[rows.length - 1];
    const n = nav?.getBoundingClientRect();
    const p = pager?.getBoundingClientRect();
    const l = last?.getBoundingClientRect();
    return {
      scrollY: Math.round(scrollY), maxScroll: Math.round(document.documentElement.scrollHeight - innerHeight),
      navTop: n ? Math.round(n.top) : null, pagerBottom: p ? Math.round(p.bottom) : null, lastRowBottom: l ? Math.round(l.bottom) : null,
      pagerVisible: p ? p.top >= 0 && p.bottom <= innerHeight && (!n || p.bottom <= n.top) : null,
      lastRowVisible: l ? l.top >= 0 && l.bottom <= innerHeight && (!n || l.bottom <= n.top) : null,
    };
  });
  await shot("mobile-390-dark-syncs-list-end");
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.locator('[data-testid^="draft-card-"]').first().waitFor();
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.waitForTimeout(200);
  await shot("mobile-390-dark-drafts");
  await setMode("light");
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.waitForTimeout(200);
  await shot("mobile-390-light-syncs");

  report.ok = report.pageErrors.length === 0 && report.consoleErrors.filter((text) => !/Failed to load resource/.test(text)).length === 0;
  fs.writeFileSync(path.join(evidenceDir, "visual-report.json"), JSON.stringify(report, null, 2) + "\n");
  console.log(JSON.stringify({ ok: report.ok, mode, screenshots: report.screenshots.length, metrics: report.metrics }));
} catch (error) {
  report.error = error.message;
  try {
    fs.mkdirSync(evidenceDir, { recursive: true });
    fs.writeFileSync(path.join(evidenceDir, "visual-report.json"), JSON.stringify(report, null, 2) + "\n");
  } catch { /* best effort */ }
  console.error(error.stack || error);
  process.exitCode = 1;
} finally {
  if (browser) await browser.close().catch(() => {});
  for (const proc of procs.reverse()) await proc.stop().catch(() => {});
  fs.rmSync(tmp, { recursive: true, force: true });
}
