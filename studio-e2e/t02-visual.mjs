// T02 desktop visual evidence: isolated local dev_cluster fixtures + headless Chromium.
// Usage: node studio-e2e/t02-visual.mjs
// Produces current desktop screenshots, skeleton/loaded same-view evidence, matrix checks
// (1280/1366/1440/1920, light/dark, expanded/collapsed) and verifies the anonymous 401 source.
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
const evidenceRoot = path.resolve(repoRoot, process.env.T02_VISUAL_EVIDENCE_DIR || "docs/v02/design/screenshots/t02");
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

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
    await sleep(120);
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t02-visual-"));
const procs = [];
let browser;
const report = {
  mode: "after-desktop",
  ok: false,
  screenshots: [],
  metrics: {},
  pageErrors: [],
  consoleErrors: [],
  http401: [],
  matrixFailures: [],
};

try {
  fs.mkdirSync(evidenceRoot, { recursive: true });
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
  let phase = "anonymous-boot";
  page.on("pageerror", (error) => report.pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
  page.on("response", (response) => {
    if (response.status() !== 401) return;
    let pathname = response.url();
    try { pathname = new URL(response.url()).pathname; } catch { /* keep raw */ }
    report.http401.push({ phase, path: pathname, method: response.request().method() });
  });
  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).fill("admin");
  await page.getByLabel("密码", { exact: true }).fill(adminPassword);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible", timeout: 20000 });
  phase = "authenticated";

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
  await page.reload();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible", timeout: 20000 });

  const shot = async (name) => {
    const file = path.join(evidenceRoot, name.endsWith(".png") ? name : `${name}.png`);
    await page.screenshot({ path: file, fullPage: false, animations: "disabled" });
    report.screenshots.push(path.relative(repoRoot, file).replaceAll("\\", "/"));
  };
  const setMode = async (wanted) => {
    const current = await page.evaluate(() => document.documentElement.dataset.mode);
    if (current !== wanted) {
      await page.locator("#mode-toggle").click();
      await page.waitForFunction((mode) => document.documentElement.dataset.mode === mode, wanted);
    }
  };
  const setCollapsed = async (collapsed) => {
    const current = await page.evaluate(() => document.documentElement.classList.contains("collapsed"));
    if (current !== collapsed) {
      await page.locator("#panel-toggle").click();
      await page.waitForFunction((wanted) => document.documentElement.classList.contains("collapsed") === wanted, collapsed);
    }
  };
  const openMenu = async () => {
    await page.getByTestId("session-account").click();
    await page.getByTestId("session-menu").waitFor({ state: "visible" });
    await page.waitForFunction(() => {
      const menu = document.querySelector('[data-testid="session-menu"]');
      return menu && !menu.hidden && Number(getComputedStyle(menu).opacity) === 1;
    });
  };
  const closeMenu = async () => {
    if (await page.getByTestId("session-menu").isVisible().catch(() => false)) {
      await page.keyboard.press("Escape");
      await page.getByTestId("session-menu").waitFor({ state: "hidden" });
    }
  };

  // 1. 1440 light home, compact account menu and access dialog with diagnostics link.
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await setCollapsed(false);
  await page.locator('[data-nav="builder"]').click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await sleep(80);
  await shot("desktop-1440-home-light.png");
  await openMenu();
  report.metrics.menuOpen = await page.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    const trigger = document.querySelector('[data-testid="session-account"]');
    const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
    const view = document.querySelector("#view")?.getBoundingClientRect();
    const m = menu.getBoundingClientRect();
    const t = trigger.getBoundingClientRect();
    return {
      text: menu.innerText.replace(/\s+/g, " ").trim(),
      hasTechnicalMeta: /coordinator|目录修订/i.test(menu.innerText),
      width: Math.round(m.width), height: Math.round(m.height),
      placement: menu.dataset.placement,
      withinSidebar: m.left >= sidebar.left - 1 && m.right <= sidebar.right + 1,
      overlapsContent: m.right > view.left + 1,
      aboveTrigger: m.bottom <= t.top,
      inViewport: m.left >= 0 && m.top >= 0 && m.right <= innerWidth && m.bottom <= innerHeight,
    };
  });
  await shot("desktop-1440-home-light-menu-open.png");
  await page.getByTestId("session-access").click();
  await page.getByTestId("access-dialog").waitFor({ state: "visible" });
  report.metrics.accessMeta = await page.getByTestId("access-meta").innerText();
  await shot("desktop-1440-home-light-access-dialog.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("access-dialog").waitFor({ state: "detached" });

  // 2. Real slow async first load: skeleton then loaded at the exact same viewport.
  let releaseSyncs;
  const syncsGate = new Promise((resolve) => { releaseSyncs = resolve; });
  const syncsPattern = /\/api\/v1\/syncs\?limit=200/;
  await page.route(syncsPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await syncsGate;
    await route.continue();
  });
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("syncs-skeleton").waitFor({ state: "visible", timeout: 10000 });
  await sleep(80);
  report.metrics.skeleton = await page.evaluate(() => {
    const region = document.querySelector('[data-testid="syncs-region"]');
    const skeleton = document.querySelector('[data-testid="syncs-skeleton"]');
    const row = skeleton?.querySelector(".skeleton-row");
    const cols = skeleton?.querySelector(".sync-columns");
    const filterBar = skeleton?.querySelector(".skeleton-filter-bar");
    const block = skeleton?.querySelector(".skeleton-block");
    const r = region?.getBoundingClientRect();
    return {
      ariaBusy: region?.getAttribute("aria-busy"),
      rows: skeleton?.querySelectorAll(".skeleton-row").length,
      decorative: [...(skeleton?.querySelectorAll(".skeleton-block") || [])].every((el) => el.getAttribute("aria-hidden") === "true"),
      hasFilterToolbar: Boolean(filterBar),
      hasSearchPlaceholder: Boolean(skeleton?.querySelector(".skeleton-search")),
      filterBarHeight: Math.round(filterBar?.getBoundingClientRect().height || 0),
      rowHeight: Math.round(row?.getBoundingClientRect().height || 0),
      colHeight: Math.round(cols?.getBoundingClientRect().height || 0),
      headerTop: Math.round(cols?.getBoundingClientRect().top || 0),
      firstRowTop: Math.round(row?.getBoundingClientRect().top || 0),
      regionTop: Math.round(r?.top || 0),
      regionHeight: Math.round(r?.height || 0),
      animationName: block ? getComputedStyle(block).animationName : null,
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  await shot("desktop-1440-skeleton-syncs.png");
  releaseSyncs();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  await page.unroute(syncsPattern);
  await sleep(80);
  report.metrics.loadedSyncs = await page.evaluate(() => {
    const region = document.querySelector('[data-testid="syncs-region"]');
    const card = document.querySelector(".sync-card");
    const cols = document.querySelector(".sync-list .sync-columns");
    const filterBar = document.querySelector(".filter-bar");
    const r = region?.getBoundingClientRect();
    return {
      ariaBusy: region?.getAttribute("aria-busy"),
      skeletonGone: !document.querySelector('[data-testid="syncs-skeleton"]'),
      rows: document.querySelectorAll(".sync-card").length,
      filterBarHeight: Math.round(filterBar?.getBoundingClientRect().height || 0),
      rowHeight: Math.round(card?.getBoundingClientRect().height || 0),
      colHeight: Math.round(cols?.getBoundingClientRect().height || 0),
      headerTop: Math.round(cols?.getBoundingClientRect().top || 0),
      firstRowTop: Math.round(card?.getBoundingClientRect().top || 0),
      regionTop: Math.round(r?.top || 0),
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  await shot("desktop-1440-syncs-loaded.png");

  // 3. Dark + collapsed 1440 home.
  await page.locator('[data-nav="builder"]').click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await setMode("dark");
  await setCollapsed(true);
  await sleep(80);
  await shot("desktop-1440-home-dark-collapsed.png");
  report.metrics.homeCatalog = await page.evaluate(() => {
    const catalog = document.querySelector(".start .catalog-panel")?.getBoundingClientRect();
    const card = document.querySelector(".start .plugin-card")?.getBoundingClientRect();
    const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
    return {
      catalogWidth: Math.round(catalog?.width || 0), cardWidth: Math.round(card?.width || 0),
      cardFillRatio: catalog && card ? Number((card.width / catalog.width).toFixed(3)) : null,
      sidebarWidth: Math.round(sidebar?.width || 0),
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  await page.getByTestId("session-account").click();
  await page.getByTestId("session-menu").waitFor({ state: "visible" });
  await page.waitForFunction(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    return menu && !menu.hidden && Number(getComputedStyle(menu).opacity) === 1;
  });
  report.metrics.collapsedMenu = await page.evaluate(() => {
    const menu = document.querySelector('[data-testid="session-menu"]');
    const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
    const view = document.querySelector("#view")?.getBoundingClientRect();
    const m = menu.getBoundingClientRect();
    return {
      sidebarWidth: Math.round(sidebar?.width || 0),
      menuLeft: Math.round(m.left), menuRight: Math.round(m.right),
      viewLeft: Math.round(view?.left || 0),
      withinSidebar: m.left >= sidebar.left - 1 && m.right <= sidebar.right + 1,
      overlapsContent: m.right > view.left + 1,
      visible: !menu.hidden && Number(getComputedStyle(menu).opacity) === 1,
    };
  });
  await closeMenu();
  await setCollapsed(false);
  await setMode("light");

  // 4. 1366 light nodes, 1920 light drafts, 1280 light syncs.
  await page.setViewportSize({ width: 1366, height: 768 });
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.getByTestId("node-card-worker-a").waitFor();
  await sleep(80);
  await shot("desktop-1366-nodes-light.png");
  report.metrics.nodeAlignment = await page.evaluate(() => {
    const card = document.querySelector('[data-testid="node-card-worker-a"]');
    const avatar = card?.querySelector(".node-avatar")?.getBoundingClientRect();
    const title = card?.querySelector(".node-head h3")?.getBoundingClientRect();
    const metrics = [...(card?.querySelectorAll(".metric") || [])].map((el) => Math.round(el.getBoundingClientRect().top));
    const search = document.querySelector('[data-testid="nodes-search"]');
    const searchStyle = search ? getComputedStyle(search) : null;
    let placeholderWidth = 0;
    if (search && searchStyle) {
      const canvas = document.createElement("canvas");
      const ctx = canvas.getContext("2d");
      ctx.font = searchStyle.font;
      placeholderWidth = Math.ceil(ctx.measureText(search.placeholder).width);
    }
    return {
      avatarTop: Math.round(avatar?.top || 0), avatarBottom: Math.round(avatar?.bottom || 0),
      titleTop: Math.round(title?.top || 0), titleBottom: Math.round(title?.bottom || 0),
      centerDelta: Math.round(((title.top + title.bottom) / 2) - ((avatar.top + avatar.bottom) / 2)),
      metricTops: metrics,
      searchClientWidth: search?.clientWidth || 0,
      searchPlaceholderWidth: placeholderWidth,
      searchPlaceholderFits: Boolean(search && placeholderWidth <= search.clientWidth + 1),
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  await page.setViewportSize({ width: 1920, height: 1080 });
  await page.locator('[data-nav="drafts"]').click();
  await page.getByTestId("drafts-body").waitFor({ state: "visible" });
  await page.locator('[data-testid^="draft-card-"]').first().waitFor();
  await sleep(80);
  await shot("desktop-1920-drafts-light.png");
  report.metrics.draftsToolbar = await page.evaluate(() => {
    const search = document.querySelector(".drafts-toolbar .filter-search")?.getBoundingClientRect();
    const count = document.querySelector('[data-testid="drafts-total"]')?.getBoundingClientRect();
    const grid = getComputedStyle(document.querySelector(".draft-list"));
    return {
      searchCenterY: search ? Number(((search.top + search.bottom) / 2).toFixed(1)) : null,
      countCenterY: count ? Number(((count.top + count.bottom) / 2).toFixed(1)) : null,
      columns: grid.gridTemplateColumns.split(" ").length,
      scrollWidth: document.documentElement.scrollWidth, innerWidth,
    };
  });
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.locator('[data-nav="syncs"]').click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  await page.locator(".sync-card").first().waitFor();
  await sleep(80);
  await shot("desktop-1280-syncs-light.png");
  report.metrics.syncs1280 = await page.evaluate(() => ({
    rows: document.querySelectorAll(".sync-card").length,
    scrollWidth: document.documentElement.scrollWidth, innerWidth,
    filterBarHeight: Math.round(document.querySelector(".filter-bar")?.getBoundingClientRect().height || 0),
  }));

  // 5. Matrix: 1280/1366/1440/1920 × light/dark × expanded/collapsed across key pages.
  const schedules = [
    { width: 1280, height: 800 }, { width: 1366, height: 768 },
    { width: 1440, height: 960 }, { width: 1920, height: 1080 },
  ];
  report.metrics.matrix = [];
  for (const viewport of schedules) {
    await page.setViewportSize(viewport);
    for (const mode of ["light", "dark"]) {
      await setMode(mode);
      for (const collapsed of [false, true]) {
        await setCollapsed(collapsed);
        for (const view of ["builder", "syncs", "drafts", "nodes"]) {
          await page.locator(`[data-nav="${view}"]`).click();
          if (view === "builder") {
            await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
          } else if (view === "syncs") {
            await page.getByTestId("sync-list").waitFor({ state: "visible" });
          } else if (view === "drafts") {
            await page.getByTestId("drafts-body").waitFor({ state: "visible" });
            await page.locator('[data-testid^="draft-card-"]').first().waitFor();
          } else {
            await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
          }
          const entry = await page.evaluate(({ view, width, mode, collapsed }) => {
            const pageHead = document.querySelector("#view .page-head");
            const result = {
              width, mode, collapsed, view,
              scrollWidth: document.documentElement.scrollWidth,
              innerWidth,
              sidebarWidth: Math.round(document.querySelector(".sidebar")?.getBoundingClientRect().width || 0),
              pageHeadVisible: Boolean(pageHead && pageHead.getBoundingClientRect().height > 0),
              h1: document.querySelector("#view h1")?.textContent || "",
            };
            if (view === "builder") {
              const card = document.querySelector(".start .plugin-card");
              const catalog = document.querySelector(".start .catalog-panel");
              result.cardFillRatio = card && catalog ? Number((card.getBoundingClientRect().width / catalog.getBoundingClientRect().width).toFixed(3)) : null;
            } else if (view === "syncs") {
              const card = document.querySelector(".sync-card");
              const filter = document.querySelector(".filter-bar");
              const list = document.querySelector(".sync-list");
              result.rows = document.querySelectorAll(".sync-card:not([hidden])").length;
              result.cardHeight = Math.round(card?.getBoundingClientRect().height || 0);
              result.filterBarTop = Math.round(filter?.getBoundingClientRect().top || 0);
              result.listTop = Math.round(list?.getBoundingClientRect().top || 0);
              result.listBelowFilter = Boolean(filter && list && list.getBoundingClientRect().top >= filter.getBoundingClientRect().bottom - 1);
            } else if (view === "drafts") {
              const search = document.querySelector(".drafts-toolbar .filter-search")?.getBoundingClientRect();
              const count = document.querySelector('[data-testid="drafts-total"]')?.getBoundingClientRect();
              result.toolbarCenterDelta = search && count
                ? Number((Math.abs((search.top + search.bottom) / 2 - (count.top + count.bottom) / 2)).toFixed(1)) : null;
              result.columns = getComputedStyle(document.querySelector(".draft-list")).gridTemplateColumns.split(" ").length;
            } else {
              const card = document.querySelector('[data-testid="node-card-worker-a"]');
              const avatar = card?.querySelector(".node-avatar")?.getBoundingClientRect();
              const title = card?.querySelector(".node-head h3")?.getBoundingClientRect();
              const search = document.querySelector('[data-testid="nodes-search"]');
              const searchStyle = search ? getComputedStyle(search) : null;
              let placeholderWidth = 0;
              if (search && searchStyle) {
                const canvas = document.createElement("canvas");
                const ctx = canvas.getContext("2d");
                ctx.font = searchStyle.font;
                placeholderWidth = Math.ceil(ctx.measureText(search.placeholder).width);
              }
              result.avatarTitleCenterDelta = avatar && title
                ? Math.round(((title.top + title.bottom) / 2) - ((avatar.top + avatar.bottom) / 2)) : null;
              result.metricCount = card?.querySelectorAll(".metric").length || 0;
              result.metricTops = [...(card?.querySelectorAll(".metric") || [])].map((el) => Math.round(el.getBoundingClientRect().top));
              result.searchClientWidth = search?.clientWidth || 0;
              result.searchPlaceholderWidth = placeholderWidth;
              result.searchPlaceholderFits = Boolean(search && placeholderWidth <= search.clientWidth + 1);
            }
            return result;
          }, { view, width: viewport.width, mode, collapsed });
          const failures = [];
          if (entry.scrollWidth > entry.innerWidth + 1) failures.push("horizontal overflow");
          if (!entry.pageHeadVisible || !entry.h1) failures.push("missing page head");
          const expectedSidebar = collapsed ? 64 : 208;
          if (Math.abs(entry.sidebarWidth - expectedSidebar) > 1) failures.push(`sidebar width ${entry.sidebarWidth}`);
          if (view === "builder" && !(entry.cardFillRatio >= 0.98)) failures.push(`home card fill ${entry.cardFillRatio}`);
          if (view === "syncs") {
            if (entry.rows !== 20) failures.push("sync rows");
            if (!entry.listBelowFilter) failures.push("sync filter/list alignment");
            if (viewport.width === 1440 && Math.abs(entry.cardHeight - report.metrics.skeleton.rowHeight) > 2) failures.push("skeleton geometry drift");
          }
          if (view === "drafts" && Math.abs(entry.toolbarCenterDelta ?? 99) > 2) failures.push("drafts toolbar alignment");
          if (view === "nodes") {
            if (entry.avatarTitleCenterDelta !== 0) failures.push("node icon/title alignment");
            if (entry.metricCount !== 3 || new Set(entry.metricTops).size !== 1) failures.push("node metric alignment");
            if (!entry.searchPlaceholderFits) failures.push("node search placeholder clipped");
          }
          if (failures.length) report.matrixFailures.push({ ...entry, failures });
          report.metrics.matrix.push(entry);
          if (view === "builder") {
            await openMenu();
            const menuCheck = await page.evaluate(() => {
              const menu = document.querySelector('[data-testid="session-menu"]');
              const sidebar = document.querySelector(".sidebar")?.getBoundingClientRect();
              const view = document.querySelector("#view")?.getBoundingClientRect();
              const m = menu.getBoundingClientRect();
              return {
                withinSidebar: m.left >= sidebar.left - 1 && m.right <= sidebar.right + 1,
                overlapsContent: m.right > view.left + 1,
                inViewport: m.left >= 0 && m.top >= 0 && m.right <= innerWidth && m.bottom <= innerHeight,
                hasTechnicalMeta: /coordinator|目录修订/i.test(menu.innerText),
              };
            });
            if (!menuCheck.withinSidebar || menuCheck.overlapsContent || !menuCheck.inViewport || menuCheck.hasTechnicalMeta) {
              report.matrixFailures.push({ width: viewport.width, mode, collapsed, view, menuCheck });
            }
            await closeMenu();
            if (collapsed) {
              const restored = await page.evaluate(() => Math.round(document.querySelector(".sidebar").getBoundingClientRect().width || 0));
              if (restored > 65) report.matrixFailures.push({ width: viewport.width, mode, collapsed, sidebarRestored: restored });
            }
          }
        }
      }
    }
  }
  await setMode("light");
  await setCollapsed(false);
  await page.setViewportSize({ width: 1440, height: 960 });

  const seriousConsole = report.consoleErrors.filter((text) => !/Failed to load resource/.test(text));
  report.seriousConsoleErrors = seriousConsole;
  report.http401Verification = {
    expectedScene: "匿名打开 Studio 登录页时 GET /api/v1/studio 返回 401，进入登录表单；登录后不再出现 401",
    entries: report.http401,
    verified: report.http401.length === 1
      && report.http401[0].phase === "anonymous-boot"
      && report.http401[0].method === "GET"
      && report.http401[0].path === "/api/v1/studio",
  };
  report.ok = report.pageErrors.length === 0
    && seriousConsole.length === 0
    && report.matrixFailures.length === 0
    && report.http401Verification.verified
    && report.metrics.skeleton.ariaBusy === "true"
    && report.metrics.skeleton.hasFilterToolbar
    && report.metrics.skeleton.hasSearchPlaceholder
    && report.metrics.loadedSyncs.skeletonGone
    && report.metrics.loadedSyncs.ariaBusy === "false"
    && Math.abs(report.metrics.loadedSyncs.filterBarHeight - report.metrics.skeleton.filterBarHeight) <= 2
    && Math.abs(report.metrics.loadedSyncs.rowHeight - report.metrics.skeleton.rowHeight) <= 2
    && Math.abs(report.metrics.loadedSyncs.colHeight - report.metrics.skeleton.colHeight) <= 2
    && Math.abs(report.metrics.loadedSyncs.headerTop - report.metrics.skeleton.headerTop) <= 2
    && Math.abs(report.metrics.loadedSyncs.firstRowTop - report.metrics.skeleton.firstRowTop) <= 2
    && Math.abs(report.metrics.loadedSyncs.regionTop - report.metrics.skeleton.regionTop) <= 2
    && report.metrics.nodeAlignment.searchPlaceholderFits
    && report.metrics.menuOpen.withinSidebar && !report.metrics.menuOpen.overlapsContent
    && report.metrics.collapsedMenu.withinSidebar && !report.metrics.collapsedMenu.overlapsContent;
  fs.writeFileSync(path.join(evidenceRoot, "visual-report.json"), JSON.stringify(report, null, 2) + "\n");
  console.log(JSON.stringify({
    ok: report.ok, screenshots: report.screenshots.length,
    matrixChecked: report.metrics.matrix.length,
    skeletonGeometry: {
      skeleton: {
        filterBarHeight: report.metrics.skeleton.filterBarHeight,
        rowHeight: report.metrics.skeleton.rowHeight,
        colHeight: report.metrics.skeleton.colHeight,
        headerTop: report.metrics.skeleton.headerTop,
        firstRowTop: report.metrics.skeleton.firstRowTop,
      },
      loaded: {
        filterBarHeight: report.metrics.loadedSyncs.filterBarHeight,
        rowHeight: report.metrics.loadedSyncs.rowHeight,
        colHeight: report.metrics.loadedSyncs.colHeight,
        headerTop: report.metrics.loadedSyncs.headerTop,
        firstRowTop: report.metrics.loadedSyncs.firstRowTop,
      },
    },
    nodeSearch: {
      clientWidth: report.metrics.nodeAlignment.searchClientWidth,
      placeholderWidth: report.metrics.nodeAlignment.searchPlaceholderWidth,
      fits: report.metrics.nodeAlignment.searchPlaceholderFits,
    },
    http401: report.http401,
  }));
  if (!report.ok) throw new Error(`visual verification failed: matrixFailures=${report.matrixFailures.length} http401Verified=${report.http401Verification.verified}`);
} catch (error) {
  report.error = error.message;
  try {
    fs.mkdirSync(evidenceRoot, { recursive: true });
    fs.writeFileSync(path.join(evidenceRoot, "visual-report.json"), JSON.stringify(report, null, 2) + "\n");
  } catch { /* best effort */ }
  console.error(error.stack || error);
  process.exitCode = 1;
} finally {
  if (browser) await browser.close().catch(() => {});
  for (const proc of procs.reverse()) await proc.stop().catch(() => {});
  fs.rmSync(tmp, { recursive: true, force: true });
}
