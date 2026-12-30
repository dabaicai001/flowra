// T09 local product-experience acceptance: a clean browser, fresh identities
// and an empty configuration start, then the four delivered role paths are
// walked end to end on a real isolated cluster:
//   A admin: empty connections -> create source/sink connections -> create a
//     sync from the connection -> test -> list filter/deep-link/back context
//     -> real Worker maintenance drain preview/confirm/resume.
//   B developer: designer creates a workflow draft from the canvas library,
//     edits the mapping-like output field, sees a diagnostic and fixes it,
//     runs a real Worker preview; publisher permission is checked, the
//     handoff to admin publishes an immutable plan after explicit confirm.
//   C on-call: operator follows a derived alert from home to the slow node,
//     its task and job diagnosis and back; follows a real failed sync's
//     pending output to its job, confirms the retry and verifies recovery;
//     admin then searches audit events, opens detail, refreshes, drills to
//     the node and returns with filters and time range preserved.
//   D restricted roles: viewer read-only UI + denied writes, operator
//     maintenance entry available, designer sync navigation hidden.
// Plus empty/loading/failure-retry/offline/permission-expired states,
// skeleton/reduced-motion, keyboard order, accessible names, SVG icons
// without character glyphs, 1280/1366/1440/1920 light/dark overflow checks,
// dead-link scan and tamper-free recording of steps/backtracks/repeat fills
// and wall-clock timings.
//
// Isolated: 1 Coordinator + worker-a/worker-b + disposable pgserver/moto
// shared storage + real management vault + the test-only T05 native fixture
// and example normalize/synthetic plugins. Local evidence only, not a
// production readiness or release claim.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "..");
const suffix = process.platform === "win32" ? ".exe" : "";
const bin = (name) => path.join(repoRoot, "target", "debug", `${name}${suffix}`);
const evidenceDir = path.resolve(repoRoot, process.env.T09_EVIDENCE_DIR || "docs/v02/design/screenshots/t09");
const extraDir = path.resolve(repoRoot, process.env.T09_EXTRA_DIR || "target/t09-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const SOURCE = "org.flowra.test.t05-source@0.1.0";
const SINK = "org.flowra.test.t05-sink@0.1.0";
const NORMALIZE = "org.flowra.example.normalize@0.1.0";
const NORMALIZE_ID = "org.flowra.example.normalize";
const SYNTHETIC = "org.flowra.example.synthetic@0.1.0";
const SYNTHETIC_ID = "org.flowra.example.synthetic";
const SYNC = "t09fail";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T09 first-round product experience acceptance on a real isolated cluster",
  scope: "isolated local 1 Coordinator + 2 Workers + test-only native fixture + local pgserver/S3; local evidence only, not independent review, production readiness or release authorization",
  environment: { browser: null, node: process.version, viewports: ["1280x800", "1366x768", "1440x960", "1920x1080"], mode: "light/dark" },
  assertions: {}, paths: {}, screenshots: [], extraScreenshots: [], pageErrors: [], consoleErrors: [], notes: [], issues: [], matrix: [],
};
function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail).slice(0, 1500);
}
function note(text) { report.notes.push(text); }
function issue(id, area, title, detail) { report.issues.push({ id, area, title, ...detail }); }

class Meter {
  constructor(name) {
    this.name = name; this.steps = 0; this.fills = {}; this.backtracks = 0; this.identitySwitches = 0;
    this.interruptions = []; this.blockers = []; this.timings = {}; this.keys = []; this.navigations = 0;
  }
  fill(label) { this.steps += 1; this.fills[label] = (this.fills[label] || 0) + 1; }
  tap() { this.steps += 1; }
  select() { this.steps += 1; }
  key(label) { this.steps += 1; this.keys.push(label); }
  navigation() { this.navigations += 1; }
  back() { this.backtracks += 1; }
  handoff(reason) { this.identitySwitches += 1; this.interruptions.push(reason); }
  time(name, ms) { this.timings[name] = Math.round(ms); }
  summary() {
    const repeated = Object.values(this.fills).reduce((sum, count) => sum + Math.max(0, count - 1), 0);
    return {
      name: this.name, steps: this.steps, navigations: this.navigations, backtracks: this.backtracks,
      identitySwitches: this.identitySwitches, fills: this.fills, repeatedFills: repeated,
      interruptions: this.interruptions, blockers: this.blockers, timingsMs: this.timings, keys: this.keys,
    };
  }
}

class Proc {
  constructor(name, command, args, cwd) {
    this.name = name; this.events = []; this.waiters = []; this.stderr = ""; this.buffer = "";
    this.child = spawn(command, args, { cwd, stdio: ["pipe", "pipe", "pipe"], windowsHide: true });
    this.child.stdout.setEncoding("utf8"); this.child.stderr.setEncoding("utf8");
    this.child.stdout.on("data", (chunk) => {
      this.buffer += chunk; let index;
      while ((index = this.buffer.indexOf("\n")) >= 0) {
        const line = this.buffer.slice(0, index).trim(); this.buffer = this.buffer.slice(index + 1);
        if (!line) continue; let event; try { event = JSON.parse(line); } catch { this.events.push({ raw: line }); continue; }
        this.events.push(event);
        for (const waiter of [...this.waiters]) if (waiter.predicate(event)) { clearTimeout(waiter.timer); this.waiters.splice(this.waiters.indexOf(waiter), 1); waiter.resolve(event); }
      }
    });
    this.child.stderr.on("data", (chunk) => { this.stderr = (this.stderr + chunk).slice(-8192); });
    this.child.on("error", (error) => { this.stderr += `\nspawn error: ${error.message}`; });
  }
  waitFor(predicate, label, timeoutMs = 20000) {
    const existing = this.events.find(predicate); if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve };
      waiter.timer = setTimeout(() => { const index = this.waiters.indexOf(waiter); if (index >= 0) this.waiters.splice(index, 1); reject(new Error(`${this.name}: timed out waiting for ${label}; events=${JSON.stringify(this.events.slice(-5))}; stderr=${this.stderr}`)); }, timeoutMs);
      this.waiters.push(waiter);
    });
  }
  async stop() {
    if (this.child.exitCode !== null) return;
    this.child.kill();
    await new Promise((resolve) => { const timer = setTimeout(() => { try { this.child.kill("SIGKILL"); } catch { /* gone */ } resolve(); }, 2500); this.child.once("exit", () => { clearTimeout(timer); resolve(); }); });
  }
}

function runFlowra(args, input) {
  const result = spawnSync(bin("flowra"), args, { cwd: repoRoot, input: input === undefined ? undefined : JSON.stringify(input), encoding: "utf8", windowsHide: true });
  let body; try { body = JSON.parse(result.stdout); } catch { throw new Error(`flowra non-JSON stdout=${result.stdout} stderr=${result.stderr} code=${result.status}`); }
  return { status: result.status, body, stderr: result.stderr };
}
function runRaw(command, args, input = undefined) {
  return spawnSync(command, args, { cwd: repoRoot, input, encoding: "utf8", windowsHide: true });
}
function hashPassword(password) {
  const result = spawnSync(bin("flowra-studio"), ["--hash-password"], { cwd: repoRoot, input: `${password}\n`, encoding: "utf8", windowsHide: true });
  assert.equal(result.status, 0, `hash-password failed: ${result.stderr}`);
  return JSON.parse(result.stdout);
}
async function waitFor(fn, label, timeoutMs = 30000, intervalMs = 120) {
  const deadline = Date.now() + timeoutMs; let lastError;
  while (Date.now() < deadline) {
    try { const value = await fn(); if (value) return value; } catch (error) { lastError = error; }
    await sleep(intervalMs);
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}
const nowRange = () => { const to = Date.now(); return { from: to - 3600000, to }; };
const localInput = (date) => {
  const pad = (value) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
};

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t09-"));
const procs = [];
let services = null, browser = null, page = null, adminCtx = null, designerCtx = null, operatorCtx = null, viewerCtx = null;
let base, viewerBase, designerBase, operatorBase, coordinatorConfig, cluster, stateDir;
let sourceId = null, sinkId = null, syncId = null, draftId = null, srcNode = null, normNode = null, adminPassword = null;
let range = null;
const expectExpectedConsole = (text) => /Failed to load resource: the server responded with a status of (400|401|403|404|409|500|503)|net::ERR_FAILED|ERR_ABORTED|net::ERR_CONNECTION|injected_|t09-injected/.test(text);

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* 1. Test-only native sync fixture and disposable PostgreSQL/S3 services. */
  const fixtureBuildResult = runRaw("cargo", ["build", "--manifest-path", path.join(fixtureDir, "Cargo.toml"), "--target-dir", path.join(repoRoot, "target", "t05-fixture-target"), "-j", "1"]);
  assert.equal(fixtureBuildResult.status, 0, `fixture build failed: ${fixtureBuildResult.stderr?.slice(-2000)}`);
  services = spawn("python", [path.join("studio-e2e", "fixtures", "t05-services.py")], { cwd: repoRoot, stdio: ["pipe", "pipe", "pipe"], windowsHide: true });
  let servicesBuffer = "", servicesLine = null;
  services.stdout.setEncoding("utf8");
  services.stdout.on("data", (chunk) => { servicesBuffer += chunk; const index = servicesBuffer.indexOf("\n"); if (index >= 0 && servicesLine === null) servicesLine = servicesBuffer.slice(0, index); });
  services.stderr.on("data", (chunk) => { report.servicesStderr = ((report.servicesStderr || "") + chunk).slice(-4000); });
  servicesLine = await waitFor(() => servicesLine, "local PostgreSQL/S3 helper", 60000, 100);
  const svc = JSON.parse(servicesLine);
  if (!svc.ok) throw new Error(`services helper failed: ${servicesLine}. Install pgserver + moto[server]; see docs/v02/records/T05.md.`);
  report.environment.services = { kind: "local pgserver + moto ThreadedMotoServer", pgPort: svc.pgPort, s3Port: svc.s3Port, bucket: svc.bucket };

  /* 2. Disposable cluster with shared storage + local vault, four plugins. */
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  cluster = path.join(tmp, "run", "cluster");
  coordinatorConfig = path.join(cluster, "coordinator.json");
  const coord = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coord.control.address = "127.0.0.1:0";
  coord.mode = "development";
  coord.storage = {
    metadata: { backend: "postgres", host: "127.0.0.1", port: svc.pgPort, user: svc.dbUser, database: svc.database, password_secret: "metadata-password", ssl_mode: "disable", connect_timeout_ms: 10000 },
    objects: { backend: "s3", endpoint: `http://127.0.0.1:${svc.s3Port}`, region: "us-east-1", bucket: svc.bucket, access_key_secret: "objects-access", secret_key_secret: "objects-secret", allow_insecure_http: true, max_object_bytes: 64 * 1024 * 1024, multipart_threshold: 8 * 1024 * 1024, part_size: 8 * 1024 * 1024, request_timeout_ms: 30000 },
    vault: "vault.json", vault_key_file: "master.key", cache_dir: "storage-cache", cache_max_bytes: 64 * 1024 * 1024, sync_checkpoint_history: 4,
    lifecycle: { grace_seconds: 2, max_items: 16 }, migrate: true,
  };
  coord.management.checkpointDir = "checkpoints";
  coord.management.vault = "vault.json";
  coord.management.vaultKeyFile = "master.key";
  for (const [name, role] of [["designer", "designer"], ["operator", "operator"]]) {
    const token = randomBytes(32).toString("hex");
    fs.writeFileSync(path.join(cluster, `${name}.token`), token, { mode: 0o600 });
    coord.management.identities[name] = { role, tokenFile: `${name}.token` };
  }
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coord, null, 2));
  const adminToken = fs.readFileSync(path.join(cluster, "admin.token"), "utf8").trim();
  const viewerToken = fs.readFileSync(path.join(cluster, "viewer.token"), "utf8").trim();
  const vault = path.join(cluster, "vault.json"); const vaultKey = path.join(cluster, "master.key");
  for (const args of [["vault-keygen", vaultKey], ["vault-init", vault, "--key-file", vaultKey]]) {
    const result = runRaw(bin("flowra"), ["security", ...args]);
    assert.equal(result.status, 0, `security ${args[0]} failed: ${result.stderr}`);
  }
  for (const [name, value] of [["metadata-password", "t09-disposable-pg"], ["objects-access", svc.accessKey], ["objects-secret", svc.secretKey]]) {
    const result = runRaw(bin("flowra"), ["security", "vault-set", vault, "--key-file", vaultKey, "--name", name], `${value}\n`);
    assert.equal(result.status, 0, `vault-set ${name} failed: ${result.stderr}`);
  }
  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started", 20000);
  const installed = {};
  for (const [key, dir] of [
    ["normalize", path.join(repoRoot, "examples", "plugins", "normalize")],
    ["synthetic", path.join(repoRoot, "examples", "plugins", "synthetic-source")],
  ]) {
    const result = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t09-install-${key}`, "--json"], { path: dir });
    assert.ok(result.body?.ok, `${key} plugin install failed: ${JSON.stringify(result.body)}`);
    installed[key] = result.body.result.plugin;
  }
  const pluginDirs = {};
  for (const side of ["source", "sink"]) {
    const dir = path.join(tmp, `plugin-${side}`);
    fs.mkdirSync(dir, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, side, file), path.join(dir, file));
    fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-${side}${suffix}`), path.join(dir, "plugin.bin"));
    pluginDirs[side] = dir;
  }
  for (const [side, dir] of Object.entries(pluginDirs)) {
    const result = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t09-install-${side}`, "--json"], { path: dir });
    assert.ok(result.body?.ok, `${side} plugin install failed: ${JSON.stringify(result.body)}`);
    installed[side] = result.body.result.plugin;
  }
  const platform = `${process.platform === "win32" ? "windows" : process.platform}-${process.arch === "x64" ? "x86_64" : process.arch}`;
  fs.writeFileSync(path.join(cluster, "policy.json"), JSON.stringify([
    { artifact: { id: installed.source.id, version: installed.source.version, digest: installed.source.digest }, permission: "rust-source-v1", platform },
    { artifact: { id: installed.sink.id, version: installed.sink.version, digest: installed.sink.digest }, permission: "rust-sink-v1", platform },
  ]));
  for (const id of ["worker-a", "worker-b"]) {
    const configPath = path.join(cluster, `${id}.json`);
    const cfg = JSON.parse(fs.readFileSync(configPath, "utf8"));
    cfg.control.address = started.control_address;
    cfg.control.native_policy = "policy.json";
    cfg.storage = coord.storage;
    fs.writeFileSync(configPath, JSON.stringify(cfg, null, 2));
  }
  for (const id of ["worker-a", "worker-b"]) {
    const proc = new Proc(id, bin("flowra-worker"), ["--config", path.join(cluster, `${id}.json`), "--console"], cluster);
    procs.push(proc);
    await proc.waitFor((event) => event.event === "started", `${id} started`, 20000);
  }
  const waitNodes = (predicate, label, timeoutMs = 30000) => waitFor(() => {
    const result = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]);
    const items = result.body?.result?.items || [];
    return predicate(items) ? items : null;
  }, label, timeoutMs, 150);
  await waitNodes((items) => items.length >= 2 && items.every((item) => [SOURCE, SINK, NORMALIZE, SYNTHETIC].every((key) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === key))), "two Workers with all four plugins");

  /* 3. Studios for a fresh admin password and the three restricted identities. */
  adminPassword = randomBytes(24).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(adminPassword) } } }), { mode: 0o600 });
  for (const [name, extra] of [["admin", ["--auth-file", accountsFile]], ["viewer", ["--identity", "viewer"]], ["designer", ["--identity", "designer"]], ["operator", ["--identity", "operator"]]]) {
    const studio = new Proc(`${name}-studio`, bin("flowra-studio"), ["--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", ...extra], cluster);
    procs.push(studio);
    const event = await studio.waitFor((item) => item.event === "studio_started", `${name} studio started`, 20000);
    if (name === "admin") base = event.address; else if (name === "viewer") viewerBase = event.address; else if (name === "designer") designerBase = event.address; else operatorBase = event.address;
  }
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");
  report.environment.cluster = "1 Coordinator + worker-a + worker-b (same host, development mode, shared pgserver/moto storage, mTLS control)";

  /* 4. Browser and helpers. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  adminCtx = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference" });
  page = await adminCtx.newPage(); page.setDefaultTimeout(20000);
  const track = (target) => {
    target.on("pageerror", (error) => { report.pageErrors.push(error.message); });
    target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
  };
  track(page);
  const designerCtxInit = await browser.newContext({ baseURL: designerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  designerCtx = designerCtxInit;
  const operatorCtxInit = await browser.newContext({ baseURL: operatorBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  operatorCtx = operatorCtxInit;
  const viewerCtxInit = await browser.newContext({ baseURL: viewerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference" });
  viewerCtx = viewerCtxInit;

  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false, keepScroll = false } = {}) => {
    const file = path.join(dir, name);
    if (!keepScroll) await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(110);
    await target.screenshot({ path: file, fullPage, animations: "disabled" });
    const rel = path.relative(repoRoot, file).replaceAll("\\", "/");
    if (dir === evidenceDir) report.screenshots.push(rel); else report.extraScreenshots.push(rel);
    return rel;
  };
  const setMode = async (mode, target = page) => {
    const current = await target.evaluate(() => document.documentElement.dataset.mode);
    if (current === mode) return;
    await target.locator("#mode-toggle").click();
    await target.locator(`html[data-mode=${mode}]`).waitFor();
  };
  const api = async (target, method, requestPath, body = undefined, expected = null) => {
    const result = await target.evaluate(async ({ method, requestPath, body }) => {
      const response = await fetch(requestPath, { method, headers: body === undefined ? {} : { "Content-Type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
      let data = null; try { data = await response.json(); } catch { data = null; }
      return { status: response.status, body: data };
    }, { method, requestPath, body });
    if (expected !== null) assert.equal(result.status, expected, `${method} ${requestPath} expected ${expected} got ${result.status}: ${JSON.stringify(result.body).slice(0, 400)}`);
    return result;
  };
  const tap = async (meter, locator) => { meter.tap(); await locator.click(); };
  const fillField = async (meter, target, locator, label, value) => { meter.fill(label); await locator.fill(value); };
  const selectField = async (meter, locator, value) => { meter.select(); await locator.selectOption(value); };
  const keyPress = async (meter, target, key, label = key) => { meter.key(label); await target.keyboard.press(key); };
  const timed = async (meter, name, fn) => { const t0 = Date.now(); const value = await fn(); const ms = Date.now() - t0; meter.time(name, ms); return { value, ms }; };
  const jobState = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "job", id, "--json"]).body?.result?.resource;
  const nodeState = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "node", id, "--json"]).body?.result?.resource;
  const syncState = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", id, "--json"]).body?.result?.resource;
  const cliInvoke = (operation, requestId, input, { dryRun = false, confirmToken = null } = {}) => {
    const args = ["--config", coordinatorConfig, "invoke", operation];
    if (requestId) args.push("--request-id", requestId);
    if (dryRun) args.push("--dry-run");
    if (confirmToken) args.push("--confirm", confirmToken);
    args.push("--json");
    return runFlowra(args, input).body;
  };
  const loginAdmin = async (target, meter = null) => {
    await target.goto("/");
    await target.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    if (meter) { meter.fill("登录账号"); await target.getByLabel("账号", { exact: true }).fill("admin"); meter.fill("登录密码"); await target.getByLabel("密码", { exact: true }).fill(adminPassword); meter.tap(); await target.getByRole("button", { name: "登录", exact: true }).click(); }
    else { await target.getByLabel("账号", { exact: true }).fill("admin"); await target.getByLabel("密码", { exact: true }).fill(adminPassword); await target.getByRole("button", { name: "登录", exact: true }).click(); }
    await target.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
    await target.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });
  };

  /* ------------------------------------------------------------------ */
  /* Path A1: admin, new password identity, clean browser, empty config. */
  /* ------------------------------------------------------------------ */
  const mA = new Meter("A-admin-empty-config");
  const loginStart = Date.now();
  await loginAdmin(page, mA);
  mA.time("first-screen-after-login-ms", Date.now() - loginStart);
  report.pluginsSeen = await page.evaluate(async () => {
    const response = await fetch("/api/v1/plugins?limit=200"); const body = await response.json();
    return (body.result?.items || []).map((plugin) => ({ key: `${plugin.id}@${plugin.version}`, type: plugin.type, enabled: plugin.enabled, status: plugin.status || null }));
  });
  const navItems = await page.evaluate(() => [...document.querySelectorAll("[data-nav]")].map((el) => ({ nav: el.dataset.nav, text: (el.innerText || "").trim() })));
  ok("ui.admin-nav-delivered-entries", ["home", "alerts", "events", "builder", "drafts", "syncs", "queue", "nodes", "connections"].every((key) => navItems.some((item) => item.nav === key)), JSON.stringify(navItems));
  // Empty sync list first, then empty drafts and empty connections: no seeded data.
  const emptySyncsStart = Date.now();
  await tap(mA, page.locator('[data-nav="syncs"]'));
  await page.getByTestId("syncs-empty").waitFor({ state: "visible", timeout: 20000 });
  mA.time("empty-syncs-ms", Date.now() - emptySyncsStart);
  const emptySyncText = await page.getByTestId("syncs-empty").innerText();
  ok("empty.sync-list-fresh", emptySyncText.includes("还没有同步任务") || emptySyncText.includes("新建"), JSON.stringify(emptySyncText).slice(0, 200));
  await tap(mA, page.locator('[data-nav="drafts"]'));
  await page.getByTestId("drafts-empty").waitFor({ state: "visible", timeout: 20000 });
  await tap(mA, page.locator('[data-nav="connections"]'));
  const connEmptyStart = Date.now();
  await page.getByTestId("connections-empty").waitFor({ state: "visible", timeout: 20000 });
  mA.time("connections-empty-ms", Date.now() - connEmptyStart);
  const emptyConn = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="connections-empty"]')?.innerText.replace(/\s+/g, " "),
    ready: document.querySelector('[data-testid="connections-ready-workers"]')?.innerText.replace(/\s+/g, " ") || "",
  }));
  await page.getByTestId("connections-ready-workers").waitFor({ state: "visible", timeout: 15000 });
  ok("empty.connections-fresh-with-eligible-workers",
    emptyConn.text.includes("还没有数据连接") && emptyConn.ready.includes("worker-a") && emptyConn.ready.includes("worker-b") && emptyConn.ready.includes("2 台 Worker"),
    JSON.stringify(emptyConn).slice(0, 500));
  await shot("01-admin-empty-connections-light-1440.png");

  // Create the source connection through the wizard (vault secret, real Worker test).
  const secret = `t09-${randomBytes(8).toString("hex")}`;
  await tap(mA, page.getByTestId("connection-new-empty"));
  await page.getByTestId("connection-form").waitFor({ state: "visible" });
  const pluginOptions = await page.getByTestId("connection-plugin").evaluate((el) => [...el.options].map((option) => option.value));
  assert.ok(pluginOptions.includes(SOURCE), `source plugin option missing; options=${JSON.stringify(pluginOptions)}; plugins=${JSON.stringify(report.pluginsSeen)}`);
  await selectField(mA, page.getByTestId("connection-plugin"), SOURCE);
  await page.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await fillField(mA, page, page.getByTestId("connection-name"), "connection-name", "T09 订单源（受控密钥）");
  await fillField(mA, page, page.getByTestId("connection-config-prefix"), "connection-prefix", "t09row");
  await tap(mA, page.getByTestId("connection-credential-vault"));
  await page.getByTestId("connection-credential-secret").waitFor({ state: "visible" });
  await fillField(mA, page, page.getByTestId("connection-credential-secret"), "connection-secret", secret);
  const connTestStart = Date.now();
  await tap(mA, page.getByTestId("connection-save-test"));
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 25000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });
  mA.time("connection-source-test-ms", Date.now() - connTestStart);
  sourceId = new URL(page.url()).hash.match(/id=([^&]+)/)?.[1];
  assert.ok(sourceId, `source connection id missing from ${page.url()}`);
  const sourceTestWorker = await page.getByTestId("connection-test-result").getByTestId("connection-test-worker").innerText();
  ok("ui.source-connection-saved-tested-by-real-worker",
    ["worker-a", "worker-b"].includes(sourceTestWorker.trim()) && !(await page.locator("body").innerText()).includes(secret)
    && (await page.getByTestId("connection-credential-secret").inputValue()) === "",
    JSON.stringify({ sourceId, worker: sourceTestWorker, secretEchoed: (await page.locator("body").innerText()).includes(secret) }));

  // Create the sink connection with a Worker-private alias.
  await tap(mA, page.locator('[data-nav="connections"]'));
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  await tap(mA, page.getByTestId("connection-new"));
  await page.getByTestId("connection-form").waitFor({ state: "visible" });
  await selectField(mA, page.getByTestId("connection-side"), "sink");
  await page.waitForFunction((expected) => document.querySelector('[data-testid="connection-plugin"]')?.value === expected, SINK, { timeout: 15000 });
  await selectField(mA, page.getByTestId("connection-plugin"), SINK);
  await page.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await fillField(mA, page, page.getByTestId("connection-name"), "connection-name", "T09 订单目标（Worker 别名）");
  await tap(mA, page.getByTestId("connection-credential-worker-alias"));
  await fillField(mA, page, page.getByTestId("connection-credential-alias"), "connection-alias", "orders.t09.write");
  await fillField(mA, page, page.getByTestId("connection-config-default_table"), "connection-default-table", "orders");
  const sinkTestStart = Date.now();
  await tap(mA, page.getByTestId("connection-save-test"));
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 25000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });
  mA.time("connection-sink-test-ms", Date.now() - sinkTestStart);
  sinkId = new URL(page.url()).hash.match(/id=([^&]+)/)?.[1];
  assert.ok(sinkId, `sink connection id missing from ${page.url()}`);
  const sinkTestWorker = await page.getByTestId("connection-test-result").getByTestId("connection-test-worker").innerText();
  ok("ui.sink-connection-saved-tested-by-real-worker", ["worker-a", "worker-b"].includes(sinkTestWorker.trim()), sinkTestWorker);

  // Open the source connection from the list, then create the first sync task from it.
  await tap(mA, page.locator('[data-nav="connections"]'));
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  await tap(mA, page.getByTestId(`connection-open-${sourceId}`));
  await page.getByTestId("connection-view").waitFor({ state: "visible", timeout: 15000 });
  await tap(mA, page.getByTestId("connection-create-task"));
  await page.getByTestId("sync-wizard").waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="sync-source-connection"]')?.value !== "", null, { timeout: 15000 });
  syncId = new URL(page.url()).hash.match(/syncId=([^&]+)/)?.[1];
  assert.ok(syncId, `sync id missing from ${page.url()}`);
  const wizardStart = await page.evaluate(() => ({
    sourceConn: document.querySelector('[data-testid="sync-source-connection"]')?.value,
    sourcePlugin: document.querySelector('[data-testid="sync-source-plugin"]')?.value,
    sourceProof: document.querySelector('[data-testid="sync-source-connection-proof"]')?.textContent || "",
    targetConn: document.querySelector('[data-testid="sync-target-connection"]')?.value,
  }));
  ok("ui.connection-create-task-prefills-source-and-proof",
    wizardStart.sourceConn === sourceId && wizardStart.sourcePlugin === SOURCE && wizardStart.sourceProof.includes("测试通过") && wizardStart.targetConn === "",
    JSON.stringify(wizardStart).slice(0, 400));
  await selectField(mA, page.getByTestId("sync-target-connection"), sinkId);
  await page.waitForFunction((expected) => document.querySelector('[data-testid="sync-target-plugin"]')?.value === expected, SINK, { timeout: 15000 });
  const targetProof = await page.getByTestId("sync-target-connection-proof").innerText();
  await fillField(mA, page, page.getByTestId("sync-name"), "sync-name", "T09 首次同步");
  const syncTestStart = Date.now();
  await tap(mA, page.getByTestId("sync-test-button"));
  await waitFor(() => {
    const record = syncState(syncId);
    return record && record.name === "T09 首次同步" && record.checks?.source?.state === "ok" && record.checks?.target?.state === "ok";
  }, "sync wizard step-1 tests through pinned connections", 30000, 250);
  mA.time("sync-create-and-test-ms", Date.now() - syncTestStart);
  const wizardRecord = syncState(syncId);
  ok("ui.sync-created-from-empty-config-pins-connections-and-tests",
    wizardRecord.connections?.source?.id === sourceId && wizardRecord.connections?.target?.id === sinkId
    && wizardRecord.source?.plugin?.id === installed.source.id && wizardRecord.target?.plugin?.id === installed.sink.id
    && wizardRecord.checks?.source?.state === "ok" && wizardRecord.checks?.target?.state === "ok"
    && targetProof.includes("测试通过") && !JSON.stringify(wizardRecord).includes(secret) && !JSON.stringify(wizardRecord).includes(adminToken),
    JSON.stringify({ syncId, connections: wizardRecord.connections, checks: [wizardRecord.checks?.source?.state, wizardRecord.checks?.target?.state] }));
  const targetCheckText = await page.getByTestId("sync-target-check").innerText();
  ok("ui.target-check-does-not-claim-unreported-database-version",
    targetCheckText.includes("目标端连接成功") && !targetCheckText.includes("MySQL"),
    targetCheckText);
  await shot("02-admin-sync-wizard-tested-light-1440.png");

  // Step 2: record exactly where the delivered isolated fixture stops (table
  // list comes from the connector; T05 fixture exposes only one configured
  // table, and table selection/mapping belongs to T26/T27/T21).
  await page.waitForFunction(() => document.querySelector('[data-testid="sync-next-1"]') && !document.querySelector('[data-testid="sync-next-1"]').disabled, null, { timeout: 15000 });
  await tap(mA, page.getByTestId("sync-next-1"));
  await page.getByTestId("sync-step-body-2").waitFor({ state: "visible", timeout: 15000 });
  const step2 = await page.evaluate(() => ({
    progress: document.querySelector('[data-testid="sync-wizard-progress"]')?.textContent || "",
    tablesEmpty: Boolean(document.querySelector('[data-testid="sync-tables-empty"]')),
    tables: document.querySelectorAll("[data-sync-table-option]").length,
    text: document.querySelector('[data-testid="sync-step-body-2"]')?.innerText.replace(/\s+/g, " ").slice(0, 500),
  }));
  mA.blockers.push("表选择未完成：T05 仅测试原生夹具不返回表清单；真实选表/映射路径归 T26/T27/T21");
  issue("T09-F1", "同步向导第 2 步", "隔离夹具无表清单，真实“选表→映射→启动”向导路径未在 T09 端到端走通",
    { reproduction: "空配置创建连接并进入同步向导第 1 步测试通过后点击“下一步：选表”；第 2 步显示“尚未读取到表列表”。", impact: "T09 只验证到“保存连接与双端测试通过”；真实选表/同名列映射/启动由后续卡交付。", expected: "真实 MySQL/PostgreSQL 连接器返回表清单后，可搜索选表、核对映射并启动。", disposition: "转后续卡 T26/T27/T21（不计入 T09 通过）", evidence: "report.json paths.A-admin-empty-config.blockers、02 截图", status: "open-future" });
  note(`Step 2 observed: ${JSON.stringify(step2)}`);

  // Sync list: search URL, deep-link refresh, back restores query and list.
  await tap(mA, page.locator('[data-nav="syncs"]'));
  await page.getByTestId("sync-list").waitFor({ state: "visible", timeout: 15000 });
  await fillField(mA, page, page.getByTestId("sync-search"), "sync-search", "T09");
  await page.waitForFunction(() => location.hash.includes("q=T09"), null, { timeout: 10000 });
  await page.waitForFunction(() => [...document.querySelectorAll("[data-sync-id]")].some((el) => el.innerText.includes("T09 首次同步")), null, { timeout: 10000 });
  const listFiltered = await page.evaluate(() => ({ url: location.hash, cards: document.querySelectorAll("[data-sync-id]").length, value: document.querySelector('[data-testid="sync-search"]')?.value || "" }));
  ok("sync.list-search-keeps-url-and-filters-real-data", listFiltered.cards === 1 && listFiltered.value === "T09" && listFiltered.url.includes("q=T09"), JSON.stringify(listFiltered));
  await tap(mA, page.getByTestId(`open-sync-${syncId}`));
  await page.getByTestId("sync-wizard").waitFor({ state: "visible", timeout: 15000 });
  const syncUrl = page.url();
  const wizardProgress = await page.getByTestId("sync-wizard-progress").innerText();
  await page.reload();
  await page.getByTestId("sync-wizard").waitFor({ state: "visible", timeout: 15000 });
  ok("sync.deep-link-refresh-resumes-wizard",
    page.url() === syncUrl && wizardProgress.includes("第 2 步 / 共 5 步") && (await page.getByTestId("sync-wizard-progress").innerText()).includes("第 2 步 / 共 5 步"),
    JSON.stringify({ syncUrl: syncUrl.slice(0, 180), wizardProgress }));
  await page.goBack();
  await page.waitForFunction(() => location.hash.includes("q=T09") && Boolean(document.querySelector('[data-testid="sync-search"]')), null, { timeout: 10000 });
  mA.back();
  const backList = await page.evaluate(() => ({ url: location.hash, value: document.querySelector('[data-testid="sync-search"]')?.value || "", cards: document.querySelectorAll("[data-sync-id]").length }));
  ok("sync.back-restores-search-and-list", backList.value === "T09" && backList.url.includes("q=T09") && backList.cards === 1, JSON.stringify(backList));

  /* ------------------------------------------------------------------ */
  /* Test data for maintenance/alerts, created through real APIs only.  */
  /* ------------------------------------------------------------------ */
  stateDir = path.join(tmp, "fixture-state"); fs.mkdirSync(stateDir, { recursive: true });
  const syncSpec = {
    syncId: SYNC, name: "T09 待确认同步", table: "orders", workerId: "worker-a", mode: "full_and_incremental", pollIntervalMs: 350,
    source: { plugin: { id: installed.source.id, version: installed.source.version }, config: { rows: 4, prefix: "row", behavior: "normal", fail_tables: "", state_dir: stateDir, table: "", cdc: "", follow_seconds: 0, slow_discover_ms: 0 } },
    target: { plugin: { id: installed.sink.id, version: installed.sink.version }, config: { schema_policy: "block", table_map: "t09fail=orders", default_table: "orders", fail_syncs: "t09fail", state_dir: stateDir, rows: 4 } },
    scheduling: { pool: "default", algorithm: { id: "balanced", version: "1" }, priority: "normal", placement: { mode: "preferred", workerIds: ["worker-a", "worker-b"] } },
    mapping: { confirmed: false },
  };
  const savedSync = cliInvoke("syncs.save", "t09-save-sync", syncSpec);
  assert.ok(savedSync?.ok, `t09fail save failed: ${JSON.stringify(savedSync)}`);
  const testedSync = cliInvoke("syncs.test", "t09-test-sync", { syncId: SYNC });
  assert.ok(testedSync?.ok, `t09fail test failed: ${JSON.stringify(testedSync)}`);
  await waitFor(() => { const record = syncState(SYNC); return record?.checks?.source?.state === "ok" && record?.checks?.target?.state === "ok"; }, "t09fail connection checks", 30000, 200);
  const beforeConfirm = syncState(SYNC);
  const confirmedSync = cliInvoke("syncs.save", "t09-confirm-sync", { syncId: SYNC, expectedRevision: beforeConfirm.revision, table: "orders", mapping: { confirmed: true } });
  assert.ok(confirmedSync?.ok, `t09fail mapping confirm failed: ${JSON.stringify(confirmedSync)}`);
  const startedFailSync = cliInvoke("syncs.start", "t09-start-fail", { syncId: SYNC });
  assert.ok(startedFailSync?.ok, `t09fail start failed: ${JSON.stringify(startedFailSync)}`);
  const failedSync = await waitFor(() => {
    const record = syncState(SYNC);
    return record?.status === "failed" && record?.progress?.checkpoint?.pendingOutput === true ? record : null;
  }, "sync fails with pending output", 60000, 250);
  ok("backend.failed-sync-pending-output-for-alerts",
    failedSync.progress?.lastError?.code === "fixture_target_apply_failed" && failedSync.progress?.checkpoint?.pendingOutput === true && failedSync.progress?.checkpoint?.checkpointId === 1,
    JSON.stringify({ status: failedSync.status, error: failedSync.progress?.lastError?.code, pending: failedSync.progress?.checkpoint }));
  note("t09fail sync, its failed job and pending output are real managed-sync state from the T05 test-only native fixture (not a database connector).");

  for (const id of ["t09-fill1", "t09-fill2"]) {
    const result = cliInvoke("jobs.submit", `t09-${id}`, { jobId: id, units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
    assert.ok(result?.ok && result.result.state === "Reserving", `fill job ${id} failed: ${JSON.stringify(result)}`);
  }
  await waitFor(() => ["t09-fill1", "t09-fill2"].every((id) => jobState(id)?.state === "Running"), "worker-a filled with two running probes", 15000, 150);
  const pinSubmit = cliInvoke("jobs.submit", "t09-pin-a", { jobId: "t09-pin-a", units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
  ok("backend.strict-pin-waits-before-drain", pinSubmit?.ok && pinSubmit.result.state === "Pending" && pinSubmit.result.reason === "insufficient_resources", JSON.stringify(pinSubmit?.result || pinSubmit).slice(0, 400));

  /* ------------------------------------------------------------------ */
  /* Path A2: admin maintenance — drain preview, Escape, confirm, resume. */
  /* ------------------------------------------------------------------ */
  range = nowRange();
  await page.goto(`${base}/#/node?id=worker-a&tab=maintenance`);
  const maintStart = Date.now();
  await page.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  mA.time("node-maintenance-load-ms", Date.now() - maintStart);
  const beforeMaint = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " ") || "",
  }));
  ok("ui.maintenance-active-and-real-state", beforeMaint.state?.includes("正常") && beforeMaint.drainDisabled === false && beforeMaint.resumeDisabled === true && beforeMaint.text.includes("当前活动分配"), JSON.stringify(beforeMaint).slice(0, 500));
  await tap(mA, page.getByTestId("maintenance-drain"));
  await page.getByTestId("node-maintenance-dialog").waitFor({ state: "visible" });
  await page.getByTestId("node-maintenance-preview").waitFor({ state: "visible" });
  const preview = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="node-maintenance-preview"]')?.innerText.replace(/\s+/g, " "),
    current: document.querySelector('[data-testid="maintenance-preview-current"]')?.innerText.replace(/\s+/g, " ") || "",
    strict: document.querySelector('[data-testid="maintenance-preview-strict"]')?.innerText.replace(/\s+/g, " ") || "",
    confirmLabel: document.querySelector('[data-testid="node-maintenance-confirm"]')?.textContent,
  }));
  ok("ui.drain-preview-real-impact-and-strict-pins",
    preview.current.includes("t09-fill1") && preview.current.includes("t09-fill2") && preview.strict.includes("t09-pin-a")
    && preview.strict.includes("不可迁移") && preview.confirmLabel === "确认排空" && preview.text.includes("不强制迁移"),
    JSON.stringify(preview).slice(0, 1000));
  await shot("03-admin-drain-confirm-light-1440.png");
  await keyPress(mA, page, "Escape");
  await page.getByTestId("node-maintenance-dialog").waitFor({ state: "hidden" });
  ok("ui.drain-escape-cancels-without-write", nodeState("worker-a")?.maintenance?.state === "active" && nodeState("worker-a")?.draining === false, JSON.stringify(nodeState("worker-a")?.maintenance));
  await tap(mA, page.getByTestId("maintenance-drain"));
  await page.getByTestId("node-maintenance-confirm").waitFor({ state: "visible" });
  const drainStart = Date.now();
  await tap(mA, page.getByTestId("node-maintenance-confirm"));
  await page.getByTestId("node-maintenance-result").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("node-maintenance-draining").waitFor({ state: "visible" });
  mA.time("drain-confirm-submit-ms", Date.now() - drainStart);
  const drained = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    result: document.querySelector('[data-testid="node-maintenance-result"]')?.innerText.replace(/\s+/g, " ") || "",
    history: [...document.querySelectorAll('[data-testid^="node-maintenance-history-"]')].map((el) => el.innerText.replace(/\s+/g, " ")),
  }));
  const nodeA = nodeState("worker-a");
  ok("ui.drain-confirm-result-and-history",
    drained.state?.includes("排空中") && drained.result.includes("排空已生效") && drained.result.includes("admin")
    && nodeA?.maintenance?.state === "draining" && nodeA?.draining === true && nodeA?.maintenance?.confirmed === true
    && /^op_[0-9a-f]{32}$/.test(nodeA?.maintenance?.operationId || "") && drained.history.length >= 1,
    JSON.stringify({ drained, maint: nodeA?.maintenance }).slice(0, 900));
  ok("backend.drain-no-new-dispatch-to-worker-a",
    jobState("t09-fill1")?.state === "Running" && jobState("t09-fill2")?.state === "Running" && jobState("t09-pin-a")?.state === "Pending",
    JSON.stringify({ fill1: jobState("t09-fill1")?.state, fill2: jobState("t09-fill2")?.state, pin: jobState("t09-pin-a")?.state, pinReason: jobState("t09-pin-a")?.reason }));

  // Free one slot, then resume from the UI and confirm the strict pin returns.
  const fill1Run = jobState("t09-fill1")?.run_id;
  assert.ok(fill1Run, "t09-fill1 run id");
  const canceledFill = runFlowra(["--config", coordinatorConfig, "runs", "cancel", "--run-id", fill1Run, "--request-id", "t09-cancel-fill1", "--json"]).body;
  assert.ok(canceledFill?.ok, `cancel t09-fill1 failed: ${JSON.stringify(canceledFill)}`);
  await waitFor(() => nodeState("worker-a")?.capacity?.free?.slots === 1, "worker-a frees one slot", 15000, 150);
  await tap(mA, page.getByTestId("maintenance-resume"));
  await page.getByTestId("node-maintenance-dialog").waitFor({ state: "visible" });
  const resumePreview = await page.evaluate(() => document.querySelector('[data-testid="node-maintenance-preview"]')?.innerText.replace(/\s+/g, " ") || "");
  ok("ui.resume-preview-shows-pinned-jobs", resumePreview.includes("t09-pin-a") && resumePreview.includes("不强制迁移"), JSON.stringify(resumePreview.slice(0, 500)));
  await page.getByTestId("node-maintenance-confirm").waitFor({ state: "visible" });
  const resumeStart = Date.now();
  await tap(mA, page.getByTestId("node-maintenance-confirm"));
  await page.getByTestId("node-maintenance-result").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("node-maintenance-active").waitFor({ state: "visible" });
  mA.time("resume-confirm-submit-ms", Date.now() - resumeStart);
  await waitFor(() => ["Reserving", "Starting", "Running"].includes(jobState("t09-pin-a")?.state || "") && jobState("t09-pin-a")?.assignments?.[0]?.worker === "worker-a", "strict pin resumes on worker-a", 15000, 150);
  const resumed = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    result: document.querySelector('[data-testid="node-maintenance-result"]')?.innerText.replace(/\s+/g, " ") || "",
    history: [...document.querySelectorAll('[data-testid^="node-maintenance-history-"]')].map((el) => el.innerText.replace(/\s+/g, " ")),
  }));
  ok("ui.resume-result-history-and-original-placement",
    resumed.state?.includes("正常") && resumed.result.includes("恢复调度已生效") && resumed.history.length >= 2
    && jobState("t09-pin-a")?.assignments?.[0]?.worker === "worker-a" && nodeState("worker-a")?.maintenance?.state === "active",
    JSON.stringify({ resumed, pin: { state: jobState("t09-pin-a")?.state, worker: jobState("t09-pin-a")?.assignments?.[0]?.worker } }).slice(0, 800));

  /* ------------------------------------------------------------------ */
  /* Path B: developer — designer edits/diagnoses/previews, publisher   */
  /* permission is checked; admin publishes the same draft after confirm. */
  /* ------------------------------------------------------------------ */
  const mB = new Meter("B-developer-canvas-preview-publish");
  const dPage = await designerCtx.newPage(); dPage.setDefaultTimeout(20000); track(dPage);
  const previewRequests = [];
  dPage.on("request", (request) => {
    if (request.method() !== "POST" || !request.url().endsWith("/api/v1/jobs/preview")) return;
    let parsed = null; try { parsed = JSON.parse(request.postData() || "null"); } catch { parsed = null; }
    previewRequests.push({ plugin: parsed?.plugin ? `${parsed.plugin.id}@${parsed.plugin.version}` : null, operation: parsed?.operation || null });
  });
  const readDraft = async (target, id) => (await api(target, "GET", `/api/v1/drafts/${encodeURIComponent(id)}`, undefined, 200)).body.result.resource;
  const designerDraft = await timed(mB, "builder-new-draft-ms", async () => {
    await dPage.goto("/#/builder");
    await dPage.getByTestId("new-draft").waitFor({ state: "visible", timeout: 20000 });
    await dPage.getByTestId("new-draft").click(); mB.tap();
    await dPage.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
    return dPage.evaluate(() => location.hash.match(/draft=([^&]+)/)?.[1] || null);
  });
  draftId = designerDraft.value; assert.ok(draftId, "draft id missing after new-draft");
  const catalogLoadStart = Date.now();
  await dPage.getByTestId("catalog-search").waitFor({ state: "visible", timeout: 20000 });
  mB.time("catalog-ready-ms", Date.now() - catalogLoadStart);
  await fillField(mB, dPage, dPage.getByTestId("catalog-search"), "catalog-search", "合成");
  await dPage.getByTestId(`plugin-card-${SYNTHETIC}`).waitFor({ state: "visible", timeout: 15000 });
  await tap(mB, dPage.getByTestId(`add-node-${SYNTHETIC}`));
  await dPage.locator("[data-canvas-node]").first().waitFor({ state: "visible" });
  const draft1 = await waitFor(async () => { const value = await readDraft(dPage, draftId); return value.nodes.length === 1 ? value : null; }, "source node saved", 12000, 140);
  srcNode = draft1.nodes[0].id;
  await fillField(mB, dPage, dPage.getByTestId("catalog-search"), "catalog-search", "");
  await tap(mB, dPage.getByTestId("catalog-stage-transform"));
  await dPage.getByTestId(`plugin-card-${NORMALIZE}`).waitFor({ state: "visible", timeout: 15000 });
  await dPage.getByTestId(`add-node-${NORMALIZE}`).focus();
  await keyPress(mB, dPage, "Enter", "tab/enter:add-normalize");
  await dPage.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  const draft2 = await waitFor(async () => { const value = await readDraft(dPage, draftId); return value.nodes.length === 2 ? value : null; }, "normalize node saved", 12000, 140);
  normNode = draft2.nodes.find((node) => node.plugin.id === NORMALIZE_ID)?.id;
  assert.ok(normNode, "normalize node id missing");
  await tap(mB, dPage.getByTestId("catalog-stage-all"));
  // Keyboard-only connection through the ports.
  await dPage.getByTestId(`port-out-${srcNode}`).focus();
  await keyPress(mB, dPage, "Enter", "tab/enter:port-out");
  await dPage.waitForFunction(() => (document.querySelector("#canvas-connect-status")?.textContent || "").includes("连线模式"));
  await dPage.getByTestId(`port-in-${normNode}`).focus();
  await keyPress(mB, dPage, "Enter", "tab/enter:port-in");
  await dPage.locator(`[data-testid="edge-${srcNode}-${normNode}"]`).waitFor({ state: "attached" });
  // Configure the source (task-level params) and the normalize node's field
  // mapping/output, i.e. the delivered current mapping-like edit surface.
  mB.tap(); await dPage.locator(`[data-canvas-node="${srcNode}"]`).click({ position: { x: 92, y: 22 } });
  await dPage.getByTestId("node-io").waitFor({ state: "visible" });
  await fillField(mB, dPage, dPage.getByTestId("field-prefix"), "field-prefix", "T09");
  await selectField(mB, dPage.getByTestId("source-operation"), "read");
  mB.tap(); await dPage.locator(`[data-canvas-node="${normNode}"]`).click({ position: { x: 92, y: 22 } });
  await dPage.getByTestId("field-column").waitFor({ state: "visible" });
  await selectField(mB, dPage.getByTestId("field-column"), "name");
  await fillField(mB, dPage, dPage.getByTestId("field-output"), "field-output", "t09_clean");
  // Diagnostics: clear a required output, see the real issue, fix it, clean.
  await fillField(mB, dPage, dPage.getByTestId("field-output"), "field-output", "");
  await dPage.waitForFunction(() => {
    const summary = document.querySelector('[data-testid="diagnostics-summary"]')?.textContent || "";
    return !summary.includes("未发现阻断问题") && (summary.length > 0 || document.querySelectorAll('[data-testid^="diagnostic-issue-"]').length > 0);
  }, null, { timeout: 12000 });
  const diagnosticIssue = await dPage.evaluate(() => ({
    summary: document.querySelector('[data-testid="diagnostics-summary"]')?.textContent || "",
    issues: [...document.querySelectorAll('[data-testid^="diagnostic-issue-"]')].map((el) => ({ code: el.dataset.code, text: el.innerText.replace(/\s+/g, " ").slice(0, 160) })),
  }));
  ok("ui.builder-diagnostic-real-and-located", diagnosticIssue.issues.length >= 1 || diagnosticIssue.summary.length > 0, JSON.stringify(diagnosticIssue).slice(0, 500));
  await fillField(mB, dPage, dPage.getByTestId("field-output"), "field-output", "t09_clean");
  await dPage.waitForFunction(() => (document.querySelector('[data-testid="diagnostics-summary"]')?.textContent || "").includes("未发现阻断问题"), null, { timeout: 12000 });
  await tap(mB, dPage.getByTestId("save-draft"));
  await dPage.waitForFunction(() => (document.querySelector("#save-state")?.textContent || "").includes("已保存"), null, { timeout: 12000 });
  const savedDraft = await waitFor(async () => { const value = await readDraft(dPage, draftId); return value.nodes.length === 2 && value.edges.length === 1 && value.nodes.find((node) => node.id === normNode)?.config?.output === "t09_clean" ? value : null; }, "draft saved with edge and output mapping", 12000, 160);
  ok("ui.designer-edited-and-saved-mapping-like-output",
    savedDraft.nodes.find((node) => node.id === srcNode)?.config?.prefix === "T09" && savedDraft.nodes.find((node) => node.id === normNode)?.config?.column === "name"
    && savedDraft.nodes.find((node) => node.id === normNode)?.config?.output === "t09_clean",
    JSON.stringify({ prefix: savedDraft.nodes.find((node) => node.id === srcNode)?.config?.prefix, norm: savedDraft.nodes.find((node) => node.id === normNode)?.config }).slice(0, 400));
  // Real Worker preview; the sink does not exist in this graph, so no write path.
  const previewBefore = previewRequests.length;
  const previewStart = Date.now();
  await tap(mB, dPage.getByTestId("workflow-preview-run"));
  await dPage.waitForFunction(() => (document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "").includes("已完成"), null, { timeout: 60000 });
  mB.time("workflow-preview-ms", Date.now() - previewStart);
  await dPage.getByTestId("workflow-preview-card").waitFor({ state: "visible" });
  await dPage.getByTestId("workflow-preview-card").scrollIntoViewIfNeeded();
  const previewFacts = await dPage.evaluate(() => ({
    status: document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "",
    text: document.querySelector('[data-testid="workflow-preview-card"]')?.innerText.replace(/\s+/g, " ").slice(0, 900),
    workers: [...document.querySelectorAll('[data-testid="workflow-preview-card"] [data-testid^="workflow-step-"]')].map((el) => el.innerText.replace(/\s+/g, " ").slice(0, 240)),
    svgUses: [...document.querySelectorAll("#view svg use")].map((use) => use.getAttribute("href")),
    images: document.querySelectorAll("#view img").length,
  }));
  const previewRun = previewRequests.slice(previewBefore);
  ok("ui.preview-runs-on-real-worker-and-shows-steps",
    previewFacts.status.includes("已完成") && previewFacts.text.includes("Worker") && /worker-(a|b)/.test(previewFacts.text)
    && previewRun.length === 2 && previewRun.some((entry) => entry.plugin === SYNTHETIC && entry.operation === "read") && previewRun.some((entry) => entry.plugin === NORMALIZE && entry.operation === "transform")
    && previewRun.every((entry) => !["apply", "snapshot"].includes(entry.operation)),
    JSON.stringify({ previewFacts: previewFacts.text.slice(0, 500), previewRun }));
  await shot("04-designer-canvas-preview-light-1440.png", { target: dPage, keepScroll: true });
  // Designer cannot publish: explicit disabled control + title + API 403.
  const designerPublish = await dPage.evaluate(() => ({ disabled: document.querySelector('[data-testid="publish-plan-button"]')?.disabled, title: document.querySelector('[data-testid="publish-plan-button"]')?.title || "" }));
  const designerPublishApi = await api(dPage, "POST", "/api/v1/plans/publish", { draftId, requestId: "t09-designer-publish" }, 403);
  const plansAfterDesigner = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  ok("permission.designer-can-edit-diagnose-preview-not-publish",
    designerPublish.disabled === true && designerPublish.title.includes("管理员") && designerPublishApi.status === 403 && plansAfterDesigner.length === 0,
    JSON.stringify({ designerPublish, api: designerPublishApi.status, plans: plansAfterDesigner.length }));
  issue("T09-F2", "计划发布权限", "设计者(designer)可编辑/诊断/预览但不可发布计划，T09 要求的“开发者发布”需管理员接力",
    { reproduction: "designer 打开自己编辑的草稿，发布计划按钮禁用且 title 提示需管理员；POST /api/v1/plans/publish 返回 403 permission_denied。", impact: "T09 开发者路径在“发布”一步需要身份切换（管理员），不能算开发者独立完成发布。", expected: "按角色模型决定是否允许 designer 发布；若允许，需服务端/页面同步与 T07/T14/T15 权限断言更新。", disposition: "转后续卡 T15/T18（角色与页面授权；不计入 T09 通过）；当前行为与 T07 已验收断言一致，本卡不改权限语义", evidence: "report.json paths.B-developer-canvas-preview-publish、permission.designer-can-edit-diagnose-preview-not-publish", status: "open-future" });
  // Handoff to admin for the publish step (explicitly counted as a handoff).
  mB.handoff("发布需管理员：designer -> admin");
  await page.goto(`${base}/#/builder?draft=${encodeURIComponent(draftId)}`);
  await page.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2 && (document.querySelector('[data-testid="diagnostics-summary"]')?.textContent || "").includes("未发现阻断问题"), null, { timeout: 15000 });
  await tap(mB, page.getByTestId("publish-plan-button"));
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "visible", timeout: 15000 });
  const publishDialog = await page.evaluate(() => ({
    text: (document.querySelector('[data-testid="publish-confirm-dialog"]')?.innerText || "").replace(/\s+/g, " "),
    preflight: document.querySelector('[data-testid="publish-preflight"]')?.innerText.replace(/\s+/g, " ") || "",
    impact: document.querySelector('[data-testid="publish-impact"]')?.innerText.replace(/\s+/g, " ") || "",
    focusedInside: Boolean(document.querySelector('[data-testid="publish-confirm-dialog"]')?.contains(document.activeElement)),
  }));
  ok("publish.confirm-shows-pins-and-impact",
    publishDialog.preflight.includes("固定插件版本") && publishDialog.preflight.includes(NORMALIZE) && publishDialog.preflight.includes(SYNTHETIC)
    && publishDialog.impact.includes("不写目标") && publishDialog.focusedInside,
    JSON.stringify(publishDialog).slice(0, 1100));
  await shot("05-admin-publish-confirm-light-1440.png");
  await keyPress(mB, page, "Escape");
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "detached" });
  await page.waitForFunction(() => document.activeElement?.dataset?.testid === "publish-plan-button");
  const plansAfterCancel = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  ok("publish.escape-cancels-and-returns-focus", plansAfterCancel.length === 0, JSON.stringify(plansAfterCancel.length));
  const publishStart = Date.now();
  await tap(mB, page.getByTestId("publish-plan-button"));
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "visible", timeout: 15000 });
  await tap(mB, page.getByTestId("publish-confirm"));
  await page.getByTestId("publish-result").waitFor({ state: "visible", timeout: 20000 });
  mB.time("publish-confirm-submit-ms", Date.now() - publishStart);
  const publishText = await page.getByTestId("publish-result").innerText();
  const plans = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  const published = plans[0];
  ok("publish.creates-immutable-v1-after-confirm",
    plans.length === 1 && published.version === 1 && published.planId === `${draftId}@1` && /^[0-9a-f]{64}$/.test(published.digest)
    && published.nodeCount === 2 && publishText.includes(`${draftId}@1`) && publishText.includes("不可变版本"),
    JSON.stringify({ plans, publishText: publishText.slice(0, 200) }).slice(0, 800));
  await page.reload();
  await page.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  ok("ui.builder-deep-link-refresh-restores-draft", page.url().includes(`draft=${draftId}`) && (await page.getByTestId("published-plans").isVisible()), page.url().slice(0, 220));

  /* ------------------------------------------------------------------ */
  /* Path C: on-call — slow-node alert chain and failed-sync recovery.  */
  /* ------------------------------------------------------------------ */
  // Free worker-a slots so the sync retry can be scheduled; then inject a
  // bounded slow discover job on worker-b as the real slow-node source.
  for (const id of ["t09-fill2", "t09-pin-a"]) {
    const state = jobState(id);
    if (state?.run_id && ["Reserving", "Starting", "Running", "Pending"].includes(state.state || "")) {
      runFlowra(["--config", coordinatorConfig, "runs", "cancel", "--run-id", state.run_id, "--request-id", `t09-free-${id}`, "--json"]);
    }
  }
  await waitFor(() => (nodeState("worker-a")?.capacity?.free?.slots || 0) >= 2, "worker-a has two free slots for retry", 15000, 150);
  const slowSubmit = cliInvoke("jobs.submit", "t09-slow-submit", {
    jobId: "t09-slowjob", units: 1, capability: "plugin", plugin: { id: installed.source.id, version: installed.source.version },
    operation: "discover", input: {}, config: { rows: 4, prefix: "row", behavior: "normal", fail_tables: "", state_dir: stateDir, table: "orders", cdc: "", follow_seconds: 0, slow_discover_ms: 58000 },
    placement: { mode: "required", workerIds: ["worker-b"] },
  });
  assert.ok(slowSubmit?.ok, `slow job submit failed: ${JSON.stringify(slowSubmit)}`);
  await waitFor(() => jobState("t09-slowjob")?.state === "Running", "slow fixture job running on worker-b", 20000, 150);
  note("Slow-node signal uses the T05 test-only native fixture's slow_discover_ms=58000 (bounded test delay, not a production connector).");
  await sleep(9300);
  ok("backend.slow-job-still-running-at-alert-time", jobState("t09-slowjob")?.state === "Running", jobState("t09-slowjob")?.state);

  const mC = new Meter("C-on-call-alerts-recovery");
  range = nowRange();
  const oPage = await operatorCtx.newPage(); oPage.setDefaultTimeout(20000); track(oPage);
  const homeStart = Date.now();
  await oPage.goto(`/#/home?from=${range.from}&to=${range.to}`);
  await oPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  await oPage.getByTestId("home-alerts-panel").waitFor({ state: "visible" });
  mC.time("home-load-ms", Date.now() - homeStart);
  const opHome = await oPage.evaluate(() => ({
    text: document.querySelector("#view")?.innerText.replace(/\s+/g, " "),
    url: location.hash,
    alerts: [...document.querySelectorAll('[data-testid="home-alert-list"] > article')].map((el) => ({ testId: el.dataset.testid, text: el.innerText.replace(/\s+/g, " ") })),
    stats: [...document.querySelectorAll('[data-testid="home-stats"] .home-stat')].map((el) => ({ testId: el.dataset.testid, value: el.querySelector(".home-stat-value")?.textContent })),
    alertsRead: Boolean(document.querySelector('[data-testid="home-alerts-panel"]')),
    eventsUnavailable: document.querySelector("#view")?.innerText.includes("当前身份无权读取审计事件") || false,
  }));
  ok("oncall.home-real-derived-alerts-and-time-range",
    opHome.alerts.some((row) => row.testId.includes("node_slow~node~worker-b") && row.text.includes("慢节点/高负载"))
    && opHome.alerts.some((row) => row.testId.includes("pending_output~sync~t09fail") && row.text.includes("输出待确认"))
    && opHome.alerts.some((row) => row.testId.includes("sync_failed~sync~t09fail"))
    && opHome.url.includes(`from=${range.from}`) && opHome.url.includes(`to=${range.to}`) && opHome.stats.length === 4,
    JSON.stringify(opHome.alerts.map((row) => row.testId)).slice(0, 700));
  await shot("06-operator-home-alerts-light-1440.png", { target: oPage });

  // Home -> slow alert -> node -> task -> job diagnosis -> back chain with range.
  await tap(mC, oPage.locator('[data-testid="alert-open-node_slow-worker-b"]'));
  await oPage.getByTestId("alert-detail").waitFor({ state: "visible" });
  const alertDetail = await oPage.evaluate(() => ({
    title: document.querySelector('[data-testid="alert-detail-title"]')?.textContent,
    evidence: document.querySelector('[data-testid="alert-evidence"]')?.textContent || "",
    url: location.hash,
  }));
  ok("oncall.alert-detail-real-evidence-and-range",
    alertDetail.title?.includes("慢节点/高负载") && alertDetail.evidence.includes("runningJobMs") && alertDetail.evidence.includes("t09-slowjob")
    && decodeURIComponent(alertDetail.url).includes("id=node_slow~node~worker-b") && alertDetail.url.includes(`from=${range.from}`) && alertDetail.url.includes(`to=${range.to}`),
    JSON.stringify(alertDetail).slice(0, 500));
  await tap(mC, oPage.getByTestId("alert-detail-object"));
  await oPage.getByTestId("node-title").waitFor({ state: "visible", timeout: 20000 });
  await tap(mC, oPage.getByTestId("node-tab-tasks"));
  await oPage.getByTestId("node-task-t09-slowjob").waitFor({ state: "visible", timeout: 15000 });
  await tap(mC, oPage.getByTestId("job-detail-link-t09-slowjob"));
  await oPage.getByTestId("job-detail").waitFor({ state: "visible", timeout: 20000 });
  const jobFacts = await oPage.evaluate(() => ({
    title: document.querySelector('[data-testid="job-title"]')?.textContent,
    text: document.querySelector('[data-testid="job-detail"]')?.innerText.replace(/\s+/g, " ").slice(0, 700),
    url: location.hash,
    diagnostics: document.querySelectorAll('[data-testid^="job-node-"]').length,
  }));
  ok("oncall.node-task-to-job-diagnosis-with-back",
    jobFacts.title === "t09-slowjob" && jobFacts.diagnostics >= 1 && (jobFacts.text.includes("延迟") || jobFacts.text.includes("拓扑") || jobFacts.text.includes("时间线"))
    && decodeURIComponent(jobFacts.url).includes("back=#/node?id=worker-b"),
    JSON.stringify({ title: jobFacts.title, diagnostics: jobFacts.diagnostics, url: jobFacts.url.slice(0, 240) }));
  await tap(mC, oPage.getByTestId("job-back")); mC.back();
  await oPage.getByTestId("node-task-t09-slowjob").waitFor({ state: "visible" });
  await tap(mC, oPage.getByTestId("node-back")); mC.back();
  await oPage.getByTestId("alert-detail").waitFor({ state: "visible" });
  ok("oncall.chain-back-restores-alert-detail-range",
    decodeURIComponent(oPage.url()).includes("id=node_slow~node~worker-b") && oPage.url().includes(`from=${range.from}`) && oPage.url().includes(`to=${range.to}`),
    oPage.url());
  await tap(mC, oPage.getByTestId("alert-detail-return")); mC.back();
  await oPage.waitForFunction(() => !location.hash.includes("id=") && location.hash.includes("from=") && !document.querySelector('[data-testid="alert-detail"]'));
  await oPage.getByTestId("alerts-list").waitFor({ state: "visible" });
  ok("oncall.alert-detail-return-keeps-range", oPage.url().includes(`from=${range.from}`) && oPage.url().includes(`to=${range.to}`), oPage.url());

  // Home -> failed sync alert -> sync detail -> failed job -> confirm retry -> recovered.
  await oPage.goto(`/#/home?from=${range.from}&to=${range.to}`);
  await oPage.getByTestId("home-alerts-panel").waitFor({ state: "visible", timeout: 20000 });
  await tap(mC, oPage.locator('[data-testid="alert-open-sync_failed-t09fail"]'));
  await oPage.getByTestId("alert-detail").waitFor({ state: "visible" });
  const failAlert = await oPage.evaluate(() => ({ title: document.querySelector('[data-testid="alert-detail-title"]')?.textContent, evidence: document.querySelector('[data-testid="alert-evidence"]')?.textContent || "" }));
  ok("oncall.sync-failed-alert-detail", failAlert.title?.includes("同步失败") && (failAlert.evidence.includes("t09fail") || failAlert.evidence.includes("fixture_target_apply_failed")), JSON.stringify(failAlert).slice(0, 400));
  await tap(mC, oPage.getByTestId("alert-detail-object"));
  await oPage.getByTestId("sync-diagnostics").waitFor({ state: "visible", timeout: 20000 });
  const failedSyncUi = await oPage.evaluate(() => ({
    status: document.querySelector('[data-testid="sync-status"]')?.textContent,
    pending: Boolean(document.querySelector('[data-testid="sync-pending-output"]')),
    diagnostics: document.querySelector('[data-testid="sync-diagnostics"]')?.innerText.replace(/\s+/g, " ").slice(0, 500),
    failureLink: Boolean(document.querySelector('[data-testid="sync-failure-job-link"]')),
    url: location.hash,
  }));
  ok("oncall.sync-detail-localizes-failure-and-recovery-entry",
    failedSyncUi.status?.includes("失败") && failedSyncUi.pending && failedSyncUi.failureLink
    && (failedSyncUi.diagnostics.includes("fixture_target_apply_failed") || failedSyncUi.diagnostics.includes("重试")) && failedSyncUi.url.includes("syncId=t09fail"),
    JSON.stringify(failedSyncUi).slice(0, 800));
  await tap(mC, oPage.getByTestId("sync-failure-job-link"));
  await oPage.getByTestId("job-detail").waitFor({ state: "visible", timeout: 20000 });
  await tap(mC, oPage.getByTestId("job-action-resume"));
  await oPage.getByTestId("job-action-dialog").waitFor({ state: "visible" });
  await tap(mC, oPage.getByTestId("job-action-confirm"));
  const retryStart = Date.now();
  await oPage.waitForFunction(() => !document.querySelector('[data-testid="job-pending-badge"]') && !document.querySelector('[data-testid="job-action-submitting"]'), null, { timeout: 30000 });
  await waitFor(() => {
    const record = syncState(SYNC);
    return record && record.progress?.checkpoint?.pendingOutput === false && record.status !== "failed" && record.progress?.applied?.seq >= 1;
  }, "sync recovers after confirmed pending-output retry", 30000, 250);
  mC.time("pending-output-retry-ms", Date.now() - retryStart);
  const recoveredSync = syncState(SYNC);
  ok("oncall.confirmed-retry-recovers-sync",
    recoveredSync.progress?.checkpoint?.pendingOutput === false && recoveredSync.status !== "failed" && recoveredSync.progress?.applied?.seq >= 1,
    JSON.stringify({ status: recoveredSync.status, applied: recoveredSync.progress?.applied?.seq, pending: recoveredSync.progress?.checkpoint?.pendingOutput }));
  await tap(mC, oPage.getByTestId("job-back")); mC.back();
  await oPage.getByTestId("sync-diagnostics").waitFor({ state: "visible", timeout: 15000 });
  await oPage.waitForFunction(() => !document.querySelector('[data-testid="sync-pending-output"]'), null, { timeout: 15000 }).catch(() => {});
  const syncedUi = await oPage.evaluate(() => ({
    status: document.querySelector('[data-testid="sync-status"]')?.textContent,
    pending: Boolean(document.querySelector('[data-testid="sync-pending-output"]')),
    url: location.hash,
  }));
  ok("oncall.sync-ui-reflects-recovery-after-back", syncedUi.pending === false && syncedUi.url.includes("syncId=t09fail"), JSON.stringify(syncedUi));
  await shot("07-operator-sync-recovered-light-1440.png", { target: oPage });
  // Operator cannot read audit events (accepted T08 role boundary, recorded as
  // a product gap for on-call "alert -> event" tracing; future T17/T18).
  await oPage.goto(`/#/events?from=${range.from}&to=${range.to}`);
  await oPage.getByTestId("events-error").waitFor({ state: "visible", timeout: 15000 });
  const operatorEvents = await oPage.evaluate(() => document.querySelector('[data-testid="events-error"]')?.innerText.replace(/\s+/g, " ") || "");
  ok("operator.events-denied-per-delivered-role-model", operatorEvents.includes("无权读取审计事件") && operatorEvents.includes("operator"), operatorEvents.slice(0, 300));
  issue("T09-F3", "值班员告警→事件链路", "值班员(operator)可看首页/告警但不能读取审计事件，无法从告警追到事件检索",
    { reproduction: "operator 打开 #/events 显示“无权读取审计事件 · 当前身份：operator”；首页同步提示当前身份无权读取审计事件。", impact: "T08 已验收的角色矩阵将 events.search 排除在 operator 之外，T09 的“值班员从首页告警/事件追到…”中“事件”一段只能由 admin 完成；告警→对象→Worker/作业/同步链路 operator 可完成。", expected: "由 T17/T18 明确值班员审计可见范围（或专门的只读事件视图）并同步服务端/页面断言。", disposition: "转后续卡 T17/T18（审计中心/访问控制；不计入 T09 通过）；本卡不改 T08 权限语义", evidence: "report.json operator.events-denied-per-delivered-role-model、T08 既有断言", status: "open-future" });

  // Admin: event search with person/object/outcome/request/time, detail refresh,
  // object drill-down and back preserving filters + time range.
  const eventsStart = Date.now();
  await page.goto(`${base}/#/events?from=${range.from}&to=${range.to}`);
  await page.getByTestId("events-table").waitFor({ state: "visible", timeout: 20000 });
  mA.time("events-load-ms", Date.now() - eventsStart);
  const initialEventsText = await page.getByTestId("events-table").innerText();
  ok("events.dry-run-outcome-label-not-duplicated", !initialEventsText.includes("预检预检"), initialEventsText.slice(0, 300));
  await fillField(mA, page, page.getByTestId("events-filter-operation"), "events-operation", "nodes.drain");
  await selectField(mA, page.getByTestId("events-filter-outcome"), "ok");
  await selectField(mA, page.getByTestId("events-filter-resource-type"), "node");
  await fillField(mA, page, page.getByTestId("events-filter-resource-id"), "events-resource", "worker-a");
  await tap(mA, page.getByTestId("events-filter-apply"));
  await page.waitForFunction(() => location.hash.includes("operation=nodes.drain") && location.hash.includes("resourceId=worker-a") && document.querySelectorAll('[data-testid="events-table"] tbody tr').length >= 1, null, { timeout: 15000 });
  const eventRows = await page.evaluate(() => ({
    url: location.hash,
    rows: [...document.querySelectorAll('[data-testid="events-table"] tbody tr')].map((row) => ({ testId: row.dataset.testid, text: row.innerText.replace(/\s+/g, " ") })),
    count: document.querySelector('[data-testid="events-count"]')?.textContent || "",
  }));
  ok("events.filter-by-operation-object-and-range",
    eventRows.url.includes("operation=nodes.drain") && eventRows.url.includes("resourceType=node") && eventRows.url.includes("resourceId=worker-a")
    && eventRows.url.includes(`from=${range.from}`) && eventRows.url.includes(`to=${range.to}`)
    && eventRows.rows.length === 1 && eventRows.rows[0].text.includes("worker-a") && eventRows.rows[0].text.includes("成功"),
    JSON.stringify(eventRows).slice(0, 600));
  await shot("08-admin-events-filter-light-1440.png");
  const eventSeq = eventRows.rows[0].testId.replace("event-row-", "");
  await tap(mA, page.getByTestId(`event-open-${eventSeq}`));
  await page.getByTestId("event-detail").waitFor({ state: "visible", timeout: 15000 });
  const eventDetail = await page.evaluate(() => ({
    request: document.querySelector('[data-testid="event-detail-request"]')?.textContent,
    identity: document.querySelector('[data-testid="event-detail-identity"]')?.textContent,
    resource: document.querySelector('[data-testid="event-detail-resource"]')?.textContent,
    url: location.hash,
  }));
  ok("events.event-detail-fields-and-identity", eventDetail.identity === "admin" && eventDetail.resource === "node:worker-a" && Boolean(eventDetail.request), JSON.stringify(eventDetail).slice(0, 400));
  await page.reload();
  await page.getByTestId("event-detail").waitFor({ state: "visible", timeout: 15000 });
  ok("events.event-detail-deep-link-refresh",
    page.url().includes(`event=${eventSeq}`) && page.url().includes("operation=nodes.drain") && page.url().includes(`from=${range.from}`),
    page.url().slice(0, 260));
  await tap(mA, page.getByTestId("event-detail-object"));
  await page.getByTestId("node-title").waitFor({ state: "visible", timeout: 20000 });
  await tap(mA, page.getByTestId("node-back")); mA.back();
  await page.getByTestId("event-detail").waitFor({ state: "visible", timeout: 15000 });
  await page.waitForFunction(() => location.hash.includes("operation=nodes.drain") && location.hash.includes("resourceId=worker-a") && location.hash.includes("event="), null, { timeout: 12000 });
  ok("events.object-drilldown-back-keeps-filters-and-range",
    page.url().includes("identity=") === false && page.url().includes("operation=nodes.drain") && page.url().includes("resourceId=worker-a")
    && page.url().includes(`from=${range.from}`) && page.url().includes(`to=${range.to}`),
    page.url().slice(0, 300));
  await page.getByTestId("event-detail-clear").click();
  await page.waitForFunction(() => !location.hash.includes("event=") && !document.querySelector('[data-testid="event-detail"]'));
  ok("events.filter-kept-after-detail-clear", page.url().includes("operation=nodes.drain") && page.url().includes("resourceId=worker-a"), page.url().slice(0, 250));

  /* ------------------------------------------------------------------ */
  /* Path D: restricted roles, other-identity troubleshooting entry.    */
  /* ------------------------------------------------------------------ */
  const vPage = await viewerCtx.newPage(); vPage.setDefaultTimeout(20000); track(vPage);
  await vPage.goto(`/#/home?from=${range.from}&to=${range.to}`);
  await vPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  await vPage.getByTestId("home-alerts-panel").waitFor({ state: "visible" });
  const viewerHome = await vPage.evaluate(() => ({ stat: document.querySelector('[data-testid="home-stat-alerts"] .home-stat-value')?.textContent, text: document.querySelector("#view")?.innerText.replace(/\s+/g, " ") }));
  ok("viewer.home-and-alerts-readable", Number(viewerHome.stat) > 0 && viewerHome.text.includes("优先处理"), JSON.stringify({ stat: viewerHome.stat, hasPriority: viewerHome.text.includes("优先处理") }));
  await vPage.goto(`/#/node?id=worker-a&tab=maintenance`);
  await vPage.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  const viewerMaint = await vPage.evaluate(() => ({
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " ").slice(0, 400),
  }));
  const viewerWrite = await vPage.evaluate(async () => {
    const response = await fetch("/api/v1/nodes/worker-a/drain", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ requestId: "t09-viewer-drain", dryRun: true }) });
    return { status: response.status, body: await response.json() };
  });
  ok("viewer.maintenance-readonly-and-write-denied",
    viewerMaint.drainDisabled === true && viewerMaint.resumeDisabled === true && viewerMaint.text.includes("只读")
    && viewerWrite.status === 403 && viewerWrite.body?.error?.code === "permission_denied" && nodeState("worker-a")?.maintenance?.state === "active",
    JSON.stringify({ viewerMaint, viewerWrite }).slice(0, 700));
  await shot("viewer-readonly-maintenance-light-1440.png", { target: vPage, dir: extraDir });
  await vPage.goto(`/#/syncs`);
  await vPage.getByTestId("sync-list").waitFor({ state: "visible", timeout: 15000 });
  const viewerSyncs = await vPage.evaluate(() => ({
    cards: document.querySelectorAll("[data-sync-id]").length,
    newDisabled: document.querySelector('[data-testid="sync-new"]')?.disabled,
    newExists: Boolean(document.querySelector('[data-testid="sync-new"]')),
  }));
  ok("viewer.sync-list-readable-but-write-disabled", viewerSyncs.cards >= 2 && (viewerSyncs.newExists ? viewerSyncs.newDisabled === true : viewerSyncs.newDisabled === undefined), JSON.stringify(viewerSyncs));
  await vPage.goto(`/#/builder?draft=${encodeURIComponent(draftId)}`);
  await vPage.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await vPage.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  await vPage.waitForFunction(() => (document.querySelector('[data-testid="diagnostics-summary"]')?.textContent || "").includes("只读"), null, { timeout: 12000 });
  const viewerBuilder = await vPage.evaluate(() => ({
    saveDisabled: document.querySelector('[data-testid="save-draft"]')?.disabled,
    publishDisabled: document.querySelector('[data-testid="publish-plan-button"]')?.disabled,
    publishTitle: document.querySelector('[data-testid="publish-plan-button"]')?.title || "",
    nameDisabled: document.querySelector('[data-testid="draft-name"]')?.disabled,
    readonlyNote: document.querySelector('[data-testid="diagnostics-readonly"]')?.textContent || "",
    nodeCount: document.querySelectorAll("[data-canvas-node]").length,
  }));
  const viewerPublishApi = await api(vPage, "POST", "/api/v1/plans/publish", { draftId, requestId: "t09-viewer-publish" }, 403);
  ok("viewer.builder-readonly-and-publish-denied",
    viewerBuilder.saveDisabled === true && viewerBuilder.publishDisabled === true && viewerBuilder.nameDisabled === true
    && viewerBuilder.readonlyNote.includes("只读") && viewerBuilder.nodeCount === 2 && viewerPublishApi.status === 403,
    JSON.stringify(viewerBuilder).slice(0, 500));
  await vPage.close();

  // Operator can enter maintenance (delivered T08 role) while designer cannot.
  const opPage2 = await operatorCtx.newPage(); opPage2.setDefaultTimeout(20000); track(opPage2);
  await opPage2.goto(`/#/node?id=worker-a&tab=maintenance`);
  await opPage2.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  const opMaint = await opPage2.evaluate(() => ({
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " ").slice(0, 260),
  }));
  ok("operator.maintenance-entry-available", opMaint.drainDisabled === false && opMaint.resumeDisabled === true && opMaint.text.includes("管理员或运维"), JSON.stringify(opMaint).slice(0, 400));
  await opPage2.close();
  const designerNav = await dPage.evaluate(() => ({
    syncsHidden: (() => { const link = document.querySelector('[data-nav="syncs"]'); if (!link) return true; return link.hidden === true || link.offsetParent === null || getComputedStyle(link).display === "none"; })(),
    deniedNavVisible: Boolean(document.querySelector('[data-nav="connections"]')),
  }));
  ok("designer.sync-navigation-hidden-per-delivered-role", designerNav.syncsHidden === true, JSON.stringify(designerNav));

  /* ------------------------------------------------------------------ */
  /* UX audit: dead links, keyboard, accessible names, SVG, skeleton,   */
  /* offline/500 recovery, reduced motion, desktop matrix, expiry.      */
  /* ------------------------------------------------------------------ */
  const mU = new Meter("U-ux-audit");
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  // Dead-link scan over every delivered navigation entry.
  const navRoutes = [
    ["home", `#/home?from=${range.from}&to=${range.to}`, '[data-testid="home-head"]'],
    ["alerts", `#/alerts?from=${range.from}&to=${range.to}`, '[data-testid="alerts-list"]'],
    ["events", `#/events?from=${range.from}&to=${range.to}`, '[data-testid="events-table"]'],
    ["builder", "#/builder", '[data-testid="new-draft"]'],
    ["drafts", "#/drafts", '[data-testid="drafts-total"]'],
    ["syncs", "#/syncs", '[data-testid="sync-list"]'],
    ["queue", "#/queue", "#view h1"],
    ["nodes", "#/nodes", "#view h1"],
    ["connections", "#/connections", '[data-testid="connection-list"]'],
  ];
  const navAudit = [];
  for (const [nav, hash, marker] of navRoutes) {
    const t0 = Date.now();
    await page.goto(`${base}/${hash}`);
    let markerOk = true;
    try { await page.locator(marker).first().waitFor({ state: "visible", timeout: 20000 }); } catch { markerOk = false; }
    await sleep(150);
    const facts = await page.evaluate(() => ({
      notfound: Boolean(document.querySelector('[data-testid="not-found"]')),
      denied: Boolean(document.querySelector('[data-testid="permission-denied"]')),
      heading: (document.querySelector("#view h1")?.textContent || "").trim(),
      text: (document.querySelector("#view")?.innerText || "").replace(/\s+/g, " ").slice(0, 160),
    }));
    const entry = { nav, hash, ms: Date.now() - t0, markerOk, ...facts };
    navAudit.push(entry);
    ok(`ux.nav-${nav}-loads-without-dead-link`, markerOk && !facts.notfound && !facts.denied && facts.heading.length > 0 && facts.text.length > 0, JSON.stringify(entry).slice(0, 400));
  }
  mU.time("nav-audit-total-ms", navAudit.reduce((sum, item) => sum + item.ms, 0));
  report.navAudit = navAudit;
  ok("ux.no-dead-navigation-entry", navAudit.every((item) => item.markerOk && !item.notfound && !item.denied), JSON.stringify(navAudit.filter((item) => !item.markerOk || item.notfound || item.denied)));

  // Keyboard order: first Tab reaches the skip link, Enter moves focus to main.
  await page.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
  await page.reload();
  await page.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  const activeInfo = () => page.evaluate(() => {
    const el = document.activeElement;
    return { tag: el?.tagName || "", id: el?.id || "", testid: el?.dataset?.testid || "", nav: el?.dataset?.nav || "", name: (el?.getAttribute("aria-label") || el?.innerText || "").replace(/\s+/g, " ").trim().slice(0, 40) };
  });
  const keyOrder = [];
  mU.key("Tab#1"); await page.keyboard.press("Tab");
  keyOrder.push(await activeInfo());
  ok("keyboard.first-tab-reaches-skip-link", keyOrder[0]?.id === "skip-main" && keyOrder[0]?.name.length > 0, JSON.stringify(keyOrder[0]));
  for (let i = 0; i < 9; i += 1) {
    mU.key(`Tab#${i + 2}`);
    await page.keyboard.press("Tab");
    keyOrder.push(await activeInfo());
  }
  report.keyboardOrderHome = keyOrder;
  ok("keyboard.navigation-order-named",
    keyOrder.slice(1).some((item) => item.nav) && keyOrder.every((item) => item.name.length > 0),
    JSON.stringify(keyOrder).slice(0, 800));
  // Fresh load, first Tab to skip link, Enter moves focus to main content.
  await page.reload();
  await page.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  await page.keyboard.press("Tab");
  ok("keyboard.skip-link-focused-before-enter", (await activeInfo()).id === "skip-main", JSON.stringify(await activeInfo()));
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => document.activeElement?.id === "view", null, { timeout: 8000 });
  ok("keyboard.skip-link-enter-focuses-main", (await page.evaluate(() => document.activeElement?.id)) === "view", await page.evaluate(() => document.activeElement?.id));
  // Modal keyboard: account menu then Escape restores focus to the trigger.
  await page.locator("#session-account").focus();
  await page.keyboard.press("Enter");
  await page.getByTestId("session-menu").waitFor({ state: "visible" });
  await page.keyboard.press("Escape");
  await page.waitForFunction(() => document.activeElement?.dataset?.testid === "session-account");
  ok("keyboard.account-menu-escape-returns-focus", (await page.evaluate(() => document.activeElement?.dataset?.testid)) === "session-account", "focus back to account trigger");

  // Accessible names + local SVG icons on the main delivered pages.
  const a11yAudit = [];
  for (const [name, hash, marker] of [
    ["home", `#/home?from=${range.from}&to=${range.to}`, '[data-testid="home-head"]'],
    ["connections", "#/connections", '[data-testid="connection-list"]'],
    ["syncs", "#/syncs", '[data-testid="sync-list"]'],
    ["builder", `#/builder?draft=${encodeURIComponent(draftId)}`, "[data-canvas-node]"],
    ["events", `#/events?from=${range.from}&to=${range.to}`, '[data-testid="events-table"]'],
  ]) {
    await page.goto(`${base}/${hash}`);
    await page.locator(marker).first().waitFor({ state: "visible", timeout: 20000 });
    await sleep(200);
    const facts = await page.evaluate(() => {
      const visible = (el) => (el.checkVisibility ? el.checkVisibility({ checkVisibilityCSS: true }) : true)
        && el.getClientRects().length > 0 && getComputedStyle(el).visibility !== "hidden";
      const nameOf = (el) => {
        const labelledby = el.getAttribute("aria-labelledby");
        const labels = el.labels ? [...el.labels].map((label) => label.innerText || label.textContent || "").join(" ") : "";
        const byId = labelledby ? (document.getElementById(labelledby)?.textContent || "") : "";
        return (el.getAttribute("aria-label") || byId || labels || el.getAttribute("title") || el.innerText || el.getAttribute("placeholder") || "").trim();
      };
      const controls = [...document.querySelectorAll('#view button, #view a[href], #view input:not([type="hidden"]), #view select, #view textarea')].filter(visible);
      const unnamed = controls.filter((el) => !nameOf(el)).map((el) => `${el.tagName.toLowerCase()}[${el.getAttribute("data-testid") || el.className || el.getAttribute("type") || ""}]`);
      const iconButtons = [...document.querySelectorAll("#view button")].filter((el) => visible(el) && !(el.innerText || "").trim() && el.querySelector("svg"));
      const iconButtonsNamed = iconButtons.filter((el) => Boolean((el.getAttribute("aria-label") || el.getAttribute("title") || "").trim()));
      return {
        controls: controls.length, unnamed, iconButtons: iconButtons.length, iconButtonsNamed: iconButtonsNamed.length,
        svgUses: [...document.querySelectorAll("#view svg use")].map((use) => use.getAttribute("href")),
        images: document.querySelectorAll("#view img").length,
        letterAvatars: [...document.querySelectorAll("#view .letter-avatar, #view .avatar")].map((el) => el.textContent.trim()).filter(Boolean),
      };
    });
    a11yAudit.push({ page: name, ...facts });
    ok(`a11y.${name}-controls-have-accessible-names`, facts.unnamed.length === 0 && facts.controls > 0, JSON.stringify({ controls: facts.controls, unnamed: facts.unnamed }).slice(0, 500));
    ok(`icons.${name}-local-svg-no-character-or-image-icons`,
      facts.images === 0 && facts.letterAvatars.length === 0 && facts.svgUses.length > 0 && facts.svgUses.every((href) => (href || "").startsWith("#i-"))
      && facts.iconButtons === facts.iconButtonsNamed,
      JSON.stringify({ images: facts.images, letterAvatars: facts.letterAvatars, svg: facts.svgUses.length, iconButtons: facts.iconButtons, named: facts.iconButtonsNamed }).slice(0, 300));
  }
  report.a11yAudit = a11yAudit.map((item) => ({ page: item.page, controls: item.controls, unnamed: item.unnamed, iconButtons: item.iconButtons, images: item.images }));
  ok("a11y.all-pages-accessible-names", a11yAudit.every((item) => item.unnamed.length === 0), JSON.stringify(a11yAudit.filter((item) => item.unnamed.length)));

  // Real async skeleton on home (same-view before/after), failure retry, offline.
  const page2 = await adminCtx.newPage(); page2.setDefaultTimeout(20000); track(page2);
  let delayedWorkbench = 0;
  await page2.route("**/api/v1/workbench*", async (route) => { delayedWorkbench += 1; await sleep(4000); return route.continue(); });
  range = nowRange();
  await page2.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
  await page2.getByTestId("home-skeleton").waitFor({ state: "visible", timeout: 5000 });
  const skeletonFacts = await page2.evaluate(() => ({
    busy: document.querySelector('[data-testid="home-skeleton"]')?.getAttribute("aria-busy"),
    role: document.querySelector('[data-testid="home-skeleton"]')?.getAttribute("role"),
    srOnly: document.querySelector('[data-testid="home-skeleton"] .sr-only')?.textContent || "",
    decorative: document.querySelectorAll('[data-testid="home-skeleton"] [aria-hidden="true"]').length,
    stats: document.querySelectorAll('[data-testid="home-skeleton-stats"] .home-stat').length,
    firstStatHeight: document.querySelector('[data-testid="home-skeleton-stats"] .home-stat')?.getBoundingClientRect().height || 0,
    text: (document.querySelector('[data-testid="home-skeleton"]')?.innerText || "").replace(/\s+/g, " "),
  }));
  await shot("09-home-skeleton-light-1440.png", { target: page2, dir: extraDir });
  await page2.getByTestId("home-head").waitFor({ state: "visible", timeout: 15000 });
  await page2.getByTestId("home-stats").waitFor({ state: "visible" });
  const loadedFacts = await page2.evaluate(() => ({
    skeleton: Boolean(document.querySelector('[data-testid="home-skeleton"]')),
    stats: document.querySelectorAll('[data-testid="home-stats"] .home-stat').length,
    firstStatHeight: document.querySelector('[data-testid="home-stats"] .home-stat')?.getBoundingClientRect().height || 0,
    busy: document.querySelector('[aria-busy="true"]')?.getAttribute("data-testid") || null,
    svgUses: [...document.querySelectorAll("#view svg use")].map((use) => use.getAttribute("href")),
  }));
  await shot("10-home-loaded-light-1440.png", { target: page2, dir: extraDir });
  ok("skeleton.home-aria-hidden-geometry-and-same-view",
    skeletonFacts.busy === "true" && skeletonFacts.srOnly.includes("正在加载运维工作台")
    && skeletonFacts.decorative >= 6 && skeletonFacts.stats === 4 && loadedFacts.stats === 4 && !loadedFacts.skeleton && loadedFacts.busy === null
    && Math.abs(Number(skeletonFacts.firstStatHeight) - Number(loadedFacts.firstStatHeight)) <= 10 && delayedWorkbench >= 1,
    JSON.stringify({ skeletonFacts, loadedFacts }).slice(0, 700));
  await page2.unroute("**/api/v1/workbench*");
  // Background refresh (poll) preserves focus and scroll; only if a change is
  // observable quickly, add a strict pin probe and wait for it on home.
  await page2.evaluate(() => window.scrollTo(0, 260));
  await page2.getByTestId("home-refresh").focus();
  const beforePoll = await page2.evaluate(() => ({ focused: document.activeElement?.dataset?.testid || null, scrollY: window.scrollY }));
  const pollJob = cliInvoke("jobs.submit", "t09-poll-pin", { jobId: "t09-poll-pin", units: 5, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
  assert.ok(pollJob?.ok, `poll pin submit failed: ${JSON.stringify(pollJob)}`);
  await page2.waitForFunction(() => [...document.querySelectorAll('[data-testid^="home-pending-"]')].some((el) => el.dataset.testid === "home-pending-t09-poll-pin"), null, { timeout: 16000 });
  const afterPoll = await page2.evaluate(() => ({ focused: document.activeElement?.dataset?.testid || null, scrollY: window.scrollY }));
  ok("skeleton.background-refresh-preserves-focus-scroll",
    afterPoll.focused === "home-refresh" && Math.abs(afterPoll.scrollY - beforePoll.scrollY) <= 6,
    JSON.stringify({ beforePoll, afterPoll }));
  // Failure + retry: workbench 500 once, then recover by explicit retry.
  let workbenchFailOnce = true;
  await page2.route("**/api/v1/workbench*", async (route) => {
    if (workbenchFailOnce) { workbenchFailOnce = false; return route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "workbench_failed", kind: "failed", retryable: false, message: "injected_workbench_failure" } }) }); }
    return route.continue();
  });
  await page2.evaluate(() => { location.hash = `#/home?from=0&to=${Date.now()}`; });
  await page2.getByTestId("home-error").waitFor({ state: "visible", timeout: 12000 });
  await page2.unroute("**/api/v1/workbench*");
  await page2.getByRole("button", { name: "重试", exact: true }).click();
  await page2.getByTestId("home-stats").waitFor({ state: "visible", timeout: 15000 });
  ok("recovery.home-500-error-retry", (await page2.getByTestId("home-error").count()) === 0 && (await page2.getByTestId("home-stats").isVisible()), "retry recovered workbench");
  // Offline-like network failure on connections list, then retry recovers.
  let connectionAbortOnce = true;
  await page2.route("**/api/v1/connections*", async (route) => {
    if (connectionAbortOnce) { connectionAbortOnce = false; return route.abort("failed"); }
    return route.continue();
  });
  await page2.goto(`${base}/#/connections`);
  await page2.getByTestId("connections-error").waitFor({ state: "visible", timeout: 12000 });
  const offlineError = await page2.evaluate(() => document.querySelector('[data-testid="connections-error"]')?.innerText.replace(/\s+/g, " ") || "");
  await page2.unroute("**/api/v1/connections*");
  await page2.locator('[data-testid="connections-error"]').getByRole("button", { name: "重试", exact: true }).click();
  await page2.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  const retryOffline = await page2.evaluate(() => ({ cards: document.querySelectorAll('[data-testid^="connection-card-"]').length, error: Boolean(document.querySelector('[data-testid="connections-error"]')) }));
  ok("recovery.offline-connections-list-error-and-retry",
    offlineError.includes("重试") && offlineError.length > 0 && connectionAbortOnce === false && retryOffline.cards === 2 && retryOffline.error === false,
    JSON.stringify({ offlineError: offlineError.slice(0, 200), retryOffline }));
  await page2.close();

  // Reduced motion: skeleton animation and transitions are disabled.
  const reducedCtx = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const reducedPage = await reducedCtx.newPage(); reducedPage.setDefaultTimeout(20000); track(reducedPage);
  await loginAdmin(reducedPage);
  await reducedPage.route("**/api/v1/workbench*", async (route) => { await sleep(450); return route.continue(); });
  await reducedPage.goto(`/#/home?from=${range.from}&to=${range.to}`);
  await reducedPage.getByTestId("home-skeleton").waitFor({ state: "visible", timeout: 5000 });
  const motionFacts = await reducedPage.evaluate(() => {
    const block = document.querySelector('[data-testid="home-skeleton"] .skeleton-block');
    return { reduced: matchMedia("(prefers-reduced-motion: reduce)").matches, animation: block ? getComputedStyle(block).animationName : null, duration: block ? getComputedStyle(block).animationDuration : null };
  });
  await reducedPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 12000 });
  const transitionFacts = await reducedPage.evaluate(() => ({ transition: getComputedStyle(document.querySelector('[data-testid="home-stats"] .home-stat')).transitionDuration }));
  ok("reduced-motion.skeleton-and-transitions-disabled",
    motionFacts.reduced && (motionFacts.animation === "none" || motionFacts.animation === "") && ["0s", ""].includes(motionFacts.duration) && ["0s", ""].includes(transitionFacts.transition),
    JSON.stringify({ motionFacts, transitionFacts }));
  await reducedPage.close(); await reducedCtx.close();

  // Desktop matrix 1280/1366/1440/1920 light/dark, collapsed sidebar, other pages.
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  const overflowFor = async (target, label) => {
    const facts = await target.evaluate(() => ({ overflow: document.documentElement.scrollWidth > window.innerWidth + 1, width: window.innerWidth, scrollWidth: document.documentElement.scrollWidth, mode: document.documentElement.dataset.mode }));
    report.matrix.push({ label, ...facts });
    return facts;
  };
  await page.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
  await page.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  for (const mode of ["light", "dark"]) {
    await setMode(mode);
    for (const [width, height] of [[1280, 800], [1366, 768], [1440, 960], [1920, 1080]]) {
      await page.setViewportSize({ width, height });
      await sleep(130);
      const facts = await overflowFor(page, `home-${width}-${mode}`);
      ok(`matrix.home-${width}-${mode}`, !facts.overflow && (await page.getByTestId("home-stats").isVisible()), JSON.stringify(facts));
    }
  }
  await page.setViewportSize({ width: 1920, height: 1080 }); await setMode("dark"); await page.getByTestId("home-head").waitFor({ state: "visible" });
  await shot("11-home-dark-1920.png", { target: page, dir: extraDir });
  await page.setViewportSize({ width: 1440, height: 960 }); await setMode("light");
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const collapsedFacts = await overflowFor(page, "home-1440-collapsed-light");
  ok("matrix.collapsed-sidebar-no-overflow", !collapsedFacts.overflow, JSON.stringify(collapsedFacts));
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  for (const [label, hash, marker, checks] of [
    ["syncs", "#/syncs", '[data-testid="sync-list"]', [[1280, 800, "light"], [1366, 768, "dark"], [1920, 1080, "light"]]],
    ["connections", "#/connections", '[data-testid="connection-list"]', [[1280, 800, "dark"], [1440, 960, "light"], [1920, 1080, "light"]]],
    ["events", `#/events?from=${range.from}&to=${range.to}`, '[data-testid="events-table"]', [[1366, 768, "dark"], [1920, 1080, "light"]]],
    ["builder", `#/builder?draft=${encodeURIComponent(draftId)}`, "[data-canvas-node]", [[1280, 800, "dark"], [1440, 960, "light"], [1920, 1080, "light"]]],
  ]) {
    await page.goto(`${base}/${hash}`);
    await page.locator(marker).first().waitFor({ state: "visible", timeout: 20000 });
    for (const [width, height, mode] of checks) {
      await setMode(mode); await page.setViewportSize({ width, height }); await sleep(150);
      const facts = await overflowFor(page, `${label}-${width}-${mode}`);
      ok(`matrix.${label}-${width}-${mode}`, !facts.overflow, JSON.stringify(facts));
      if ((label === "builder" && width === 1280 && mode === "dark") || (label === "connections" && width === 1280 && mode === "dark")) {
        await shot(`${label}-${width}-${mode}.png`, { target: page, dir: extraDir });
      }
    }
  }
  await page.setViewportSize({ width: 1440, height: 960 }); await setMode("light");

  // Session expiry: server-side logout while a data list is open -> explicit
  // "登录已失效", old admin data cleared, account menu removed.
  const expiryCtx = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const expiryPage = await expiryCtx.newPage(); expiryPage.setDefaultTimeout(20000); track(expiryPage);
  await loginAdmin(expiryPage);
  await expiryPage.goto(`${base}/#/syncs`);
  await expiryPage.getByTestId("sync-list").waitFor({ state: "visible", timeout: 15000 });
  await expiryPage.waitForFunction(() => [...document.querySelectorAll("[data-sync-id]")].some((el) => el.innerText.includes("T09")), null, { timeout: 12000 });
  await expiryPage.request.post("/api/v1/auth/logout", { data: {} });
  await expiryPage.getByTestId("login-notice").waitFor({ state: "visible", timeout: 15000 });
  const expired = await expiryPage.evaluate(() => ({
    notice: document.querySelector('[data-testid="login-notice"]')?.innerText || "",
    body: document.querySelector("body")?.innerText || "",
    account: Boolean(document.querySelector('[data-testid="session-account"]')),
    menu: Boolean(document.querySelector('[data-testid="session-menu"]')),
  }));
  ok("expiry.session-logout-clears-data-and-explains",
    expired.notice.includes("登录已失效") && !expired.body.includes("T09 首次同步") && !expired.body.includes("T09 待确认同步") && !expired.account && !expired.menu,
    JSON.stringify({ notice: expired.notice, hasOldData: expired.body.includes("T09 首次同步"), account: expired.account, menu: expired.menu }));
  await expiryCtx.close();

  /* 18. Final invariants and report. */
  ok("page.errors-zero", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  const unexpectedConsole = report.consoleErrors.filter((text) => !expectExpectedConsole(text));
  ok("console.no-unexpected-errors", unexpectedConsole.length === 0, JSON.stringify(unexpectedConsole.slice(0, 10)));
  note(`Expected console errors retained: ${report.consoleErrors.length} (injected 500/offline/403/401 checks).`);
  ok("secrets.not-in-dom-assertions-or-url",
    !JSON.stringify(report.assertions).includes(adminToken) && !JSON.stringify(report.assertions).includes(viewerToken) && !JSON.stringify(report.assertions).includes(secret) && !JSON.stringify(report.paths).includes(secret),
    "no tokens/secrets in report");
  for (const meter of [mA, mB, mC, mU]) report.paths[meter.name] = meter.summary();
  report.ok = true;
  report.generatedAt = new Date().toISOString();
  report.issues = report.issues;
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2));
  console.log(JSON.stringify({
    ok: true, assertions: Object.keys(report.assertions).length, screenshots: report.screenshots.length, extraScreenshots: report.extraScreenshots.length,
    pageErrors: report.pageErrors.length, consoleErrors: report.consoleErrors.length,
    paths: Object.fromEntries(Object.entries(report.paths).map(([key, value]) => [key, { steps: value.steps, backtracks: value.backtracks, identitySwitches: value.identitySwitches, repeatedFills: value.repeatedFills, timingsMs: value.timingsMs }])),
    issues: report.issues.map((item) => `${item.id}:${item.disposition || item.status}`),
  }));
} catch (error) {
  report.error = error.stack || String(error);
  try { if (page) await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: false }); } catch { /* ignore */ }
  try { fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2)); } catch { /* ignore */ }
  console.error("T09 E2E failed:", error);
  process.exitCode = 1;
} finally {
  try { if (browser) await browser.close(); } catch { /* ignore */ }
  for (const proc of procs.reverse()) { try { await proc.stop(); } catch { /* ignore */ } }
  try { services?.stdin?.end(); } catch { /* ignore */ }
  await sleep(350);
  try { services?.kill(); } catch { /* ignore */ }
  try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
  // Guard against a lingering Playwright/child handle keeping the process alive
  // after cleanup; the unref'd timer fires only if some handle is still open.
  setTimeout(() => process.exit(process.exitCode || 0), 2000).unref();
}
