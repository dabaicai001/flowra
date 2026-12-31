// T12 local browser acceptance: per-task plugin runtime loading/unloading on a
// real isolated cluster. Covers cold start (no resident plugin code), only the
// plugins actually used by running tasks appearing in the runtime registry,
// native process PID/RSS/load timing, parallel task release isolation, final
// release/abort/crash cleanup, reload/reconnect, version switch, native grant
// revocation, corrupted local artifact cache, Worker restart, Studio Worker
// detail + plugin center/version runtime views, permissions, desktop matrix,
// dark mode, skeleton, error retry, keyboard, reduced motion and screenshots.
//
// Isolated local 1 Coordinator + 2 Workers; real Rust native fixtures from
// T05/T06 plus real Kafka/MySQL/PostgreSQL connector packages when their
// prebuilt binaries exist. External Kafka/MySQL/PostgreSQL services are not
// started, so those three real connectors are installed/registered but not
// executed; the task paths use the controlled T05 Rust native fixtures and
// the normalize WASM package. Local evidence only, not production readiness.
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
const binRoot = process.env.T12_BIN_DIR || path.join(repoRoot, "target", "debug");
const bin = (name) => path.join(binRoot, `${name}${suffix}`);
const evidenceDir = path.resolve(repoRoot, process.env.T12_EVIDENCE_DIR || "docs/v02/design/screenshots/t12");
const extraDir = path.resolve(repoRoot, process.env.T12_EXTRA_DIR || "target/t12-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const NORMALIZE = { id: "org.flowra.example.normalize", version: "0.1.0" };
const NORMALIZE_V2 = { id: "org.flowra.example.normalize", version: "0.2.0" };
const SOURCE = { id: "org.flowra.test.t05-source", version: "0.1.0" };
const SINK = { id: "org.flowra.test.t05-sink", version: "0.1.0" };
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T12 per-task plugin runtime loading/unloading, registry, release, cache/crash/restart and Studio views",
  scope: "isolated local 1 Coordinator + 2 Workers + normalize WASM + controlled T05 Rust native fixtures + real Kafka/MySQL/PostgreSQL connector packages registered but not connected to external services + Chromium; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1280x800", "1366x768", "1440x960", "1920x1080"], mode: "light/dark" },
  assertions: {}, screenshots: [], extraScreenshots: [], pageErrors: [], consoleErrors: [], notes: [], failures: [], matrix: [], fixtures: {},
};
function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail).slice(0, 1800);
}
function note(text) { report.notes.push(text); }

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
  killHard() { try { this.child.kill("SIGKILL"); } catch { /* gone */ } }
}

function runFlowra(args, input) {
  const result = spawnSync(bin("flowra"), args, { cwd: repoRoot, input: input === undefined ? undefined : JSON.stringify(input), encoding: "utf8", windowsHide: true });
  let body; try { body = JSON.parse(result.stdout); } catch { throw new Error(`flowra non-JSON stdout=${result.stdout} stderr=${result.stderr} code=${result.status}`); }
  return { status: result.status, body, stderr: result.stderr };
}
function runRaw(command, args, input = undefined, cwd = repoRoot) {
  return spawnSync(command, args, { cwd, input, encoding: "utf8", windowsHide: true });
}
function hashPassword(password) {
  const result = spawnSync(bin("flowra-studio"), ["--hash-password"], { cwd: repoRoot, input: `${password}\n`, encoding: "utf8", windowsHide: true });
  assert.equal(result.status, 0, `hash-password failed: ${result.stderr}`);
  return JSON.parse(result.stdout);
}
async function waitFor(fn, label, timeoutMs = 30000, intervalMs = 150) {
  const deadline = Date.now() + timeoutMs; let lastError;
  while (Date.now() < deadline) {
    try { const value = await fn(); if (value) return value; } catch (error) { lastError = error; }
    await sleep(intervalMs);
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t12-"));
const procs = [];
let browser = null;
let page = null;
let base, viewerBase, designerBase, operatorBase, coordinatorConfig, cluster;
const track = (target) => {
  target.on("pageerror", (error) => report.pageErrors.push(`${error.message} @ ${target.url()} :: ${String(error.stack || "").split("\n").slice(0, 5).join(" | ")}`));
  target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
};
let finalOk = false;

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* Build the controlled native fixture and generate an isolated cluster. */
  const fixtureBuildResult = runRaw("cargo", ["build", "--manifest-path", path.join(fixtureDir, "Cargo.toml"), "--target-dir", path.join(repoRoot, "target", "t05-fixture-target"), "-j", "1"]);
  assert.equal(fixtureBuildResult.status, 0, `T05 fixture build failed: ${fixtureBuildResult.stderr?.slice(-1600)}`);
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  cluster = path.join(tmp, "run", "cluster");
  coordinatorConfig = path.join(cluster, "coordinator.json");
  const coord = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coord.control.address = "127.0.0.1:0";
  coord.mode = "development";
  for (const role of ["designer", "operator"]) {
    const token = randomBytes(32).toString("hex");
    fs.writeFileSync(path.join(cluster, `${role}.token`), token, { mode: 0o600 });
    coord.management.identities[role] = { role, tokenFile: `${role}.token` };
  }
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coord, null, 2));
  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started", 20000);

  const invoke = (op, requestId, input, identity = null, config = coordinatorConfig) => {
    const args = ["--config", config, "--timeout-ms", "30000"];
    if (identity) args.push("--identity", identity);
    args.push("invoke", op, "--request-id", requestId, "--json");
    return runFlowra(args, input);
  };
  const cliInvoke = (op, requestId, input, identity = null) => {
    const result = invoke(op, requestId, input, identity);
    assert.ok(result.body?.ok, `${op} failed: ${JSON.stringify(result.body).slice(0, 900)}`);
    return result.body.result;
  };
  const install = (requestId, packagePath) => cliInvoke("plugins.install", requestId, { path: packagePath }).plugin;
  const nodeDetail = (id = "worker-a") => {
    const result = runFlowra(["--config", coordinatorConfig, "resources", "get", "node", id, "--json"]);
    assert.ok(result.body?.ok, `node detail failed: ${JSON.stringify(result.body).slice(0, 600)}`);
    return result.body.result.resource;
  };
  const pluginDetail = (id, version) => {
    const result = runFlowra(["--config", coordinatorConfig, "resources", "get", "plugin", `${id}@${version}`, "--json"]);
    assert.ok(result.body?.ok, `plugin detail failed: ${JSON.stringify(result.body).slice(0, 600)}`);
    return result.body.result.resource;
  };
  const catalog = () => cliInvoke("plugins.catalog", `t12-catalog-${randomBytes(3).toString("hex")}`, { pageSize: 200 });
  const jobDetail = (id) => {
    const result = runFlowra(["--config", coordinatorConfig, "resources", "get", "job", id, "--json"]);
    assert.ok(result.body?.ok, `job detail failed: ${JSON.stringify(result.body).slice(0, 600)}`);
    return result.body.result.resource;
  };
  const cancelJob = (jobId) => {
    const job = jobDetail(jobId);
    const runId = job.run_id || job.runId;
    assert.ok(typeof runId === "string" && runId.length > 0, `job ${jobId} has no run_id: ${JSON.stringify(job).slice(0, 300)}`);
    const result = runFlowra(["--config", coordinatorConfig, "runs", "cancel", "--run-id", runId, "--request-id", `t12-cancel-${randomBytes(4).toString("hex")}`, "--json"]);
    assert.ok(result.body?.ok, `cancel failed: ${JSON.stringify(result.body).slice(0, 600)}`);
    return job;
  };
  const preview = (requestId, plugin, operation, config, input, extra = {}) =>
    cliInvoke("jobs.preview", requestId, { plugin, operation, config, input, ...extra });
  const waitRuntime = (worker, predicate, label, timeoutMs = 25000) =>
    waitFor(() => {
      const detail = nodeDetail(worker);
      const runtime = detail?.plugins?.runtime;
      return runtime && predicate(runtime, detail) ? { runtime, detail } : null;
    }, label, timeoutMs, 250);
  const runtimeIdle = (runtime) => runtime.available === true && runtime.state === "idle"
    && runtime.loadedArtifacts === 0 && runtime.releasingArtifacts === 0 && runtime.residentArtifacts === 0
    && runtime.activeReferences === 0 && runtime.activeInstances === 0 && runtime.activeProcesses === 0
    && (runtime.artifacts || []).length === 0 && runtime.stale === false;
  const artifactFor = (runtime, id, version) => (runtime.artifacts || []).find((item) => item.id === id && item.version === version);

  /* Install packages before any Worker starts: normalize WASM, controlled
     T05 source/sink fixtures, and prebuilt real Kafka/MySQL/PostgreSQL
     connector packages when available. Nothing is loaded by installation. */
  const installed = {};
  installed.normalize = install("t12-install-normalize", path.join(repoRoot, "examples", "plugins", "normalize"));
  for (const side of ["source", "sink"]) {
    const dir = path.join(tmp, `t05-${side}`);
    fs.mkdirSync(dir, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, side, file), path.join(dir, file));
    fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-${side}${suffix}`), path.join(dir, "plugin.bin"));
    installed[`t05_${side}`] = install(`t12-install-t05-${side}`, dir);
  }
  const realPackages = {};
  for (const [key, connector, binary, binName] of [
    ["kafka", "kafka-source-rust", "flowra-kafka-source", "flowra-kafka-source"],
    ["mysql", "mysql-source-rust", "flowra-mysql-source", "flowra-mysql-source"],
    ["postgres", "postgres-source-rust", "flowra-postgres-source", "flowra-postgres-source"],
  ]) {
    const sourceDir = path.join(repoRoot, "connectors", connector);
    const binaryPath = path.join(repoRoot, "target", "debug", `${binName}${suffix}`);
    if (!fs.existsSync(sourceDir) || !fs.existsSync(binaryPath)) { note(`Real ${key} connector package skipped: source or prebuilt binary missing.`); continue; }
    try {
      const dir = path.join(tmp, `real-${key}`);
      fs.mkdirSync(dir, { recursive: true });
      fs.copyFileSync(path.join(sourceDir, "plugin.toml"), path.join(dir, "plugin.toml"));
      fs.copyFileSync(path.join(sourceDir, "schema.json"), path.join(dir, "schema.json"));
      fs.copyFileSync(binaryPath, path.join(dir, "plugin.bin"));
      realPackages[key] = install(`t12-install-real-${key}`, dir);
    } catch (error) {
      note(`Real ${key} connector package not installed: ${String(error.message).slice(0, 200)}`);
    }
  }
  report.fixtures.plugins = {
    normalize: installed.normalize.digest, t05Source: installed.t05_source.digest, t05Sink: installed.t05_sink.digest,
    real: Object.fromEntries(Object.entries(realPackages).map(([key, value]) => [key, { id: value.id, version: value.version, digest: value.digest }])),
  };
  note("Kafka/MySQL/PostgreSQL real Rust connector packages (when prebuilt binaries exist) are installed/registered but not executed against external services in this local run; the executed task paths are normalize WASM and the controlled T05 native source/sink fixtures.");

  const platform = `${process.platform === "win32" ? "windows" : process.platform}-${process.arch === "x64" ? "x86_64" : process.arch}`;
  const artifactRef = (plugin) => ({ id: plugin.id, version: plugin.version, digest: plugin.digest });
  const grants = [
    { artifact: artifactRef(installed.t05_source), permission: "rust-source-v1", platform },
    { artifact: artifactRef(installed.t05_sink), permission: "rust-sink-v1", platform },
  ];
  for (const value of Object.values(realPackages)) {
    grants.push({ artifact: artifactRef(value), permission: "rust-source-v1", platform });
  }
  const policyPath = path.join(cluster, "policy.json");
  const writePolicy = (list) => fs.writeFileSync(policyPath, JSON.stringify(list));
  writePolicy(grants);
  for (const id of ["worker-a", "worker-b"]) {
    const configPath = path.join(cluster, `${id}.json`);
    const cfg = JSON.parse(fs.readFileSync(configPath, "utf8"));
    cfg.control.address = started.control_address;
    cfg.control.native_policy = "policy.json";
    cfg.control.runtime = { maxArtifacts: 4, maxModuleBytes: 64 * 1024 * 1024, maxInstances: 8, releaseGraceMs: 400 };
    fs.writeFileSync(configPath, JSON.stringify(cfg, null, 2));
  }
  const workerA = new Proc("worker-a", bin("flowra-worker"), ["--config", path.join(cluster, "worker-a.json"), "--console"], cluster);
  const workerB = new Proc("worker-b", bin("flowra-worker"), ["--config", path.join(cluster, "worker-b.json"), "--console"], cluster);
  procs.push(workerA, workerB);
  for (const proc of [workerA, workerB]) await proc.waitFor((event) => event.event === "started", `${proc.name} started`, 20000);
  const registeredNodes = await waitFor(() => {
    const items = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]).body?.result?.items || [];
    return items.length === 2 ? items : null;
  }, "both Workers online", 30000, 200);
  for (const item of registeredNodes) {
    note(`Registered on ${item.id}: ${(item.resources?.plugins || []).map((plugin) => `${plugin.id}@${plugin.version}`).join(", ")}`);
  }
  assert.ok(registeredNodes.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${SOURCE.id}@${SOURCE.version}`)),
    `T05 source not registered: ${JSON.stringify(registeredNodes.map((item) => ({ id: item.id, plugins: (item.resources?.plugins || []).map((plugin) => `${plugin.id}@${plugin.version}`) })))}`);
  note(`Real connector packages installed/registered: ${Object.keys(realPackages).join(", ") || "none"}; none were executed.`);

  /* ---------- 1. Cold start: zero resident plugin code ---------- */
  const cold = nodeDetail("worker-a");
  ok("backend.cold-start-no-plugin-residency",
    cold.plugins.runtime.available === true && runtimeIdle(cold.plugins.runtime)
    && cold.plugins.runtime.limits.releaseGraceMs === 400
    && cold.plugins.runtime.workerRssBytes > 0
    && (cold.plugins.registered || []).length >= 6
    && cold.plugins.runtime.events.some((event) => event.event === "plugin_loaded") === false,
    JSON.stringify({ runtime: { state: cold.plugins.runtime.state, loaded: cold.plugins.runtime.loadedArtifacts, limits: cold.plugins.runtime.limits, registered: cold.plugins.registered.length } }));
  const coldCatalog = catalog();
  ok("backend.cold-catalog-runtime-idle",
    coldCatalog.runtime.available === true && coldCatalog.runtime.loadedArtifactCount === 0
    && coldCatalog.runtime.loadedWorkerCount === 0
    && coldCatalog.runtime.workers.length === 2
    && coldCatalog.runtime.workers.every((worker) => worker.online === true && worker.loaded === false && worker.state === "not_loaded"),
    JSON.stringify({ runtime: { state: coldCatalog.runtime.state, workers: coldCatalog.runtime.workers } }));
  const coldPlugin = pluginDetail(SOURCE.id, SOURCE.version);
  ok("backend.cold-plugin-detail-runtime-idle",
    coldPlugin.runtime.available === true && coldPlugin.runtime.loadedArtifactCount === 0
    && coldPlugin.runtime.loadedWorkerCount === 0 && coldPlugin.runtime.artifacts.length === 0
    && coldPlugin.runtime.workers.every((worker) => worker.loaded === false)
    && coldPlugin.status.runtime.state === "idle",
    JSON.stringify({ runtime: coldPlugin.runtime, status: coldPlugin.status.runtime }));
  const workerHealth = runFlowra(["--config", path.join(cluster, "worker-a.json"), "invoke", "process.health", "--request-id", "t12-worker-health", "--json"], {});
  ok("backend.worker-health-exposes-registry",
    workerHealth.body?.ok && workerHealth.body.result.lease.execution.runtime.available === true
    && workerHealth.body.result.lease.execution.runtime.state === "idle"
    && workerHealth.body.result.lease.execution.runtime.activeReferences === 0,
    JSON.stringify(workerHealth.body).slice(0, 700));

  /* Browser + Studio processes. */
  const password = randomBytes(24).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(password) } } }), { mode: 0o600 });
  for (const [name, extra] of [["admin", ["--auth-file", accountsFile]], ["viewer", ["--identity", "viewer"]], ["designer", ["--identity", "designer"]], ["operator", ["--identity", "operator"]]]) {
    const studio = new Proc(`${name}-studio`, bin("flowra-studio"), ["--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", ...extra], cluster);
    procs.push(studio);
    const event = await studio.waitFor((item) => item.event === "studio_started", `${name} studio started`, 20000);
    if (name === "admin") base = event.address;
    else if (name === "viewer") viewerBase = event.address;
    else if (name === "designer") designerBase = event.address;
    else operatorBase = event.address;
  }
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");

  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference", permissions: ["clipboard-read", "clipboard-write"] });
  page = await context.newPage(); page.setDefaultTimeout(25000);
  track(page);
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false, focus = null } = {}) => {
    const file = path.join(dir, name);
    await target.evaluate((selector) => {
      window.scrollTo(0, 0);
      document.documentElement.scrollLeft = 0;
      document.body.scrollLeft = 0;
      const view = document.getElementById("view");
      if (view) view.scrollLeft = 0;
      if (selector) {
        const el = document.querySelector(selector);
        if (el) el.scrollIntoView({ block: "start", inline: "nearest" });
      }
    }, focus).catch(() => {});
    await sleep(160);
    await target.screenshot({ path: file, fullPage, animations: "allow" });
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
  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  await page.getByLabel("账号", { exact: true }).fill("admin");
  await page.getByLabel("密码", { exact: true }).fill(password);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });

  const gotoWorkerPlugins = async (id = "worker-a") => {
    await page.goto(`${base}/#/node?id=${encodeURIComponent(id)}&tab=plugins`);
    await page.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
    await page.getByTestId("node-runtime-plugins").waitFor({ state: "visible", timeout: 15000 });
    // The SPA keeps the last node snapshot for the same id; force a fresh
    // heartbeat-backed read so the runtime section reflects the current task.
    await page.getByTestId("node-refresh").click();
    await sleep(500);
  };

  /* ---------- 2. Cold Studio views ---------- */
  await gotoWorkerPlugins();
  await page.getByTestId("node-runtime-plugins-empty").waitFor({ state: "visible", timeout: 15000 });
  const coldUi = await page.evaluate(() => ({
    summary: document.querySelector('[data-testid="node-runtime-summary"]')?.innerText.replace(/\s+/g, " ") || "",
    empty: document.querySelector('[data-testid="node-runtime-plugins-empty"]')?.innerText.replace(/\s+/g, " ") || "",
    registry: document.querySelector('[data-testid="node-registered-plugins"]')?.innerText.replace(/\s+/g, " ").slice(0, 3000) || "",
    layout: {
      scrollX: window.scrollX, scrollWidth: document.documentElement.scrollWidth, clientWidth: document.documentElement.clientWidth,
      appMargin: getComputedStyle(document.getElementById("app")).marginLeft,
      sidebar: getComputedStyle(document.querySelector(".sidebar")).width,
      offenders: [...document.querySelectorAll("#app *")].filter((el) => el.getBoundingClientRect().right > window.innerWidth + 2)
        .slice(0, 6).map((el) => `${el.tagName}.${String(el.className).slice(0, 48)}:${Math.round(el.getBoundingClientRect().right)}`),
    },
  }));
  ok("ui.worker-runtime-cold-empty-while-registered",
    coldUi.summary.includes("已加载 0") && coldUi.summary.includes("引用 0") && coldUi.summary.includes("原生进程 0")
    && coldUi.empty.includes("当前没有已加载的插件代码") && coldUi.registry.includes("注册目录") && coldUi.registry.includes(SOURCE.id),
    JSON.stringify(coldUi).slice(0, 900));
  ok("ui.worker-runtime-cold-no-horizontal-overflow",
    coldUi.layout.scrollX === 0 && coldUi.layout.scrollWidth <= coldUi.layout.clientWidth + 1 && coldUi.layout.offenders.length === 0,
    JSON.stringify(coldUi.layout));
  await shot("01-worker-runtime-idle-light-1440.png", { focus: '[data-testid="node-runtime-plugins"]' });
  await page.goto("/#/plugins");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugins-runtime-empty").waitFor({ state: "visible", timeout: 15000 });
  const coldCenter = await page.evaluate(() => ({
    stat: document.querySelector('[data-testid="plugin-stat-runtime"]')?.textContent || "",
    panel: document.querySelector('[data-testid="plugins-runtime-panel"]')?.innerText.replace(/\s+/g, " ") || "",
    workers: document.querySelectorAll('[data-testid="plugins-runtime-workers"] .runtime-worker').length,
  }));
  ok("ui.plugin-center-runtime-cold-empty",
    coldCenter.stat.includes("当前未加载") && coldCenter.panel.includes("当前没有已加载的插件代码")
    && coldCenter.panel.includes("引用 0") && coldCenter.panel.includes("进程 0") && coldCenter.workers === 2,
    JSON.stringify(coldCenter).slice(0, 900));
  await shot("02-plugin-center-runtime-idle-light-1440.png", { focus: '[data-testid="plugins-runtime-panel"]' });
  await page.goto(`/#/plugin?id=${encodeURIComponent(SOURCE.id)}&version=${encodeURIComponent(SOURCE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugin-runtime-panel").waitFor({ state: "visible" });
  const coldDetail = await page.evaluate(() => ({
    status: document.querySelector('[data-testid="plugin-status-runtime"]')?.textContent || "",
    panel: document.querySelector('[data-testid="plugin-runtime-panel"]')?.innerText.replace(/\s+/g, " ") || "",
  }));
  ok("ui.plugin-detail-runtime-cold-empty",
    (coldDetail.status.includes("当前未加载") || coldDetail.status.includes("暂无数据"))
    && coldDetail.panel.includes("当前没有 Worker 加载该插件版本")
    && coldDetail.panel.includes("worker-a") && coldDetail.panel.includes("worker-b"),
    JSON.stringify(coldDetail).slice(0, 900));

  /* ---------- 3. Run only the required plugins and observe real loading ---------- */
  const slowConfig = (table, delay) => ({ rows: 2, table, prefix: "t12", slow_discover_ms: delay, state_dir: path.join(tmp, "state") });
  const jobA = preview("t12-preview-a", SOURCE, "discover", slowConfig("t12_a", 14000), {}, { placement: { mode: "required", workerIds: ["worker-a"] } });
  await waitRuntime("worker-a", (runtime) => runtime.activeProcesses >= 1 && artifactFor(runtime, SOURCE.id, SOURCE.version)?.state === "loaded", "job A native process active");
  const jobNorm = preview("t12-preview-normalize", NORMALIZE, "transform", { column: "name" }, { records: [{ id: 1, name: "  T12  " }] }, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const jobB = preview("t12-preview-b", SOURCE, "discover", slowConfig("t12_b", 5000), {}, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const both = await waitRuntime("worker-a", (runtime) => runtime.activeProcesses >= 2 && runtime.artifacts.filter((item) => item.id === SOURCE.id).length === 1
    && (artifactFor(runtime, SOURCE.id, SOURCE.version)?.instances || []).length >= 2, "two parallel native processes active", 20000);
  const activeRuntime = both.runtime;
  const sourceArtifact = artifactFor(activeRuntime, SOURCE.id, SOURCE.version);
  const activePids = sourceArtifact.processes.map((process) => process.pid).filter(Boolean);
  ok("backend.parallel-native-processes-real-pid-and-rss",
    activePids.length === 2 && new Set(activePids).size === 2
    && sourceArtifact.referenceCount >= 2 && sourceArtifact.execution === "native"
    && sourceArtifact.processes.every((process) => process.state === "running" && process.kind === "native")
    && sourceArtifact.loadDurationMs !== null
    && activeRuntime.wasmModuleCount === undefined
    && (activeRuntime.processes || []).length === 2,
    JSON.stringify({ pids: activePids, artifact: sourceArtifact, runtimeState: activeRuntime.state }).slice(0, 1300));
  ok("backend.only-required-plugins-in-runtime-events-and-processes",
    activeRuntime.artifacts.every((item) => (item.id === SOURCE.id && item.version === SOURCE.version)
      || (item.id === NORMALIZE.id && item.version === NORMALIZE.version))
    && (activeRuntime.events || []).filter((event) => event.event === "plugin_loaded" || event.event === "process_started")
      .every((event) => event.artifact && ((event.artifact.id === SOURCE.id) || (event.artifact.id === NORMALIZE.id)))
    && !(activeRuntime.events || []).some((event) => event.artifact && [SINK.id, "org.flowra.kafka.source", "org.flowra.mysql.source", "org.flowra.postgres.source"].includes(event.artifact.id)),
    JSON.stringify(activeRuntime.events || []).slice(0, 1200));

  /* Studio views while native processes are genuinely running. */
  await gotoWorkerPlugins();
  await page.getByTestId("node-runtime-artifacts").waitFor({ state: "visible", timeout: 15000 });
  const activeUi = await page.evaluate(() => ({
    panel: document.querySelector('[data-testid="node-runtime-plugins"]')?.innerText.replace(/\s+/g, " ").slice(0, 1800) || "",
    pids: [...document.querySelectorAll('[data-testid="node-runtime-artifacts"] .runtime-instance')].map((node) => node.innerText.replace(/\s+/g, " ")),
  }));
  ok("ui.worker-runtime-shows-live-native-process-pid-rss",
    activeUi.panel.includes(SOURCE.id) && activeUi.panel.includes("受控进程") && activeUi.panel.includes("PID")
    && activeUi.panel.includes("RSS") && activeUi.panel.includes("加载耗时") && activeUi.panel.includes("原生进程")
    && activeUi.pids.length >= 2 && activeUi.pids.every((text) => /PID \d+/.test(text)),
    JSON.stringify(activeUi).slice(0, 1300));
  await shot("03-worker-runtime-active-two-processes-light-1440.png", { focus: '[data-testid="node-runtime-plugins"]' });
  await page.goto("/#/plugins");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugins-refresh").click();
  await page.getByTestId("plugins-runtime-artifacts").waitFor({ state: "visible", timeout: 15000 });
  const activeCenter = await page.evaluate(() => ({
    stat: document.querySelector('[data-testid="plugin-stat-runtime"]')?.textContent || "",
    panel: document.querySelector('[data-testid="plugins-runtime-panel"]')?.innerText.replace(/\s+/g, " ").slice(0, 1800) || "",
  }));
  ok("ui.plugin-center-shows-live-runtime-worker-artifact",
    activeCenter.stat.includes("已加载") && activeCenter.panel.includes(SOURCE.id) && activeCenter.panel.includes("worker-a")
    && activeCenter.panel.includes("原生进程") && activeCenter.panel.includes("PID"),
    JSON.stringify(activeCenter).slice(0, 1300));
  await shot("04-plugin-center-runtime-active-light-1440.png", { focus: '[data-testid="plugins-runtime-panel"]' });
  await page.goto(`/#/plugin?id=${encodeURIComponent(SOURCE.id)}&version=${encodeURIComponent(SOURCE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugin-detail-refresh").click();
  await page.getByTestId("plugin-runtime-artifacts").waitFor({ state: "visible", timeout: 15000 });
  const activeDetail = await page.evaluate(() => ({
    status: document.querySelector('[data-testid="plugin-status-runtime"]')?.textContent || "",
    panel: document.querySelector('[data-testid="plugin-runtime-panel"]')?.innerText.replace(/\s+/g, " ").slice(0, 1800) || "",
  }));
  ok("ui.plugin-detail-shows-loaded-worker-and-process",
    activeDetail.status.includes("加载") && activeDetail.panel.includes("worker-a") && activeDetail.panel.includes("加载")
    && activeDetail.panel.includes("PID") && activeDetail.panel.includes("RSS") && activeDetail.panel.includes("释放"),
    JSON.stringify(activeDetail).slice(0, 1300));
  await shot("05-plugin-detail-runtime-active-light-1440.png", { focus: '[data-testid="plugin-runtime-panel"]' });

  /* Normalize WASM job completed; its release is recorded and it is never
     counted as loaded once its own reference is gone. */
  const normDone = await waitFor(() => {
    const job = jobDetail(jobNorm.job_id);
    return job.state === "Completed" ? job : null;
  }, "normalize preview completed", 20000, 200);
  ok("backend.normalize-wasm-job-uses-real-operation",
    normDone.state === "Completed" && normDone.plugin.id === NORMALIZE.id && normDone.plugin.digest === installed.normalize.digest,
    JSON.stringify({ job: normDone.job_id, state: normDone.state, plugin: normDone.plugin }));

  /* Job B is shorter than A; once B's native process exits, A must remain. */
  const afterB = await waitRuntime("worker-a", (runtime) => {
    const artifact = artifactFor(runtime, SOURCE.id, SOURCE.version);
    return artifact && artifact.instances.length === 1 && runtime.activeProcesses === 1
      && (artifact.instances[0]?.jobId === jobA.job_id);
  }, "job B released while job A still loaded", 20000);
  const remainingPid = artifactFor(afterB.runtime, SOURCE.id, SOURCE.version).processes[0]?.pid;
  ok("backend.parallel-task-end-does-not-unload-other-task",
    remainingPid === activePids.find((pid) => sourceArtifact.processes.find((process) => process.pid === pid)?.jobId === jobA.job_id)
    && afterB.runtime.loadedArtifacts === 1 && afterB.runtime.activeReferences === 1,
    JSON.stringify({ remainingPid, afterB: afterB.runtime.artifacts }));
  const aDone = await waitFor(() => {
    const job = jobDetail(jobA.job_id);
    return job.state === "Completed" ? job : null;
  }, "slow job A completed", 25000, 200);
  ok("backend.slow-native-job-completed", aDone.state === "Completed");
  const released = await waitRuntime("worker-a", (runtime) => runtime.activeProcesses === 0
    && runtime.activeReferences === 0 && runtime.loadedArtifacts === 0
    && (runtime.releases || []).some((release) => release.artifact.id === SOURCE.id && release.artifact.version === SOURCE.version)
    && (runtime.releases || []).some((release) => release.artifact.id === NORMALIZE.id && release.artifact.version === NORMALIZE.version),
  "all task references released", 15000);
  ok("backend.last-task-release-zeroes-references-and-processes",
    released.runtime.state === "releasing" || released.runtime.state === "idle"
    && released.runtime.activeReferences === 0 && released.runtime.activeInstances === 0 && released.runtime.activeProcesses === 0
    && (released.runtime.processes || []).length === 0 && (released.runtime.instances || []).length === 0
    && released.runtime.releases.every((release) => release.artifact.id === SOURCE.id || release.artifact.id === NORMALIZE.id),
    JSON.stringify({ state: released.runtime.state, releases: released.runtime.releases, events: released.runtime.events.slice(-8) }).slice(0, 1400));
  const idleAgain = await waitRuntime("worker-a", (runtime) => runtimeIdle(runtime), "release grace elapsed and all residency zero", 12000);
  ok("backend.release-grace-then-zero-residency",
    idleAgain.runtime.state === "idle" && idleAgain.runtime.residentArtifacts === 0
    && idleAgain.runtime.residentModuleBytes === 0 && idleAgain.runtime.moduleCount === 0
    && idleAgain.runtime.wasmModuleCount === undefined && (idleAgain.runtime.modules || []).length === 0,
    JSON.stringify({ state: idleAgain.runtime.state, resident: idleAgain.runtime.residentArtifacts, limits: idleAgain.runtime.limits }));

  /* T05 native sink (inspect) proves a third artifact loads only when used. */
  const sinkJob = preview("t12-preview-sink", SINK, "inspect", { schema_policy: "block" }, { batch: "a".repeat(32) }, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const sinkDone = await waitFor(() => {
    const job = jobDetail(sinkJob.job_id);
    return job.state === "Completed" ? job : null;
  }, "native sink inspect job completed", 20000, 200);
  const sinkReleased = await waitRuntime("worker-a", (runtime) => runtime.activeReferences === 0
    && (runtime.releases || []).some((release) => release.artifact.id === SINK.id && release.artifact.version === SINK.version), "sink release recorded", 12000);
  ok("backend.native-sink-loads-and-releases-only-when-used",
    sinkDone.state === "Completed"
    && sinkReleased.runtime.releases.some((release) => release.artifact.id === SINK.id && release.processes >= 0)
    && sinkReleased.runtime.releases.every((release) => [SOURCE.id, SINK.id, NORMALIZE.id].includes(release.artifact.id)),
    JSON.stringify({ sink: sinkDone.job_id, releases: sinkReleased.runtime.releases.map((release) => release.artifact.id) }));

  /* ---------- 4. Version switch: install v2 and reload ---------- */
  const v2 = install("t12-install-normalize-v2", path.join(repoRoot, "examples", "plugins", "normalize-v2"));
  const reloadWorker = async (id) => {
    const result = spawnSync(bin("flowra"), ["--config", path.join(cluster, `${id}.json`), "invoke", "process.reload", "--request-id", `t12-reload-${id}-${randomBytes(3).toString("hex")}`, "--json"], { cwd: cluster, input: "{}", encoding: "utf8", windowsHide: true });
    let body; try { body = JSON.parse(result.stdout); } catch { throw new Error(`worker reload non-JSON: ${result.stdout} ${result.stderr}`); }
    assert.ok(body?.ok && body.result?.reloadScheduled === true, `worker ${id} reload failed: ${JSON.stringify(body).slice(0, 500)}`);
  };
  await reloadWorker("worker-a");
  await reloadWorker("worker-b");
  await waitFor(() => {
    const items = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]).body?.result?.items || [];
    return items.length === 2 && items.every((item) => item.resources?.plugins?.some((plugin) => plugin.version === NORMALIZE_V2.version));
  }, "both Workers registered normalize 0.2.0 after reload", 30000, 200);
  const afterReload = await waitRuntime("worker-a", (runtime) => runtimeIdle(runtime), "reload clears runtime residency", 12000);
  ok("backend.reload-clears-runtime-and-registers-v2",
    afterReload.runtime.residentArtifacts === 0 && afterReload.runtime.activeReferences === 0
    && afterReload.detail.plugins.registered.some((plugin) => plugin.version === NORMALIZE_V2.version),
    JSON.stringify({ state: afterReload.runtime.state, registered: afterReload.detail.plugins.registered.map((plugin) => `${plugin.id}@${plugin.version}`) }));
  const v2Job = preview("t12-preview-v2", NORMALIZE_V2, "transform", { column: "name" }, { records: [{ id: 2, name: "  V2  " }] }, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const v2Done = await waitFor(() => { const job = jobDetail(v2Job.job_id); return job.state === "Completed" ? job : null; }, "v2 preview completed", 20000, 200);
  const v2Released = await waitRuntime("worker-a", (runtime) => runtime.activeReferences === 0
    && (runtime.releases || []).some((release) => release.artifact.version === NORMALIZE_V2.version), "v2 release recorded", 12000);
  ok("backend.version-switch-loads-only-pinned-v2",
    v2Done.state === "Completed" && v2Done.plugin.version === NORMALIZE_V2.version
    && v2Done.plugin.digest === v2.digest
    && v2Released.runtime.releases.some((release) => release.artifact.version === NORMALIZE_V2.version)
    && v2Released.runtime.releases.every((release) => release.artifact.id !== SOURCE.id || release.artifact.version === SOURCE.version),
    JSON.stringify({ v2: v2Done.plugin, releases: v2Released.runtime.releases.map((release) => `${release.artifact.id}@${release.artifact.version}`) }));

  /* ---------- 5. Revoke native grant: new load must fail and leave no residue ---------- */
  writePolicy(grants.filter((grant) => grant.artifact.id !== SOURCE.id));
  const revokedJob = preview("t12-preview-revoked", SOURCE, "discover", slowConfig("t12_revoked", 500), {}, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const revokedDone = await waitFor(() => { const job = jobDetail(revokedJob.job_id); return ["Failed", "Completed"].includes(job.state) ? job : null; }, "revoked native job terminal", 20000, 200);
  const revokedRuntime = await waitRuntime("worker-a", (runtime) => runtimeIdle(runtime), "revoked load leaves no residency", 12000);
  ok("backend.revoked-native-grant-fails-without-resident-entry",
    revokedDone.state === "Failed"
    && JSON.stringify(revokedDone.error || revokedDone.result || "").includes("native_not_authorized")
    && revokedRuntime.runtime.activeReferences === 0 && revokedRuntime.runtime.residentArtifacts === 0
    && !(revokedRuntime.runtime.artifacts || []).some((artifact) => artifact.id === SOURCE.id),
    JSON.stringify({ state: revokedDone.state, error: revokedDone.error, result: revokedDone.result, runtime: { artifacts: revokedRuntime.runtime.artifacts, releases: revokedRuntime.runtime.releases.slice(0, 2), events: revokedRuntime.runtime.events.slice(-4) } }).slice(0, 1200));
  writePolicy(grants);

  /* ---------- 6. Corrupt local artifact cache: load fails cleanly, restore recovers ---------- */
  const cacheArtifact = path.join(cluster, "plugins", "artifacts", `${installed.normalize.digest}.wasm`);
  assert.ok(fs.existsSync(cacheArtifact), `normalize artifact cache missing: ${cacheArtifact}`);
  const originalWasm = fs.readFileSync(cacheArtifact);
  fs.writeFileSync(cacheArtifact, Buffer.from("corrupted-t12"));
  const corruptJob = preview("t12-preview-corrupt", NORMALIZE, "transform", { column: "name" }, { records: [{ id: 3, name: "  Bad  " }] }, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const corruptDone = await waitFor(() => { const job = jobDetail(corruptJob.job_id); return ["Failed", "Completed"].includes(job.state) ? job : null; }, "corrupt cache job terminal", 20000, 200);
  const corruptRuntime = await waitRuntime("worker-a", (runtime) => runtimeIdle(runtime), "corrupt cache leaves no residency", 12000);
  fs.writeFileSync(cacheArtifact, originalWasm);
  const recoveredJob = preview("t12-preview-recovered", NORMALIZE, "transform", { column: "name" }, { records: [{ id: 4, name: "  Good  " }] }, { placement: { mode: "required", workerIds: ["worker-a"] } });
  const recoveredDone = await waitFor(() => { const job = jobDetail(recoveredJob.job_id); return ["Failed", "Completed"].includes(job.state) ? job : null; }, "recovered cache job terminal", 20000, 200);
  ok("backend.corrupt-cache-rejected-without-residue-then-recovers",
    corruptDone.state === "Failed" && JSON.stringify(corruptDone.error || corruptDone.result || "").includes("artifact_digest_mismatch")
    && corruptRuntime.runtime.residentArtifacts === 0 && corruptRuntime.runtime.activeReferences === 0
    && recoveredDone.state === "Completed",
    JSON.stringify({ corrupt: corruptDone.state, corruptError: corruptDone.error, recovered: recoveredDone.state }).slice(0, 900));

  /* ---------- 7. Desktop matrix/dark/collapsed while a real process runs ---------- */
  const matrixJob = preview("t12-preview-matrix", SOURCE, "discover", slowConfig("t12_matrix", 45000), {}, { placement: { mode: "required", workerIds: ["worker-a"] }, timeoutMs: 60000 });
  await waitRuntime("worker-a", (runtime) => runtime.activeProcesses >= 1, "matrix job active");
  await gotoWorkerPlugins();
  await page.getByTestId("node-runtime-artifacts").waitFor({ state: "visible" });
  for (const [name, width] of [["worker", 1280], ["worker", 1366], ["worker", 1440], ["worker", 1920]]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: 900 });
      await setMode(mode);
      const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth, text: document.querySelector('[data-testid="node-runtime-artifacts"]')?.innerText.replace(/\s+/g, " ").slice(0, 1600) || "" }));
      report.matrix.push({ view: "worker-runtime", width, mode, overflow: box.scroll > box.client + 1 });
      ok(`ui.worker-runtime-matrix-${width}-${mode}`, box.scroll <= box.client + 1 && box.text.includes("PID"), JSON.stringify(box).slice(0, 500));
    }
  }
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("dark");
  await shot("06-worker-runtime-active-dark-1440.png", { focus: '[data-testid="node-runtime-plugins"]' });
  await page.goto("/#/plugins");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugins-refresh").click();
  await page.getByTestId("plugins-runtime-artifacts").waitFor({ state: "visible" });
  for (const width of [1280, 1366, 1440, 1920]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: 900 });
      await setMode(mode);
      const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth, text: document.querySelector('[data-testid="plugins-runtime-panel"]')?.innerText.replace(/\s+/g, " ").slice(0, 1600) || "" }));
      report.matrix.push({ view: "plugin-center-runtime", width, mode, overflow: box.scroll > box.client + 1 });
      ok(`ui.plugin-center-runtime-matrix-${width}-${mode}`, box.scroll <= box.client + 1 && box.text.includes("PID"), JSON.stringify(box).slice(0, 500));
    }
  }
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await page.goto(`/#/plugin?id=${encodeURIComponent(SOURCE.id)}&version=${encodeURIComponent(SOURCE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugin-detail-refresh").click();
  await page.getByTestId("plugin-runtime-artifacts").waitFor({ state: "visible" });
  for (const width of [1280, 1366, 1440, 1920]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: 900 });
      await setMode(mode);
      const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth, text: document.querySelector('[data-testid="plugin-runtime-panel"]')?.innerText.replace(/\s+/g, " ").slice(0, 1600) || "" }));
      report.matrix.push({ view: "plugin-detail-runtime", width, mode, overflow: box.scroll > box.client + 1 });
      ok(`ui.plugin-detail-runtime-matrix-${width}-${mode}`, box.scroll <= box.client + 1 && box.text.includes("PID"), JSON.stringify(box).slice(0, 500));
    }
  }
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const collapsedOverflow = await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1);
  await shot("t12-collapsed-detail-1440.png", { dir: extraDir, focus: '[data-testid="plugin-runtime-panel"]' });
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  ok("ui.runtime-collapsed-sidebar-no-overflow", collapsedOverflow === false, String(collapsedOverflow));

  /* Cancel the long matrix job: cancellation also releases the process. */
  cancelJob(matrixJob.job_id);
  const cancelReleased = await waitRuntime("worker-a", (runtime) => runtimeIdle(runtime), "cancelled job residency zero", 15000);
  ok("backend.cancelled-job-releases-instances-and-references",
    cancelReleased.runtime.state === "idle" && cancelReleased.runtime.activeProcesses === 0
    && cancelReleased.runtime.activeReferences === 0 && cancelReleased.runtime.residentArtifacts === 0,
    JSON.stringify({ state: cancelReleased.runtime.state, releases: cancelReleased.runtime.releases.slice(0, 2) }).slice(0, 900));
  await page.goto("/#/plugins");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugins-refresh").click();
  await page.getByTestId("plugins-runtime-releases").waitFor({ state: "visible", timeout: 15000 });
  await shot("07-plugin-center-runtime-released-light-1440.png", { focus: '[data-testid="plugins-runtime-panel"]' });

  /* ---------- 8. Skeleton, error retry, keyboard/reduced-motion ---------- */
  let delayed = true;
  const catalogPattern = "**/api/v1/plugins/catalog*";
  await page.route(catalogPattern, async (route) => { if (delayed) { delayed = false; await sleep(1200); } await route.continue(); });
  await page.goto("/#/plugins");
  // A full reload forces a fresh catalog request so the skeleton state is
  // observable even though the SPA already cached the previous catalog.
  await page.reload();
  await page.getByTestId("plugins-skeleton").waitFor({ state: "visible", timeout: 6000 });
  const skeletonBusy = await page.getByTestId("plugins-skeleton").getAttribute("aria-busy");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  await page.unroute(catalogPattern);
  ok("ui.runtime-catalog-skeleton-aria-busy", skeletonBusy === "true", String(skeletonBusy));

  let failOnce = true;
  const failPattern = "**/api/v1/plugins/catalog*";
  const failRoute = async (route) => {
    if (failOnce) {
      failOnce = false;
      await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "injected_runtime_failure", kind: "unavailable", retryable: true, message: "注入运行时读取失败" } }) });
    } else {
      await route.continue();
    }
  };
  await page.route(failPattern, failRoute);
  // A reload boots a fresh SPA without a cached catalog, so the injected
  // failure produces the explicit recoverable error page (not a stale view).
  await page.reload();
  await page.getByTestId("plugins-error").waitFor({ state: "visible", timeout: 15000 });
  const errorText = (await page.getByTestId("plugins-error").innerText()).replace(/\s+/g, " ");
  await page.getByTestId("plugins-error-notice").getByRole("button", { name: "重试" }).click();
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  await page.unroute(failPattern);
  ok("ui.runtime-read-error-and-retry-recovers",
    (errorText.includes("读取插件目录失败") || errorText.includes("注入")) && (await page.getByTestId("plugins-runtime-panel").count()) === 1,
    errorText.slice(0, 400));

  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto(`/#/plugin?id=${encodeURIComponent(SOURCE.id)}&version=${encodeURIComponent(SOURCE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible", timeout: 20000 });
  const reduced = await page.evaluate(() => {
    const target = document.querySelector('[data-testid="plugin-runtime-panel"] .runtime-worker') || document.querySelector('[data-testid="plugin-runtime-panel"]');
    return target ? getComputedStyle(target).transitionDuration : "";
  });
  const focusable = await page.evaluate(() => {
    const controls = [...document.querySelectorAll('[data-testid="plugin-detail"] button, [data-testid="plugin-detail"] a[href], [data-testid="plugin-detail"] summary')];
    return controls.length;
  });
  await page.keyboard.press("Tab");
  const tabFocus = await page.evaluate(() => Boolean(document.activeElement && document.activeElement !== document.body));
  await page.emulateMedia({ reducedMotion: "no-preference" });
  const motionOff = !reduced || reduced.split(",").every((part) => part.trim() === "0s");
  ok("ui.runtime-reduced-motion-and-keyboard", motionOff && focusable >= 6 && tabFocus, JSON.stringify({ reduced, focusable, tabFocus }));

  /* ---------- 9. Crash while a native process is running ---------- */
  const crashJob = preview("t12-preview-crash", SOURCE, "discover", slowConfig("t12_crash", 30000), {}, { placement: { mode: "required", workerIds: ["worker-a"] }, timeoutMs: 60000 });
  const beforeCrash = await waitRuntime("worker-a", (runtime) => runtime.activeProcesses >= 1, "crash job active");
  workerA.killHard();
  const crashed = await waitFor(() => { const detail = nodeDetail("worker-a"); return detail.online === false ? detail : null; }, "worker-a offline after crash", 15000, 250);
  ok("backend.crashed-worker-runtime-resets-current-residency",
    crashed.plugins.runtime.state === "offline" && crashed.plugins.runtime.stale === true
    && crashed.plugins.runtime.loadedArtifacts === 0 && crashed.plugins.runtime.activeReferences === 0
    && crashed.plugins.runtime.activeProcesses === 0 && (crashed.plugins.runtime.artifacts || []).length === 0
    && crashed.plugins.runtime.lastReported.loadedArtifacts >= 1
    && crashed.plugins.runtime.lastReported.activeProcesses >= 1,
    JSON.stringify({ runtime: crashed.plugins.runtime }).slice(0, 1300));
  const crashCatalog = await waitFor(() => { const value = catalog(); return value.runtime.loadedArtifactCount === 0 && value.runtime.workers.some((worker) => worker.id === "worker-a" && worker.online === false) ? value : null; }, "catalog excludes offline worker from loaded counts", 10000, 250);
  ok("backend.crashed-worker-not-counted-loaded-in-plugin-center",
    crashCatalog.runtime.loadedArtifactCount === 0 && crashCatalog.runtime.loadedWorkerCount === 0
    && crashCatalog.runtime.workers.find((worker) => worker.id === "worker-a").online === false,
    JSON.stringify(crashCatalog.runtime.workers));
  await gotoWorkerPlugins("worker-a");
  await page.getByTestId("node-runtime-offline").waitFor({ state: "visible", timeout: 15000 });
  const offlineUi = await page.evaluate(() => ({
    notice: document.querySelector('[data-testid="node-runtime-offline"]')?.innerText.replace(/\s+/g, " ") || "",
    empty: document.querySelector('[data-testid="node-runtime-plugins-empty"]')?.innerText.replace(/\s+/g, " ") || "",
    html: document.querySelector('[data-testid="node-runtime-plugins"]')?.innerText.replace(/\s+/g, " ").slice(0, 900) || "",
  }));
  ok("ui.crashed-worker-runtime-shows-stale-zero",
    offlineUi.notice.includes("离线") && offlineUi.empty.includes("离线快照已过期")
    && !offlineUi.html.includes("PID ") && !offlineUi.html.includes("已加载 1"),
    JSON.stringify(offlineUi).slice(0, 900));
  await shot("08-worker-runtime-crashed-offline-light-1440.png", { focus: '[data-testid="node-runtime-plugins"]' });
  // Cancel the crashed job while worker-a is down; otherwise the scheduler may
  // legitimately reschedule it onto the restarted Worker and keep it loaded.
  const crashJobState = jobDetail(crashJob.job_id).state;
  if (!["Completed", "Failed", "Cancelled"].includes(crashJobState)) {
    try {
      cancelJob(crashJob.job_id);
      await waitFor(() => ["Completed", "Failed", "Cancelled"].includes(jobDetail(crashJob.job_id).state), "crash job terminal after cancel", 15000, 250);
    } catch { /* scheduler may already have moved it */ }
  }
  const workerA2 = new Proc("worker-a-restart", bin("flowra-worker"), ["--config", path.join(cluster, "worker-a.json"), "--console"], cluster);
  procs.push(workerA2);
  await workerA2.waitFor((event) => event.event === "started", "worker-a restart started", 20000);
  await waitFor(() => { const detail = nodeDetail("worker-a"); return detail.online === true ? detail : null; }, "worker-a back online", 20000, 250);
  const restarted = await waitRuntime("worker-a", (runtime) => runtimeIdle(runtime), "restarted worker runtime idle", 15000);
  ok("backend.restarted-worker-has-zero-resident-plugin-code",
    runtimeIdle(restarted.runtime) && restarted.runtime.counters.resets >= 0,
    JSON.stringify({ state: restarted.runtime.state, artifacts: restarted.runtime.artifacts, releases: restarted.runtime.releases.length }));
  /* The crashed job may be recovered/failed by the scheduler; cancel if still active. */
  note(`Crash job ${crashJob.job_id} terminal state after Worker crash (before optional cancel): ${crashJobState}. T12 does not alter scheduler recovery; only runtime cleanup is asserted.`);

  /* ---------- 10. Roles and restricted view ---------- */
  for (const [role, roleBase] of [["viewer", viewerBase], ["designer", designerBase], ["operator", operatorBase]]) {
    const ctx = await browser.newContext({ baseURL: roleBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
    const rolePage = await ctx.newPage(); track(rolePage);
    await rolePage.goto("/#/plugins");
    await rolePage.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
    const roleCenter = await rolePage.evaluate(() => ({
      runtime: document.querySelector('[data-testid="plugin-stat-runtime"]')?.textContent || "",
      panel: Boolean(document.querySelector('[data-testid="plugins-runtime-panel"]')),
      importEntry: Boolean(document.querySelector('[data-testid="plugin-import-open"]')),
    }));
    await rolePage.goto("/#/node?id=worker-a&tab=plugins");
    await rolePage.getByTestId("node-runtime-plugins").waitFor({ state: "visible", timeout: 20000 });
    const roleWorker = await rolePage.evaluate(() => document.querySelector('[data-testid="node-runtime-plugins"]')?.innerText.replace(/\s+/g, " ").slice(0, 500) || "");
    ok(`role.${role}.runtime-views-readable-readonly`,
      roleCenter.panel && roleCenter.runtime.length > 0 && roleCenter.importEntry === false
      && roleWorker.includes("运行时加载与实例化"),
      JSON.stringify({ roleCenter, roleWorker }));
    await ctx.close();
  }
  const deniedContext = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
  const deniedPage = await deniedContext.newPage(); track(deniedPage);
  await deniedPage.route("**/api/v1/studio", async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    if (body?.result?.readable) body.result.readable = body.result.readable.filter((kind) => kind !== "plugin" && kind !== "node");
    await route.fulfill({ response, json: body });
  });
  await deniedPage.goto("/");
  await deniedPage.getByLabel("账号", { exact: true }).fill("admin");
  await deniedPage.getByLabel("密码", { exact: true }).fill(password);
  await deniedPage.getByRole("button", { name: "登录", exact: true }).click();
  await deniedPage.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  await deniedPage.goto("/#/plugins");
  await deniedPage.getByTestId("permission-denied").waitFor({ state: "visible", timeout: 15000 });
  const deniedText = await deniedPage.getByTestId("permission-denied").innerText();
  ok("ui.restricted-identity-plugin-runtime-page-denied", deniedText.includes("无权访问") && (await deniedPage.getByTestId("plugins-runtime-panel").count()) === 0, deniedText.slice(0, 240));
  await deniedContext.close();

  /* ---------- 11. Icons/accessibility/screenshots and console hygiene ---------- */
  await page.goto("/#/plugins");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  const audit = await page.evaluate(() => ({
    images: document.querySelectorAll('[data-testid="plugins-page"] img').length,
    letterAvatars: [...document.querySelectorAll('[data-testid="plugins-page"] .avatar')].map((el) => el.textContent.trim()).filter(Boolean).length,
    icons: [...document.querySelectorAll('[data-testid="plugins-runtime-panel"] svg use')].map((el) => el.getAttribute("href")),
    unnamed: [...document.querySelectorAll('[data-testid="plugins-runtime-panel"] button, [data-testid="plugins-runtime-panel"] a[href]')].filter((el) => !(el.textContent || "").trim() && !el.getAttribute("aria-label")).length,
    controls: document.querySelectorAll('[data-testid="plugins-runtime-panel"] button, [data-testid="plugins-runtime-panel"] a[href]').length,
    overflow: document.documentElement.scrollWidth > document.documentElement.clientWidth + 1,
  }));
  ok("ui.runtime-icons-accessible-names-no-images",
    audit.images === 0 && audit.letterAvatars === 0 && audit.unnamed === 0 && audit.controls >= 3
    && audit.icons.length >= 1 && audit.icons.every((href) => href?.startsWith("#i-")) && audit.overflow === false,
    JSON.stringify(audit));
  ok("ui.no-page-errors", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  const serious = report.consoleErrors.filter((text) => !/Failed to load resource|injected_runtime_failure|500|net::ERR_FAILED/.test(text));
  ok("ui.no-serious-console-errors", serious.length === 0, JSON.stringify(serious));
  note(`Console errors observed: ${report.consoleErrors.length}; all are expected injected 500/network noise: ${JSON.stringify(report.consoleErrors.slice(0, 8))}`);

  finalOk = true;
  report.ok = true;
} catch (error) {
  report.failures.push(String(error?.stack || error));
  console.error(error);
  process.exitCode = 1;
  try { if (page) await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: false }); } catch { /* ignore */ }
} finally {
  try { if (browser) await browser.close(); } catch { /* ignore */ }
  for (const proc of [...procs].reverse()) { try { await proc.stop(); } catch { /* ignore */ } }
  try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
  report.finishedAt = new Date().toISOString();
  try { fs.mkdirSync(evidenceDir, { recursive: true }); fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2) + "\n"); } catch { /* ignore */ }
  if (finalOk) console.log(JSON.stringify({ ok: true, assertions: Object.keys(report.assertions).length, screenshots: report.screenshots.length, extraScreenshots: report.extraScreenshots.length, pageErrors: report.pageErrors.length, consoleErrors: report.consoleErrors.length }));
}
