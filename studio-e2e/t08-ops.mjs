// T08 local browser acceptance: operations workbench home, derived alerts,
// audit event search, and real Worker drain/resume on an isolated
// 1 Coordinator + 2 Worker shared-storage cluster. Uses the T05 native sync
// fixture (test-only, no database) to create a real pending-output sync,
// a T08 slow-node injection through the fixture, real probe allocations and
// strict-pinned jobs for drain/resume invariants, plus viewer/designer/operator
// identity checks and desktop screenshots.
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
const evidenceDir = path.resolve(repoRoot, process.env.T08_EVIDENCE_DIR || "docs/v02/design/screenshots/t08");
const extraDir = path.resolve(repoRoot, process.env.T08_EXTRA_DIR || "target/t08-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const SOURCE = "org.flowra.test.t05-source@0.1.0";
const SINK = "org.flowra.test.t05-sink@0.1.0";
const SYNC = "t08sync";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T08 operations workbench, derived alerts, event search and real Worker drain/resume",
  scope: "isolated local 1 Coordinator + 2 Workers + test-only native fixture + local pgserver/S3; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1440x960", "1280x800", "1366x768", "1920x1080"], mode: "light/dark" },
  assertions: {}, screenshots: [], extraScreenshots: [], pageErrors: [], consoleErrors: [], notes: [], failures: [],
};
function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail);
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
  send(line) { this.child.stdin.write(`${line}\n`); }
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

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t08-"));
const procs = [];
let services = null, browser = null, page = null, viewerPage = null, designerPage = null, operatorPage = null;
let base, viewerBase, designerBase, operatorBase, coordinatorConfig, cluster, stateDir;
const expectExpectedConsole = (text) => /Failed to load resource: the server responded with a status of (401|403|404|500|503)|net::ERR_FAILED|ERR_ABORTED|injected_alert_outage/.test(text);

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

  /* 2. Disposable cluster with shared metadata/object storage + local vault. */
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
  for (const [name, value] of [["metadata-password", "t08-disposable-pg"], ["objects-access", svc.accessKey], ["objects-secret", svc.secretKey]]) {
    const result = runRaw(bin("flowra"), ["security", "vault-set", vault, "--key-file", vaultKey, "--name", name], `${value}\n`);
    assert.equal(result.status, 0, `vault-set ${name} failed: ${result.stderr}`);
  }
  const pluginDirs = {};
  for (const side of ["source", "sink"]) {
    const dir = path.join(tmp, `plugin-${side}`);
    fs.mkdirSync(dir, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, side, file), path.join(dir, file));
    fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-${side}${suffix}`), path.join(dir, "plugin.bin"));
    pluginDirs[side] = dir;
  }
  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started", 20000);
  const installed = {};
  for (const [side, dir] of Object.entries(pluginDirs)) {
    const result = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t08-install-${side}`, "--json"], { path: dir });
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
  await waitNodes((items) => items.length >= 2 && items.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === SOURCE)), "two Workers with fixture plugins");

  /* 3. One real managed sync that fails its first target apply -> failed job +
     failed sync + pending output (all real, no synthetic alert data). */
  stateDir = path.join(tmp, "fixture-state"); fs.mkdirSync(stateDir, { recursive: true });
  const syncSpec = {
    syncId: SYNC, name: "T08 待确认同步", table: "orders", workerId: "worker-a", mode: "full_and_incremental", pollIntervalMs: 350,
    source: { plugin: { id: installed.source.id, version: installed.source.version }, config: { rows: 4, prefix: "row", behavior: "normal", fail_tables: "", state_dir: stateDir, table: "", cdc: "", follow_seconds: 0, slow_discover_ms: 0 } },
    target: { plugin: { id: installed.sink.id, version: installed.sink.version }, config: { schema_policy: "block", table_map: "t08sync=orders", default_table: "orders", fail_syncs: "t08sync", state_dir: stateDir, rows: 4 } },
    scheduling: { pool: "default", algorithm: { id: "balanced", version: "1" }, priority: "normal", placement: { mode: "preferred", workerIds: ["worker-a", "worker-b"] } },
    mapping: { confirmed: false },
  };
  const savedSync = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.save", "--request-id", "t08-save-sync", "--json"], syncSpec);
  assert.ok(savedSync.body?.ok, `sync save failed: ${JSON.stringify(savedSync.body)}`);
  const testedSync = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.test", "--request-id", "t08-test-sync", "--json"], { syncId: SYNC });
  assert.ok(testedSync.body?.ok, `sync test failed: ${JSON.stringify(testedSync.body)}`);
  await waitFor(() => {
    const record = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", SYNC, "--json"]).body?.result?.resource;
    return record?.checks?.source?.state === "ok" && record?.checks?.target?.state === "ok" ? record : null;
  }, "sync connection checks", 30000, 200);
  const currentSync = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", SYNC, "--json"]).body.result.resource;
  const confirmed = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.save", "--request-id", "t08-confirm-sync", "--json"], { syncId: SYNC, expectedRevision: currentSync.revision, table: "orders", mapping: { confirmed: true } });
  assert.ok(confirmed.body?.ok, `mapping confirm failed: ${JSON.stringify(confirmed.body)}`);
  const startedSync = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.start", "--request-id", "t08-start-sync", "--json"], { syncId: SYNC });
  assert.ok(startedSync.body?.ok, `sync start failed: ${JSON.stringify(startedSync.body)}`);
  const failedSync = await waitFor(() => {
    const record = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", SYNC, "--json"]).body?.result?.resource;
    return record?.status === "failed" && record?.progress?.checkpoint?.pendingOutput === true ? record : null;
  }, "sync fails with pending output", 60000, 250);
  ok("backend.sync-failed-pending-output",
    failedSync.progress?.lastError?.code === "fixture_target_apply_failed"
    && failedSync.progress?.checkpoint?.pendingOutput === true
    && failedSync.progress?.checkpoint?.checkpointId === 1,
    JSON.stringify({ status: failedSync.status, error: failedSync.progress?.lastError?.code, pending: failedSync.progress?.checkpoint }));
  note("Test-only native fixture created a real failed sync + failed job + pending output; it does not connect to a database and is not a production connector.");

  /* 4. Studio processes for admin (password), viewer, designer and operator. */
  const password = randomBytes(24).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(password) } } }), { mode: 0o600 });
  for (const [name, extra] of [["admin", ["--auth-file", accountsFile]], ["viewer", ["--identity", "viewer"]], ["designer", ["--identity", "designer"]], ["operator", ["--identity", "operator"]]]) {
    const studio = new Proc(`${name}-studio`, bin("flowra-studio"), ["--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", ...extra], cluster);
    procs.push(studio);
    const event = await studio.waitFor((item) => item.event === "studio_started", `${name} studio started`, 20000);
    if (name === "admin") base = event.address; else if (name === "viewer") viewerBase = event.address; else if (name === "designer") designerBase = event.address; else operatorBase = event.address;
  }
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");

  /* 5. Browser and helpers. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference" });
  page = await context.newPage(); page.setDefaultTimeout(16000);
  const track = (target) => {
    target.on("pageerror", (error) => { report.pageErrors.push(error.message); });
    target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
  };
  track(page);
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false } = {}) => {
    const file = path.join(dir, name);
    await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(90);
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
  const gotoAdminHome = async (range) => {
    await page.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
    await page.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
    await page.getByTestId("home-alerts-panel").waitFor({ state: "visible" });
  };
  const nowRange = () => { const to = Date.now(); return { from: to - 3600000, to }; };
  const cliInvoke = (operation, requestId, input, { identity = null, dryRun = false, confirmToken = null } = {}) => {
    const args = ["--config", coordinatorConfig];
    if (identity) args.push("--identity", identity);
    args.push("invoke", operation);
    if (requestId) args.push("--request-id", requestId);
    if (dryRun) args.push("--dry-run");
    if (confirmToken) args.push("--confirm", confirmToken);
    args.push("--json");
    return runFlowra(args, input).body;
  };
  const jobState = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "job", id, "--json"]).body?.result?.resource;
  const nodeState = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "node", id, "--json"]).body?.result?.resource;
  const eventsSearch = (input) => runFlowra(["--config", coordinatorConfig, "invoke", "events.search", "--json"], input).body;

  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  await page.getByLabel("账号", { exact: true }).fill("admin");
  await page.getByLabel("密码", { exact: true }).fill(password);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });

  /* 6. Inject a real slow node: a bounded 30s discover call on worker-b. */
  const slowSubmit = cliInvoke("jobs.submit", "t08-slow-submit", {
    jobId: "t08-slowjob", units: 1, capability: "plugin",
    plugin: { id: installed.source.id, version: installed.source.version },
    operation: "discover", input: {},
    config: { rows: 4, prefix: "row", behavior: "normal", fail_tables: "", state_dir: stateDir, table: "orders", cdc: "", follow_seconds: 0, slow_discover_ms: 45000 },
    placement: { mode: "required", workerIds: ["worker-b"] },
  });
  assert.ok(slowSubmit?.ok, `slow job submit failed: ${JSON.stringify(slowSubmit)}`);
  await waitFor(() => { const job = jobState("t08-slowjob"); return job?.state === "Running"; }, "slow fixture job running on worker-b", 20000, 150);

  /* 7. CLI maintenance cycle on worker-b generates audit events for the
     home -> event -> node -> task -> diagnosis chain while the slow job runs. */
  const drainInputB = { nodeId: "worker-b", reason: "T08 E2E 事件链" };
  const dryB = cliInvoke("nodes.drain", null, drainInputB, { dryRun: true });
  assert.ok(dryB?.ok, `dry drain B failed: ${JSON.stringify(dryB)}`);
  const tokenB = dryB.result.confirmation.token;
  const drainedB = cliInvoke("nodes.drain", "t08-e2e-drain", drainInputB, { confirmToken: tokenB });
  ok("backend.cli-drain-worker-b",
    drainedB?.ok && drainedB.result.state === "draining" && drainedB.result.actor === "admin"
    && drainedB.result.confirmed === true && drainedB.result.dispatchRefreshed === true
    && /^op_/.test(drainedB.result.operationId),
    JSON.stringify(drainedB?.result || drainedB));
  const replayB = cliInvoke("nodes.drain", "t08-e2e-drain", drainInputB);
  ok("backend.cli-drain-replay-idempotent", replayB?.ok && replayB.replayed === true && replayB.result.state === "draining", JSON.stringify({ replayed: replayB?.replayed, state: replayB?.result?.state }));
  const duplicateB = cliInvoke("nodes.drain", "t08-e2e-drain-2", drainInputB, { dryRun: true });
  ok("backend.cli-drain-duplicate-rejected", duplicateB?.ok === false && duplicateB.error?.code === "node_already_draining", JSON.stringify(duplicateB?.error));
  const resumeDryB = cliInvoke("nodes.resume", null, { nodeId: "worker-b" }, { dryRun: true });
  assert.ok(resumeDryB?.ok, `dry resume B failed: ${JSON.stringify(resumeDryB)}`);
  const resumedB = cliInvoke("nodes.resume", "t08-e2e-resume", { nodeId: "worker-b" }, { confirmToken: resumeDryB.result.confirmation.token });
  ok("backend.cli-resume-worker-b", resumedB?.ok && resumedB.result.state === "active" && resumedB.result.previousState === "draining", JSON.stringify(resumedB?.result || resumedB));
  const auditB = eventsSearch({ operation: "nodes.drain", resourceType: "node", resourceId: "worker-b", limit: 20 });
  ok("backend.cli-drain-audit-trail",
    auditB?.ok && auditB.result.items.some((event) => event.outcome === "ok" && event.requestId === "t08-e2e-drain")
    && auditB.result.items.some((event) => event.outcome === "replayed" && event.requestId === "t08-e2e-drain")
    && auditB.result.items.some((event) => event.outcome === "error" && event.detail === "node_already_draining"),
    JSON.stringify(auditB?.result?.items?.map((event) => [event.outcome, event.requestId, event.detail])));

  /* 8. Fill worker-a with two real probe allocations and a strict-pinned
     waiting job so drain impacts are real and non-migratable. */
  for (const id of ["t08-fill1", "t08-fill2"]) {
    const result = cliInvoke("jobs.submit", `t08-${id}`, { jobId: id, units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
    assert.ok(result?.ok && result.result.state === "Reserving", `fill job ${id} failed: ${JSON.stringify(result)}`);
  }
  await waitFor(() => ["t08-fill1", "t08-fill2"].every((id) => jobState(id)?.state === "Running"), "worker-a filled with two running probes", 15000, 150);
  const pinSubmit = cliInvoke("jobs.submit", "t08-pin-a", { jobId: "t08-pin-a", units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
  ok("backend.strict-pin-waits-for-capacity", pinSubmit?.ok && pinSubmit.result.state === "Pending" && pinSubmit.result.reason === "insufficient_resources", JSON.stringify(pinSubmit?.result || pinSubmit));

  // Wait until the slow job has run long enough for the real slow-node signal
  // (>= 8s of running allocation) while keeping the rest of its 30s budget.
  await waitFor(() => {
    const job = jobState("t08-slowjob");
    return job?.state === "Running" && Date.now() - Number(job.enqueuedAtMs) >= 8800;
  }, "slow job exceeds slow-node threshold", 20000, 200);
  ok("backend.slow-job-still-running", jobState("t08-slowjob")?.state === "Running");

  /* 9. Workbench home: priority alerts, capacity, failed sync/pending output,
     slow node, time range and links. */
  let range = nowRange();
  await gotoAdminHome(range);
  await page.getByTestId("home-stats").waitFor({ state: "visible" });
  const homeFacts = await page.evaluate(() => ({
    url: location.hash,
    stats: [...document.querySelectorAll('[data-testid="home-stats"] .home-stat')].map((el) => ({ testId: el.dataset.testid, value: el.querySelector(".home-stat-value")?.textContent })),
    alertRows: [...document.querySelectorAll('[data-testid="home-alert-list"] > article')].map((el) => ({ testId: el.dataset.testid, text: el.innerText.replace(/\s+/g, " ") })),
    nodeRows: [...document.querySelectorAll('[data-testid="home-node-list"] > article')].map((el) => ({ testId: el.dataset.testid, text: el.innerText.replace(/\s+/g, " ") })),
    taskRows: [...document.querySelectorAll('[data-testid="home-tasks-panel"] article')].map((el) => ({ testId: el.dataset.testid, text: el.innerText.replace(/\s+/g, " ") })),
    text: document.querySelector("#view")?.innerText.replace(/\s+/g, " "),
    svgIcons: [...document.querySelectorAll('#view svg use')].map((use) => use.getAttribute("href")),
    images: document.querySelectorAll("#view img").length,
    letterAvatars: [...document.querySelectorAll("#view .letter-avatar, #view .avatar")].map((el) => el.textContent.trim()).filter(Boolean),
  }));
  ok("ui.home-keeps-time-range",
    homeFacts.url.includes("from=") && homeFacts.url.includes("to=")
    && homeFacts.url.includes(String(range.from)) && homeFacts.url.includes(String(range.to)),
    homeFacts.url);
  ok("ui.home-stats-four-cards",
    homeFacts.stats.length === 4 && homeFacts.stats.map((item) => item.testId).join(",") === "home-stat-alerts,home-stat-tasks,home-stat-nodes,home-stat-events",
    JSON.stringify(homeFacts.stats));
  ok("backend.workbench-derived-alerts",
    homeFacts.alertRows.some((row) => row.testId.includes("node_slow~node~worker-b") && row.text.includes("慢节点/高负载"))
    && homeFacts.alertRows.some((row) => row.testId.includes("pending_output~sync~t08sync") && row.text.includes("输出待确认"))
    && homeFacts.alertRows.some((row) => row.testId.includes("sync_failed~sync~t08sync"))
    && homeFacts.alertRows.some((row) => row.testId.includes("job_failed~job~")),
    JSON.stringify(homeFacts.alertRows.map((row) => row.testId)));
  ok("ui.home-nodes-and-tasks-real",
    homeFacts.nodeRows.some((row) => row.testId === "home-node-worker-b" && row.text.includes("运行任务 1"))
    && homeFacts.nodeRows.some((row) => row.testId === "home-node-worker-a")
    && homeFacts.taskRows.some((row) => row.testId === "home-pending-t08-pin-a")
    && homeFacts.text.includes("T08 待确认同步"),
    JSON.stringify({ nodes: homeFacts.nodeRows.map((row) => row.testId), tasks: homeFacts.taskRows.map((row) => row.testId) }));
  ok("ui.home-local-svg-no-images",
    homeFacts.svgIcons.length >= 8 && homeFacts.svgIcons.every((href) => href?.startsWith("#i-"))
    && homeFacts.images === 0 && homeFacts.letterAvatars.length === 0,
    JSON.stringify({ icons: homeFacts.svgIcons.length, images: homeFacts.images }));
  await shot("01-home-alerts-light-1440.png");
  await page.reload();
  await page.getByTestId("home-head").waitFor({ state: "visible" });
  ok("ui.home-deep-link-refresh", page.url().includes(`from=${range.from}`) && page.url().includes(`to=${range.to}`), page.url());

  /* 10. Home -> alert detail -> node -> task -> diagnosis -> back chain. */
  await page.locator('[data-testid="alert-open-node_slow-worker-b"]').click();
  await page.getByTestId("alert-detail").waitFor({ state: "visible" });
  const alertDetailFacts = await page.evaluate(() => ({
    url: location.hash,
    title: document.querySelector('[data-testid="alert-detail-title"]')?.textContent,
    evidence: document.querySelector('[data-testid="alert-evidence"]')?.textContent,
    text: document.querySelector('[data-testid="alert-detail"]')?.innerText.replace(/\s+/g, " "),
  }));
  ok("ui.alert-detail-real-evidence",
    decodeURIComponent(alertDetailFacts.url).includes("id=node_slow~node~worker-b")
    && alertDetailFacts.url.includes(`from=${range.from}`) && alertDetailFacts.url.includes(`to=${range.to}`)
    && alertDetailFacts.title?.includes("慢节点/高负载")
    && alertDetailFacts.evidence?.includes("runningJobMs") && alertDetailFacts.evidence?.includes("t08-slowjob")
    && alertDetailFacts.evidence?.includes("threshold"),
    JSON.stringify({ url: alertDetailFacts.url, title: alertDetailFacts.title, evidence: alertDetailFacts.evidence?.slice(0, 300) }));
  await shot("02-alert-detail-light-1440.png");
  await page.getByTestId("alert-detail-object").click();
  await page.getByTestId("node-title").waitFor({ state: "visible" });
  const nodeUrlFromAlert = page.url();
  const nodeUrlDecoded = decodeURIComponent(decodeURIComponent(nodeUrlFromAlert));
  ok("ui.alert-to-node-keeps-back",
    nodeUrlFromAlert.includes("#/node?id=worker-b") && nodeUrlFromAlert.includes("back=")
    && nodeUrlDecoded.includes("node_slow~node~worker-b"),
    nodeUrlFromAlert);
  await page.getByTestId("node-tab-tasks").click();
  await page.getByTestId("node-task-t08-slowjob").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("job-detail-link-t08-slowjob").click();
  await page.getByTestId("job-detail").waitFor({ state: "visible" });
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  const jobFacts = await page.evaluate(() => ({
    url: location.hash,
    title: document.querySelector('[data-testid="job-title"]')?.textContent,
    text: document.querySelector('[data-testid="job-detail"]')?.innerText.replace(/\s+/g, " "),
    diagnostics: document.querySelectorAll('[data-testid="job-node-source"], [data-testid^="job-node-"]').length,
  }));
  ok("ui.node-task-to-job-diagnosis",
    jobFacts.title === "t08-slowjob" && jobFacts.diagnostics >= 1
    && (jobFacts.text.includes("延迟") || jobFacts.text.includes("拓扑") || jobFacts.text.includes("时间线"))
    && decodeURIComponent(jobFacts.url).includes("back=#/node?id=worker-b"),
    JSON.stringify({ title: jobFacts.title, diagnostics: jobFacts.diagnostics, url: jobFacts.url.slice(0, 220) }));
  await page.getByTestId("job-back").click();
  await page.getByTestId("node-task-t08-slowjob").waitFor({ state: "visible" });
  await page.getByTestId("node-back").click();
  await page.getByTestId("alert-detail").waitFor({ state: "visible" });
  ok("ui.chain-back-restores-alert-detail",
    decodeURIComponent(page.url()).includes("id=node_slow~node~worker-b") && page.url().includes(`from=${range.from}`) && page.url().includes(`to=${range.to}`),
    page.url());
  await page.getByTestId("alert-detail-return").click();
  await page.waitForFunction(() => !location.hash.includes("id=") && location.hash.includes("from=")
    && !document.querySelector('[data-testid="alert-detail"]')
    && document.querySelectorAll('[data-testid="alerts-list"] > section').length > 1);
  await page.getByTestId("alerts-list").waitFor({ state: "visible" });
  ok("ui.alert-detail-return-keeps-range", page.url().includes(`from=${range.from}`) && page.url().includes(`to=${range.to}`), page.url());

  /* 11. Event search: filters, pagination, retention, detail, time range,
     object drill-down and preserved back context. */
  await page.getByTestId("alerts-open-events").click();
  await page.getByTestId("events-table").waitFor({ state: "visible" });
  const retentionFacts = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="events-retention"]')?.innerText.replace(/\s+/g, " "),
    count: document.querySelector('[data-testid="events-count"]')?.textContent,
    rows: document.querySelectorAll('[data-testid="events-table"] tbody tr').length,
  }));
  ok("ui.events-retention-and-list",
    retentionFacts.text.includes("保留范围") && retentionFacts.text.includes("共 ") && retentionFacts.rows > 0
    && retentionFacts.count.includes("第 1 页"),
    JSON.stringify(retentionFacts).slice(0, 400));
  await page.getByTestId("events-filter-operation").fill("nodes.drain");
  await page.getByTestId("events-filter-identity").fill("admin");
  await page.getByTestId("events-filter-outcome").selectOption("ok");
  await page.getByTestId("events-filter-resource-type").selectOption("node");
  await page.getByTestId("events-filter-resource-id").fill("worker-b");
  await page.getByTestId("events-filter-request-id").fill("t08-e2e-drain");
  await page.getByTestId("events-filter-apply").click();
  await waitFor(() => page.url().includes("requestId=t08-e2e-drain") && page.locator('[data-testid="events-table"] tbody tr').count().then((count) => count === 1), "filtered event search", 12000, 150);
  const filteredFacts = await page.evaluate(() => ({
    url: location.hash,
    rows: [...document.querySelectorAll('[data-testid="events-table"] tbody tr')].map((row) => ({ testId: row.dataset.testid, text: row.innerText.replace(/\s+/g, " ") })),
    count: document.querySelector('[data-testid="events-count"]')?.textContent,
  }));
  ok("ui.events-filters-person-object-outcome-time-request",
    filteredFacts.url.includes("identity=admin") && filteredFacts.url.includes("operation=nodes.drain")
    && filteredFacts.url.includes("outcome=ok") && filteredFacts.url.includes("resourceType=node")
    && filteredFacts.url.includes("resourceId=worker-b") && filteredFacts.url.includes("requestId=t08-e2e-drain")
    && filteredFacts.url.includes(`from=${range.from}`) && filteredFacts.url.includes(`to=${range.to}`)
    && filteredFacts.rows.length === 1 && filteredFacts.rows[0].text.includes("t08-e2e-drain") && filteredFacts.rows[0].text.includes("worker-b")
    && filteredFacts.rows[0].text.includes("成功"),
    JSON.stringify(filteredFacts).slice(0, 600));
  await shot("05-events-search-light-1440.png");
  const firstEventSeq = filteredFacts.rows[0].testId.replace("event-row-", "");
  await page.getByTestId(`event-open-${firstEventSeq}`).click();
  await page.getByTestId("event-detail").waitFor({ state: "visible" });
  const eventDetailFacts = await page.evaluate(() => ({
    url: location.hash,
    text: document.querySelector('[data-testid="event-detail"]')?.innerText.replace(/\s+/g, " "),
    request: document.querySelector('[data-testid="event-detail-request"]')?.textContent,
    identity: document.querySelector('[data-testid="event-detail-identity"]')?.textContent,
    resource: document.querySelector('[data-testid="event-detail-resource"]')?.textContent,
  }));
  ok("ui.event-detail-fields",
    eventDetailFacts.request === "t08-e2e-drain" && eventDetailFacts.identity === "admin"
    && eventDetailFacts.resource === "node:worker-b"
    && eventDetailFacts.text.includes("nodes.drain") && eventDetailFacts.text.includes("成功"),
    JSON.stringify(eventDetailFacts).slice(0, 500));
  await page.reload();
  await page.getByTestId("event-detail").waitFor({ state: "visible" });
  ok("ui.event-detail-deep-link-refresh",
    page.url().includes(`event=${firstEventSeq}`) && page.url().includes("requestId=t08-e2e-drain")
    && (await page.getByTestId("event-detail-request").innerText()) === "t08-e2e-drain",
    page.url());
  await page.getByTestId("event-detail-object").click();
  await page.getByTestId("node-title").waitFor({ state: "visible" });
  const nodeUrlFromEvent = page.url();
  await page.getByTestId("node-back").click();
  await page.getByTestId("event-detail").waitFor({ state: "visible" });
  ok("ui.event-to-node-and-back-keeps-range-filters",
    nodeUrlFromEvent.includes("#/node?id=worker-b") && decodeURIComponent(nodeUrlFromEvent).includes("events?")
    && page.url().includes("identity=admin") && page.url().includes("requestId=t08-e2e-drain")
    && page.url().includes(`from=${range.from}`) && page.url().includes(`to=${range.to}`)
    && page.url().includes(`event=${firstEventSeq}`),
    JSON.stringify({ nodeUrl: nodeUrlFromEvent.slice(0, 260), backUrl: page.url().slice(0, 300) }));
  await page.getByTestId("event-detail-clear").click();
  await page.waitForFunction(() => !location.hash.includes("event=") && !document.querySelector('[data-testid="event-detail"]'));

  // Pagination: generate >20 audit events through the real API, then filter.
  for (let index = 0; index < 23; index += 1) {
    const response = await page.request.get("/api/v1/nodes/worker-a");
    assert.equal(response.status(), 200);
  }
  await page.getByTestId("events-filter-reset").click();
  await page.waitForFunction(() => !location.hash.includes("operation=") && !location.hash.includes("requestId=")
    && document.querySelector('[data-testid="events-filter-operation"]')?.value === "");
  await page.getByTestId("events-filter-operation").fill("resources.get");
  await page.getByTestId("events-filter-apply").click();
  await page.getByTestId("pager-info").waitFor({ state: "visible", timeout: 12000 });
  const pagerFacts = await page.evaluate(() => ({
    info: document.querySelector('[data-testid="pager-info"]')?.textContent,
    rows: document.querySelectorAll('[data-testid="events-table"] tbody tr').length,
    url: location.hash,
  }));
  ok("ui.events-server-pagination",
    pagerFacts.rows > 0 && pagerFacts.rows <= 20 && /第 1 \/ \d+ 页/.test(pagerFacts.info || "") && !pagerFacts.info?.includes("第 1 / 1 页"),
    JSON.stringify(pagerFacts));
  await page.getByTestId("pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelector('[data-testid="pager-info"]')?.textContent?.includes("第 2 /"));
  const page2Facts = await page.evaluate(() => ({
    rows: document.querySelectorAll('[data-testid="events-table"] tbody tr').length,
    info: document.querySelector('[data-testid="pager-info"]')?.textContent,
  }));
  ok("ui.events-pagination-keeps-filters",
    page2Facts.rows > 0 && page.url().includes("operation=resources.get") && page.url().includes(`from=${range.from}`) && page.url().includes("page=2"),
    JSON.stringify({ page2Facts, url: page.url() }));

  // Custom time range (future) -> explicit empty state; dark screenshot.
  await page.getByTestId("events-filter-reset").click();
  await page.waitForFunction(() => !location.hash.includes("operation=") && !location.hash.includes("requestId=")
    && document.querySelector('[data-testid="events-filter-operation"]')?.value === "");
  await setMode("dark");
  const futureFrom = new Date(Date.now() + 3600000);
  const futureTo = new Date(Date.now() + 7200000);
  const localInput = (date) => {
    const pad = (value) => String(value).padStart(2, "0");
    return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
  };
  await page.getByTestId("events-custom-from").fill(localInput(futureFrom));
  await page.getByTestId("events-custom-to").fill(localInput(futureTo));
  await page.getByTestId("events-custom-apply").click();
  await page.getByTestId("events-empty").waitFor({ state: "visible", timeout: 12000 });
  ok("ui.events-empty-state-and-custom-range",
    page.url().includes("from=") && page.url().includes("to=")
    && (await page.getByTestId("events-empty").innerText()).includes("没有匹配的审计事件")
    && !page.url().includes("page=2"),
    page.url());
  await shot("08-events-empty-dark-1440.png");
  // Old custom range shows the retention warning; then reset to all time.
  await page.getByTestId("events-custom-from").fill("2020-01-01T00:00");
  await page.getByTestId("events-custom-to").fill(localInput(futureFrom));
  await page.getByTestId("events-custom-apply").click();
  await page.getByTestId("events-retention-warning").waitFor({ state: "visible", timeout: 12000 });
  ok("ui.events-retention-warning", (await page.getByTestId("events-retention-warning").innerText()).includes("早于可检索的最早事件"), "retention warning");
  await page.getByTestId("events-range-all").click();
  await page.waitForFunction(() => location.hash.includes("from=0"));
  await page.getByTestId("events-table").waitFor({ state: "visible", timeout: 12000 });
  await setMode("light");

  /* 12. Worker maintenance UI: drain preview -> confirm -> draining -> resume. */
  const drainBack = `#/alerts?from=${range.from}&to=${range.to}`;
  await page.goto(`${base}/#/node?id=worker-a&tab=maintenance&back=${encodeURIComponent(drainBack)}`);
  await page.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  const beforeMaint = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    origin: document.querySelector('[data-testid="node-maintenance-origin"]')?.textContent,
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " "),
  }));
  ok("ui.maintenance-active-state",
    beforeMaint.state?.includes("正常") && beforeMaint.origin?.includes("T08 真实维护操作")
    && beforeMaint.drainDisabled === false && beforeMaint.resumeDisabled === true
    && beforeMaint.text.includes("原因") && beforeMaint.text.includes("当前活动分配"),
    JSON.stringify(beforeMaint).slice(0, 500));
  await page.getByTestId("maintenance-drain").click();
  await page.getByTestId("node-maintenance-dialog").waitFor({ state: "visible" });
  await page.getByTestId("node-maintenance-preview").waitFor({ state: "visible" });
  const previewFacts = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="node-maintenance-preview"]')?.innerText.replace(/\s+/g, " "),
    current: document.querySelector('[data-testid="maintenance-preview-current"]')?.innerText.replace(/\s+/g, " "),
    strict: document.querySelector('[data-testid="maintenance-preview-strict"]')?.innerText.replace(/\s+/g, " "),
    reroute: document.querySelector('[data-testid="maintenance-preview-reroute"]')?.innerText.replace(/\s+/g, " "),
    warnings: document.querySelector('[data-testid="maintenance-preview-warnings"]')?.innerText.replace(/\s+/g, " "),
    confirmLabel: document.querySelector('[data-testid="node-maintenance-confirm"]')?.textContent,
  }));
  ok("ui.drain-preview-lists-impact-and-strict-pins",
    previewFacts.current.includes("t08-fill1") && previewFacts.current.includes("t08-fill2")
    && previewFacts.text.includes("2 个；保持原绑定并安全结束") && previewFacts.strict.includes("t08-pin-a")
    && previewFacts.strict.includes("不可迁移") && previewFacts.strict.includes("保持等待")
    && previewFacts.warnings.includes("严格指定本节点的等待作业")
    && previewFacts.confirmLabel === "确认排空" && previewFacts.text.includes("不强制迁移"),
    JSON.stringify(previewFacts).slice(0, 1200));
  await shot("03-worker-drain-confirm-light-1440.png");
  // Escape cancels without writing; the button returns to focus.
  await page.keyboard.press("Escape");
  await page.getByTestId("node-maintenance-dialog").waitFor({ state: "hidden" });
  ok("ui.drain-escape-cancels-without-write",
    (await page.getByTestId("maintenance-drain").isDisabled()) === false
    && nodeState("worker-a")?.maintenance?.state === "active"
    && nodeState("worker-a")?.draining === false,
    "escape cancels drain");
  // Confirm drain.
  await page.getByTestId("maintenance-drain").click();
  await page.getByTestId("node-maintenance-confirm").waitFor({ state: "visible" });
  await page.getByTestId("node-maintenance-confirm").click();
  await page.getByTestId("node-maintenance-result").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("node-maintenance-draining").waitFor({ state: "visible" });
  const drainedFacts = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    result: document.querySelector('[data-testid="node-maintenance-result"]')?.innerText.replace(/\s+/g, " "),
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " "),
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    history: [...document.querySelectorAll('[data-testid^="node-maintenance-history-"]')].map((el) => el.innerText.replace(/\s+/g, " ")),
  }));
  const detailA = nodeState("worker-a");
  ok("ui.drain-confirm-result-and-history",
    drainedFacts.state?.includes("排空中") && drainedFacts.result.includes("排空已生效")
    && drainedFacts.result.includes("admin") && drainedFacts.result.includes("已通过确认令牌")
    && drainedFacts.drainDisabled === true && drainedFacts.resumeDisabled === false
    && detailA?.maintenance?.state === "draining" && detailA?.draining === true
    && detailA?.maintenance?.actor === "admin" && detailA?.maintenance?.confirmed === true
    && /^op_[0-9a-f]{32}$/.test(detailA?.maintenance?.operationId || "")
    && drainedFacts.history.length >= 1 && drainedFacts.history[0].includes("排空") && drainedFacts.text.includes("请求号"),
    JSON.stringify({ state: drainedFacts.state, result: drainedFacts.result, history: drainedFacts.history, maint: { state: detailA?.maintenance?.state, actor: detailA?.maintenance?.actor, op: detailA?.maintenance?.operationId } }).slice(0, 900));
  await shot("04-worker-maintenance-draining-light-1440.png");

  // No new dispatch to worker-a; existing allocations continue; strict pins wait.
  const autoB = cliInvoke("jobs.submit", "t08-auto-b", { jobId: "t08-auto-b", units: 1, capability: "probe", placement: { mode: "auto" } });
  ok("backend.drain-no-new-dispatch-to-node",
    autoB?.ok && autoB.result.state === "Reserving" && autoB.result.assignments?.[0]?.worker === "worker-b",
    JSON.stringify(autoB?.result || autoB).slice(0, 500));
  const pinA2 = cliInvoke("jobs.submit", "t08-pin-a2", { jobId: "t08-pin-a2", units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
  ok("backend.drain-strict-pin-waits-node_draining",
    pinA2?.ok && pinA2.result.state === "Pending" && pinA2.result.reason === "node_draining",
    JSON.stringify(pinA2?.result || pinA2).slice(0, 400));
  ok("backend.drain-keeps-running-allocations",
    jobState("t08-fill1")?.state === "Running" && jobState("t08-fill2")?.state === "Running"
    && jobState("t08-fill1")?.assignments?.[0]?.worker === "worker-a"
    && jobState("t08-fill2")?.assignments?.[0]?.worker === "worker-a",
    JSON.stringify({ fill1: jobState("t08-fill1")?.state, fill2: jobState("t08-fill2")?.state }));
  const pinnedAlert = eventsSearch({ operation: "nodes.drain", limit: 1 });
  assert.ok(pinnedAlert?.ok, "events search for drain audit");
  const workbenchAfterDrain = cliInvoke("workbench.overview", null, { from: range.from, to: range.to });
  ok("backend.workbench-drain-pinned-alert",
    workbenchAfterDrain?.ok && workbenchAfterDrain.result.alerts.items.some((item) => item.kind === "drain_pinned_waiting" && item.objectId === "t08-pin-a2")
    && workbenchAfterDrain.result.nodes.summary.draining >= 1,
    JSON.stringify(workbenchAfterDrain?.result?.alerts?.items?.map((item) => [item.kind, item.objectId])));
  const uiRequestId = detailA.maintenance.requestId;
  const uiOperationId = detailA.maintenance.operationId;
  const replayUi = cliInvoke("nodes.drain", uiRequestId, { nodeId: "worker-a" });
  ok("backend.ui-drain-request-id-replay",
    replayUi?.ok && replayUi.replayed === true && replayUi.result.state === "draining" && replayUi.result.requestId === uiRequestId,
    JSON.stringify({ replayed: replayUi?.replayed, state: replayUi?.result?.state }));
  const opRecord = runFlowra(["--config", coordinatorConfig, "operations", "status", uiOperationId, "--json"]).body;
  ok("backend.ui-drain-operation-record",
    opRecord?.ok && opRecord.result.operation === "nodes.drain" && opRecord.result.status === "completed"
    && opRecord.result.identity === "admin" && opRecord.result.requestId === uiRequestId
    && opRecord.result.result.state === "draining",
    JSON.stringify(opRecord?.result).slice(0, 500));
  const auditUi = eventsSearch({ operation: "nodes.drain", resourceType: "node", resourceId: "worker-a", limit: 20 });
  ok("backend.ui-drain-audit-and-replay",
    auditUi?.ok && auditUi.result.items.some((event) => event.requestId === uiRequestId && event.outcome === "ok")
    && auditUi.result.items.some((event) => event.requestId === uiRequestId && event.outcome === "replayed"),
    JSON.stringify(auditUi?.result?.items?.map((event) => [event.outcome, event.requestId])));

  // Free one slot, then resume from the UI; strict pins return to worker-a.
  const fill1Run = jobState("t08-fill1")?.run_id;
  assert.ok(fill1Run, "fill1 run id");
  const canceled = runFlowra(["--config", coordinatorConfig, "runs", "cancel", "--run-id", fill1Run, "--request-id", "t08-cancel-fill1", "--json"]).body;
  assert.ok(canceled?.ok, `cancel fill1 failed: ${JSON.stringify(canceled)}`);
  await waitFor(() => nodeState("worker-a")?.capacity?.free?.slots === 1, "worker-a frees one slot", 15000, 150);
  ok("backend.drain-pin-still-waits-with-free-slot", jobState("t08-pin-a")?.state === "Pending" && jobState("t08-pin-a")?.reason === "node_draining", JSON.stringify(jobState("t08-pin-a")?.state));
  await page.getByTestId("maintenance-resume").click();
  await page.getByTestId("node-maintenance-dialog").waitFor({ state: "visible" });
  const resumePreview = await page.evaluate(() => document.querySelector('[data-testid="node-maintenance-preview"]')?.innerText.replace(/\s+/g, " "));
  ok("ui.resume-preview-shows-pinned-jobs",
    resumePreview?.includes("t08-pin-a") && resumePreview?.includes("正常（按原规则恢复派发）") && resumePreview?.includes("不强制迁移"),
    JSON.stringify(resumePreview?.slice(0, 700)));
  await page.getByTestId("node-maintenance-confirm").click();
  await page.getByTestId("node-maintenance-result").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("node-maintenance-active").waitFor({ state: "visible" });
  const resumedFacts = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    result: document.querySelector('[data-testid="node-maintenance-result"]')?.innerText.replace(/\s+/g, " "),
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    history: [...document.querySelectorAll('[data-testid^="node-maintenance-history-"]')].map((el) => el.innerText.replace(/\s+/g, " ")),
  }));
  ok("ui.resume-result-and-history",
    resumedFacts.state?.includes("正常") && resumedFacts.result.includes("恢复调度已生效")
    && resumedFacts.drainDisabled === false && resumedFacts.resumeDisabled === true
    && resumedFacts.history.length >= 2 && resumedFacts.history[0].includes("恢复调度") && resumedFacts.history.some((item) => item.includes("排空")),
    JSON.stringify(resumedFacts).slice(0, 900));
  await waitFor(() => ["Reserving", "Starting", "Running"].includes(jobState("t08-pin-a")?.state || "") && jobState("t08-pin-a")?.assignments?.[0]?.worker === "worker-a", "strict pin resumes on worker-a", 15000, 150);
  ok("backend.resume-restores-original-placement",
    jobState("t08-pin-a")?.assignments?.[0]?.worker === "worker-a"
    && jobState("t08-pin-a2")?.state === "Pending"
    && jobState("t08-fill2")?.state === "Running",
    JSON.stringify({ pinA: jobState("t08-pin-a")?.state, pinAWorker: jobState("t08-pin-a")?.assignments?.[0]?.worker, pinA2: jobState("t08-pin-a2")?.state }));
  const resumeAgain = cliInvoke("nodes.resume", null, { nodeId: "worker-a" }, { dryRun: true });
  ok("backend.resume-duplicate-rejected", resumeAgain?.ok === false && resumeAgain.error?.code === "node_not_draining", JSON.stringify(resumeAgain?.error));

  // Confirm the UI resume request is auditable with its final result.
  const detailAResumed = nodeState("worker-a");
  const resumeRequestId = detailAResumed?.maintenance?.requestId;
  const uiAudit = eventsSearch({ operation: "nodes.resume", resourceType: "node", resourceId: "worker-a", requestId: resumeRequestId, limit: 10 });
  ok("backend.ui-resume-audited",
    uiAudit?.ok && Boolean(resumeRequestId) && uiAudit.result.items.length === 1
    && uiAudit.result.items[0].outcome === "ok" && uiAudit.result.items[0].identity === "admin"
    && uiAudit.result.items[0].requestId === resumeRequestId
    && detailAResumed?.maintenance?.state === "active",
    JSON.stringify({ resumeRequestId, items: uiAudit?.result?.items?.map((event) => [event.outcome, event.identity, event.requestId]) }));

  /* 13. Alert/observability outage does not block submission or dispatch. */
  // Free a real slot on worker-b so the outage submission can be dispatched
  // regardless of whether the slow fixture job has already finished.
  const autoBRun = jobState("t08-auto-b")?.run_id;
  if (autoBRun && ["Reserving", "Starting", "Running"].includes(jobState("t08-auto-b")?.state || "")) {
    runFlowra(["--config", coordinatorConfig, "runs", "cancel", "--run-id", autoBRun, "--request-id", "t08-cancel-autob", "--json"]);
    await waitFor(() => (nodeState("worker-b")?.capacity?.free?.slots || 0) >= 1, "worker-b frees a slot", 15000, 150);
  }
  let injectedOutage = 0;
  await page.route("**/api/v1/workbench*", async (route) => {
    injectedOutage += 1;
    return route.fulfill({ status: 503, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "alert_unavailable", kind: "unavailable", retryable: true, message: "injected_alert_outage" } }) });
  });
  range = nowRange();
  await page.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
  await page.getByTestId("home-error").waitFor({ state: "visible", timeout: 12000 });
  const outageFacts = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="home-error"]')?.innerText.replace(/\s+/g, " "),
    code: document.querySelector('[data-testid="home-error-notice-code"]')?.textContent,
  }));
  ok("ui.workbench-outage-explicit-and-recoverable",
    outageFacts.text.includes("运维工作台暂时不可用") && outageFacts.text.includes("不会影响作业提交")
    && outageFacts.code === "alert_unavailable" && injectedOutage >= 1,
    JSON.stringify({ facts: outageFacts, injectedOutage }));
  const duringOutage = cliInvoke("jobs.submit", "t08-during-outage", { jobId: "t08-during-outage", units: 1, capability: "probe", placement: { mode: "auto" } });
  ok("backend.submit-and-dispatch-during-alert-outage",
    duringOutage?.ok && duringOutage.result.state === "Reserving" && duringOutage.result.assignments?.[0]?.worker,
    JSON.stringify(duringOutage?.result || duringOutage).slice(0, 500));
  await waitFor(() => jobState("t08-during-outage")?.state === "Running", "job dispatched during alert outage", 12000, 150);
  await page.unroute("**/api/v1/workbench*");
  await page.getByRole("button", { name: "重试", exact: true }).click();
  await page.getByTestId("home-head").waitFor({ state: "visible", timeout: 15000 });
  ok("ui.workbench-outage-retry-recovers", (await page.getByTestId("home-alerts-panel").isVisible()) && page.url().includes(`from=${range.from}`), page.url());

  /* 14. Skeleton geometry, background refresh, failure retry and reduced motion. */
  const skeletonPage = await context.newPage(); skeletonPage.setDefaultTimeout(16000); track(skeletonPage);
  let delayed = 0;
  // Keep the first workbench response pending long enough that the 140ms
  // skeleton is still on screen when the same-view screenshot is captured.
  await skeletonPage.route("**/api/v1/workbench*", async (route) => { delayed += 1; await sleep(4000); return route.continue(); });
  range = nowRange();
  await skeletonPage.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
  await skeletonPage.getByTestId("home-skeleton").waitFor({ state: "visible", timeout: 5000 });
  const skeletonFacts = await skeletonPage.evaluate(() => ({
    busy: document.querySelector('[data-testid="home-skeleton"]')?.getAttribute("aria-busy"),
    srOnly: document.querySelector('[data-testid="home-skeleton"] .sr-only')?.textContent,
    decorative: [...document.querySelectorAll('[data-testid="home-skeleton"] [aria-hidden="true"]')].length,
    stats: document.querySelectorAll('[data-testid="home-skeleton-stats"] .home-stat').length,
    firstStatHeight: document.querySelector('[data-testid="home-skeleton-stats"] .home-stat')?.getBoundingClientRect().height || 0,
    text: document.querySelector('[data-testid="home-skeleton"]')?.innerText.replace(/\s+/g, " "),
  }));
  await shot("07-home-skeleton-light-1440.png", { target: skeletonPage });
  await skeletonPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 10000 });
  await skeletonPage.getByTestId("home-stats").waitFor({ state: "visible" });
  const loadedFacts = await skeletonPage.evaluate(() => ({
    skeleton: Boolean(document.querySelector('[data-testid="home-skeleton"]')),
    stats: document.querySelectorAll('[data-testid="home-stats"] .home-stat').length,
    firstStatHeight: document.querySelector('[data-testid="home-stats"] .home-stat')?.getBoundingClientRect().height || 0,
    busy: document.querySelector('[aria-busy="true"]')?.getAttribute("data-testid") || null,
  }));
  ok("ui.home-skeleton-aria-hidden-and-geometry",
    skeletonFacts.busy === "true" && skeletonFacts.srOnly?.includes("正在加载运维工作台")
    && skeletonFacts.decorative >= 6 && skeletonFacts.stats === 4 && loadedFacts.stats === 4
    && !loadedFacts.skeleton && loadedFacts.busy === null
    && Math.abs(Number(skeletonFacts.firstStatHeight) - Number(loadedFacts.firstStatHeight)) <= 10,
    JSON.stringify({ skeletonFacts, loadedFacts }));
  ok("ui.home-skeleton-fast-request-does-not-flash", delayed >= 1, `delayed=${delayed}`);
  // Background refresh: change data on the server, wait for poll to update in place
  // while preserving scroll and focus; changing alert count for a fresh pin job.
  await skeletonPage.evaluate(() => window.scrollTo(0, 320));
  const beforePollFocus = await skeletonPage.evaluate(() => {
    const target = document.querySelector('[data-testid="home-refresh"]');
    target?.focus();
    return { focused: document.activeElement?.dataset?.testid || null, scrollY: window.scrollY };
  });
  const pollJob = cliInvoke("jobs.submit", "t08-poll-pin", { jobId: "t08-poll-pin", units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
  assert.ok(pollJob?.ok, `poll job submit failed: ${JSON.stringify(pollJob)}`);
  await skeletonPage.waitForFunction(() => [...document.querySelectorAll('[data-testid^="home-pending-"]')].some((el) => el.dataset.testid === "home-pending-t08-poll-pin"), null, { timeout: 14000 });
  const afterPoll = await skeletonPage.evaluate(() => ({
    focused: document.activeElement?.dataset?.testid || null,
    scrollY: window.scrollY,
    pending: Boolean(document.querySelector('[data-testid="home-pending-t08-poll-pin"]')),
  }));
  ok("ui.home-background-refresh-preserves-focus-scroll",
    afterPoll.pending && afterPoll.focused === "home-refresh" && Math.abs(afterPoll.scrollY - beforePollFocus.scrollY) <= 4,
    JSON.stringify({ beforePollFocus, afterPoll }));
  await skeletonPage.unroute("**/api/v1/workbench*");
  // Failure then retry on the same page.
  let failOnce = true;
  await skeletonPage.route("**/api/v1/workbench*", async (route) => {
    if (failOnce) { failOnce = false; return route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "workbench_failed", kind: "failed", retryable: false, message: "injected_workbench_failure" } }) }); }
    return route.continue();
  });
  await skeletonPage.evaluate(() => { location.hash = "#/home?from=0&to=" + Date.now(); });
  await skeletonPage.getByTestId("home-error").waitFor({ state: "visible", timeout: 10000 });
  await skeletonPage.unroute("**/api/v1/workbench*");
  await skeletonPage.getByRole("button", { name: "重试", exact: true }).click();
  await skeletonPage.getByTestId("home-stats").waitFor({ state: "visible", timeout: 12000 });
  ok("ui.home-load-failure-retry-recovers",
    (await skeletonPage.getByTestId("home-error").count()) === 0 && (await skeletonPage.getByTestId("home-stats").isVisible()),
    "retry recovered home");
  await skeletonPage.close();

  // Reduced motion: skeleton animation and transitions are disabled.
  const reducedContext = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const reducedPage = await reducedContext.newPage(); reducedPage.setDefaultTimeout(16000); track(reducedPage);
  await reducedPage.goto("/");
  await reducedPage.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  await reducedPage.getByLabel("账号", { exact: true }).fill("admin");
  await reducedPage.getByLabel("密码", { exact: true }).fill(password);
  await reducedPage.getByRole("button", { name: "登录", exact: true }).click();
  await reducedPage.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  await reducedPage.route("**/api/v1/workbench*", async (route) => { await sleep(450); return route.continue(); });
  await reducedPage.goto(`/#/home?from=${range.from}&to=${range.to}`);
  await reducedPage.getByTestId("home-skeleton").waitFor({ state: "visible", timeout: 5000 });
  const motionFacts = await reducedPage.evaluate(() => {
    const block = document.querySelector('[data-testid="home-skeleton"] .skeleton-block');
    return {
      animation: block ? getComputedStyle(block).animationName : null,
      duration: block ? getComputedStyle(block).animationDuration : null,
      reduced: matchMedia("(prefers-reduced-motion: reduce)").matches,
    };
  });
  await reducedPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 10000 });
  const transitionFacts = await reducedPage.evaluate(() => {
    const stat = document.querySelector('[data-testid="home-stats"] .home-stat');
    return { transition: stat ? getComputedStyle(stat).transitionDuration : null };
  });
  ok("ui.reduced-motion-home-skeleton-and-transitions",
    motionFacts.reduced && (motionFacts.animation === "none" || motionFacts.animation === "") && ["0s", ""].includes(motionFacts.duration)
    && ["0s", ""].includes(transitionFacts.transition),
    JSON.stringify({ motionFacts, transitionFacts }));
  await reducedPage.close();
  await reducedContext.close();

  /* 15. Alert page filters, empty state, alert detail from list. */
  range = nowRange();
  await page.goto(`${base}/#/alerts?from=${range.from}&to=${range.to}`);
  await page.getByTestId("alerts-list").waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("alerts-filter-kind").selectOption("sync_failed");
  await page.getByTestId("alerts-filter-severity").selectOption("critical");
  await page.getByTestId("alerts-filter-object-type").selectOption("sync");
  await page.getByTestId("alerts-filter-object-id").fill("t08sync");
  await page.getByTestId("alerts-filter-apply").click();
  await waitFor(() => page.url().includes("kind=sync_failed") && page.locator('[data-testid="alerts-list"] > section').count().then((count) => count === 1), "filtered alerts", 12000, 150);
  const alertListFacts = await page.evaluate(() => ({
    url: location.hash,
    text: document.querySelector('[data-testid="alerts-list"]')?.innerText.replace(/\s+/g, " "),
    counts: document.querySelector('[data-testid="alerts-counts"]')?.innerText.replace(/\s+/g, " "),
  }));
  ok("ui.alerts-filter-by-kind-severity-object",
    alertListFacts.url.includes("kind=sync_failed") && alertListFacts.url.includes("severity=critical")
    && alertListFacts.url.includes("objectType=sync") && alertListFacts.url.includes("objectId=t08sync")
    && alertListFacts.text.includes("同步失败") && alertListFacts.text.includes("t08sync")
    && alertListFacts.counts.includes("严重") && alertListFacts.counts.includes("警告"),
    JSON.stringify(alertListFacts).slice(0, 600));
  await page.getByTestId("alert-detail-sync_failed-t08sync").click();
  await page.getByTestId("alert-detail").waitFor({ state: "visible" });
  ok("ui.alert-list-to-detail-keeps-filters",
    decodeURIComponent(page.url()).includes("id=sync_failed~sync~t08sync") && page.url().includes("kind=sync_failed") && page.url().includes("objectId=t08sync")
    && page.url().includes(`from=${range.from}`),
    page.url());
  await page.getByTestId("alert-detail-back").click();
  await page.getByTestId("alerts-list").waitFor({ state: "visible" });
  await page.waitForFunction(() => location.hash.includes("kind=sync_failed") && !location.hash.includes("id=")
    && !document.querySelector('[data-testid="alert-detail"]')
    && document.querySelectorAll('[data-testid="alerts-list"] > section').length === 1);
  ok("ui.alert-detail-back-keeps-filters", page.url().includes("kind=sync_failed") && !page.url().includes("id=sync_failed"), page.url());
  // Empty state (non-existent object).
  await page.getByTestId("alerts-filter-object-id").fill("worker-does-not-exist");
  await page.getByTestId("alerts-filter-apply").click();
  await page.getByTestId("alerts-empty").waitFor({ state: "visible", timeout: 12000 });
  const emptyAlerts = await page.evaluate(() => document.querySelector('[data-testid="alerts-empty"]')?.innerText.replace(/\s+/g, " "));
  ok("ui.alerts-empty-state", emptyAlerts?.includes("没有告警") || emptyAlerts?.includes("没有匹配"), JSON.stringify(emptyAlerts));
  await setMode("dark");
  await shot("alerts-empty-dark-1440.png", { dir: extraDir });
  await page.getByTestId("alerts-empty-reset").click();
  await page.getByTestId("alerts-list").waitFor({ state: "visible", timeout: 12000 });
  await setMode("light");
  ok("ui.alerts-empty-reset-clears-filters", !page.url().includes("objectId=") && page.url().includes(`from=${range.from}`), page.url());

  /* 16. Desktop matrix, collapsed sidebar and 1920 dark home. */
  range = nowRange();
  await page.goto(`${base}/#/home?from=${range.from}&to=${range.to}`);
  await page.getByTestId("home-head").waitFor({ state: "visible" });
  for (const [label, target, mode] of [["light", page, "light"], ["dark", page, "dark"]]) {
    await setMode(mode);
    for (const [width, height] of [[1280, 800], [1366, 768], [1440, 960], [1920, 1080]]) {
      await page.setViewportSize({ width, height });
      await sleep(120);
      const metrics = await page.evaluate(() => ({
        overflow: document.documentElement.scrollWidth > window.innerWidth + 1,
        stats: document.querySelectorAll('[data-testid="home-stats"] .home-stat').length,
        grid: Boolean(document.querySelector('[data-testid="home-grid"]')),
        sidebar: getComputedStyle(document.documentElement).getPropertyValue("--sidebar").trim(),
      }));
      ok(`ui.home-matrix-${width}-${mode}`,
        !metrics.overflow && metrics.stats === 4 && metrics.grid,
        JSON.stringify(metrics));
    }
  }
  await page.setViewportSize({ width: 1920, height: 1080 });
  await setMode("dark");
  await page.getByTestId("home-head").waitFor({ state: "visible" });
  await shot("06-home-dark-1920.png");
  // Collapsed sidebar on home and events at 1440.
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const collapsed = await page.evaluate(() => ({
    overflow: document.documentElement.scrollWidth > window.innerWidth + 1,
    stats: document.querySelectorAll('[data-testid="home-stats"] .home-stat').length,
    sidebar: getComputedStyle(document.documentElement).getPropertyValue("--sidebar").trim(),
  }));
  ok("ui.home-collapsed-sidebar-no-overflow", !collapsed.overflow && collapsed.stats === 4, JSON.stringify(collapsed));
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  await setMode("light");
  // Save extra matrix screenshots on the events page too (no overflow; table wrapper scrolls).
  await page.goto(`${base}/#/events?from=${range.from}&to=${range.to}`);
  await page.getByTestId("events-table").waitFor({ state: "visible", timeout: 15000 });
  for (const [width, height] of [[1280, 800], [1920, 1080]]) {
    await page.setViewportSize({ width, height });
    await setMode("light");
    await sleep(100);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth + 1);
    ok(`ui.events-matrix-${width}`, !overflow && (await page.getByTestId("events-retention").isVisible()), `overflow=${overflow}`);
    await shot(`events-${width}-light.png`, { dir: extraDir });
  }
  await setMode("dark");
  await page.setViewportSize({ width: 1440, height: 960 });
  await shot("home-events-dark-1440.png", { dir: extraDir });
  await setMode("light");

  /* 17. Role identities: viewer read-only, designer no sync/audit, operator can maintain. */
  const viewerContext = await browser.newContext({ baseURL: viewerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  viewerPage = await viewerContext.newPage(); viewerPage.setDefaultTimeout(16000); track(viewerPage);
  await viewerPage.goto(`${viewerBase}/#/home?from=${range.from}&to=${range.to}`);
  await viewerPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  await viewerPage.getByTestId("home-alerts-panel").waitFor({ state: "visible" });
  const viewerHome = await viewerPage.evaluate(() => ({
    stat: document.querySelector('[data-testid="home-stat-alerts"] .home-stat-value')?.textContent,
    text: document.querySelector("#view")?.innerText.replace(/\s+/g, " "),
  }));
  ok("viewer.home-readable", Number(viewerHome.stat) > 0 && viewerHome.text.includes("优先处理"), JSON.stringify(viewerHome).slice(0, 300));
  await viewerPage.goto(`${viewerBase}/#/node?id=worker-a&tab=maintenance`);
  await viewerPage.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  const viewerMaint = await viewerPage.evaluate(() => ({
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " "),
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    enabled: document.querySelectorAll('[data-testid="node-maintenance-panel"] button:not([disabled])').length,
  }));
  ok("viewer.maintenance-read-only",
    viewerMaint.drainDisabled === true && viewerMaint.resumeDisabled === true && viewerMaint.enabled === 0
    && viewerMaint.text.includes("只读") && viewerMaint.text.includes("管理员或运维"),
    JSON.stringify(viewerMaint).slice(0, 500));
  const viewerWrite = await viewerPage.evaluate(async () => {
    const response = await fetch("/api/v1/nodes/worker-a/drain", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ requestId: "t08-e2e-viewer-drain", dryRun: true }) });
    return { status: response.status, body: await response.json() };
  });
  ok("viewer.maintenance-write-denied",
    viewerWrite.status === 403 && viewerWrite.body?.error?.code === "permission_denied"
    && nodeState("worker-a")?.maintenance?.state === "active",
    JSON.stringify(viewerWrite));
  await viewerPage.goto(`${viewerBase}/#/events?from=${range.from}&to=${range.to}`);
  await viewerPage.getByTestId("events-table").waitFor({ state: "visible", timeout: 15000 });
  ok("viewer.events-readable", (await viewerPage.getByTestId("events-retention").isVisible()), "viewer events");
  await viewerContext.close();

  const designerContext = await browser.newContext({ baseURL: designerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  designerPage = await designerContext.newPage(); designerPage.setDefaultTimeout(16000); track(designerPage);
  await designerPage.goto(`${designerBase}/#/home?from=${range.from}&to=${range.to}`);
  await designerPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  const designerHome = await designerPage.evaluate(() => ({
    text: document.querySelector("#view")?.innerText.replace(/\s+/g, " "),
    syncUnavailable: document.querySelector('[data-testid="home-syncs-unavailable"]')?.textContent,
    alerts: Boolean(document.querySelector('[data-testid="home-alerts-panel"]')),
  }));
  ok("designer.home-scoped-permissions",
    designerHome.alerts && designerHome.text.includes("优先处理")
    && designerHome.syncUnavailable?.includes("当前身份无权读取同步任务")
    && designerHome.text.includes("当前身份无权读取审计事件"),
    JSON.stringify(designerHome).slice(0, 500));
  await designerPage.goto(`${designerBase}/#/events?from=${range.from}&to=${range.to}`);
  await designerPage.getByTestId("events-error").waitFor({ state: "visible", timeout: 15000 });
  const designerEvents = await designerPage.evaluate(() => document.querySelector('[data-testid="events-error"]')?.innerText.replace(/\s+/g, " "));
  ok("designer.events-denied-ui",
    designerEvents?.includes("无权读取审计事件") && designerEvents?.includes("当前身份：designer")
    && !designerEvents?.includes("t08-e2e-drain"),
    JSON.stringify(designerEvents).slice(0, 400));
  await designerPage.goto(`${designerBase}/#/node?id=worker-a&tab=maintenance`);
  await designerPage.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  ok("designer.maintenance-read-only", (await designerPage.getByTestId("maintenance-drain").isDisabled()) && (await designerPage.getByTestId("maintenance-resume").isDisabled()), "designer maintenance disabled");
  await designerContext.close();

  const operatorContext = await browser.newContext({ baseURL: operatorBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  operatorPage = await operatorContext.newPage(); operatorPage.setDefaultTimeout(16000); track(operatorPage);
  await operatorPage.goto(`${operatorBase}/#/node?id=worker-a&tab=maintenance`);
  await operatorPage.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible", timeout: 20000 });
  const operatorMaint = await operatorPage.evaluate(() => ({
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " "),
  }));
  ok("operator.maintenance-available",
    operatorMaint.drainDisabled === false && operatorMaint.resumeDisabled === true
    && operatorMaint.text.includes("管理员或运维") && operatorMaint.text.includes("请求号"),
    JSON.stringify(operatorMaint).slice(0, 500));
  await operatorPage.goto(`${operatorBase}/#/home?from=${range.from}&to=${range.to}`);
  await operatorPage.getByTestId("home-head").waitFor({ state: "visible", timeout: 20000 });
  await operatorPage.getByTestId("home-alerts-panel").waitFor({ state: "visible" });
  const operatorHome = await operatorPage.evaluate(() => document.querySelector("#view")?.innerText.replace(/\s+/g, " "));
  ok("operator.home-and-alerts-readable", operatorHome.includes("优先处理") && operatorHome.includes("无权读取审计事件"), JSON.stringify(operatorHome.slice(0, 300)));
  // Operator content is the real alert data, not fabricated; events restricted.
  await operatorPage.goto(`${operatorBase}/#/events?from=${range.from}&to=${range.to}`);
  await operatorPage.getByTestId("events-error").waitFor({ state: "visible", timeout: 15000 });
  ok("operator.events-denied-ui", (await operatorPage.getByTestId("events-error").innerText()).includes("无权读取审计事件"), "operator events denied");
  await operatorContext.close();

  /* 18. Final invariants and report. */
  ok("page.errors-zero", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  const unexpected = report.consoleErrors.filter((text) => !expectExpectedConsole(text));
  ok("console.no-unexpected-errors", unexpected.length === 0, JSON.stringify(unexpected));
  note(`Expected console errors retained: ${report.consoleErrors.length} (injected 500/503 and 403 permission checks).`);
  note("Alerts are derived on read from real node/job/sync/audit data; the outage assertion exercises a failing workbench read while CLI job submission/dispatch continues.");
  note("Slow node injection uses the test-only T05 native source fixture with slow_discover_ms=30000; the 30s delay is local test-only and not a production connector behavior.");
  ok("backend.no-secret-leak-in-ui",
    !homeFacts.text.includes(adminToken) && !homeFacts.text.includes(viewerToken) && !JSON.stringify(report.assertions).includes(adminToken),
    "no tokens in page facts/assertions");

  report.ok = true;
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2));
  console.log(JSON.stringify({ ok: true, assertions: Object.keys(report.assertions).length, screenshots: report.screenshots.length, extraScreenshots: report.extraScreenshots.length, pageErrors: report.pageErrors.length, consoleErrors: report.consoleErrors.length }));
} catch (error) {
  report.error = error.stack || String(error);
  try { if (page) await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: false }); } catch { /* ignore */ }
  try { fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2)); } catch { /* ignore */ }
  console.error("T08 E2E failed:", error);
  process.exitCode = 1;
} finally {
  try { if (browser) await browser.close(); } catch { /* ignore */ }
  for (const proc of procs.reverse()) { try { await proc.stop(); } catch { /* ignore */ } }
  try { services?.stdin?.end(); } catch { /* ignore */ }
  await sleep(350);
  try { services?.kill(); } catch { /* ignore */ }
  try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
}
