// T10 local browser acceptance: plugin responsibility catalogue, family
// aggregation (Kafka read/write/mirror), version detail real references,
// copyable IDs/digests, enable/disable with confirmation, legacy migration
// boundaries, deep links/back context, read-only discovery without executing
// plugin code, roles, skeleton/error/empty states and desktop matrix.
//
// Isolated local 1 Coordinator + 2 Workers + disposable accounts, the example
// WASM plugins, the T05 native fixture, the checked-in Kafka mirror package
// and the legacy MySQL Python packages. No external database/Kafka is needed;
// the old Kafka mirror job and old MySQL sync are real records in the isolated
// cluster. Local evidence only, not production readiness or release approval.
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
const evidenceDir = path.resolve(repoRoot, process.env.T10_EVIDENCE_DIR || "docs/v02/design/screenshots/t10");
const extraDir = path.resolve(repoRoot, process.env.T10_EXTRA_DIR || "target/t10-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const NORMALIZE = { id: "org.flowra.example.normalize", version: "0.1.0" };
const NORMALIZE_KEY = `${NORMALIZE.id}@${NORMALIZE.version}`;
const T05_SOURCE = { id: "org.flowra.test.t05-source", version: "0.1.0" };
const T05_SINK = { id: "org.flowra.test.t05-sink", version: "0.1.0" };
const MIRROR = { id: "org.flowra.kafka.mirror", version: "0.1.0" };
const LEGACY_SOURCE = { id: "org.flowra.mysql.snapshot", version: "0.3.0" };
const LEGACY_SINK = { id: "org.flowra.mysql.sink", version: "0.2.0" };
const SYNC_ID = "t10-legacy-mysql";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T10 plugin responsibilities/catalogue, version detail references and read-only discovery on a real isolated cluster",
  scope: "isolated local 1 Coordinator + 2 Workers + example WASM + T05 native fixture + checked-in Kafka mirror + legacy MySQL packages + Chromium; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1280x800", "1366x768", "1440x960", "1920x1080"], mode: "light/dark" },
  assertions: {}, screenshots: [], extraScreenshots: [], pageErrors: [], consoleErrors: [], notes: [], failures: [], matrix: [], fixtures: {},
};
function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail).slice(0, 1500);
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

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t10-"));
const procs = [];
let browser = null;
let page = null;
let base, viewerBase, designerBase, operatorBase, coordinatorConfig, cluster, stateDir, adminToken;
const track = (target) => {
  target.on("pageerror", (error) => report.pageErrors.push(`${error.message} @ ${target.url()} :: ${String(error.stack || "").split("\n").slice(0, 5).join(" | ")}`));
  target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
};
let finalOk = false;

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* 1. Build the test-only T05 native fixture and the checked-in Kafka mirror
     package binary; both are cached in the workspace target directories. */
  const fixtureBuildResult = runRaw("cargo", ["build", "--manifest-path", path.join(fixtureDir, "Cargo.toml"), "--target-dir", path.join(repoRoot, "target", "t05-fixture-target"), "-j", "1"]);
  assert.equal(fixtureBuildResult.status, 0, `T05 fixture build failed: ${fixtureBuildResult.stderr?.slice(-1600)}`);
  const mirrorBuildResult = runRaw("cargo", ["build", "--locked", "-j", "1", "-p", "flowra-stream-io", "--bin", "flowra-kafka-mirror"]);
  assert.equal(mirrorBuildResult.status, 0, `Kafka mirror build failed: ${mirrorBuildResult.stderr?.slice(-1600)}`);

  /* 2. Disposable cluster, designed so packages are installed before Workers
     start; both Workers receive the real native policy grants. */
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  cluster = path.join(tmp, "run", "cluster");
  coordinatorConfig = path.join(cluster, "coordinator.json");
  const coord = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coord.control.address = "127.0.0.1:0";
  coord.mode = "development";
  const designerToken = randomBytes(32).toString("hex");
  fs.writeFileSync(path.join(cluster, "designer.token"), designerToken, { mode: 0o600 });
  coord.management.identities.designer = { role: "designer", tokenFile: "designer.token" };
  const operatorToken = randomBytes(32).toString("hex");
  fs.writeFileSync(path.join(cluster, "operator.token"), operatorToken, { mode: 0o600 });
  coord.management.identities.operator = { role: "operator", tokenFile: "operator.token" };
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coord, null, 2));
  adminToken = fs.readFileSync(path.join(cluster, "admin.token"), "utf8").trim();
  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started", 20000);

  const invoke = (op, requestId, input, identity = null) => {
    const args = ["--config", coordinatorConfig, "--timeout-ms", "30000"];
    if (identity) args.push("--identity", identity);
    args.push("invoke", op, "--request-id", requestId, "--json");
    return runFlowra(args, input);
  };
  const cliInvoke = (op, requestId, input, identity = null) => {
    const result = invoke(op, requestId, input, identity);
    assert.ok(result.body?.ok, `${op} failed: ${JSON.stringify(result.body).slice(0, 800)}`);
    return result.body.result;
  };
  const install = (requestId, packagePath) => {
    const result = cliInvoke("plugins.install", requestId, { path: packagePath });
    return result.plugin;
  };

  const installedNormalize = install("t10-install-normalize", path.join(repoRoot, "examples", "plugins", "normalize"));
  const installedFixtures = {};
  for (const side of ["source", "sink"]) {
    const dir = path.join(tmp, `t05-${side}`);
    fs.mkdirSync(dir, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, side, file), path.join(dir, file));
    fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-${side}${suffix}`), path.join(dir, "plugin.bin"));
    installedFixtures[side] = install(`t10-install-t05-${side}`, dir);
  }
  const mirrorDir = path.join(tmp, "kafka-mirror");
  fs.mkdirSync(mirrorDir, { recursive: true });
  for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(repoRoot, "connectors", "kafka-mirror-rust", file), path.join(mirrorDir, file));
  fs.copyFileSync(bin("flowra-kafka-mirror"), path.join(mirrorDir, "plugin.bin"));
  const installedMirror = install("t10-install-kafka-mirror", mirrorDir);
  const installedLegacySource = install("t10-install-legacy-source", path.join(repoRoot, "connectors", "mysql-source"));
  const installedLegacySink = install("t10-install-legacy-sink", path.join(repoRoot, "connectors", "mysql-sink"));
  report.fixtures.plugins = {
    normalize: installedNormalize.digest, mirror: installedMirror.digest,
    legacySource: installedLegacySource.digest, legacySink: installedLegacySink.digest,
  };

  const platform = `${process.platform === "win32" ? "windows" : process.platform}-${process.arch === "x64" ? "x86_64" : process.arch}`;
  const grants = [
    { artifact: { id: installedFixtures.source.id, version: installedFixtures.source.version, digest: installedFixtures.source.digest }, permission: "rust-source-v1", platform },
    { artifact: { id: installedFixtures.sink.id, version: installedFixtures.sink.version, digest: installedFixtures.sink.digest }, permission: "rust-sink-v1", platform },
    { artifact: { id: installedMirror.id, version: installedMirror.version, digest: installedMirror.digest }, permission: "rust-sink-v1", platform },
  ];
  fs.writeFileSync(path.join(cluster, "policy.json"), JSON.stringify(grants));
  for (const id of ["worker-a", "worker-b"]) {
    const configPath = path.join(cluster, `${id}.json`);
    const cfg = JSON.parse(fs.readFileSync(configPath, "utf8"));
    cfg.control.address = started.control_address;
    cfg.control.native_policy = "policy.json";
    fs.writeFileSync(configPath, JSON.stringify(cfg, null, 2));
  }
  for (const id of ["worker-a", "worker-b"]) {
    const proc = new Proc(id, bin("flowra-worker"), ["--config", path.join(cluster, `${id}.json`), "--console"], cluster);
    procs.push(proc);
    await proc.waitFor((event) => event.event === "started", `${id} started`, 20000);
  }
  const nodeItems = () => runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]).body?.result?.items || [];
  const jobList = (args = []) => runFlowra(["--config", coordinatorConfig, "resources", "list", "job", "--limit", "100", "--json", ...args]).body;
  const jobDetail = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "job", id, "--json"]).body?.result?.resource;
  const pluginDetail = (ref, identity = null) => {
    const args = ["--config", coordinatorConfig];
    if (identity) args.push("--identity", identity);
    args.push("resources", "get", "plugin", ref, "--json");
    return runFlowra(args).body;
  };
  await waitFor(() => {
    const items = nodeItems();
    return items.length === 2 && items.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === NORMALIZE_KEY)
      && item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${T05_SOURCE.id}@${T05_SOURCE.version}`)
      && item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${MIRROR.id}@${MIRROR.version}`));
  }, "two Workers registered normalize, T05 fixture and Kafka mirror", 30000, 150);
  note("Workers registered the real fixed versions; registration is a scheduling snapshot, not a runtime-loaded inventory.");

  /* 3. Real records: new WASM preview job, new native fixture job, old Kafka
     mirror job, old MySQL sync record and a reusable source connection. */
  stateDir = path.join(tmp, "fixture-state"); fs.mkdirSync(stateDir, { recursive: true });
  const preview = cliInvoke("jobs.preview", "t10-normalize-preview", {
    plugin: { id: NORMALIZE.id, version: NORMALIZE.version }, config: { column: "name" },
    input: { records: [{ id: 1, name: "  T10  " }] },
  });
  const previewRun = await waitFor(() => {
    const status = runFlowra(["--config", coordinatorConfig, "runs", "status", "--run-id", preview.run_id, "--json"]).body;
    return status?.ok && status.result?.state === "Completed" ? status.result : null;
  }, "normalize preview completed", 25000, 150);
  ok("backend.normalize-job-completed-with-pin",
    previewRun.plugin.digest === installedNormalize.digest && previewRun.plugin.id === NORMALIZE.id && previewRun.result.records[0].clean_name === "T10",
    JSON.stringify({ plugin: previewRun.plugin, name: previewRun.result?.records?.[0]?.clean_name }));

  const nativeSubmit = cliInvoke("jobs.submit", "t10-native-job-submit", {
    jobId: "t10-native-new-plugin", units: 1, capability: "plugin",
    plugin: { id: T05_SOURCE.id, version: T05_SOURCE.version }, operation: "discover", input: {},
    config: { rows: 2, prefix: "t10", behavior: "normal", fail_tables: "", state_dir: stateDir, table: "orders", cdc: "", follow_seconds: 0 },
    placement: { mode: "required", workerIds: ["worker-a"] },
  });
  const nativeRun = await waitFor(() => {
    const job = jobDetail("t10-native-new-plugin");
    return job && ["Completed", "Failed", "Cancelled"].includes(job.state) ? job : null;
  }, "new native plugin job terminal", 25000, 150);
  ok("backend.new-native-job-completed-with-pin",
    nativeRun.state === "Completed" && nativeRun.plugin.digest === installedFixtures.source.digest,
    JSON.stringify({ state: nativeRun.state, plugin: nativeRun.plugin, error: nativeRun.error }));

  const mirrorSubmit = cliInvoke("jobs.submit", "t10-mirror-job-submit", {
    jobId: "t10-legacy-kafka-mirror", units: 1, capability: "plugin",
    plugin: { id: MIRROR.id, version: MIRROR.version }, operation: "inspect", input: { batch: "0".repeat(32) },
    config: { profile: "t10-missing-profile", schema_policy: "block" },
    placement: { mode: "required", workerIds: ["worker-a"] },
  });
  const mirrorRun = await waitFor(() => {
    const job = jobDetail("t10-legacy-kafka-mirror");
    return job && ["Completed", "Failed", "Cancelled"].includes(job.state) ? job : null;
  }, "old Kafka mirror job terminal", 30000, 200);
  ok("backend.old-kafka-mirror-job-has-fixed-pin",
    mirrorRun.plugin.id === MIRROR.id && mirrorRun.plugin.version === MIRROR.version && mirrorRun.plugin.digest === installedMirror.digest,
    JSON.stringify({ state: mirrorRun.state, plugin: mirrorRun.plugin, error: mirrorRun.error?.code }));

  const syncSave = invoke("syncs.save", "t10-legacy-sync-save", {
    syncId: SYNC_ID, name: "T10 旧 MySQL 同步", mode: "full_and_incremental", workerId: "worker-a", pollIntervalMs: 1000,
    source: { plugin: { id: LEGACY_SOURCE.id, version: LEGACY_SOURCE.version }, config: { profile: "t10-source", table: "orders", shard_rows: 1000, cdc: "", follow_seconds: 0 } },
    target: { plugin: { id: LEGACY_SINK.id, version: LEGACY_SINK.version }, config: { profile: "t10-target", schema_policy: "block" } },
    scheduling: { pool: "default", algorithm: { id: "spread", version: "1" }, priority: "normal", placement: { mode: "required", workerIds: ["worker-a"] } },
    mapping: { confirmed: false },
  });
  assert.ok(syncSave.body?.ok, `legacy MySQL sync save failed: ${JSON.stringify(syncSave.body).slice(0, 1200)}`);
  const legacySyncBefore = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", SYNC_ID, "--json"]).body.result.resource;
  ok("backend.old-mysql-sync-record-has-fixed-versions",
    legacySyncBefore.source.plugin.id === LEGACY_SOURCE.id && legacySyncBefore.source.plugin.version === LEGACY_SOURCE.version
    && legacySyncBefore.target.plugin.id === LEGACY_SINK.id && legacySyncBefore.target.plugin.version === LEGACY_SINK.version,
    JSON.stringify({ source: legacySyncBefore.source.plugin, target: legacySyncBefore.target.plugin, revision: legacySyncBefore.revision }));

  const connSave = invoke("connections.save", "t10-connection-save", {
    name: "T10 原生测试源连接", side: "source", plugin: { id: T05_SOURCE.id, version: T05_SOURCE.version },
    config: { rows: 2, prefix: "t10", table: "", state_dir: stateDir }, credential: { mode: "none" },
  });
  let connectionId = null;
  if (connSave.body?.ok) {
    connectionId = connSave.body.result.resource?.id || connSave.body.result.id;
  } else {
    note(`Connection fixture skipped: ${JSON.stringify(connSave.body?.error || connSave.body).slice(0, 300)}`);
  }

  const catalogBefore = cliInvoke("plugins.catalog", "t10-catalog-before", { pageSize: 200 });
  const normalizeDetailBefore = pluginDetail(NORMALIZE_KEY).result.resource;
  const mirrorDetailBefore = pluginDetail(`${MIRROR.id}@${MIRROR.version}`).result.resource;
  const legacySourceDetailBefore = pluginDetail(`${LEGACY_SOURCE.id}@${LEGACY_SOURCE.version}`).result.resource;
  const jobsBefore = jobList().result.items;
  const opsBefore = runFlowra(["--config", coordinatorConfig, "resources", "list", "operation", "--limit", "200", "--json"]).body.result.items
    .filter((item) => /^jobs\./.test(item.operation)).length;
  const beforePins = {
    normalize: previewRun.plugin, native: nativeRun.plugin, mirror: mirrorRun.plugin,
    digestNormalize: installedNormalize.digest, digestMirror: installedMirror.digest,
  };
  ok("backend.catalog-aggregates-kafka-read-write-mirror",
    catalogBefore.families.find((family) => family.id === "kafka")?.capabilityGroups.map((group) => group.capability).join(",") === "read,write_events,mirror"
    && catalogBefore.families.find((family) => family.id === "mysql")?.policy.includes("不静默升级")
    && catalogBefore.items.find((item) => `${item.id}@${item.version}` === NORMALIZE_KEY)?.schedulable === true
    && catalogBefore.items.find((item) => `${item.id}@${item.version}` === NORMALIZE_KEY)?.runtime.available === true
    && ["idle", "releasing"].includes(catalogBefore.items.find((item) => `${item.id}@${item.version}` === NORMALIZE_KEY)?.runtime.state)
    && catalogBefore.items.find((item) => `${item.id}@${item.version}` === NORMALIZE_KEY)?.runtime.loadedArtifactCount === 0
    && catalogBefore.items.find((item) => `${item.id}@${item.version}` === `${LEGACY_SOURCE.id}@${LEGACY_SOURCE.version}`)?.deprecation.deprecated === true,
    JSON.stringify({ kafka: catalogBefore.families.find((family) => family.id === "kafka")?.capabilityGroups.map((group) => group.capability), total: catalogBefore.total }));
  ok("backend.detail-exposes-real-references-and-signature",
    normalizeDetailBefore.references.jobs.items.some((job) => job.jobId === preview.job_id && job.digest === beforePins.digestNormalize)
    && normalizeDetailBefore.references.workers.online.some((worker) => worker.id === "worker-a")
    && normalizeDetailBefore.signature.digest === beforePins.digestNormalize && normalizeDetailBefore.signature.signed === false
    && normalizeDetailBefore.installSource.channel === "directory"
    && mirrorDetailBefore.references.jobs.items.some((job) => job.jobId === "t10-legacy-kafka-mirror")
    && legacySourceDetailBefore.references.syncs.items.some((sync) => sync.id === SYNC_ID && sync.side === "source")
    && (!connectionId || normalizeDetailBefore.references.connections.available === true),
    JSON.stringify({
      jobRefs: normalizeDetailBefore.references.jobs.items.map((job) => job.jobId),
      syncRefs: legacySourceDetailBefore.references.syncs.items.map((sync) => sync.id),
      installSource: normalizeDetailBefore.installSource.label,
    }));

  /* 4. Studio processes: admin (password) plus viewer/designer/operator
     development identities against the same Coordinator. */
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

  /* 5. Browser helpers. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference", permissions: ["clipboard-read", "clipboard-write"] });
  page = await context.newPage(); page.setDefaultTimeout(20000);
  track(page);
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false } = {}) => {
    const file = path.join(dir, name);
    await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(80);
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
  const loginAdmin = async (target) => {
    await target.goto("/");
    await target.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    await target.getByLabel("账号", { exact: true }).fill("admin");
    await target.getByLabel("密码", { exact: true }).fill(password);
    await target.getByRole("button", { name: "登录", exact: true }).click();
    await target.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  };
  const waitPlugins = async (target) => {
    await target.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  };

  /* 6. First load with a delayed response: skeleton before content, no fake
     data, then the real catalogue with aggregated responsibilities. */
  let delayFirstCatalog = true;
  await page.route("**/api/v1/plugins/catalog*", async (route) => {
    if (delayFirstCatalog) { delayFirstCatalog = false; await sleep(520); }
    return route.continue();
  });
  await loginAdmin(page);
  const nav = await page.evaluate(() => [...document.querySelectorAll(".tabs a[data-nav]")].map((el) => el.dataset.nav));
  ok("ui.plugin-center-nav-entry-published", nav.includes("plugins"), JSON.stringify(nav));
  await page.goto(`/#/plugins`);
  await page.getByTestId("plugins-skeleton").waitFor({ state: "visible", timeout: 10000 });
  const skeletonState = await page.evaluate(() => ({
    busy: document.querySelector('[data-testid="plugins-skeleton"]')?.getAttribute("aria-busy"),
    sr: document.querySelector('[data-testid="plugins-skeleton"] .sr-only')?.textContent || "",
    hiddenBlocks: [...document.querySelectorAll('[data-testid="plugins-skeleton"] [aria-hidden="true"]')].length,
    stats: document.querySelectorAll('[data-testid="plugins-skeleton"] .pc-skeleton-stat').length,
    families: document.querySelectorAll('[data-testid="plugins-skeleton"] .pc-skeleton-family').length,
  }));
  ok("ui.catalog-skeleton-aria-hidden-and-geometry", skeletonState.busy === "true" && skeletonState.sr.includes("正在加载插件目录") && skeletonState.stats === 4 && skeletonState.families === 2 && skeletonState.hiddenBlocks >= 4, JSON.stringify(skeletonState));
  await shot("t10-skeleton-catalog-1440.png", { dir: extraDir });
  await waitPlugins(page);
  await page.unroute("**/api/v1/plugins/catalog*");
  const catalogDom = await page.evaluate(({ normalizeKey, legacyKey }) => ({
    heading: document.querySelector('[data-testid="plugins-page"] h1')?.textContent,
    body: document.querySelector('[data-testid="plugins-page"]')?.innerText || "",
    kafkaGroups: [...document.querySelectorAll('[data-testid^="plugin-group-kafka-"]')].map((el) => el.getAttribute("data-testid")),
    kafkaText: document.querySelector('[data-testid="plugin-family-kafka"]')?.innerText || "",
    mysqlText: document.querySelector('[data-testid="plugin-family-mysql"]')?.innerText || "",
    registeredCard: document.querySelector('[data-testid="plugin-entry-org.flowra.kafka.mirror@0.1.0"]')?.innerText || "",
    normalizeCard: document.querySelector(`[data-testid="plugin-entry-${normalizeKey}"]`)?.innerText || "",
    legacyCard: document.querySelector(`[data-testid="plugin-entry-${legacyKey}"]`)?.innerText || "",
    statRuntime: document.querySelector('[data-testid="plugin-stat-runtime"]')?.textContent || "",
    boundary: document.querySelector('[data-testid="plugins-registry-vs-runtime"]')?.innerText || "",
    cards: document.querySelectorAll('[data-testid^="plugin-entry-"]').length,
    statInventory: document.querySelector('[data-testid="plugin-stat-inventory"]')?.textContent,
    pager: document.querySelector('[data-testid="pager-info"]')?.textContent || "",
  }), { normalizeKey: NORMALIZE_KEY, legacyKey: `${LEGACY_SOURCE.id}@${LEGACY_SOURCE.version}` });
  ok("ui.catalog-heading-and-boundary", catalogDom.heading === "插件中心" && catalogDom.boundary.includes("只读") && catalogDom.boundary.includes("T12") && catalogDom.boundary.includes("不启动插件进程"), JSON.stringify({ heading: catalogDom.heading, boundary: catalogDom.boundary.slice(0, 300) }));
  ok("ui.catalog-aggregates-kafka-three-capabilities", catalogDom.kafkaGroups.length === 3 && catalogDom.kafkaGroups.some((id) => id.endsWith("-read")) && catalogDom.kafkaGroups.some((id) => id.endsWith("-write_events")) && catalogDom.kafkaGroups.some((id) => id.endsWith("-mirror")) && catalogDom.kafkaText.includes("事件写 Kafka") && catalogDom.kafkaText.includes("消费 Kafka 后写数据库") && catalogDom.kafkaText.includes("不是同一能力"), JSON.stringify(catalogDom.kafkaGroups));
  ok("ui.catalog-mysql-migration-and-legacy-status", catalogDom.mysqlText.includes("旧 MySQL 同步") && catalogDom.mysqlText.includes("不静默升级") && catalogDom.legacyCard.includes("历史 / 已弃用") && catalogDom.legacyCard.includes("org.flowra.mysql.source@1.3.1"), catalogDom.legacyCard.slice(0, 400));
  ok("ui.catalog-status-registration-vs-runtime", catalogDom.registeredCard.includes("可调度") && catalogDom.registeredCard.includes("Worker 已注册") && (catalogDom.statRuntime.includes("当前未加载") || catalogDom.statRuntime.includes("释放宽限") || catalogDom.statRuntime.includes("暂无数据")) && catalogDom.cards === 8 && catalogDom.pager.includes("第 1 / 3 页"), JSON.stringify({ cards: catalogDom.cards, pager: catalogDom.pager, stat: catalogDom.statInventory, registeredCard: catalogDom.registeredCard.slice(0, 300) }));
  await shot("01-admin-plugin-catalog-light-1440.png", { fullPage: true });

  /* 7. Filters, search, quick capability filter, deep link and pagination. */
  await page.getByTestId("plugins-search").fill("仅 Flowra JSON v1");
  await page.getByTestId("plugins-apply-filters").click();
  await page.waitForFunction(() => location.hash.includes("q=") && document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 1);
  ok("ui.search-filters-and-writes-url", (await page.getByTestId(`plugin-entry-${MIRROR.id}@${MIRROR.version}`).count()) === 1 && decodeURIComponent(page.url()).replaceAll("+", " ").includes("q=仅 Flowra JSON v1"), page.url());
  await page.reload();
  await waitPlugins(page);
  ok("ui.search-deep-link-refresh", (await page.getByTestId(`plugin-entry-${MIRROR.id}@${MIRROR.version}`).count()) === 1 && decodeURIComponent(page.url()).replaceAll("+", " ").includes("q=仅 Flowra JSON v1"), page.url());
  await page.getByTestId("plugins-reset-filters").click();
  await page.waitForFunction(() => !location.hash.includes("q=") && document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 8);
  await page.getByTestId("plugins-filter-capability").selectOption("mirror");
  await page.getByTestId("plugins-apply-filters").click();
  await page.waitForFunction(() => location.hash.includes("capability=mirror") && document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 1);
  ok("ui.capability-filter-mirror-hidden-distinct", (await page.getByTestId(`plugin-entry-${MIRROR.id}@${MIRROR.version}`).count()) === 1 && (await page.getByTestId("plugins-active-filters").count()) === 1, page.url());
  await page.getByTestId("plugins-reset-filters").click();
  await page.waitForFunction(() => document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 8);
  await page.getByTestId("plugins-filter-family").selectOption("kafka");
  await page.getByTestId("plugins-apply-filters").click();
  await page.waitForFunction(() => location.hash.includes("family=kafka") && document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 3);
  ok("ui.family-filter-kafka-three-roles", (await page.locator('[data-testid^="plugin-group-kafka-"]').count()) === 3, page.url());
  await shot("02-admin-plugin-kafka-family-light-1440.png", { fullPage: true });
  await page.getByTestId("plugins-reset-filters").click();
  await page.waitForFunction(() => document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 8);
  await page.getByTestId("pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2") && document.querySelector('[data-testid="pager-info"]')?.textContent.includes("第 2 / 3 页"));
  await page.reload();
  await waitPlugins(page);
  ok("ui.pagination-deep-link-refresh", page.url().includes("page=2") && (await page.getByTestId("pager-info").innerText()).includes("第 2 / 3 页"), page.url());
  await page.getByTestId("pager-prev").click();
  await page.waitForFunction(() => !location.hash.includes("page=2") && document.querySelector('[data-testid="pager-info"]')?.textContent.includes("第 1 / 3 页"));
  // Empty result plus clear recovery.
  await page.getByTestId("plugins-search").fill("no-such-plugin-zzz");
  await page.getByTestId("plugins-apply-filters").click();
  await page.getByTestId("plugins-empty").waitFor({ state: "visible" });
  ok("ui.empty-result-explains-and-recovers", (await page.getByTestId("plugins-empty").innerText()).includes("没有符合条件的插件") && (await page.getByTestId("plugins-empty-reset").count()) === 1);
  await page.getByTestId("plugins-empty-reset").click();
  await page.waitForFunction(() => document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 8);

  /* 8. Version detail: fields, permissions, compatibility, signature,
     installation source, real references and copyable machine values. */
  await page.getByTestId("plugins-search").fill("normalize");
  await page.getByTestId("plugins-apply-filters").click();
  await page.waitForFunction(() => decodeURIComponent(location.hash).includes("q=normalize") && document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 2);
  await page.getByTestId(`plugin-open-${NORMALIZE_KEY}`).click();
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent === "已启用");
  const detailDom = await page.evaluate(() => ({
    title: document.querySelector('[data-testid="plugin-title"]')?.textContent,
    subtitle: document.querySelector('[data-testid="plugin-subtitle"]')?.textContent || "",
    formRows: [...document.querySelectorAll('[data-testid="plugin-form-table"] tbody tr')].map((row) => row.getAttribute("data-testid")),
    digest: document.querySelector('[data-testid="plugin-digest"]')?.textContent || "",
    status: document.querySelector('[data-testid="plugin-status-schedulable"]')?.textContent || "",
    runtime: document.querySelector('[data-testid="plugin-status-runtime"]')?.textContent || "",
    signature: document.querySelector('[data-testid="plugin-signature-state"]')?.textContent || "",
    source: document.querySelector('[data-testid="plugin-install-source"]')?.textContent || "",
    compat: document.querySelector('[data-testid="plugin-compatibility-panel"]')?.innerText || "",
    refs: document.querySelector('[data-testid="plugin-references-panel"]')?.innerText || "",
    workers: [...document.querySelectorAll('[data-testid^="plugin-worker-ref-"]')].map((el) => el.textContent),
    jobs: [...document.querySelectorAll('[data-testid^="plugin-job-ref-"]')].map((el) => el.getAttribute("data-testid")),
    disableDisabled: document.querySelector('[data-testid="plugin-disable"]')?.disabled,
    enableDisabled: document.querySelector('[data-testid="plugin-enable"]')?.disabled,
    copyButtons: Boolean(document.querySelector('[data-testid="plugin-copy-id"]')) && Boolean(document.querySelector('[data-testid="plugin-copy-digest"]')),
    images: document.querySelectorAll('[data-testid="plugin-detail"] img').length,
    letterAvatars: [...document.querySelectorAll('[data-testid="plugin-detail"] .avatar')].map((el) => el.textContent.trim()).filter(Boolean).length,
  }));
  ok("ui.detail-fields-permissions-compatibility-signature-source",
    detailDom.title === "规范字段" && detailDom.subtitle.includes(NORMALIZE_KEY) && detailDom.formRows.includes("plugin-field-column") && detailDom.formRows.includes("plugin-field-output")
    && detailDom.digest === installedNormalize.digest && detailDom.signature.includes("未签名") && detailDom.source.includes("本地目录") && detailDom.compat.includes("WASM 沙箱") && detailDom.compat.includes("v1")
    && detailDom.copyButtons && detailDom.disableDisabled === false && detailDom.enableDisabled === true,
    JSON.stringify({ ...detailDom, compat: detailDom.compat.slice(0, 500), refs: detailDom.refs.slice(0, 500) }));
  ok("ui.detail-real-job-worker-references",
    detailDom.status.includes("可调度") && (detailDom.runtime.includes("当前未加载") || detailDom.runtime.includes("释放宽限") || detailDom.runtime.includes("暂无数据")) && detailDom.refs.includes("真实引用")
    && detailDom.jobs.includes(`plugin-job-ref-${preview.job_id}`) && detailDom.workers.some((text) => text.includes("worker-a")),
    JSON.stringify({ jobs: detailDom.jobs, workers: detailDom.workers }));
  await page.getByTestId("plugin-copy-id").click();
  await page.locator("#toast").waitFor({ state: "visible" });
  ok("ui.copy-machine-id-feedback", (await page.locator("#toast").innerText()).includes("已复制插件 ID"), await page.locator("#toast").innerText());
  await page.getByTestId("plugin-copy-digest").click();
  await page.waitForFunction(() => document.querySelector('#toast')?.textContent.includes("已复制插件摘要"));
  await shot("03-admin-plugin-detail-normalize-light-1440.png", { fullPage: true });

  // Back from detail keeps the filter and page context encoded in the URL.
  await page.goto(`/#/plugins?q=Kafka&family=kafka&page=1`);
  await waitPlugins(page);
  await page.getByTestId(`plugin-open-${MIRROR.id}@${MIRROR.version}`).click();
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent === "已启用");
  const mirrorDom = await page.evaluate(() => ({
    refs: document.querySelector('[data-testid="plugin-references-panel"]')?.innerText || "",
    jobs: [...document.querySelectorAll('[data-testid^="plugin-job-ref-"]')].map((el) => el.getAttribute("data-testid")),
    backLabel: document.querySelector('[data-testid="plugin-back"]')?.textContent || "",
    title: document.querySelector('[data-testid="plugin-title"]')?.textContent,
  }));
  ok("ui.old-kafka-mirror-detail-shows-real-job-reference", mirrorDom.title.includes("Kafka") && mirrorDom.jobs.includes("plugin-job-ref-t10-legacy-kafka-mirror") && mirrorDom.refs.includes("作业固定摘要"), JSON.stringify(mirrorDom).slice(0, 700));
  await shot("04-admin-plugin-detail-legacy-kafka-light-1440.png", { fullPage: true });
  await page.getByTestId("plugin-back").click();
  await page.waitForFunction(() => location.hash.includes("family=kafka") && document.querySelectorAll('[data-testid^="plugin-entry-"]').length === 3);
  ok("ui.detail-back-restores-catalog-context", page.url().includes("q=Kafka") && page.url().includes("family=kafka"), page.url());

  // Legacy MySQL source detail: replacement policy + real sync reference.
  await page.goto(`/#/plugin?id=${encodeURIComponent(LEGACY_SOURCE.id)}&version=${encodeURIComponent(LEGACY_SOURCE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  await page.getByTestId("plugin-deprecated-notice").waitFor({ state: "visible" });
  const legacyDom = await page.evaluate(() => ({
    notice: document.querySelector('[data-testid="plugin-deprecated-notice"]')?.innerText || "",
    refs: document.querySelector('[data-testid="plugin-references-panel"]')?.innerText || "",
    syncRefs: [...document.querySelectorAll('[data-testid^="plugin-sync-ref-"]')].map((el) => el.getAttribute("data-testid")),
    replacement: document.querySelector('[data-testid="plugin-replacement-link"]')?.textContent || "",
    signature: document.querySelector('[data-testid="plugin-install-source"]')?.innerText || "",
    pre: document.querySelector('[data-testid="plugin-version-boundary"]')?.innerText || "",
  }));
  ok("ui.legacy-mysql-detail-migration-and-sync-reference",
    legacyDom.notice.includes("已弃用") && legacyDom.notice.includes("org.flowra.mysql.source@1.3.1") && legacyDom.replacement === "org.flowra.mysql.source@1.3.1"
    && legacyDom.syncRefs.some((id) => id.includes(SYNC_ID)) && legacyDom.refs.includes("关联同步任务") && legacyDom.pre.includes("T11") && legacyDom.pre.includes("T12"),
    JSON.stringify(legacyDom).slice(0, 900));

  // Uninstalled known version: explicit responsibility/install boundary, no fake digest.
  await page.goto(`/#/plugin?id=org.flowra.doris.sink&version=0.1.0`);
  await page.getByTestId("plugin-not-installed").waitFor({ state: "visible" });
  const notInstalled = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="plugin-not-installed"]')?.innerText || "",
    digest: document.querySelector('[data-testid="plugin-digest"]'),
  }));
  ok("ui.known-uninstalled-version-explains-boundary", notInstalled.text.includes("未安装到当前目录") && notInstalled.text.includes("不调用 plugins.install") && notInstalled.digest === null && notInstalled.text.includes("T11"), notInstalled.text.slice(0, 500));
  // Missing id / nonexistent version recoverability.
  await page.goto("/#/plugin");
  await page.getByTestId("plugin-missing-id").waitFor({ state: "visible" });
  ok("ui.plugin-missing-id-recoverable", (await page.getByTestId("plugin-missing-id").innerText()).includes("未指定插件版本"), "missing id");
  await page.goto("/#/plugin?id=org.example.missing&version=9.9.9");
  await page.getByTestId("plugin-detail-error").waitFor({ state: "visible" });
  ok("ui.plugin-nonexistent-version-recoverable", (await page.getByTestId("plugin-detail-error").innerText()).includes("插件版本不存在"), "missing version");

  /* 9. Enable/disable: Escape cancels with focus return; confirm changes the
     real directory state, keeps published job pins and can be re-enabled. */
  await page.goto(`/#/plugin?id=${encodeURIComponent(NORMALIZE.id)}&version=${encodeURIComponent(NORMALIZE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  await page.getByTestId("plugin-disable").click();
  await page.getByTestId("plugin-toggle-dialog").waitFor({ state: "visible" });
  const dialogText = await page.getByTestId("plugin-toggle-dialog").innerText();
  await shot("05-admin-plugin-disable-confirm-light-1440.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("plugin-toggle-dialog").waitFor({ state: "hidden" });
  ok("ui.disable-confirm-explains-impact-and-escape-cancels",
    dialogText.includes("停用") && dialogText.includes("T12") && dialogText.includes("不会") && dialogText.includes("固定原版本")
    && (await page.evaluate(() => document.activeElement?.dataset?.testid)) === "plugin-disable"
    && (await pluginDetail(NORMALIZE_KEY).result.resource.enabled) === true,
    JSON.stringify({ dialogText: dialogText.slice(0, 500), focus: await page.evaluate(() => document.activeElement?.dataset?.testid) }));
  await page.getByTestId("plugin-disable").click();
  await page.getByTestId("plugin-toggle-dialog-confirm").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent === "已停用");
  const disabledDetail = pluginDetail(NORMALIZE_KEY).result.resource;
  const mirrorAfterDisable = jobDetail("t10-legacy-kafka-mirror");
  ok("ui.disable-applies-and-preserves-published-pins",
    disabledDetail.status.enabled === false && disabledDetail.status.schedulable === false
    && mirrorAfterDisable.plugin.digest === installedMirror.digest
    && jobDetail(preview.job_id).plugin.digest === installedNormalize.digest,
    JSON.stringify({ enabled: disabledDetail.status.enabled, schedulable: disabledDetail.status.schedulable, mirrorDigest: mirrorAfterDisable.plugin.digest }));
  await page.getByTestId("plugin-enable").click();
  await page.getByTestId("plugin-toggle-dialog-confirm").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent === "已启用");
  ok("ui.enable-restores-schedulable-state", pluginDetail(NORMALIZE_KEY).result.resource.status.enabled === true);

  /* 10. Cross-page drill-down and back-context preservation. */
  await page.goto(`/#/job?job=${encodeURIComponent(preview.job_id)}`);
  await page.getByTestId("job-detail").waitFor({ state: "visible" });
  await page.getByTestId("job-plugin-center-link").first().click();
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-title"]')?.textContent === "规范字段");
  const fromJobBack = await page.getByTestId("plugin-back").innerText();
  await page.getByTestId("plugin-back").click();
  await page.getByTestId("job-detail").waitFor({ state: "visible" });
  ok("ui.job-detail-to-plugin-detail-and-back", fromJobBack.includes("返回作业详情") && page.url().includes(`job=${encodeURIComponent(preview.job_id)}`), page.url());

  await page.goto(`/#/node?id=worker-a&tab=plugins`);
  await page.getByTestId("node-tab-body").waitFor({ state: "visible" });
  await page.getByTestId(`node-plugin-center-open-${NORMALIZE_KEY}`).click();
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  const fromNodeBack = await page.getByTestId("plugin-back").innerText();
  await page.getByTestId("plugin-back").click();
  await page.getByTestId("node-tab-body").waitFor({ state: "visible" });
  ok("ui.worker-plugins-to-plugin-detail-and-back", fromNodeBack.includes("返回 Worker 插件分区") && page.url().includes("tab=plugins") && page.url().includes("id=worker-a"), page.url());

  if (connectionId) {
    await page.goto(`/#/connection?id=${encodeURIComponent(connectionId)}`);
    await page.getByTestId("connection-view").waitFor({ state: "visible" });
    await page.getByTestId("connection-plugin-center").click();
    await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
    const fromConnectionBack = await page.getByTestId("plugin-back").innerText();
    await page.getByTestId("plugin-back").click();
    await page.getByTestId("connection-view").waitFor({ state: "visible" });
    ok("ui.connection-to-plugin-detail-and-back", fromConnectionBack.includes("返回数据连接") && page.url().includes("id=" + connectionId), page.url());
  } else {
    note("Connection drill-down not exercised because the connection fixture could not be saved.");
  }

  await page.goto(`/#/sync?syncId=${encodeURIComponent(SYNC_ID)}&step=1`);
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  await page.getByTestId("sync-source-plugin-center").waitFor({ state: "visible" });
  await page.getByTestId("sync-source-plugin-center").click();
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  const fromSyncBack = await page.getByTestId("plugin-back").innerText();
  await page.getByTestId("plugin-back").click();
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  ok("ui.sync-wizard-to-plugin-detail-and-back", fromSyncBack.includes("返回同步任务") && page.url().includes(`syncId=${SYNC_ID}`) && page.url().includes("step=1"), page.url());

  /* 11. Read-only discovery never executes plugin code or changes records. */
  const jobsAfter = jobList().result.items;
  const opsAfter = runFlowra(["--config", coordinatorConfig, "resources", "list", "operation", "--limit", "200", "--json"]).body.result.items
    .filter((item) => /^jobs\./.test(item.operation)).length;
  const afterPins = {
    normalize: jobDetail(preview.job_id).plugin, native: jobDetail("t10-native-new-plugin").plugin,
    mirror: jobDetail("t10-legacy-kafka-mirror").plugin,
  };
  const legacySyncAfter = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", SYNC_ID, "--json"]).body.result.resource;
  ok("backend.discovery-does-not-execute-or-rewrite",
    jobsAfter.length === jobsBefore.length && opsAfter === opsBefore
    && JSON.stringify(beforePins.normalize) === JSON.stringify(afterPins.normalize)
    && JSON.stringify(beforePins.native) === JSON.stringify(afterPins.native)
    && JSON.stringify(beforePins.mirror) === JSON.stringify(afterPins.mirror)
    && legacySyncBefore.revision === legacySyncAfter.revision
    && JSON.stringify(legacySyncBefore.source.plugin) === JSON.stringify(legacySyncAfter.source.plugin)
    && JSON.stringify(legacySyncBefore.target.plugin) === JSON.stringify(legacySyncAfter.target.plugin),
    JSON.stringify({ jobs: [jobsBefore.length, jobsAfter.length], jobsOps: [opsBefore, opsAfter], pins: afterPins, syncRevision: [legacySyncBefore.revision, legacySyncAfter.revision] }));

  /* 12. Failure retry and role boundaries. */
  await page.route("**/api/v1/plugins/catalog*", async (route) => {
    await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "injected_failure", kind: "unavailable", retryable: true, message: "injected failure" } }) });
  });
  await page.goto("/#/plugins");
  await page.reload();
  await page.getByTestId("plugins-error").waitFor({ state: "visible", timeout: 15000 });
  ok("ui.catalog-error-explicit", (await page.getByTestId("plugins-error").innerText()).includes("注入失败") || (await page.getByTestId("plugins-error").innerText()).includes("injected_failure") || (await page.getByTestId("plugins-error").innerText()).includes("读取插件目录失败"), "error state");
  await page.unroute("**/api/v1/plugins/catalog*");
  await page.getByRole("button", { name: "重试" }).click();
  await waitPlugins(page);
  ok("ui.catalog-error-retry-recovers", (await page.getByTestId("plugin-family-kafka").count()) === 1);

  // Restricted identity simulation: no plugin resource -> page-level denied.
  const deniedContext = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
  const deniedPage = await deniedContext.newPage(); track(deniedPage);
  await deniedPage.route("**/api/v1/studio", async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    if (body?.result?.readable) body.result.readable = body.result.readable.filter((kind) => kind !== "plugin");
    await route.fulfill({ response, json: body });
  });
  await loginAdmin(deniedPage);
  await deniedPage.goto("/#/plugins");
  await deniedPage.getByTestId("permission-denied").waitFor({ state: "visible" });
  const deniedText = await deniedPage.getByTestId("permission-denied").innerText();
  ok("ui.plugin-center-permission-denied-state", deniedText.includes("无权访问") && !(await deniedPage.content()).includes("plugin-family-kafka"), deniedText.slice(0, 300));
  await deniedContext.close();

  // Viewer/designer/operator: readable but read-only; writes remain denied.
  const roles = [
    ["viewer", viewerBase, "viewer"], ["designer", designerBase, "designer"], ["operator", operatorBase, "operator"],
  ];
  for (const [role, roleBase, identity] of roles) {
    const ctx = await browser.newContext({ baseURL: roleBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
    const rolePage = await ctx.newPage(); track(rolePage);
    await rolePage.goto("/#/plugins");
    await rolePage.getByTestId("plugins-page").waitFor({ state: "visible" });
    ok(`role.${role}.catalog-readable`, (await rolePage.getByTestId("plugin-family-kafka").count()) === 1 && (await rolePage.getByTestId("plugins-registry-vs-runtime").count()) === 1);
    await rolePage.goto(`/#/plugin?id=${encodeURIComponent(NORMALIZE.id)}&version=${encodeURIComponent(NORMALIZE.version)}`);
    await rolePage.getByTestId("plugin-detail").waitFor({ state: "visible" });
    const readOnly = await rolePage.evaluate(() => ({
      notice: document.querySelector('[data-testid="plugin-readonly"]')?.innerText || "",
      enableDisabled: document.querySelector('[data-testid="plugin-enable"]')?.disabled,
      disableDisabled: document.querySelector('[data-testid="plugin-disable"]')?.disabled,
    }));
    ok(`role.${role}.detail-readonly-actions-disabled`, readOnly.notice.includes("只读") && readOnly.enableDisabled === true && readOnly.disableDisabled === true, JSON.stringify(readOnly));
    if (identity === "designer" || identity === "operator") {
      const denied = invoke("plugins.disable", `t10-${identity}-disable`, { id: NORMALIZE.id, version: NORMALIZE.version }, identity);
      ok(`role.${identity}.write-denied-server-side`, denied.status === 3 && denied.body?.error?.code === "permission_denied", JSON.stringify(denied.body?.error));
    } else {
      const denied = invoke("plugins.disable", "t10-viewer-disable", { id: NORMALIZE.id, version: NORMALIZE.version }, identity);
      ok("role.viewer.write-denied-server-side", denied.status === 3 && denied.body?.error?.code === "permission_denied", JSON.stringify(denied.body?.error));
    }
    await ctx.close();
  }

  /* 13. Design system: dark, 1280/1366/1440/1920, collapsed sidebar,
     reduced motion, SVG icons and accessible names. */
  await page.goto("/#/plugins");
  await waitPlugins(page);
  await setMode("dark");
  await shot("06-admin-plugin-catalog-dark-1440.png", { fullPage: true });
  await setMode("light");
  const matrix = [];
  for (const width of [1280, 1366, 1440, 1920]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: width === 1280 ? 800 : width === 1366 ? 768 : width === 1920 ? 1080 : 960 });
      await setMode(mode);
      await waitPlugins(page);
      const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth, cards: document.querySelectorAll('[data-testid^="plugin-entry-"]').length }));
      matrix.push({ view: "catalog", width, mode, overflow: box.scroll > box.client + 1, cards: box.cards });
    }
  }
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const collapsedOverflow = await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1);
  await shot("t10-collapsed-catalog-1440.png", { dir: extraDir });
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  await page.goto(`/#/plugin?id=${encodeURIComponent(NORMALIZE.id)}&version=${encodeURIComponent(NORMALIZE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  for (const [width, height] of [[1280, 800], [1366, 768], [1440, 960], [1920, 1080]]) {
    await page.setViewportSize({ width, height });
    const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }));
    matrix.push({ view: "detail", width, mode: "light", overflow: box.scroll > box.client + 1 });
  }
  report.matrix = matrix;
  ok("ui.desktop-matrix-1280-1366-1440-1920-light-dark", matrix.every((item) => !item.overflow), JSON.stringify(matrix.filter((item) => item.overflow)));
  ok("ui.collapsed-sidebar-no-overflow", collapsedOverflow === false, String(collapsedOverflow));
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("dark");
  await shot("07-admin-plugin-detail-dark-1440.png", { fullPage: true });
  await setMode("light");

  const reduced = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const reducedPage = await reduced.newPage(); track(reducedPage);
  await loginAdmin(reducedPage);
  await reducedPage.goto("/#/plugins");
  await reducedPage.getByTestId("plugins-page").waitFor({ state: "visible" });
  const motion = await reducedPage.evaluate(() => {
    const card = document.querySelector(".pc-card");
    const style = card ? getComputedStyle(card) : null;
    return { transition: style?.transitionDuration || "", animation: style?.animationName || "" };
  });
  ok("ui.reduced-motion-disables-plugin-card-transitions",
    !motion.transition || motion.transition.split(",").every((part) => part.trim() === "0s"), JSON.stringify(motion));
  await reduced.close();

  // Accessible names + local SVG only on catalog and detail.
  const audit = await page.evaluate(() => {
    const nameOf = (el) => (el.getAttribute("aria-label") || el.getAttribute("title") || el.innerText || el.getAttribute("alt") || "").replace(/\s+/g, " ").trim();
    const visible = (el) => el.checkVisibility?.() && el.getBoundingClientRect().width > 0 && el.getBoundingClientRect().height > 0;
    const controls = [...document.querySelectorAll('#view a, #view button, #view input, #view select, #view textarea')].filter(visible);
    return {
      controls: controls.length,
      unnamed: controls.filter((el) => !nameOf(el)).map((el) => el.outerHTML.slice(0, 120)),
      icons: [...document.querySelectorAll('#view svg use')].map((use) => use.getAttribute("href")),
      images: document.querySelectorAll("#view img").length,
      letterAvatars: [...document.querySelectorAll("#view .avatar")].map((el) => el.textContent.trim()).filter(Boolean).length,
    };
  });
  await page.goto(`/#/plugin?id=${encodeURIComponent(NORMALIZE.id)}&version=${encodeURIComponent(NORMALIZE.version)}`);
  await page.getByTestId("plugin-detail").waitFor({ state: "visible" });
  const detailAudit = await page.evaluate(() => {
    const nameOf = (el) => (el.getAttribute("aria-label") || el.getAttribute("title") || el.innerText || el.getAttribute("alt") || "").replace(/\s+/g, " ").trim();
    const visible = (el) => el.checkVisibility?.() && el.getBoundingClientRect().width > 0 && el.getBoundingClientRect().height > 0;
    const controls = [...document.querySelectorAll('#view a, #view button, #view input, #view select, #view textarea')].filter(visible);
    return {
      controls: controls.length, unnamed: controls.filter((el) => !nameOf(el)).map((el) => el.outerHTML.slice(0, 120)),
      icons: [...document.querySelectorAll('#view svg use')].map((use) => use.getAttribute("href")),
      images: document.querySelectorAll("#view img").length,
      letterAvatars: [...document.querySelectorAll("#view .avatar")].map((el) => el.textContent.trim()).filter(Boolean).length,
    };
  });
  ok("ui.catalog-and-detail-icons-and-accessible-names",
    audit.unnamed.length === 0 && detailAudit.unnamed.length === 0 && audit.icons.length > 0 && audit.icons.every((href) => href?.startsWith("#i-"))
    && detailAudit.icons.length > 0 && detailAudit.icons.every((href) => href?.startsWith("#i-"))
    && audit.images === 0 && detailAudit.images === 0 && audit.letterAvatars === 0 && detailAudit.letterAvatars === 0,
    JSON.stringify({ audit: { controls: audit.controls, unnamed: audit.unnamed, images: audit.images, avatars: audit.letterAvatars, icons: audit.icons.slice(0, 6) }, detail: { controls: detailAudit.controls, unnamed: detailAudit.unnamed, images: detailAudit.images, avatars: detailAudit.letterAvatars } }));

  const html = await (await page.request.get(`${base}/assets/app.js`)).text();
  const css = await (await page.request.get(`${base}/assets/app.css`)).text();
  ok("ui.plugin-center-uses-local-assets-and-semantic-tokens",
    html.includes("pluginCatalog")
    && css.includes(".pc-card") && css.includes("var(--muted)") && css.includes("var(--panel-radius)"),
    "assets");

  ok("ui.no-page-errors", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  const serious = report.consoleErrors.filter((text) => !/Failed to load resource|injected_failure|500|404/.test(text));
  ok("ui.no-serious-console-errors", serious.length === 0, JSON.stringify(serious));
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
