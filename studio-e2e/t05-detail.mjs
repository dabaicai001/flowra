// T05 local browser acceptance: real managed two-table sync on an isolated
// 1 Coordinator + 2 Worker shared-storage cluster. A controlled Rust native
// source/sink pair fails orders on the first target apply (pending output) and
// invoices on the first source read (no pending output). The browser then
// exercises job/attempt trace, per-table failure localization, retry after an
// unknown POST result, pause/resume, drain/stop, list filters/pagination,
// pins and shareable deep links, permissions, skeleton, light/dark desktop
// matrix, SVG icons, and no page errors.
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
const evidenceDir = path.resolve(repoRoot, process.env.T05_EVIDENCE_DIR || "docs/v02/design/screenshots/t05");
const extraDir = path.resolve(repoRoot, process.env.T05_EXTRA_DIR || "target/t05-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const SOURCE = "org.flowra.test.t05-source@0.1.0";
const SINK = "org.flowra.test.t05-sink@0.1.0";
const GROUP = "t05grp";
const T0 = "t05grp.t0";
const T1 = "t05grp.t1";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T05 job/sync detail trace, real two-table managed sync failure and recovery, idempotent actions, deep links, permissions and desktop evidence",
  scope: "isolated local 1 Coordinator + 2 Workers + test-only native source/sink + local pgserver/S3 fixture; local evidence only, not production readiness",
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

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t05-"));
const procs = [];
let services = null, browser = null, page = null, viewerPage = null, designerPage = null;
let base, viewerBase, designerBase, coordinatorConfig, cluster, stateDir;
let adminToken, viewerToken, designerToken;
let jobs = {}, member = {}, parent = null;
const expectExpectedConsole = (text) => /Failed to load resource: the server responded with a status of (401|404|500)|net::ERR_FAILED|ERR_ABORTED/.test(text) || text.includes("injected_failure");

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* 1. Build the test-only native sync fixture (cached) and the disposable services. */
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
  designerToken = randomBytes(32).toString("hex");
  fs.writeFileSync(path.join(cluster, "designer.token"), designerToken, { mode: 0o600 });
  coord.management.identities.designer = { role: "designer", tokenFile: "designer.token" };
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coord, null, 2));
  adminToken = fs.readFileSync(path.join(cluster, "admin.token"), "utf8").trim();
  viewerToken = fs.readFileSync(path.join(cluster, "viewer.token"), "utf8").trim();
  const vault = path.join(cluster, "vault.json"); const vaultKey = path.join(cluster, "master.key");
  for (const args of [["vault-keygen", vaultKey], ["vault-init", vault, "--key-file", vaultKey]]) {
    const result = runRaw(bin("flowra"), ["security", ...args]);
    assert.equal(result.status, 0, `security ${args[0]} failed: ${result.stderr}`);
  }
  for (const [name, value] of [["metadata-password", "t05-disposable-pg"], ["objects-access", svc.accessKey], ["objects-secret", svc.secretKey]]) {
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
    const result = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t05-install-${side}`, "--json"], { path: dir });
    assert.ok(result.body?.ok, `${side} plugin install failed: ${JSON.stringify(result.body)}`);
    installed[side] = result.body.result.plugin;
  }
  const platform = `${process.platform === "win32" ? "windows" : process.platform}-${process.arch === "x64" ? "x86_64" : process.arch}`;
  const grants = [
    { artifact: { id: installed.source.id, version: installed.source.version, digest: installed.source.digest }, permission: "rust-source-v1", platform },
    { artifact: { id: installed.sink.id, version: installed.sink.version, digest: installed.sink.digest }, permission: "rust-sink-v1", platform },
  ];
  fs.writeFileSync(path.join(cluster, "policy.json"), JSON.stringify(grants));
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
  await waitFor(() => {
    const result = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]);
    const items = result.body?.result?.items || [];
    return items.length >= 2 && items.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === SOURCE))
      && items.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === SINK));
  }, "two Workers registered with native fixture plugins", 30000, 150);
  note("Controlled native fixture tested the real managed sync/checkpoint path; no database was used by the fixture and no production connector behavior is asserted.");

  /* 3. Real two-table group: both tables fail once, one at source and one at target. */
  stateDir = path.join(tmp, "fixture-state"); fs.mkdirSync(stateDir, { recursive: true });
  const groupSpec = {
    syncId: GROUP, name: "T05 双表同步", tables: ["orders", "invoices"], mode: "full_and_incremental", pollIntervalMs: 350,
    source: { plugin: { id: installed.source.id, version: installed.source.version }, config: { rows: 4, prefix: "row", behavior: "normal", fail_tables: "invoices", state_dir: stateDir, table: "", cdc: "", follow_seconds: 0 } },
    target: { plugin: { id: installed.sink.id, version: installed.sink.version }, config: { schema_policy: "block", table_map: "t05grp.t0=orders,t05grp.t1=invoices", default_table: "", fail_syncs: "t05grp.t0", state_dir: stateDir, rows: 4 } },
    scheduling: { pool: "default", algorithm: { id: "spread", version: "1" }, priority: "normal", placement: { mode: "preferred", workerIds: ["worker-a", "worker-b"] } },
    mapping: { confirmed: false },
  };
  const saved = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.save", "--request-id", "t05-save-group", "--json"], groupSpec);
  assert.ok(saved.body?.ok, `group save failed: ${JSON.stringify(saved.body)}`);
  assert.equal(saved.body.result.group.total, 2);
  const tested = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.test", "--request-id", "t05-test-group", "--json"], { syncId: GROUP });
  assert.ok(tested.body?.ok, `group test failed: ${JSON.stringify(tested.body)}`);
  await waitFor(() => ["t05grp.t0", "t05grp.t1"].map((id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", id, "--json"]).body?.result?.resource).every((record) => record?.checks?.source?.state === "ok" && record?.checks?.target?.state === "ok"), "group connection checks", 30000, 200);
  const currentGroup = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", GROUP, "--json"]).body.result.resource;
  const confirmMap = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.save", "--request-id", "t05-confirm-map", "--json"], { syncId: GROUP, expectedRevision: currentGroup.revision, tables: ["orders", "invoices"], mapping: { confirmed: true } });
  assert.ok(confirmMap.body?.ok, `mapping confirm failed: ${JSON.stringify(confirmMap.body)}`);
  const startedGroup = runFlowra(["--config", coordinatorConfig, "invoke", "syncs.start", "--request-id", "t05-start-group", "--json"], { syncId: GROUP });
  assert.ok(startedGroup.body?.ok, `sync start failed: ${JSON.stringify(startedGroup.body)}`);
  const failedState = await waitFor(() => {
    const first = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body?.result?.resource;
    const second = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T1, "--json"]).body?.result?.resource;
    return first?.status === "failed" && second?.status === "failed" ? { first, second } : null;
  }, "both group members failed", 60000, 250);
  member[T0] = failedState.first; member[T1] = failedState.second; parent = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", GROUP, "--json"]).body.result.resource;
  ok("backend.group-both-failed-with-distinct-causes",
    member[T0].progress?.checkpoint?.pendingOutput === true
    && member[T0].progress?.checkpoint?.checkpointId === 1
    && member[T0].progress?.lastError?.code === "fixture_target_apply_failed"
    && member[T1].progress?.checkpoint?.pendingOutput === false
    && member[T1].progress?.checkpoint?.checkpointId === 0
    && member[T1].progress?.lastError?.code === "fixture_source_table_failed"
    && parent.status === "failed"
    && member[T0].table === "orders" && member[T1].table === "invoices",
    JSON.stringify({ t0: [member[T0].status, member[T0].progress?.checkpoint?.pendingOutput, member[T0].progress?.lastError?.code], t1: [member[T1].status, member[T1].progress?.checkpoint?.pendingOutput, member[T1].progress?.lastError?.code] }));
  ok("backend.pending-batch-is-persisted-for-orders",
    member[T0].progress?.pending?.handle && member[T0].progress.pending.kind === "base"
    && member[T0].progress.pending.rows === 4
    && /^[0-9a-f]{32}$/.test(member[T0].progress.pending.handle),
    JSON.stringify(member[T0].progress?.pending));

  const listJobs = (filters, limit = 20) => {
    const args = ["--config", coordinatorConfig, "resources", "list", "job", "--limit", String(limit), "--json"];
    for (const [key, value] of Object.entries(filters)) args.push("--filter", `${key}=${value}`);
    return runFlowra(args).body;
  };
  const jobList = listJobs({ sync: GROUP }, 50);
  assert.ok(jobList.ok, JSON.stringify(jobList));
  jobs.t0 = jobList.result.items.filter((job) => job.sync_id === T0);
  jobs.t1 = jobList.result.items.filter((job) => job.sync_id === T1);
  const orderSink = jobs.t0.find((job) => job.job_id.endsWith("-sinkbase"));
  const invoiceSource = jobs.t1.find((job) => job.job_id.endsWith("-srcbase"));
  const orderSourceOld = jobs.t0.find((job) => job.job_id.endsWith("-srcbase"));
  assert.ok(orderSink && invoiceSource && orderSourceOld, JSON.stringify({ t0: jobs.t0.map((j) => [j.job_id, j.state]), t1: jobs.t1.map((j) => [j.job_id, j.state]) }));
  const traceOrder = runFlowra(["--config", coordinatorConfig, "resources", "get", "job", orderSink.job_id, "--json"]).body.result.resource.trace;
  const traceInvoice = runFlowra(["--config", coordinatorConfig, "resources", "get", "job", invoiceSource.job_id, "--json"]).body.result.resource.trace;
  const traceOld = runFlowra(["--config", coordinatorConfig, "resources", "get", "job", orderSourceOld.job_id, "--json"]).body.result.resource.trace;
  ok("backend.order-trace-shows-pending-output-checkpoint-and-recovery",
    traceOrder.pendingOutput.pending === true && traceOrder.pendingOutput.supported === true
    && traceOrder.checkpoint.state === "pending_output"
    && traceOrder.checkpoint.checkpointId === 1
    && traceOrder.failure.failed === true && traceOrder.failure.code === "fixture_target_apply_failed"
    && traceOrder.failure.recovery === "retry" && traceOrder.failure.isCurrent === true
    && traceOrder.actions.some((action) => action.id === "resume" && action.allowed === true && action.label === "按原决议重试")
    && traceOrder.actions.filter((action) => action.id !== "resume").every((action) => action.allowed === false),
    JSON.stringify({ pending: traceOrder.pendingOutput, failure: traceOrder.failure, actions: traceOrder.actions }));
  ok("backend.invoice-trace-localizes-table-source-step-and-resume",
    traceInvoice.sync.table === "invoices" && traceInvoice.sync.id === T1
    && traceInvoice.tables.length === 2 && traceInvoice.tables.some((table) => table.id === T1 && table.table === "invoices")
    && traceInvoice.failure.code === "fixture_source_table_failed" && traceInvoice.failure.recovery === "resume"
    && traceInvoice.checkpoint.state === "no_decision" && traceInvoice.pendingOutput.pending === false
    && traceInvoice.actions.some((action) => action.id === "resume" && action.allowed === true),
    JSON.stringify({ failure: traceInvoice.failure, checkpoint: traceInvoice.checkpoint }));
  ok("backend.trace-topology-versions-table-progress-timeline-operations",
    traceOrder.topology.nodes.length === 2
    && traceOrder.topology.nodes[0].plugin.id === installed.source.id && traceOrder.topology.nodes[1].plugin.id === installed.sink.id
    && traceOrder.topology.nodes[0].plugin.digest === installed.source.digest
    && traceOrder.topology.planned.placement.mode === "preferred" && traceOrder.topology.actual.assignments.length === 1
    && traceOrder.topology.actual.assignments[0].worker && traceOrder.tables.length === 2
    && traceOrder.latency.missing.includes("batchToConfirmMs")
    && traceOrder.attempts.length >= 2 && traceOrder.attempts.some((attempt) => attempt.current) && traceOrder.attempts.some((attempt) => attempt.stale)
    && Array.isArray(traceOrder.timeline) && traceOrder.timeline.some((item) => ["source_batch_ready", "sync_failed", "job_submitted"].includes(item.event))
    && traceOrder.operations.available === true
    && traceOrder.operations.items.some((item) => ["syncs.start", "syncs.save", "syncs.test"].includes(item.operation))
    && traceOrder.operations.items.every((item) => !String(item.operation).startsWith("resources.")),
    JSON.stringify({ nodes: traceOrder.topology.nodes.map((n) => [n.role, n.plugin?.id]), tables: traceOrder.tables.length, attempts: traceOrder.attempts.length, ops: traceOrder.operations.items.map((i) => i.operation) }));
  ok("backend.old-attempt-is-readonly",
    traceOld.attempt.stale === true && traceOld.attempt.current === false && traceOld.attempt.readOnly === true
    && traceOld.actions.length > 0 && traceOld.actions.every((action) => action.allowed === false && action.reason.includes("旧代次/旧尝试")),
    JSON.stringify({ attempt: traceOld.attempt, actions: traceOld.actions.map((a) => [a.id, a.allowed]) }));
  const byRun = runFlowra(["--config", coordinatorConfig, "resources", "get", "job", orderSink.run_id, "--json"]);
  ok("backend.job-lookup-by-run-id", byRun.body?.ok === true && byRun.body.result.resource.job_id === orderSink.job_id && byRun.body.result.resource.trace.syncId === T0, JSON.stringify(byRun.body?.error));
  const runThroughJob = runFlowra(["--config", coordinatorConfig, "runs", "status", "--run-id", orderSink.run_id, "--json"]);
  ok("backend.runs-status-has-trace", runThroughJob.body?.ok === true && runThroughJob.body.result.job_id === orderSink.job_id && runThroughJob.body.result.trace?.schema === "flowra.job-trace@1");
  const nowMs = Date.now();
  const filteredFailed = listJobs({ sync: GROUP, status: "failed" }, 50);
  const filteredWorker = listJobs({ sync: GROUP, worker: "worker-a" }, 50);
  const filteredQ = listJobs({ sync: GROUP, q: "orders" }, 50);
  const futureFrom = listJobs({ sync: GROUP, from: String(nowMs + 3600000) }, 50);
  ok("backend.server-filters-status-sync-worker-q-time",
    filteredFailed.ok && filteredFailed.result.items.length >= 2 && filteredFailed.result.items.every((job) => job.state === "Failed" && job.sync?.id?.startsWith(GROUP))
    && filteredWorker.ok && filteredWorker.result.items.length >= 1 && filteredWorker.result.items.every((job) => (job.assignments || []).concat(job.previous || []).some((item) => item.worker === "worker-a"))
    && filteredQ.ok && filteredQ.result.items.length >= 1 && filteredQ.result.items.every((job) => job.sync_id === T0)
    && futureFrom.ok && futureFrom.result.items.length === 0,
    JSON.stringify({ failed: filteredFailed.result?.total, worker: filteredWorker.result?.total, q: filteredQ.result?.total, future: futureFrom.result?.total }));
  const viewerTrace = runFlowra(["--config", coordinatorConfig, "--identity", "viewer", "resources", "get", "job", orderSink.job_id, "--json"]).body;
  const designerTrace = runFlowra(["--config", coordinatorConfig, "--identity", "designer", "resources", "get", "job", orderSink.job_id, "--json"]).body;
  ok("backend.role-gates-on-trace",
    viewerTrace.ok && viewerTrace.result.resource.trace.syncAvailable === true && viewerTrace.result.resource.trace.operations.available === true
    && designerTrace.ok && designerTrace.result.resource.trace.syncAvailable === false && designerTrace.result.resource.trace.sync === null
    && designerTrace.result.resource.trace.operations.available === false
    && designerTrace.result.resource.trace.syncUnavailableReason.includes("无权"),
    JSON.stringify({ viewer: viewerTrace.result?.resource?.trace?.syncAvailable, designer: [designerTrace.result?.resource?.trace?.syncAvailable, designerTrace.result?.resource?.trace?.operations?.available] }));

  /* 4. Studio processes for admin (password), viewer and designer (development identities). */
  const password = randomBytes(24).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(password) } } }), { mode: 0o600 });
  for (const [name, extra] of [["admin", ["--auth-file", accountsFile]], ["viewer", ["--identity", "viewer"]], ["designer", ["--identity", "designer"]]]) {
    const studio = new Proc(`${name}-studio`, bin("flowra-studio"), ["--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", ...extra], cluster);
    procs.push(studio);
    const event = await studio.waitFor((item) => item.event === "studio_started", `${name} studio started`, 20000);
    if (name === "admin") base = event.address; else if (name === "viewer") viewerBase = event.address; else designerBase = event.address;
  }
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");

  /* 5. Browser context and helpers. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference" });
  page = await context.newPage(); page.setDefaultTimeout(15000);
  const pageErrors = [], consoleErrors = [];
  const track = (target) => {
    target.on("pageerror", (error) => { report.pageErrors.push(error.message); pageErrors.push(error.message); });
    target.on("console", (message) => { if (message.type() === "error") { report.consoleErrors.push(message.text()); consoleErrors.push(message.text()); } });
  };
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
  const setMode = async (mode) => {
    const current = await page.evaluate(() => document.documentElement.dataset.mode);
    if (current === mode) return;
    await page.locator("#mode-toggle").click();
    await page.locator(`html[data-mode=${mode}]`).waitFor();
  };
  const openJob = async (jobId, target = page) => {
    await target.goto(`/#/job?job=${encodeURIComponent(jobId)}`);
    await target.getByTestId("job-title").waitFor({ state: "visible", timeout: 15000 });
    await target.waitForFunction((expected) => document.querySelector('[data-testid="job-title"]')?.textContent === expected, jobId, { timeout: 15000 });
  };
  const confirmAction = async (actionId) => {
    await page.getByTestId(`job-action-${actionId}`).click();
    await page.getByTestId("job-action-dialog").waitFor({ state: "visible" });
    await page.getByTestId("job-action-confirm").click();
  };
  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  await page.getByLabel("账号", { exact: true }).fill("admin");
  await page.getByLabel("密码", { exact: true }).fill(password);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });

  /* 6. Failed job detail from sync page / run list. */
  await page.goto(`/#/job?job=${encodeURIComponent(orderSink.job_id)}`);
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  const failedText = (await page.getByTestId("job-detail").innerText()).replace(/\s+/g, " ");
  const failedDom = await page.evaluate(() => ({
    state: document.querySelector('[data-testid="job-state"]')?.textContent,
    pendingBadge: document.querySelector('[data-testid="job-pending-badge"]')?.textContent,
    checkpoint: document.querySelector('[data-testid="job-checkpoint-state-badge"]')?.textContent,
    pendingHandle: document.querySelector('[data-testid="job-pending-handle"]')?.textContent,
    failureCode: document.querySelector('[data-testid="job-failure"]')?.getAttribute("data-error-code"),
    recovery: document.querySelector('[data-testid="job-failure-recovery"]')?.textContent,
    resumeDisabled: !document.querySelector('[data-testid="job-action-resume"]') || document.querySelector('[data-testid="job-action-resume"]').disabled,
    stopDisabled: document.querySelector('[data-testid="job-action-stop"]')?.disabled,
    pauseDisabled: document.querySelector('[data-testid="job-action-pause"]')?.disabled,
    tables: [...document.querySelectorAll('[data-testid^="job-table-row-"]')].map((row) => row.getAttribute("data-testid")),
    nodes: [...document.querySelectorAll('[data-testid^="job-node-"]')].map((node) => node.getAttribute("data-testid")),
    attempts: document.querySelectorAll('[data-testid^="job-attempt-"]').length,
    timeline: document.querySelectorAll('[data-testid="job-timeline"] > li').length,
    operations: document.querySelectorAll('[data-testid^="job-operation-"]').length,
    icons: [...document.querySelectorAll('[data-testid="job-detail"] svg use')].map((use) => use.getAttribute("href")),
    images: document.querySelectorAll('[data-testid="job-detail"] img').length,
    letterAvatars: [...document.querySelectorAll('[data-testid="job-detail"] .letter-avatar, [data-testid="job-detail"] .avatar')].map((el) => el.textContent.trim()).filter(Boolean),
  }));
  ok("ui.failed-job-detail-localizes-table-batch-and-recovery",
    failedDom.state === "失败" && failedDom.pendingBadge === "输出待确认" && failedDom.checkpoint === "输出待确认"
    && failedDom.pendingHandle === member[T0].progress.pending.handle
    && failedDom.failureCode === "fixture_target_apply_failed"
    && failedDom.recovery === "按原决议重试" && failedDom.resumeDisabled === false
    && failedDom.pauseDisabled === true && failedDom.stopDisabled === true
    && failedDom.tables.includes("job-table-row-t05grp.t0") && failedDom.tables.includes("job-table-row-t05grp.t1")
    && failedDom.nodes.includes("job-node-source") && failedDom.nodes.includes("job-node-target")
    && failedDom.attempts >= 2 && failedDom.timeline >= 3 && failedDom.operations >= 1
    && failedText.includes("orders") && failedText.includes("invoices") && failedText.includes("orders.fixture")
    && failedText.includes("源提交") && failedText.includes("批次") && failedText.includes("目标确认"),
    JSON.stringify({ ...failedDom, failedText: failedText.slice(0, 1600) }));
  ok("ui.svg-icons-no-letter-avatars",
    failedDom.icons.length >= 12 && failedDom.icons.every((href) => href?.startsWith("#i-"))
    && failedDom.images === 0 && failedDom.letterAvatars.length === 0,
    JSON.stringify({ count: failedDom.icons.length, images: failedDom.images, avatars: failedDom.letterAvatars }));
  await shot("01-job-detail-failed-pending-light-1440.png", { fullPage: true });

  /* 7. Retry with an unknown first POST result, no blind retry, then idempotent success. */
  const resumePattern = "**/api/v1/syncs/t05grp.t0/resume";
  let resumePosts = 0;
  await page.route(resumePattern, async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    resumePosts += 1;
    if (resumePosts === 1) return route.abort("failed");
    await sleep(350);
    return route.continue();
  });
  await page.getByTestId("job-action-resume").click();
  await page.getByTestId("job-action-dialog").waitFor({ state: "visible" });
  await shot("02-job-retry-confirm-light-1440.png");
  await page.getByTestId("job-action-confirm").click();
  await page.waitForFunction(() => !document.querySelector('[data-testid="job-action-submitting"]') && document.querySelector('[data-testid="job-action-resume"]') && !document.querySelector('[data-testid="job-action-resume"]').disabled, null, { timeout: 10000 });
  await sleep(900);
  const afterUnknown = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource;
  ok("ui.unknown-result-reconciles-state-without-blind-retry",
    resumePosts === 1 && afterUnknown.status === "failed" && afterUnknown.progress?.checkpoint?.pendingOutput === true
    && page.url().includes("job="), JSON.stringify({ resumePosts, status: afterUnknown.status, pending: afterUnknown.progress?.checkpoint?.pendingOutput }));
  // Second intent: only after the state was re-read and the action re-enabled.
  await page.getByTestId("job-action-resume").click();
  await page.getByTestId("job-action-dialog").waitFor({ state: "visible" });
  const secondClick = page.getByTestId("job-action-confirm");
  await Promise.all([secondClick.click(), page.getByTestId("job-action-submitting").waitFor({ state: "visible", timeout: 10000 })]);
  const inFlight = await page.evaluate(() => ({
    resumeDisabled: document.querySelector('[data-testid="job-action-resume"]')?.disabled,
    submitting: Boolean(document.querySelector('[data-testid="job-action-submitting"]')),
  }));
  ok("ui.action-disabled-during-submit", inFlight.resumeDisabled === true && inFlight.submitting === true, JSON.stringify(inFlight));
  await page.waitForFunction(() => !document.querySelector('[data-testid="job-pending-badge"]') && !document.querySelector('[data-testid="job-action-submitting"]'), null, { timeout: 20000 });
  await page.unroute(resumePattern);
  await waitFor(() => {
    const record = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource;
    return record.progress?.base?.state === "done" && record.progress?.checkpoint?.pendingOutput === false;
  }, "orders base applied and pending output cleared", 30000, 200);
  const afterRetry = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource;
  ok("ui.pending-output-retry-uses-original-batch-once",
    resumePosts === 2 && afterRetry.status !== "failed" && afterRetry.progress?.applied?.seq >= 1
    && afterRetry.progress?.base?.state === "done" && afterRetry.progress?.checkpoint?.pendingOutput === false,
    JSON.stringify({ resumePosts, status: afterRetry.status, seq: afterRetry.progress?.applied?.seq, checkpoint: afterRetry.progress?.checkpoint }));
  await page.getByTestId("job-refresh").click();
  await sleep(400);
  await shot("03-job-recovered-after-retry-light-1440.png", { fullPage: true });

  /* 8. Invoices source failure: specific table, root cause and retry entry. */
  await openJob(invoiceSource.job_id);
  const invoiceDom = await page.evaluate(() => ({
    failureCode: document.querySelector('[data-testid="job-failure"]')?.getAttribute("data-error-code"),
    recovery: document.querySelector('[data-testid="job-failure-recovery"]')?.textContent,
    pending: Boolean(document.querySelector('[data-testid="job-pending-badge"]')),
    checkpoint: document.querySelector('[data-testid="job-checkpoint-state-badge"]')?.textContent,
    tableText: document.querySelector('[data-testid="job-tables-table"]')?.textContent || "",
    text: document.querySelector('[data-testid="job-detail"]')?.textContent || "",
  }));
  ok("ui.single-table-source-failure-localized",
    invoiceDom.failureCode === "fixture_source_table_failed" && invoiceDom.recovery === "修复后重试"
    && invoiceDom.pending === false && invoiceDom.checkpoint === "尚无决议"
    && invoiceDom.tableText.includes("invoices") && invoiceDom.text.includes("invoices"),
    JSON.stringify({ failureCode: invoiceDom.failureCode, recovery: invoiceDom.recovery, checkpoint: invoiceDom.checkpoint }));
  await confirmAction("resume");
  await waitFor(() => {
    const record = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T1, "--json"]).body.result.resource;
    return record.progress?.base?.state === "done" && record.status !== "failed";
  }, "invoices source retry applies base", 30000, 200);
  // Parent group is still failed after per-table recovery; resume the group once.
  await page.goto(`/#/sync?syncId=${GROUP}`);
  await page.getByTestId("sync-resume").waitFor({ state: "visible" });
  await page.getByTestId("sync-resume").click();
  await waitFor(() => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", GROUP, "--json"]).body.result.resource.status === "running", "group resumed", 20000, 200);
  const bothRunning = await waitFor(() => {
    const first = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource;
    const second = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T1, "--json"]).body.result.resource;
    return first.progress?.base?.state === "done" && second.progress?.base?.state === "done" ? { first, second } : null;
  }, "both members base done", 30000, 200);
  ok("backend.group-recovers-after-per-table-retries",
    bothRunning.first.status !== "failed" && bothRunning.second.status !== "failed"
    && bothRunning.first.progress?.checkpoint?.pendingOutput === false && bothRunning.second.progress?.checkpoint?.pendingOutput === false,
    JSON.stringify({ t0: bothRunning.first.status, t1: bothRunning.second.status }));

  /* 9. Pause / resume from a current attempt page. */
  await waitFor(() => {
    const body = listJobs({ sync: T0 }, 50);
    return body.result.items.length >= 4;
  }, "orders incremental jobs exist", 20000, 200);
  const latestBeforePause = listJobs({ sync: T0 }, 50).result.items[0];
  await openJob(latestBeforePause.job_id);
  await page.getByTestId("job-action-pause").waitFor({ state: "visible" });
  const pauseEnabled = await page.getByTestId("job-action-pause").isEnabled();
  ok("ui.current-attempt-action-pause-available", pauseEnabled === true, latestBeforePause.job_id);
  await confirmAction("pause");
  await waitFor(() => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource.status === "paused", "orders paused", 20000, 200);
  const latestAfterPause = listJobs({ sync: T0 }, 50).result.items[0];
  await openJob(latestAfterPause.job_id);
  await page.waitForFunction(() => document.querySelector('[data-testid="job-action-resume"]') && !document.querySelector('[data-testid="job-action-resume"]').disabled, null, { timeout: 10000 });
  await confirmAction("resume");
  await waitFor(() => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource.status === "running", "orders resumed", 20000, 200);
  ok("ui.pause-and-resume-current-attempt", true, "paused then running");

  /* 10. Enough jobs for server pagination; list filters, deep links and pins. */
  await waitFor(() => listJobs({ sync: GROUP }, 50).result.total >= 25, "at least 25 group jobs for pagination", 30000, 300);
  await page.goto(`/#/job?sync=${GROUP}&status=completed&page=1`);
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  const listPage1 = await page.evaluate(() => ({
    rows: document.querySelectorAll('[data-testid="jobs-table"] tbody tr').length,
    url: location.hash,
    total: document.querySelector('[data-testid="jobs-summary"]')?.textContent,
    statuses: [...document.querySelectorAll('[data-testid^="job-row-state-"]')].map((el) => el.textContent),
    active: document.querySelector('[data-testid="job-filter-sync"]')?.value,
  }));
  ok("ui.list-server-filtered-and-paginated",
    listPage1.rows === 20 && listPage1.statuses.every((text) => text === "已完成")
    && listPage1.active === GROUP && listPage1.total.includes("第 1 /"), JSON.stringify(listPage1));
  await page.getByTestId("job-pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="jobs-table"] tbody tr').length > 0 && document.querySelectorAll('[data-testid="jobs-table"] tbody tr').length < 20);
  const page2Rows = await page.locator('[data-testid="jobs-table"] tbody tr').count();
  await page.reload();
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  const reloadedPage2 = await page.evaluate(() => ({ url: location.hash, rows: document.querySelectorAll('[data-testid="jobs-table"] tbody tr').length }));
  ok("ui.list-page-deep-link-refresh", reloadedPage2.url.includes("page=2") && reloadedPage2.rows > 0 && reloadedPage2.rows < 20, JSON.stringify({ page2Rows, reloadedPage2 }));
  await shot("04-job-runs-completed-page2-light-1440.png", { fullPage: true });
  // Open a detail from page 2 and return with filters/page intact.
  const openedId = await page.locator('[data-testid^="job-open-"]').first().getAttribute("data-testid");
  const openedJobId = openedId.replace("job-open-", "");
  await page.locator('[data-testid^="job-open-"]').first().click();
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  const backHref = await page.getByTestId("job-back").getAttribute("href");
  ok("ui.detail-back-keeps-filter-page-context",
    backHref.includes("status=completed") && backHref.includes(`sync=${GROUP}`) && backHref.includes("page=2"),
    String(backHref));
  await page.getByTestId("job-back").click();
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  await page.waitForFunction(() => location.hash.includes("status=completed") && location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="jobs-table"] tbody tr').length > 0, null, { timeout: 15000 });
  const backRows = await page.locator('[data-testid="jobs-table"] tbody tr').count();
  ok("ui.back-restores-filtered-page", backRows > 0 && backRows < 20 && page.url().includes("status=completed") && page.url().includes("page=2"), page.url());
  // Filter form: sync then failed; reset restores the full list.
  await page.goto("/#/job");
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  await page.getByTestId("job-filter-sync").selectOption(GROUP);
  await page.waitForFunction(() => location.hash.includes("sync=t05grp"));
  await page.getByTestId("job-filter-status").selectOption("failed");
  await page.waitForFunction(() => location.hash.includes("status=failed"));
  await page.waitForFunction(() => {
    const rows = [...document.querySelectorAll('[data-testid^="job-row-state-"]')];
    return rows.length >= 2 && rows.every((el) => el.textContent === "失败");
  }, null, { timeout: 15000 });
  const failedRows = await page.evaluate(() => [...document.querySelectorAll('[data-testid^="job-row-state-"]')].map((el) => el.textContent));
  ok("ui.filter-form-sync-and-status", failedRows.length >= 2 && failedRows.every((text) => text === "失败"), JSON.stringify(failedRows));
  await page.getByTestId("job-filter-reset").click();
  await page.waitForFunction(() => !location.hash.includes("status=") && !location.hash.includes("sync="));
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="jobs-table"] tbody tr').length === 20, null, { timeout: 15000 });
  const resetRows = await page.locator('[data-testid="jobs-table"] tbody tr').count();
  ok("ui.filter-reset-restores-list", resetRows === 20, String(resetRows));
  // Pin from detail, survive reload, isolate by identity.
  await openJob(orderSink.job_id);
  await page.getByTestId("job-pin").click();
  const pinState = await page.evaluate(() => {
    const pins = JSON.parse(localStorage.getItem("flowra-studio-pins") || "[]");
    return { count: pins.length, entry: pins[0], pressed: document.querySelector('[data-testid="job-pin"]')?.getAttribute("aria-pressed") };
  });
  await page.reload();
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  const afterPinReload = await page.getByTestId("job-pin").getAttribute("aria-pressed");
  await page.goto(`/#/job?sync=${GROUP}`);
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  await page.getByTestId("jobs-pins").waitFor({ state: "visible" });
  const pinnedLinks = await page.locator('[data-testid="jobs-pins"] a').count();
  await page.evaluate(() => {
    const pins = JSON.parse(localStorage.getItem("flowra-studio-pins") || "[]");
    pins.push({ identity: "another-user", kind: "job", id: "t05-foreign", label: "不应显示的外人固定", href: "#/job?job=t05-foreign", atMs: 1 });
    localStorage.setItem("flowra-studio-pins", JSON.stringify(pins));
  });
  await page.reload();
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  const foreignVisible = (await page.locator("body").innerText()).includes("不应显示的外人固定");
  ok("ui.pin-persists-and-is-isolated-by-identity",
    pinState.count >= 1 && pinState.entry?.id === orderSink.job_id && pinState.pressed === "true"
    && afterPinReload === "true" && pinnedLinks >= 1 && foreignVisible === false,
    JSON.stringify({ pinState, afterPinReload, pinnedLinks, foreignVisible }));
  // Shareable run deep link and sync tab handoff.
  await page.goto(`/#/job?run=${encodeURIComponent(orderSink.run_id)}`);
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  ok("ui.run-deep-link-resolves", (await page.getByTestId("job-title").innerText()) === orderSink.job_id, page.url());
  await page.goto(`/#/sync?syncId=${GROUP}&tab=attempts`);
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  await page.waitForFunction(() => location.hash.includes("sync=t05grp") && location.hash.includes("job=") === false);
  ok("ui.sync-tab-attempts-opens-filtered-run-list", (await page.getByTestId("job-filter-sync").inputValue()) === GROUP, page.url());
  // KPI: time filter accepted in URL (server-side).
  const timeBody = listJobs({ sync: GROUP, from: String(nowMs - 600000), to: String(Date.now() + 600000) }, 50);
  ok("backend.time-range-filter", timeBody.ok && timeBody.result.items.length >= 1 && timeBody.result.items.every((job) => job.enqueuedAtMs >= nowMs - 600000 && job.enqueuedAtMs <= Date.now() + 600000), JSON.stringify({ total: timeBody.result?.total }));

  /* 11. Group pause all then stop from a job attempt, with dry-run preview. */
  await page.goto(`/#/sync?syncId=${GROUP}`);
  await page.getByTestId("group-progress").waitFor({ state: "visible" });
  await page.getByTestId("sync-pause").click();
  await waitFor(() => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", GROUP, "--json"]).body.result.resource.status === "paused", "group paused", 30000, 250);
  const latestForStop = listJobs({ sync: T0 }, 50).result.items[0];
  await openJob(latestForStop.job_id);
  await page.getByTestId("job-action-stop").waitFor({ state: "visible" });
  const stopEnabled = await page.getByTestId("job-action-stop").isEnabled();
  ok("ui.stop-action-available-after-safe-pause", stopEnabled === true, JSON.stringify({ job: latestForStop.job_id }));
  await page.getByTestId("job-action-stop").click();
  await page.getByTestId("job-stop-confirm-dialog").waitFor({ state: "visible" });
  const stopPreview = (await page.getByTestId("job-stop-confirm-dialog").innerText()).replace(/\s+/g, " ");
  await shot("05-job-stop-preview-light-1440.png");
  ok("ui.stop-preview-lists-affected-tables-and-effects",
    stopPreview.includes("t05grp.t0") && stopPreview.includes("t05grp.t1")
    && stopPreview.includes("保留") && stopPreview.includes("不提交新批次"),
    stopPreview.slice(0, 400));
  await page.getByTestId("job-stop-confirm").click();
  await waitFor(() => runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", GROUP, "--json"]).body.result.resource.retirement === "stopped", "group retired stopped", 30000, 250);
  const stoppedGroup = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", GROUP, "--json"]).body.result.resource;
  const stoppedT0 = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", T0, "--json"]).body.result.resource;
  ok("backend.group-drain-stop-is-atomic-and-preserves-state",
    stoppedGroup.retirement === "stopped" && stoppedT0.retirement === "stopped"
    && stoppedT0.progress?.checkpoint?.pendingOutput === false && stoppedT0.progress?.applied?.seq >= 1,
    JSON.stringify({ group: stoppedGroup.retirement, t0: stoppedT0.retirement, seq: stoppedT0.progress?.applied?.seq }));
  await page.getByTestId("job-refresh").click();
  await sleep(500);
  const afterStopButtons = await page.evaluate(() => ["pause", "resume", "stop", "cancel_job"].map((id) => {
    const el = document.querySelector(`[data-testid="job-action-${id}"]`); return el ? el.disabled : null;
  }));
  ok("ui.after-stop-actions-disabled", afterStopButtons.every((value) => value === true || value === null), JSON.stringify(afterStopButtons));

  /* 12. Old attempt read-only. */
  await openJob(orderSourceOld.job_id);
  await page.getByTestId("job-stale-notice").waitFor({ state: "visible" });
  const oldFacts = await page.evaluate(() => ({
    staleBadge: document.querySelector('[data-testid="job-stale-badge"]')?.textContent,
    attemptNote: document.querySelector('[data-testid="job-stale-actions-note"]')?.textContent,
    resumeDisabled: document.querySelector('[data-testid="job-action-resume"]')?.disabled,
    pauseDisabled: document.querySelector('[data-testid="job-action-pause"]')?.disabled,
    stopDisabled: document.querySelector('[data-testid="job-action-stop"]')?.disabled,
    currentLink: document.querySelector('[data-testid="job-stale-current-link"]')?.getAttribute("href"),
  }));
  ok("ui.old-attempt-readonly-and-points-to-current",
    oldFacts.staleBadge === "旧尝试只读" && oldFacts.attemptNote.includes("旧代次/旧尝试只读")
    && oldFacts.resumeDisabled === true && oldFacts.pauseDisabled === true && oldFacts.stopDisabled === true
    && oldFacts.currentLink?.includes("job="),
    JSON.stringify(oldFacts));
  await setMode("dark");
  await shot("06-job-old-attempt-readonly-dark-1440.png", { fullPage: true });
  await setMode("light");

  /* 13. Worker <-> job <-> sync mutual links and restoration. */
  const latestJob = listJobs({ sync: T0 }, 50).result.items[0];
  await openJob(latestJob.job_id);
  const workerId = await page.evaluate(() => {
    const link = document.querySelector('[data-testid^="job-link-worker-"]');
    return link ? link.getAttribute("data-testid").replace("job-link-worker-", "") : null;
  });
  ok("ui.job-has-worker-and-sync-links", Boolean(workerId), JSON.stringify({ workerId }));
  await page.getByTestId(`job-link-worker-${workerId}`).click();
  await page.getByTestId("node-title").waitFor({ state: "visible" });
  const workerBack = await page.getByTestId("node-back").innerText();
  await page.getByTestId("node-back").click();
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  ok("ui.worker-to-job-and-back-round-trip", workerBack.includes("返回作业详情") && (await page.getByTestId("job-title").innerText()) === latestJob.job_id, workerBack);
  await page.getByTestId("job-link-sync").click();
  await page.getByTestId("sync-back").waitFor({ state: "visible" });
  await page.getByTestId("sync-context-back").waitFor({ state: "visible" });
  const syncBackLabel = await page.getByTestId("sync-context-back").innerText();
  await page.getByTestId("sync-context-back").click();
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  ok("ui.job-to-sync-and-back-round-trip", syncBackLabel.includes("返回作业详情") && (await page.getByTestId("job-title").innerText()) === latestJob.job_id, syncBackLabel);
  await page.goto(`/#/node?id=${encodeURIComponent(workerId)}&tab=tasks&page=1`);
  await page.getByTestId("node-history-list").waitFor({ state: "visible" });
  const detailLink = page.locator('[data-testid^="job-detail-link-"]').first();
  await detailLink.waitFor({ state: "visible" });
  const detailJobId = (await detailLink.getAttribute("data-testid")).replace("job-detail-link-", "");
  await detailLink.click();
  await page.getByTestId("job-title").waitFor({ state: "visible" });
  const jobBackLabel = await page.getByTestId("job-back").innerText();
  await page.getByTestId("job-back").click();
  await page.getByTestId("node-title").waitFor({ state: "visible" });
  ok("ui.worker-task-to-job-and-back", jobBackLabel.includes("返回 Worker") && page.url().includes("tab=tasks"), JSON.stringify({ detailJobId, jobBackLabel, url: page.url() }));

  /* 14. Skeleton (same angle as loaded), reduced motion, error/empty states. */
  await page.goto(`/#/job`);
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  let releaseList;
  const listGate = new Promise((resolve) => { releaseList = resolve; });
  await page.route("**/api/v1/jobs?*", async (route) => { await listGate; await route.continue(); });
  await page.goto(`/#/job?sync=${GROUP}&status=completed`);
  await page.getByTestId("jobs-skeleton").waitFor({ state: "visible", timeout: 10000 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  const skeletonListFacts = await page.evaluate(() => ({
    busy: document.querySelector('[data-testid="jobs-region"]')?.getAttribute("aria-busy"),
    decorationHidden: [...document.querySelectorAll('[data-testid="jobs-skeleton"] .skeleton-block')].every((el) => el.getAttribute("aria-hidden") === "true"),
    rows: document.querySelectorAll('[data-testid="jobs-skeleton"] tbody tr').length,
    animation: getComputedStyle(document.querySelector('[data-testid="jobs-skeleton"] .skeleton-block')).animationName,
  }));
  await shot("07-job-runs-skeleton-light-1440.png", { fullPage: true });
  releaseList();
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  await page.unroute("**/api/v1/jobs?*");
  await page.emulateMedia({ reducedMotion: "no-preference" });
  ok("ui.list-skeleton-aria-hidden-reduced-motion",
    skeletonListFacts.busy === "true" && skeletonListFacts.decorationHidden === true
    && skeletonListFacts.rows === 6 && skeletonListFacts.animation === "none",
    JSON.stringify(skeletonListFacts));
  // Detail skeleton and geometry versus loaded.
  let releaseDetail;
  const detailGate = new Promise((resolve) => { releaseDetail = resolve; });
  const detailPattern = `**/api/v1/jobs/${encodeURIComponent(orderSink.job_id)}`;
  await page.route(detailPattern, async (route) => { await detailGate; await route.continue(); });
  await page.goto(`/#/job?job=${encodeURIComponent(orderSink.job_id)}`);
  await page.getByTestId("job-detail-skeleton").waitFor({ state: "visible", timeout: 10000 });
  const skeletonDetailFacts = await page.evaluate(() => {
    const strip = document.querySelector('[data-testid="job-skeleton-stats"]');
    const stat = strip?.querySelector(".job-stat");
    return {
      busy: document.querySelector('[data-testid="job-detail-skeleton"]')?.getAttribute("aria-busy"),
      stats: strip?.querySelectorAll(".job-stat").length,
      statHeight: Math.round(stat?.getBoundingClientRect().height || 0),
      srOnly: document.querySelector('[data-testid="job-detail-skeleton"] .sr-only')?.textContent,
    };
  });
  releaseDetail();
  await page.getByTestId("job-detail").waitFor({ state: "visible" });
  await page.unroute(detailPattern);
  const loadedDetailFacts = await page.evaluate(() => {
    const strip = document.querySelector('[data-testid="job-stat-strip"]');
    const stat = strip?.querySelector(".job-stat");
    return { stats: strip?.querySelectorAll(".job-stat").length, statHeight: Math.round(stat?.getBoundingClientRect().height || 0) };
  });
  ok("ui.detail-skeleton-matches-loaded-stats",
    skeletonDetailFacts.busy === "true" && skeletonDetailFacts.stats === 4 && loadedDetailFacts.stats === 4
    && Math.abs(skeletonDetailFacts.statHeight - loadedDetailFacts.statHeight) <= 4
    && skeletonDetailFacts.srOnly.includes("正在加载作业详情"),
    JSON.stringify({ skeletonDetailFacts, loadedDetailFacts }));
  // Missing job and load failure retry.
  await page.goto("/#/job?job=missing-t05-job");
  await page.getByTestId("job-missing").waitFor({ state: "visible" });
  const missingText = (await page.getByTestId("job-missing").innerText()).replace(/\s+/g, " ");
  ok("ui.missing-job-recoverable", missingText.includes("resource_not_found") && missingText.includes("返回") && missingText.includes("重试"), missingText.slice(0, 300));
  let injected = false;
  await page.route(detailPattern, async (route) => {
    if (!injected) { injected = true; await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "injected_failure", kind: "failed", retryable: false, message: "隔离测试故障" } }) }); } else await route.continue();
  });
  await page.goto(`/#/job?job=${encodeURIComponent(orderSink.job_id)}`);
  await page.getByTestId("job-missing").waitFor({ state: "visible" });
  const injectedText = await page.getByTestId("job-missing-error").innerText();
  await page.unroute(detailPattern);
  await page.getByTestId("job-missing-retry").click();
  await page.getByTestId("job-detail").waitFor({ state: "visible" });
  ok("ui.job-load-failure-retry-recovers", injectedText.includes("injected_failure") && (await page.getByTestId("job-title").innerText()) === orderSink.job_id, injectedText.slice(0, 200));
  await page.goto("/#/job?q=t05-no-such-match");
  await page.getByTestId("jobs-empty-filtered").waitFor({ state: "visible" });
  await page.getByTestId("jobs-empty-clear").click();
  await page.getByTestId("jobs-table").waitFor({ state: "visible" });
  ok("ui.filtered-empty-state-and-clear", !page.url().includes("q="), page.url());

  /* 15. Desktop matrix and dark/light screenshots. */
  await openJob(latestJob.job_id);
  await setMode("light");
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("dark");
  await page.setViewportSize({ width: 1920, height: 1080 });
  await shot("08-job-detail-dark-1920.png", { fullPage: true });
  const matrix = [];
  for (const width of [1440, 1280, 1366, 1920]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: width === 1920 ? 1080 : width === 1440 ? 960 : width === 1366 ? 768 : 800 });
      await setMode(mode);
      const facts = await page.evaluate(() => ({
        overflow: document.documentElement.scrollWidth > window.innerWidth + 1,
        panels: document.querySelectorAll('[data-testid="job-detail"] .job-panel').length,
        width: window.innerWidth, mode: document.documentElement.dataset.mode,
      }));
      matrix.push({ width, mode, ...facts });
      if (width !== 1440) await shot(`matrix-${width}-${mode}.png`, { dir: extraDir, fullPage: false });
    }
  }
  ok("ui.desktop-matrix-1280-1366-1440-1920-light-dark",
    matrix.length === 8 && matrix.every((item) => item.overflow === false && item.panels >= 6), JSON.stringify(matrix));
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const sidebarFacts = await page.evaluate(() => ({
    collapsed: document.documentElement.classList.contains("collapsed"),
    overflow: document.documentElement.scrollWidth > window.innerWidth + 1,
    panels: document.querySelectorAll('[data-testid="job-detail"] .job-panel').length,
  }));
  await shot("matrix-1440-collapsed-light.png", { dir: extraDir });
  await page.locator("#panel-toggle").click();
  ok("ui.collapsed-sidebar-no-overflow", sidebarFacts.collapsed && !sidebarFacts.overflow && sidebarFacts.panels >= 6, JSON.stringify(sidebarFacts));

  /* 16. Viewer and designer Studio pages; write denied server-side. */
  const viewerContext = await browser.newContext({ baseURL: viewerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
  viewerPage = await viewerContext.newPage(); viewerPage.setDefaultTimeout(15000); track(viewerPage);
  await viewerPage.goto(`/#/job?job=${encodeURIComponent(orderSink.job_id)}`);
  await viewerPage.getByTestId("job-title").waitFor({ state: "visible" });
  const viewerFacts = await viewerPage.evaluate(() => ({
    title: document.querySelector('[data-testid="job-title"]')?.textContent,
    actions: ["pause", "resume", "stop", "cancel_job"].map((id) => { const el = document.querySelector(`[data-testid="job-action-${id}"]`); return el ? el.disabled : null; }),
    reasons: [...document.querySelectorAll(".job-action-card .job-action-reason")].map((el) => el.textContent),
  }));
  const viewerPost = await viewerPage.request.post(`${viewerBase}/api/v1/syncs/${T0}/resume`, { data: { requestId: "t05-viewer-resume" } });
  const viewerPostBody = await viewerPost.json();
  ok("viewer.reads-job-but-actions-and-writes-denied",
    viewerFacts.title === orderSink.job_id && viewerFacts.actions.every((value) => value === true)
    && viewerPost.status() === 403 && viewerPostBody.error?.code === "permission_denied",
    JSON.stringify({ viewerFacts, status: viewerPost.status(), error: viewerPostBody.error?.code }));
  const designerContext = await browser.newContext({ baseURL: designerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
  designerPage = await designerContext.newPage(); designerPage.setDefaultTimeout(15000); track(designerPage);
  await designerPage.goto(`/#/job?job=${encodeURIComponent(orderSink.job_id)}`);
  await designerPage.getByTestId("job-title").waitFor({ state: "visible" });
  const designerFacts = await designerPage.evaluate(() => ({
    title: document.querySelector('[data-testid="job-title"]')?.textContent,
    syncRestricted: document.querySelector('[data-testid="job-sync-unavailable"]')?.textContent || "",
    opsRestricted: document.querySelector('[data-testid="job-operations-restricted"]')?.textContent || "",
    syncLink: Boolean(document.querySelector('[data-testid="job-link-sync"]')),
    resumeDisabled: !document.querySelector('[data-testid="job-action-resume"]') || document.querySelector('[data-testid="job-action-resume"]').disabled,
  }));
  ok("designer.reads-job-with-sync-and-audit-restricted",
    designerFacts.title === orderSink.job_id && designerFacts.syncRestricted.includes("无权")
    && designerFacts.opsRestricted.includes("无权") && designerFacts.syncLink === false && designerFacts.resumeDisabled === true,
    JSON.stringify(designerFacts));

  /* 17. Final console/page assertions and report. */
  const seriousConsole = consoleErrors.filter((text) => !expectExpectedConsole(text));
  ok("browser.no-page-errors", pageErrors.length === 0, JSON.stringify(pageErrors));
  ok("browser.no-serious-console-errors", seriousConsole.length === 0, JSON.stringify(seriousConsole));
  report.ok = true;
  note("Expected aborted/reset fetch and injected 500 console messages are recorded in report.consoleErrors but excluded from seriousConsoleErrors; no pageErrors occurred.");
} catch (error) {
  report.failures.push(String(error?.stack || error));
  try { if (page) await Promise.race([shot("failure.png", { fullPage: true }), sleep(3000)]); } catch { /* best effort */ }
  console.error("T05 FAILED", error?.stack || error);
  process.exitCode = 1;
} finally {
  try { report.pageErrors = [...new Set(report.pageErrors)]; report.ok = report.ok && report.failures.length === 0; } catch { /* ignore */ }
  try {
    fs.mkdirSync(evidenceDir, { recursive: true });
    fs.writeFileSync(path.join(evidenceDir, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  } catch { /* ignore */ }
  for (const proc of procs.reverse()) { try { await proc.stop(); } catch { /* ignore */ } }
  try { await Promise.race([browser?.close(), sleep(3000)]); } catch { /* ignore */ }
  try { services?.stdin?.write("stop\n"); services?.stdin?.end(); } catch { /* ignore */ }
  await sleep(1200);
  try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* ignore */ }
  if (report.ok) {
    console.log(JSON.stringify({
      ok: true,
      assertions: Object.keys(report.assertions).length,
      screenshots: report.screenshots.length,
      extraScreenshots: report.extraScreenshots.length,
      pageErrors: report.pageErrors.length,
      consoleErrors: report.consoleErrors.length,
      report: "docs/v02/design/screenshots/t05/report.json",
    }));
  }
  process.exit(report.ok ? 0 : 1);
}
