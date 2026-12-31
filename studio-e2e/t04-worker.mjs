// T04 local browser acceptance: cluster list → independent Worker detail page,
// real host sampling, plugins registry vs. runtime boundary, current/history
// tasks, lifecycle/audit events, redacted config, maintenance placeholder,
// offline last-update, deep links, pagination, restrained identities and
// desktop light/dark screenshots.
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
const evidenceDir = path.resolve(repoRoot, process.env.T04_EVIDENCE_DIR || "docs/v02/design/screenshots/t04");
const extraDir = path.resolve(repoRoot, process.env.T04_EXTRA_DIR || "target/t04-evidence/screens");
const NORMALIZE = "org.flowra.example.normalize@0.1.0";
const EXTRA_WORKERS = ["worker-d", "worker-e", "worker-f", "worker-g", "worker-h", "worker-i", "worker-j", "worker-k", "worker-l", "worker-m"];

const report = {
  ok: false,
  flow: "T04 cluster/Worker detail, sampling, tasks, plugins, events, config and maintenance",
  scope: "isolated local dev_cluster + disposable accounts + local normalize package + headless Chromium; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1440x960", "1280x800", "1366x768", "1920x1080"], mode: "light/dark" },
  assertions: {},
  screenshots: [],
  extraScreenshots: [],
  pageErrors: [],
  consoleErrors: [],
  notes: [],
  failures: [],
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
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t04-"));
const procs = [];
let browser;
let page;
let base;
let viewerBase;
let designerBase;
let coordinatorConfig;

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* 1. Disposable cluster: 1 Coordinator + worker-a/b (real sampling) +
     worker-c (control.host_metrics=false). */
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  const cluster = path.join(tmp, "run", "cluster");
  coordinatorConfig = path.join(cluster, "coordinator.json");
  const coordinatorJson = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coordinatorJson.control.address = "127.0.0.1:0";
  const issued = spawnSync(bin("flowra"), [
    "security", "pki-issue", path.join(cluster, "pki"), "--node", "worker-c", "--role", "worker",
    "--dns", "exchange.flowra.invalid", "--ip", "127.0.0.1", "--validity-days", "1",
  ], { cwd: repoRoot, encoding: "utf8", windowsHide: true });
  assert.equal(issued.status, 0, `pki-issue worker-c failed: ${issued.stderr || issued.stdout}`);
  for (const ext of ["der", "key", "trust.pem"]) {
    fs.copyFileSync(path.join(cluster, "pki", "nodes", `worker-c.${ext}`), path.join(cluster, `worker-c.${ext}`));
  }
  coordinatorJson.control.workers["worker-c"] = "worker-c.trust.pem";
  for (const id of EXTRA_WORKERS) {
    const extraIssued = spawnSync(bin("flowra"), [
      "security", "pki-issue", path.join(cluster, "pki"), "--node", id, "--role", "worker",
      "--dns", "exchange.flowra.invalid", "--ip", "127.0.0.1", "--validity-days", "1",
    ], { cwd: repoRoot, encoding: "utf8", windowsHide: true });
    assert.equal(extraIssued.status, 0, `pki-issue ${id} failed: ${extraIssued.stderr || extraIssued.stdout}`);
    for (const ext of ["der", "key", "trust.pem"]) {
      fs.copyFileSync(path.join(cluster, "pki", "nodes", `${id}.${ext}`), path.join(cluster, `${id}.${ext}`));
    }
    coordinatorJson.control.workers[id] = `${id}.trust.pem`;
  }
  const designerToken = randomBytes(32).toString("hex");
  fs.writeFileSync(path.join(cluster, "designer.token"), designerToken, { mode: 0o600 });
  coordinatorJson.management.identities.designer = { role: "designer", tokenFile: "designer.token" };
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coordinatorJson, null, 2));
  const workerCConfig = JSON.parse(fs.readFileSync(path.join(cluster, "worker-b.json"), "utf8"));
  workerCConfig.node_id = "worker-c";
  workerCConfig.control.certificate = "worker-c.der";
  workerCConfig.control.key = "worker-c.key";
  workerCConfig.control.host_metrics = false;
  workerCConfig.control.resources.labels.zone = "north";
  workerCConfig.control.exchange = { peers: { "worker-a": "worker-a.trust.pem" }, batch_records: 128, consume_delay_ms: 0 };
  fs.writeFileSync(path.join(cluster, "worker-c.json"), JSON.stringify(workerCConfig, null, 2));
  for (const id of EXTRA_WORKERS) {
    const extra = JSON.parse(fs.readFileSync(path.join(cluster, "worker-c.json"), "utf8"));
    extra.node_id = id;
    extra.control.certificate = `${id}.der`;
    extra.control.key = `${id}.key`;
    extra.control.host_metrics = false;
    extra.control.resources.labels.zone = "far";
    fs.writeFileSync(path.join(cluster, `${id}.json`), JSON.stringify(extra, null, 2));
  }

  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started");
  for (const id of ["worker-a", "worker-b", "worker-c", ...EXTRA_WORKERS]) {
    const file = path.join(cluster, `${id}.json`);
    const config = JSON.parse(fs.readFileSync(file, "utf8"));
    config.control.address = started.control_address;
    fs.writeFileSync(file, JSON.stringify(config, null, 2));
  }
  const startWorker = async (id) => {
    const proc = new Proc(id, bin("flowra-worker"), ["--config", path.join(cluster, `${id}.json`), "--console"], cluster);
    procs.push(proc);
    await proc.waitFor((event) => event.event === "started", `${id} started`);
    return proc;
  };
  const nodeList = (args = []) => runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json", ...args]).body;
  const nodeDetail = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "node", id, "--json"]).body;
  const waitNodes = (predicate, label, timeoutMs = 15000) => waitFor(() => {
    const value = nodeList();
    return value?.ok && predicate(value.result.items || []) ? value : null;
  }, label, timeoutMs, 150);

  const workerA = await startWorker("worker-a");
  await waitNodes((items) => items.some((item) => item.id === "worker-a"), "worker-a registered");
  const installed = runFlowra([
    "--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install",
    "--request-id", `t04-install-${randomUUID()}`, "--json",
  ], { path: path.join(repoRoot, "examples", "plugins", "normalize") });
  assert.ok(installed.body?.ok, `normalize install failed: ${JSON.stringify(installed.body)}`);
  for (const worker of [workerA]) {
    worker.send("reload");
    await worker.waitFor((event) => event.action === "reload" && event.ok === true, "worker reload", 15000);
  }
  await waitNodes((items) => items.some((item) => item.id === "worker-a"
    && (item.resources?.plugins || []).some((plugin) => `${plugin.id}@${plugin.version}` === NORMALIZE)), "worker-a normalize registered");

  // 8 completed preview jobs on worker-a create real history with plugin refs.
  const previewJobs = [];
  for (let index = 0; index < 8; index += 1) {
    const preview = runFlowra([
      "--config", coordinatorConfig, "invoke", "jobs.preview", "--request-id", `t04-preview-${index}`, "--json",
    ], {
      plugin: { id: "org.flowra.example.normalize", version: "0.1.0" },
      config: { column: "name" },
      input: { records: [{ id: index + 1, name: `  T04 ${index}  ` }] },
    });
    assert.ok(preview.body?.ok, `preview ${index} submit failed: ${JSON.stringify(preview.body)}`);
    previewJobs.push(preview.body.result);
  }
  for (const job of previewJobs) {
    await waitFor(() => {
      const status = runFlowra(["--config", coordinatorConfig, "runs", "status", "--run-id", job.run_id, "--json"]).body;
      return status?.ok && status.result?.state === "Completed";
    }, `preview ${job.job_id} completed`, 20000, 120);
  }
  // One live probe stays Running as a current allocation on worker-a.
  const probe = runFlowra([
    "--config", coordinatorConfig, "jobs", "submit", "--request-id", "t04-live-probe", "--json",
  ], { jobId: "t04-live-probe", units: 1, capability: "probe", placement: { mode: "required", workerIds: ["worker-a"] } });
  assert.ok(probe.body?.ok, `live probe submit failed: ${JSON.stringify(probe.body)}`);
  const liveRunId = probe.body.result.run_id;
  await waitFor(() => {
    const status = runFlowra(["--config", coordinatorConfig, "runs", "status", "--run-id", liveRunId, "--json"]).body;
    return status?.ok && status.result?.state === "Running";
  }, "live probe running", 15000, 100);

  const workerB = await startWorker("worker-b");
  const workerC = await startWorker("worker-c");
  await waitNodes((items) => ["worker-a", "worker-b", "worker-c"].every((id) => items.some((item) => item.id === id)), "three workers registered");
  // Real host samples arrive every 2 s; wait for 3 on worker-a and 2 on worker-b.
  await waitFor(() => (nodeDetail("worker-a").result?.resource?.samples?.count ?? 0) >= 3, "worker-a host samples", 20000, 250);
  await waitFor(() => (nodeDetail("worker-b").result?.resource?.samples?.count ?? 0) >= 2, "worker-b host samples", 20000, 250);
  const detailA0 = nodeDetail("worker-a").result.resource;
  const detailB0 = nodeDetail("worker-b").result.resource;
  const detailC0 = nodeDetail("worker-c").result.resource;
  ok("backend.detail.identity",
    detailA0.id === "worker-a" && detailA0.role === "worker" && detailA0.online === true
    && detailA0.status === "online" && typeof detailA0.instance === "string" && detailA0.instance.length > 0
    && typeof detailA0.session === "string" && detailA0.session.length > 0
    && detailA0.protocolVersion === 10 && detailA0.workerVersion === "0.1.0-dev",
    JSON.stringify({ id: detailA0.id, role: detailA0.role, protocol: detailA0.protocolVersion, version: detailA0.workerVersion }));
  ok("backend.detail.lease",
    detailA0.firstSeenAtMs > 0 && detailA0.lastSeenAtMs >= detailA0.firstSeenAtMs
    && detailA0.lastHeartbeatAtMs > 0 && detailA0.leaseExpiresAtMs > detailA0.lastHeartbeatAtMs
    && detailA0.leaseRemainingMs > 0 && detailA0.onlineForMs >= 0 && detailA0.heartbeatIntervalMs === undefined
    && detailA0.config?.heartbeat?.intervalMs === 500 && detailA0.config?.heartbeat?.leaseMs === 3000,
    JSON.stringify({ lastHeartbeatAtMs: detailA0.lastHeartbeatAtMs, leaseRemainingMs: detailA0.leaseRemainingMs }));
  ok("backend.detail.capacity",
    detailA0.resources.slots === 2 && detailA0.capacity.capacity.slots === 2
    && detailA0.capacity.used.slots === 1 && detailA0.capacity.free.slots === 1,
    JSON.stringify(detailA0.capacity));
  const samplesA = detailA0.samples.items;
  ok("backend.detail.samples-real",
    detailA0.samples.available === true && detailA0.samples.reason === null
    && samplesA.length >= 3 && detailA0.samples.intervalMs === 2000 && detailA0.samples.retention === 120,
    JSON.stringify(detailA0.samples.items?.slice(-1)));
  ok("backend.detail.samples-values",
    samplesA.every((sample, index) => sample.sampledAtMs > 0
      && (index === 0 || sample.sampledAtMs > samplesA[index - 1].sampledAtMs)
      && (sample.cpuPercent === null || (typeof sample.cpuPercent === "number" && sample.cpuPercent >= 0 && sample.cpuPercent <= 100))
      && typeof sample.memoryTotalBytes === "number" && sample.memoryTotalBytes > 0
      && typeof sample.memoryUsedBytes === "number" && sample.memoryUsedBytes <= sample.memoryTotalBytes
      && typeof sample.diskTotalBytes === "number" && sample.diskTotalBytes > 0
      && typeof sample.diskUsedBytes === "number" && sample.diskUsedBytes <= sample.diskTotalBytes
      && (sample.networkRxBytesPerSec === null || typeof sample.networkRxBytesPerSec === "number")
      && (sample.networkTxBytesPerSec === null || typeof sample.networkTxBytesPerSec === "number")),
    JSON.stringify(samplesA[0]));
  ok("backend.detail.samples-missing",
    detailC0.samples.available === false && detailC0.samples.count === 0
    && detailC0.samples.reason === "sampling_disabled" && detailC0.hostMetrics === false
    && detailC0.samples.items.length === 0,
    JSON.stringify({ reason: detailC0.samples.reason, hostMetrics: detailC0.hostMetrics }));
  ok("backend.detail.plugins-registry-vs-runtime",
    (detailA0.plugins.registered || []).some((plugin) => `${plugin.id}@${plugin.version}` === NORMALIZE)
    && detailA0.plugins.runtime.available === true
    && detailA0.plugins.runtime.state === "idle"
    && detailA0.plugins.runtime.loadedArtifacts === 0
    && detailA0.plugins.runtime.activeReferences === 0
    && detailA0.plugins.runtime.stale === false
    && Array.isArray(detailA0.plugins.runtime.artifacts)
    && detailA0.plugins.runtime.artifacts.length === 0
    && detailA0.plugins.usage.available === true,
    JSON.stringify({ registered: detailA0.plugins.registered, runtime: detailA0.plugins.runtime }));
  // T08 replaced the read-only placeholder with real, permission- and
  // state-gated maintenance actions. Admin (T04 CLI default) may drain an
  // active node; resume is disabled while the node is not draining.
  const maintDrain = (detailA0.maintenance.actions || []).find((action) => action.id === "drain");
  const maintResume = (detailA0.maintenance.actions || []).find((action) => action.id === "resume");
  ok("backend.detail.maintenance-real",
    detailA0.maintenance.readOnly === false && detailA0.maintenance.available === true
    && detailA0.maintenance.state === "active" && detailA0.maintenance.draining === false
    && detailA0.draining === false && detailA0.maintenance.origin.includes("T08")
    && maintDrain?.enabled === true && maintDrain?.requiresConfirmation === true && maintDrain?.dryRun === true
    && maintResume?.enabled === false && maintResume?.reasonCode === "not_draining"
    && detailA0.maintenance.activeAllocations === 1,
    JSON.stringify(detailA0.maintenance));
  const adminToken = fs.readFileSync(path.join(cluster, "admin.token"), "utf8").trim();
  const viewerToken = fs.readFileSync(path.join(cluster, "viewer.token"), "utf8").trim();
  const detailText = JSON.stringify(detailA0);
  ok("backend.detail.redacted-config",
    detailA0.config.redacted === true && detailA0.config.omitted.includes("privateKeys")
    && detailA0.config.omitted.includes("connectionStrings") && detailA0.config.omitted.includes("tokens")
    && !detailText.includes(adminToken) && !detailText.includes(viewerToken)
    && !detailText.includes("admin.token") && !detailText.includes("worker-a.key"),
    JSON.stringify(detailA0.config.omitted));
  const capabilities = runFlowra(["--config", coordinatorConfig, "capabilities", "--json"]).body;
  const operationIds = (capabilities.result?.operations || []).map((operation) => operation.id);
  ok("backend.maintenance-operations-registered",
    ["nodes.drain", "nodes.resume"].every((id) => operationIds.includes(id))
    && capabilities.result.operations.filter((op) => /^nodes\./.test(op.id)).every((op) => op.mutating === true && op.confirmationRequired === true),
    JSON.stringify(operationIds.filter((id) => /node|drain|maintenance/.test(id))));

  // Audit events targeted at the node (also exercises the new event filters).
  for (let index = 0; index < 12; index += 1) {
    const read = nodeDetail("worker-a");
    assert.ok(read.ok, `audit seed read ${index} failed`);
  }
  const auditSeed = runFlowra([
    "--config", coordinatorConfig, "events", "list", "--filter", "resourceType=node", "--filter", "resourceId=worker-a",
    "--limit", "50", "--json",
  ]).body;
  const auditItems = auditSeed.result?.items || [];
  ok("backend.events.filter-and-limit",
    auditItems.length >= 12 && auditItems.length <= 50
    && auditItems.every((event) => event.resourceType === "node" && event.resourceId === "worker-a")
    && auditItems.every((event) => ["resources.get", "resources.list"].includes(event.operation)),
    JSON.stringify({ count: auditItems.length, sample: auditItems[0] }));
  const historySeed = runFlowra([
    "--config", coordinatorConfig, "resources", "list", "job", "--filter", "worker=worker-a",
    "--filter", "scope=history", "--filter", "page=1", "--limit", "6", "--json",
  ]).body;
  ok("backend.tasks.history-page",
    historySeed.result.items.length === 6 && historySeed.result.hasMore === true
    && historySeed.result.page === 1 && historySeed.result.pageSize === 6
    && historySeed.result.items.every((job) => job.state === "Completed"
      && (job.previous || []).concat(job.assignments || []).some((binding) => binding.worker === "worker-a")),
    JSON.stringify({ count: historySeed.result.items.length, hasMore: historySeed.result.hasMore }));
  const historyPage2 = runFlowra([
    "--config", coordinatorConfig, "resources", "list", "job", "--filter", "worker=worker-a",
    "--filter", "scope=history", "--filter", "page=2", "--limit", "6", "--json",
  ]).body;
  const currentSeed = runFlowra([
    "--config", coordinatorConfig, "resources", "list", "job", "--filter", "worker=worker-a",
    "--filter", "scope=current", "--filter", "page=1", "--limit", "50", "--json",
  ]).body;
  ok("backend.tasks.current-and-history",
    historyPage2.result.items.length === 2 && historyPage2.result.hasMore === false
    && currentSeed.result.items.some((job) => job.job_id === "t04-live-probe" && job.state === "Running")
    && currentSeed.result.items.every((job) => (job.assignments || []).some((binding) => binding.worker === "worker-a")),
    JSON.stringify({ page2: historyPage2.result.items.length, current: currentSeed.result.items.length }));
  const viewerDetail = runFlowra(["--config", coordinatorConfig, "--identity", "viewer", "resources", "get", "node", "worker-a", "--json"]).body;
  const viewerResources = viewerDetail.result?.resource || {};
  const viewerJobList = runFlowra(["--config", coordinatorConfig, "--identity", "viewer", "resources", "list", "job", "--filter", "worker=worker-a", "--json"]);
  const viewerEvents = runFlowra(["--config", coordinatorConfig, "--identity", "viewer", "events", "list", "--filter", "resourceType=node", "--filter", "resourceId=worker-a", "--json"]);
  // Dev-mode viewer keeps the existing T02/P03 read model: every read stays
  // available (including this Worker's tasks/audit), writes stay denied. The
  // TLS/credential-restricted viewer path is covered by the existing role
  // tests and by the backend's `restricted()` gates.
  ok("backend.viewer-readonly",
    viewerDetail.ok === true && viewerResources.online === true
    && viewerResources.tasks.available === true && viewerResources.events.available === true
    && Array.isArray(viewerResources.events.audit) && viewerResources.plugins.usage.available === true
    && (viewerResources.plugins.registered || []).some((plugin) => `${plugin.id}@${plugin.version}` === NORMALIZE)
    && viewerJobList.body?.ok === true && viewerJobList.body?.result?.items?.length >= 2
    && viewerEvents.body?.ok === true && viewerEvents.body?.result?.items?.length >= 1,
    JSON.stringify({ tasks: viewerResources.tasks?.available, events: viewerResources.events?.available }));
  const viewerWrite = runFlowra([
    "--config", coordinatorConfig, "--identity", "viewer", "runs", "cancel", "--run-id", liveRunId,
    "--request-id", "t04-viewer-cancel", "--json",
  ]);
  ok("backend.viewer-write-denied",
    viewerWrite.status !== 0 && viewerWrite.body?.error?.code === "permission_denied"
    && runFlowra(["--config", coordinatorConfig, "runs", "status", "--run-id", liveRunId, "--json"]).body?.result?.state === "Running",
    JSON.stringify(viewerWrite.body?.error?.code));
  // Designer can read jobs but not audit events; its node detail must omit
  // that section instead of leaking it.
  const designerDetail = runFlowra(["--config", coordinatorConfig, "--identity", "designer", "resources", "get", "node", "worker-a", "--json"]).body;
  const designerResources = designerDetail.result?.resource || {};
  const designerJobs = runFlowra(["--config", coordinatorConfig, "--identity", "designer", "resources", "list", "job", "--filter", "worker=worker-a", "--filter", "scope=current", "--json"]);
  const designerEvents = runFlowra(["--config", coordinatorConfig, "--identity", "designer", "events", "list", "--filter", "resourceType=node", "--filter", "resourceId=worker-a", "--json"]);
  ok("backend.designer-events-restricted",
    designerDetail.ok === true && designerResources.tasks.available === true
    && designerResources.events.available === false && designerResources.events.audit === null
    && designerResources.events.reason === "permission_denied"
    && designerJobs.body?.ok === true
    && designerEvents.status !== 0 && designerEvents.body?.error?.code === "permission_denied",
    JSON.stringify({ tasks: designerResources.tasks?.available, events: designerResources.events }));

  /* 2. Disposable admin account + Studio (admin login) and viewer Studio. */
  const password = randomBytes(24).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(password) } } }), { mode: 0o600 });
  const studioProc = new Proc("studio", bin("flowra-studio"), [
    "--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", "--auth-file", accountsFile,
  ], cluster);
  procs.push(studioProc);
  const studioEvent = await studioProc.waitFor((event) => event.event === "studio_started", "studio started");
  base = studioEvent.address;
  assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");
  const viewerStudio = new Proc("viewer-studio", bin("flowra-studio"), [
    "--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", "--identity", "viewer",
  ], cluster);
  procs.push(viewerStudio);
  const viewerStarted = await viewerStudio.waitFor((event) => event.event === "studio_started", "viewer studio started");
  viewerBase = viewerStarted.address;
  const designerStudio = new Proc("designer-studio", bin("flowra-studio"), [
    "--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", "--identity", "designer",
  ], cluster);
  procs.push(designerStudio);
  const designerStarted = await designerStudio.waitFor((event) => event.event === "studio_started", "designer studio started");
  designerBase = designerStarted.address;

  /* 3. Headless browser. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({
    baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference",
  });
  page = await context.newPage();
  page.setDefaultTimeout(15000);
  const pageErrors = [];
  const consoleErrors = [];
  page.on("pageerror", (error) => { report.pageErrors.push(error.message); pageErrors.push(error.message); });
  page.on("console", (message) => { if (message.type() === "error") { report.consoleErrors.push(message.text()); consoleErrors.push(message.text()); } });
  const track = (target) => {
    target.on("pageerror", (error) => report.pageErrors.push(error.message));
    target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
  };

  const signal = (name, target = page, dir = extraDir) => `${name}.png`;
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false } = {}) => {
    const file = path.join(dir, name);
    await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(80);
    await target.screenshot({ path: file, fullPage, animations: "disabled" });
    const rel = path.relative(repoRoot, file).replaceAll("\\", "/");
    if (dir === evidenceDir) report.screenshots.push(rel);
    else report.extraScreenshots.push(rel);
    return rel;
  };
  const setMode = async (mode, target = page) => {
    const current = await target.evaluate(() => document.documentElement.dataset.mode);
    if (current === mode) return;
    await target.locator("#mode-toggle").click();
    await target.locator(`html[data-mode=${mode}]`).waitFor();
    await target.evaluate(() => window.scrollTo(0, 0));
  };
  const fillLogin = async (target, user) => {
    await target.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    await target.getByLabel("账号", { exact: true }).fill(user);
    await target.getByLabel("密码", { exact: true }).fill(password);
    await target.getByRole("button", { name: "登录", exact: true }).click();
    await target.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
    await target.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });
  };
  const openNode = async (id, tab = null, target = page) => {
    const url = `${target === page ? "" : ""}#/node?id=${encodeURIComponent(id)}${tab ? `&tab=${tab}` : ""}`;
    await target.goto(url.startsWith("#") ? url : `/${url}`);
    await target.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
  };
  const gotoNode = async (id, query = "") => {
    await page.goto(`${base}/#/node?id=${encodeURIComponent(id)}${query}`);
    await page.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
  };

  /* 4. Login, list and navigation. */
  await page.goto("/");
  await fillLogin(page, "admin");
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  for (const id of ["worker-a", "worker-b", "worker-c"]) await page.getByTestId(`node-card-${id}`).waitFor();
  const listFacts = await page.evaluate(() => ({
    cards: [...document.querySelectorAll(".node-card")].map((card) => card.getAttribute("data-testid")),
    links: [...document.querySelectorAll(".node-title-link")].map((link) => ({ href: link.getAttribute("href"), text: link.textContent })),
    icons: [...document.querySelectorAll(".node-card .node-avatar svg use")].map((use) => use.getAttribute("href")),
    badgeIcons: [...document.querySelectorAll('[data-testid^="node-status-"] svg use')].map((use) => use.getAttribute("href")),
    offlineText: document.querySelector('[data-testid="nodes-include-offline"]')?.checked,
  }));
  ok("ui.nodes-list-clickable-and-icons",
    listFacts.cards.length === 3
    && listFacts.links.some((link) => link.text === "worker-a" && link.href?.startsWith("#/node?id=worker-a"))
    && listFacts.links.every((link) => link.href?.includes("back="))
    && listFacts.icons.length === 3 && listFacts.icons.every((href) => href === "#i-dns")
    && listFacts.badgeIcons.length === 3 && listFacts.badgeIcons.every((href) => href === "#i-check")
    && listFacts.offlineText === false,
    JSON.stringify(listFacts));
  await shot("01-nodes-list-light-1440.png", { fullPage: false });

  // Filters/search survive the round trip via the back link.
  await page.getByTestId("nodes-search").fill("worker-a");
  await page.waitForFunction(() => location.hash.includes("q=worker-a"));
  await page.getByTestId("node-link-worker-a").click();
  await page.getByTestId("node-title").waitFor({ state: "visible" });
  const detailUrl = page.url();
  ok("ui.node-deep-link",
    detailUrl.includes("#/node?id=worker-a") && detailUrl.includes("back=")
    && (await page.getByTestId("node-title").innerText()) === "worker-a",
    detailUrl);
  const backHref = await page.getByTestId("node-back").getAttribute("href");
  ok("ui.node-back-context", Boolean(backHref?.includes("q=worker-a")), String(backHref));
  const shellFacts = await page.evaluate(() => ({
    tabs: [...document.querySelectorAll(".node-tab")].map((tab) => ({
      id: tab.getAttribute("data-testid"), label: tab.textContent.trim(),
      icon: tab.querySelector("svg use")?.getAttribute("href"),
    })),
    avatar: {
      href: document.querySelector(".node-title-row .node-avatar svg use")?.getAttribute("href"),
      text: (document.querySelector(".node-title-row .node-avatar")?.textContent || "").trim(),
    },
    status: {
      text: document.querySelector('[data-testid="node-status-text"]')?.textContent,
      href: document.querySelector('[data-testid="node-status"] svg use')?.getAttribute("href"),
    },
    h1: document.querySelector("#view h1")?.textContent,
    breadcrumb: document.getElementById("nav-page")?.textContent,
    activeNav: document.querySelector("[data-nav].active")?.getAttribute("data-nav"),
  }));
  ok("ui.node-shell-icons-and-tabs",
    shellFacts.tabs.length === 7 && shellFacts.tabs.every((tab) => tab.icon?.startsWith("#i-"))
    && JSON.stringify(shellFacts.tabs.map((tab) => tab.id)) === JSON.stringify([
      "node-tab-overview", "node-tab-resources", "node-tab-plugins", "node-tab-tasks",
      "node-tab-events", "node-tab-config", "node-tab-maintenance",
    ])
    && shellFacts.avatar.href === "#i-dns" && shellFacts.avatar.text === ""
    && shellFacts.status.text === "在线" && shellFacts.status.href === "#i-check"
    && shellFacts.h1 === "worker-a" && shellFacts.breadcrumb === "Worker 详情"
    && shellFacts.activeNav === "nodes",
    JSON.stringify(shellFacts));

  // Overview facts.
  const overviewText = (await page.getByTestId("node-tab-body").innerText()).replace(/\s+/g, " ");
  const statText = (await page.getByTestId("node-stat-strip").innerText()).replace(/\s+/g, " ");
  ok("ui.overview-facts",
    overviewText.includes("身份与连接") && overviewText.includes("worker-a") && overviewText.includes("Worker")
    && overviewText.includes("0.1.0-dev") && overviewText.includes("v10")
    && overviewText.includes("调度容量与预留") && overviewText.includes("2 容量") && overviewText.includes("1 已占") && overviewText.includes("1 余量")
    && overviewText.includes("注册目录（可调度）") && overviewText.includes("运行时已加载")
    && overviewText.includes("0 个制品") && overviewText.includes("当前无驻留代码")
    && overviewText.includes("当前分配") && overviewText.includes("1 个")
    && statText.includes("最后更新") && statText.includes("最后心跳") && statText.includes("seq")
    && statText.includes("租约") && statText.includes("剩余") && statText.includes("首次"),
    overviewText.slice(0, 600));
  await shot("02-worker-overview-light-1440.png", { fullPage: true });

  // Resources tab: real trends + sample table.
  await page.getByTestId("node-tab-resources").click();
  await page.getByTestId("node-trend-grid").waitFor({ state: "visible" });
  const resourceFacts = await page.evaluate(() => ({
    capacity: document.querySelector('[data-testid="node-capacity-grid"]')?.innerText.replace(/\s+/g, " "),
    values: Object.fromEntries(["cpu", "memory", "disk", "network"].map((id) => [
      id, document.querySelector(`[data-testid="node-trend-${id}-value"]`)?.textContent,
    ])),
    svgCount: document.querySelectorAll(".trend-svg").length,
    polylines: document.querySelectorAll(".trend-svg polyline").length,
    range: document.querySelector('[data-testid="node-samples-range"]')?.textContent,
    caption: document.querySelector('[data-testid="node-tabs"]')?.textContent || "",
    header: document.querySelector(".node-trend-grid")?.innerText.replace(/\s+/g, " ").slice(0, 300),
  }));
  ok("ui.resources-trends-real",
    resourceFacts.capacity.includes("槽位") && resourceFacts.capacity.includes("2")
    && /%/.test(resourceFacts.values.cpu || "") && /%/.test(resourceFacts.values.memory || "")
    && /%/.test(resourceFacts.values.disk || "") && /接收/.test(resourceFacts.values.network || "")
    && !/暂无数据/.test(resourceFacts.values.cpu || "") && !/暂无数据/.test(resourceFacts.values.memory || "")
    && resourceFacts.svgCount === 4 && resourceFacts.polylines >= 4
    && /个样本/.test(resourceFacts.range || "") && /每 2 秒/.test(resourceFacts.range || ""),
    JSON.stringify(resourceFacts));
  await page.getByTestId("node-sample-table").locator("xpath=ancestor::details").locator("summary").click();
  const sampleRows = await page.getByTestId("node-sample-table").locator("tbody tr").count();
  const firstSampleTime = await page.locator('[data-testid^="sample-time-"]').first().innerText();
  const sampleLink = await page.locator('[data-testid^="sample-time-"]').first().getAttribute("href");
  ok("ui.resources-sample-table",
    sampleRows >= 3 && firstSampleTime.length > 10 && sampleLink?.includes("tab=events") && sampleLink?.includes("at="),
    JSON.stringify({ sampleRows, firstSampleTime, sampleLink }));
  await shot("03-worker-resources-light-1440.png", { fullPage: true });
  // Time jump from a sample row to the events tab.
  await page.locator('[data-testid^="sample-time-"]').first().click();
  await page.getByTestId("node-event-focus").waitFor({ state: "visible" });
  ok("ui.time-jump-sample-to-events",
    page.url().includes("tab=events") && page.url().includes("at=")
    && (await page.getByTestId("node-event-focus").innerText()).includes("目标时间"),
    page.url());
  await page.getByTestId("node-event-focus").getByRole("link", { name: "清除时间定位" }).click();
  await page.getByTestId("node-events-restricted").or(page.getByTestId("node-audit-panel")).first().waitFor().catch(() => {});

  // Worker-c has sampling disabled: UI must show 暂无数据 (no invented zeros).
  await gotoNode("worker-c", "&tab=resources");
  await page.getByTestId("node-samples-empty").waitFor({ state: "visible" });
  const emptyText = (await page.getByTestId("node-samples-empty").innerText()).replace(/\s+/g, " ");
  ok("ui.samples-missing-shows-no-data",
    emptyText.includes("暂无数据") && emptyText.includes("control.host_metrics=false")
    && (await page.locator(".trend-svg").count()) === 0,
    emptyText);
  await shot("04-worker-samples-empty-light-1440.png", { fullPage: true });

  // Plugins tab: registry vs real runtime, deep link, missing target, center link.
  await gotoNode("worker-a", "&tab=plugins");
  await page.getByTestId("plugin-registry-vs-runtime").waitFor({ state: "visible" });
  const pluginText = (await page.getByTestId("node-tab-body").innerText()).replace(/\s+/g, " ");
  const pluginRow = page.getByTestId(`node-plugin-${NORMALIZE}`);
  await pluginRow.waitFor({ state: "visible" });
  ok("ui.plugins-registry-vs-runtime",
    pluginText.includes("注册目录 ≠ 运行时已加载")
    && pluginText.includes(NORMALIZE) && pluginText.includes("摘要")
    && pluginText.includes("当前没有已加载的插件代码")
    && pluginText.includes("注册目录不会被当作已加载清单")
    && pluginText.includes("运行时加载与实例化（本机真实清单）")
    && pluginText.includes("实际使用（活动作业引用）"),
    pluginText.slice(0, 500));
  ok("ui.plugins-icons", (await pluginRow.locator("svg use").first().getAttribute("href")) === "#i-plug"
    && (await pluginRow.locator(".node-avatar").innerText()).trim() === "", "plugin row icon");
  await shot("05-worker-plugins-light-1440.png", { fullPage: true });
  await page.getByTestId(`node-plugin-focus-${NORMALIZE}`).click();
  await page.getByTestId("node-plugin-focus").waitFor({ state: "visible" });
  ok("ui.plugin-deep-link",
    page.url().includes("tab=plugins") && page.url().includes(`plugin=${encodeURIComponent(NORMALIZE)}`)
    && (await page.getByTestId("node-plugin-focus").innerText()).includes(NORMALIZE),
    page.url());
  await page.reload();
  await page.getByTestId("node-plugin-focus").waitFor({ state: "visible" });
  ok("ui.plugin-deep-link-reload",
    page.url().includes(`plugin=${encodeURIComponent(NORMALIZE)}`)
    && (await page.getByTestId(`node-plugin-${NORMALIZE}`).getAttribute("class")).includes("focused"),
    page.url());
  const centerHref = await page.getByTestId(`node-plugin-center-open-${NORMALIZE}`).getAttribute("href");
  ok("ui.plugin-center-link",
    typeof centerHref === "string" && centerHref.startsWith("#/plugin") && centerHref.includes("id=") && centerHref.includes("version="),
    centerHref);
  await gotoNode("worker-a", `&tab=plugins&plugin=${encodeURIComponent("org.example.missing@9.9.9")}`);
  await page.getByTestId("node-plugin-missing").waitFor({ state: "visible" });
  ok("ui.plugin-missing-recoverable",
    (await page.getByTestId("node-plugin-missing").innerText()).includes("未在注册目录找到")
    && (await page.getByTestId("node-plugin-missing").getByRole("link", { name: "查看全部注册插件" }).count()) === 1,
    "plugin missing notice");
  await page.getByTestId("node-plugin-missing").getByRole("link", { name: "查看全部注册插件" }).click();
  await page.getByTestId("node-plugin-list").waitFor({ state: "visible" });

  // Tasks tab: current allocation, history paging and current URL/deep link.
  await page.getByTestId("node-tab-tasks").click();
  await page.getByTestId("node-current-list").waitFor({ state: "visible" });
  await page.getByTestId("node-history-list").waitFor({ state: "visible" });
  const tasksFacts1 = await page.evaluate(() => ({
    current: document.querySelector('[data-testid="node-current-list"]')?.innerText.replace(/\s+/g, " "),
    historyRows: document.querySelectorAll('[data-testid="node-history-list"] .node-task-row').length,
    page: document.querySelector('[data-testid="node-history-page"]')?.textContent,
    next: document.querySelector('[data-testid="node-history-next"]')?.getAttribute("href"),
    prevDisabled: document.querySelector('[data-testid="node-history-prev"]')?.disabled,
    boundary: document.querySelector('[data-testid="node-task-boundary"]')?.textContent,
  }));
  ok("ui.tasks-current-and-history-page1",
    tasksFacts1.current.includes("t04-live-probe") && tasksFacts1.current.includes("运行中")
    && tasksFacts1.historyRows === 6 && tasksFacts1.page === "第 1 页"
    && typeof tasksFacts1.next === "string" && tasksFacts1.next.includes("page=2")
    && tasksFacts1.prevDisabled === true && tasksFacts1.boundary.includes("T05"),
    JSON.stringify(tasksFacts1));
  const firstHistoryJob = page.locator('[data-testid="node-history-list"] .node-task-row').first();
  const firstJobText = (await firstHistoryJob.innerText()).replace(/\s+/g, " ");
  ok("ui.tasks-history-row-facts",
    firstJobText.includes("已完成") && firstJobText.includes("每单元 1 槽")
    && firstJobText.includes("单元 0") && firstJobText.includes("插件版本"), firstJobText.slice(0, 320));
  await page.getByTestId("node-history-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.getByTestId("node-history-list").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="node-history-list"] .node-task-row').length === 2);
  const tasksFacts2 = await page.evaluate(() => ({
    rows: document.querySelectorAll('[data-testid="node-history-list"] .node-task-row').length,
    page: document.querySelector('[data-testid="node-history-page"]')?.textContent,
    prev: document.querySelector('[data-testid="node-history-prev"]')?.getAttribute("href"),
    nextDisabled: document.querySelector('[data-testid="node-history-next"]')?.disabled,
  }));
  ok("ui.tasks-history-page2",
    tasksFacts2.rows === 2 && tasksFacts2.page === "第 2 页"
    && typeof tasksFacts2.prev === "string" && tasksFacts2.prev.includes("tab=tasks")
    && !tasksFacts2.prev.includes("page=2")
    && tasksFacts2.nextDisabled === true, JSON.stringify(tasksFacts2));
  await setMode("dark");
  await shot("06-worker-tasks-dark-1440.png", { fullPage: true });
  await setMode("light");
  await page.reload();
  await page.getByTestId("node-history-list").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="node-history-list"] .node-task-row').length === 2);
  ok("ui.tasks-history-deep-link", page.url().includes("page=2")
    && (await page.getByTestId("node-history-page").innerText()) === "第 2 页", page.url());
  // Job focus and plugin cross-link from a historical row.
  await page.getByTestId("node-history-prev").click();
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="node-history-list"] .node-task-row').length === 6);
  const historyJobLink = page.locator('[data-testid="node-history-list"] .node-task-id').first();
  const historyJobId = await historyJobLink.innerText();
  await historyJobLink.click();
  await page.getByTestId("job-focus-notice").waitFor({ state: "visible" });
  ok("ui.tasks-job-focus",
    page.url().includes(`job=${encodeURIComponent(historyJobId)}`)
    && (await page.getByTestId("job-focus-notice").innerText()).includes("T05")
    && (await page.locator(".node-task-row.focused").count()) === 1,
    JSON.stringify({ historyJobId, url: page.url() }));
  const jobPluginLink = page.locator(".node-task-row.focused [data-testid^='job-plugin-']").first();
  await jobPluginLink.click();
  await page.getByTestId("node-plugin-focus").waitFor({ state: "visible" });
  ok("ui.tasks-to-plugin-link",
    page.url().includes("tab=plugins") && page.url().includes(`plugin=${encodeURIComponent(NORMALIZE)}`),
    page.url());
  await gotoNode("worker-a", "&tab=tasks&job=missing-job-id");
  await page.getByTestId("node-history-list").waitFor({ state: "visible" });
  await page.getByTestId("job-missing-notice").waitFor({ state: "visible" });
  ok("ui.tasks-job-missing-recoverable",
    (await page.getByTestId("job-missing-notice").innerText()).includes("当前页未找到")
    && (await page.getByTestId("job-missing-notice").getByRole("link", { name: "清除作业定位" }).count()) === 1,
    "missing job notice");

  // Events tab: lifecycle + audit paging (12 seeded audit events), time jump.
  await page.getByTestId("node-tab-events").click();
  await page.getByTestId("node-lifecycle-table").waitFor({ state: "visible" });
  await page.getByTestId("node-audit-table").waitFor({ state: "visible" });
  const lifecycleText = await page.getByTestId("node-lifecycle-table").innerText();
  const auditRows1 = await page.getByTestId("node-audit-table").locator("tbody tr").count();
  const moreButton = page.getByTestId("node-events-more");
  ok("ui.events-lifecycle-and-audit",
    lifecycleText.includes("注册") && lifecycleText.includes("断开") && lifecycleText.includes("会话")
    && auditRows1 === 10 && await moreButton.isVisible()
    && (await page.getByTestId("node-audit-table").innerText()).includes("resources.get")
    && (await page.getByTestId("node-audit-table").innerText()).includes("node/worker-a"),
    JSON.stringify({ auditRows1, lifecycle: lifecycleText.slice(0, 100) }));
  await moreButton.click();
  await page.waitForFunction(() => document.querySelectorAll('[data-testid="node-audit-table"] tbody tr').length > 10);
  const auditRows2 = await page.getByTestId("node-audit-table").locator("tbody tr").count();
  ok("ui.events-cursor-load-more", auditRows2 > 10 && auditRows2 <= 20, String(auditRows2));
  await page.setViewportSize({ width: 1920, height: 1080 });
  await shot("08-worker-events-light-1920.png", { fullPage: true });
  await page.setViewportSize({ width: 1440, height: 960 });
  await page.locator('[data-testid^="lifecycle-time-"]').first().click();
  await page.getByTestId("node-sample-focus").waitFor({ state: "visible" });
  ok("ui.time-jump-events-to-resources",
    page.url().includes("tab=resources") && page.url().includes("at=")
    && (await page.getByTestId("node-sample-focus").innerText()).includes("目标时间"),
    page.url());

  // Config tab: redacted metadata, explicit omissions, no tokens.
  await page.getByTestId("node-tab-config").click();
  await page.getByTestId("node-config-redacted").waitFor({ state: "visible" });
  const configText = (await page.getByTestId("node-tab-body").innerText()).replace(/\s+/g, " ");
  const pageText = (await page.locator("body").innerText());
  ok("ui.config-redacted",
    configText.includes("脱敏配置") && configText.includes("密钥、令牌、连接串、私钥")
    && configText.includes("privateKeys") && configText.includes("connectionStrings")
    && configText.includes("managementTokens") && configText.includes("default")
    && configText.includes("tier:dev")
    && !pageText.includes(adminToken) && !pageText.includes(viewerToken)
    && !pageText.includes("admin.token") && !pageText.includes("worker-a.key"),
    configText.slice(0, 420));

  // Maintenance tab (T08): real actions gated by state and role.
  await page.getByTestId("node-tab-maintenance").click();
  await page.getByTestId("node-maintenance-state-panel").waitFor({ state: "visible" });
  const maintFacts = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="node-tab-body"]')?.innerText.replace(/\s+/g, " "),
    origin: document.querySelector('[data-testid="node-maintenance-origin"]')?.textContent,
    state: document.querySelector('[data-testid="node-maintenance-state"]')?.textContent,
    drainDisabled: document.querySelector('[data-testid="maintenance-drain"]')?.disabled,
    resumeDisabled: document.querySelector('[data-testid="maintenance-resume"]')?.disabled,
    enabledButtons: [...document.querySelectorAll('[data-testid="node-maintenance-panel"] button:not([disabled])')].length,
    constraints: document.querySelector('[data-testid="node-maintenance-constraints"]')?.textContent,
  }));
  ok("ui.maintenance-real-actions",
    maintFacts.origin?.includes("T08") && maintFacts.state?.includes("正常")
    && maintFacts.drainDisabled === false && maintFacts.resumeDisabled === true
    && maintFacts.enabledButtons === 1 && maintFacts.constraints.includes("不强制迁移")
    && maintFacts.text.includes("请求号") && maintFacts.text.includes("最近维护记录"),
    JSON.stringify(maintFacts));

  // 5. Disconnect worker-b: header and body must move to offline with last update.
  await gotoNode("worker-b");
  await page.getByTestId("node-status-text").waitFor({ state: "visible" });
  assert.equal(await page.getByTestId("node-status-text").innerText(), "在线");
  const bSamplesBefore = await page.locator(".node-stat-strip").innerText();
  await workerB.stop();
  await page.waitForFunction(() => document.querySelector('[data-testid="node-status-text"]')?.textContent === "离线", null, { timeout: 15000 });
  const offlineFacts = await page.evaluate(() => ({
    status: document.querySelector('[data-testid="node-status-text"]')?.textContent,
    badge: document.querySelector('[data-testid="node-status"]')?.className,
    icon: document.querySelector('[data-testid="node-status"] svg use')?.getAttribute("href"),
    lastUpdate: document.querySelector('[data-testid="node-last-update"]')?.textContent,
    lease: document.querySelector('[data-testid="node-lease"]')?.textContent,
    notice: document.querySelector('[data-testid="node-offline-notice"]')?.textContent,
    body: document.querySelector('[data-testid="node-tab-body"]')?.innerText.slice(0, 120),
  }));
  ok("ui.offline-marked-with-last-update",
    offlineFacts.status === "离线" && offlineFacts.badge.includes("muted")
    && offlineFacts.icon === "#i-warning" && offlineFacts.lastUpdate.includes("（")
    && offlineFacts.lastUpdate.includes("前") && offlineFacts.lease.includes("已失效")
    && offlineFacts.notice.includes("Worker 离线") && offlineFacts.notice.includes("最后更新"),
    JSON.stringify(offlineFacts));
  const offlineApi = nodeDetail("worker-b").result.resource;
  ok("backend.offline-detail-keeps-last-state",
    offlineApi.online === false && offlineApi.status === "offline"
    && offlineApi.lastSeenAtMs > 0 && offlineApi.lastOfflineAtMs > 0
    && offlineApi.leaseRemainingMs === null && offlineApi.onlineForMs === null
    && offlineApi.samples.count >= 2 && offlineApi.resources.slots === 2,
    JSON.stringify({ online: offlineApi.online, lastSeenAtMs: offlineApi.lastSeenAtMs, samples: offlineApi.samples.count }));
  // Default list stays online-only (existing contract); explicit includeOffline shows it.
  const defaultList = nodeList();
  ok("backend.list-default-online-only",
    defaultList.result.items.length === 2 && defaultList.result.items.every((item) => item.id !== "worker-b"),
    JSON.stringify(defaultList.result.items.map((item) => item.id)));
  const withOffline = nodeList(["--filter", "includeOffline=true"]);
  const offlineItem = withOffline.result.items.find((item) => item.id === "worker-b");
  ok("backend.list-include-offline",
    withOffline.result.items.length === 3 && offlineItem?.online === false
    && offlineItem?.status === "offline" && offlineItem?.lastSeenAtMs > 0
    && offlineItem?.lastOfflineAtMs > 0,
    JSON.stringify(withOffline.result.items.map((item) => [item.id, item.online])));
  await page.setViewportSize({ width: 1280, height: 800 });
  await setMode("dark");
  await gotoNode("worker-b");
  await shot("07-worker-offline-dark-1280.png", { fullPage: true });
  await setMode("light");
  await page.setViewportSize({ width: 1440, height: 960 });
  // List: default excludes offline; checkbox adds it with last update; open offline deep link.
  await page.locator('[data-nav="nodes"]').click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 2);
  ok("ui.nodes-list-offline-excluded-by-default",
    (await page.getByTestId("node-card-worker-b").count()) === 0
    && (await page.getByTestId("node-card-worker-a").count()) === 1, "default list should stay online-only");
  await page.getByTestId("nodes-include-offline").check();
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 3);
  const offlineListFacts = await page.evaluate(() => ({
    status: document.querySelector('[data-testid="node-status-worker-b"]')?.textContent,
    lastUpdate: document.querySelector('[data-testid="node-last-update-worker-b"]')?.textContent,
    url: location.hash,
  }));
  ok("ui.nodes-list-include-offline",
    offlineListFacts.status === "离线" && offlineListFacts.lastUpdate.includes("最后更新")
    && offlineListFacts.url.includes("includeOffline=1"),
    JSON.stringify(offlineListFacts));
  await page.getByTestId("node-link-worker-b").click();
  await page.getByTestId("node-title").waitFor({ state: "visible" });
  ok("ui.offline-deep-link-from-list", (await page.getByTestId("node-status-text").innerText()) === "离线"
    && (await page.getByTestId("node-back").getAttribute("href")).includes("includeOffline=1"),
    page.url());
  await page.getByTestId("node-back").click();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 3);
  ok("ui.nodes-list-back-restores-include-offline",
    (await page.getByTestId("nodes-include-offline").isChecked()) === true
    && page.url().includes("includeOffline=1"), page.url());

  // 6. Skeleton on slow first load, reduced motion, no fake delay on fast path.
  const slowPage = await context.newPage();
  track(slowPage);
  slowPage.setDefaultTimeout(15000);
  await slowPage.emulateMedia({ reducedMotion: "reduce" });
  await slowPage.route("**/api/v1/nodes/worker-a", async (route) => {
    await sleep(450);
    await route.continue();
  });
  await slowPage.goto(`${base}/#/node?id=worker-a`);
  await slowPage.getByTestId("node-detail-skeleton").waitFor({ state: "visible", timeout: 8000 });
  const skeletonFacts = await slowPage.evaluate(() => {
    const skeleton = document.querySelector('[data-testid="node-detail-skeleton"]');
    const blocks = [...skeleton.querySelectorAll(".skeleton-block")];
    const blockStyle = blocks[0] ? getComputedStyle(blocks[0]) : null;
    return {
      ariaBusy: skeleton.getAttribute("aria-busy"),
      srOnly: skeleton.querySelector(".sr-only")?.textContent,
      blocks: blocks.length,
      statBlocks: skeleton.querySelectorAll(".node-skeleton-stats .skeleton-block").length,
      cardBlocks: skeleton.querySelectorAll(".node-skeleton-card").length,
      hiddenDecorative: [...skeleton.querySelectorAll(".skeleton-block")].every((el) => el.getAttribute("aria-hidden") === "true" || el.closest('[aria-hidden="true"]')),
      animationName: blockStyle?.animationName,
      transitionDuration: getComputedStyle(document.querySelector(".node-tab") || document.documentElement).transitionDuration,
      scrollWidth: document.documentElement.scrollWidth,
      innerWidth: window.innerWidth,
    };
  });
  await shot("skeleton-1440-light.png", { target: slowPage, dir: extraDir, fullPage: false });
  await slowPage.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
  ok("ui.skeleton-first-load",
    skeletonFacts.ariaBusy === "true" && skeletonFacts.srOnly?.includes("正在加载 Worker 详情")
    && skeletonFacts.blocks >= 8 && skeletonFacts.statBlocks === 4 && skeletonFacts.cardBlocks === 4
    && skeletonFacts.hiddenDecorative && skeletonFacts.scrollWidth <= skeletonFacts.innerWidth + 1,
    JSON.stringify(skeletonFacts));
  ok("ui.skeleton-reduced-motion",
    skeletonFacts.animationName === "none" && skeletonFacts.transitionDuration === "0s",
    JSON.stringify({ animationName: skeletonFacts.animationName, transition: skeletonFacts.transitionDuration }));
  const afterLoadFacts = await slowPage.evaluate(() => ({
    stats: document.querySelectorAll(".node-stat").length,
    overviewPanels: document.querySelectorAll(".node-overview-grid > .node-panel").length,
    skeletonGone: document.querySelector('[data-testid="node-detail-skeleton"]') === null,
    reducedTransition: getComputedStyle(document.querySelector(".node-tab")).transitionDuration,
  }));
  await shot("after-load-1440-light.png", { target: slowPage, dir: extraDir, fullPage: false });
  ok("ui.skeleton-matches-loaded-geometry",
    afterLoadFacts.stats === 4 && afterLoadFacts.overviewPanels >= 4
    && afterLoadFacts.skeletonGone && afterLoadFacts.reducedTransition === "0s",
    JSON.stringify(afterLoadFacts));
  await slowPage.close();
  // Normal motion: new T04 elements use interruptible token transitions; reduced-motion disables them.
  await page.emulateMedia({ reducedMotion: "no-preference" });
  await gotoNode("worker-a", "&tab=resources");
  const motionFacts = await page.evaluate(() => ({
    tab: getComputedStyle(document.querySelector(".node-tab")).transitionDuration,
    card: getComputedStyle(document.querySelector(".node-card, .node-panel, .card")).transitionDuration,
    tabTiming: getComputedStyle(document.querySelector(".node-tab")).transitionTimingFunction,
  }));
  await page.emulateMedia({ reducedMotion: "reduce" });
  const reducedFacts = await page.evaluate(() => ({
    tab: getComputedStyle(document.querySelector(".node-tab")).transitionDuration,
    card: getComputedStyle(document.querySelector(".node-card, .node-panel, .card")).transitionDuration,
  }));
  await page.emulateMedia({ reducedMotion: "no-preference" });
  ok("ui.motion-tokens-interruptible-and-reduced",
    motionFacts.tab !== "0s" && motionFacts.tab.includes("0.12") && motionFacts.tabTiming.includes("cubic-bezier")
    && reducedFacts.tab === "0s" && reducedFacts.card === "0s",
    JSON.stringify({ motionFacts, reducedFacts }));

  // 7. Desktop matrix: 1280/1366/1440/1920 × light/dark; no overflow; collapsed sidebar.
  const matrix = [];
  for (const width of [1280, 1366, 1440, 1920]) {
    await page.setViewportSize({ width, height: width === 1440 ? 960 : 800 });
    for (const mode of ["light", "dark"]) {
      await setMode(mode);
      await gotoNode("worker-a", "&tab=resources");
      await page.getByTestId("node-trend-grid").waitFor({ state: "visible" });
      const fact = await page.evaluate(() => {
        const tabs = document.querySelector(".node-tabs")?.getBoundingClientRect();
        const strip = document.querySelector(".node-stat-strip")?.getBoundingClientRect();
        return {
          scrollWidth: document.documentElement.scrollWidth,
          innerWidth: window.innerWidth,
          tabsRight: Math.round(tabs?.right || 0),
          stripRight: Math.round(strip?.right || 0),
          stats: document.querySelectorAll(".node-stat").length,
          tabs: document.querySelectorAll(".node-tab").length,
          trends: document.querySelectorAll(".node-trend-card").length,
        };
      });
      matrix.push({ width, mode, ...fact });
      await shot(`matrix-${width}-${mode}.png`, { dir: extraDir, fullPage: false });
    }
  }
  ok("ui.desktop-matrix-1280-1920-light-dark",
    matrix.length === 8 && matrix.every((entry) => entry.scrollWidth <= entry.innerWidth + 1
      && entry.tabsRight <= entry.innerWidth + 1 && entry.stripRight <= entry.innerWidth + 1
      && entry.stats === 4 && entry.tabs === 7 && entry.trends === 4),
    JSON.stringify(matrix));
  report.desktopMatrix = matrix;
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const collapsed = await page.evaluate(() => ({
    scrollWidth: document.documentElement.scrollWidth, innerWidth: window.innerWidth,
    tabs: document.querySelectorAll(".node-tab").length,
  }));
  ok("ui.collapsed-sidebar-1440", collapsed.scrollWidth <= collapsed.innerWidth + 1 && collapsed.tabs === 7, JSON.stringify(collapsed));
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));

  // 8a. Viewer Studio (read-only): reads the same node detail in dev mode and
  // cannot write (maintenance disabled; cancel proxy 403; job unchanged).
  const viewerContext = await browser.newContext({ baseURL: viewerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const viewerPage = await viewerContext.newPage();
  track(viewerPage);
  await viewerPage.goto(`${viewerBase}/#/node?id=worker-a`);
  await viewerPage.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
  const viewerBoot = await viewerPage.evaluate(async () => (await (await fetch("/api/v1/studio")).json()).result);
  const viewerOverview = (await viewerPage.getByTestId("node-tab-body").innerText()).replace(/\s+/g, " ");
  ok("viewer.node-overview-readable",
    viewerBoot.caller?.role === "viewer" && viewerOverview.includes("worker-a")
    && viewerOverview.includes("当前分配") && viewerOverview.includes("1 个")
    && !viewerOverview.includes("暂无数据（当前身份无权限）"),
    JSON.stringify({ caller: viewerBoot.caller, overview: viewerOverview.slice(0, 260) }));
  await viewerPage.getByTestId("node-tab-tasks").click();
  await viewerPage.getByTestId("node-current-list").waitFor({ state: "visible" });
  await viewerPage.getByTestId("node-history-list").waitFor({ state: "visible" });
  ok("viewer.node-tasks-readable-readonly",
    (await viewerPage.getByTestId("node-current-list").innerText()).includes("t04-live-probe")
    && (await viewerPage.locator('[data-testid="node-history-list"] .node-task-row').count()) === 6,
    "viewer tasks read");
  await viewerPage.getByTestId("node-tab-events").click();
  await viewerPage.getByTestId("node-audit-table").waitFor({ state: "visible" });
  ok("viewer.node-audit-readable-readonly",
    (await viewerPage.getByTestId("node-audit-table").innerText()).includes("resources.get"), "viewer audit read");
  await viewerPage.getByTestId("node-tab-plugins").click();
  await viewerPage.getByTestId("node-plugin-list").waitFor({ state: "visible" });
  ok("viewer.node-plugins-registry-visible",
    (await viewerPage.getByTestId("node-tab-body").innerText()).includes(NORMALIZE)
    && (await viewerPage.getByTestId("node-plugin-usage-restricted").count()) === 0,
    "viewer plugins");
  const viewerUiWrite = await viewerPage.evaluate(async (runId) => {
    const response = await fetch(`/api/v1/runs/${encodeURIComponent(runId)}/cancel`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ requestId: "t04-viewer-ui-cancel" }),
    });
    return { status: response.status, body: await response.json() };
  }, liveRunId);
  ok("viewer.write-denied-and-job-unchanged",
    viewerUiWrite.status === 403 && viewerUiWrite.body?.error?.code === "permission_denied"
    && runFlowra(["--config", coordinatorConfig, "runs", "status", "--run-id", liveRunId, "--json"]).body?.result?.state === "Running",
    JSON.stringify(viewerUiWrite));
  await viewerPage.getByTestId("node-tab-maintenance").click();
  await viewerPage.getByTestId("maintenance-drain").waitFor({ state: "visible" });
  ok("viewer.maintenance-disabled",
    (await viewerPage.getByTestId("maintenance-drain").isDisabled())
    && (await viewerPage.getByTestId("maintenance-resume").isDisabled())
    && (await viewerPage.locator('[data-testid="node-maintenance-panel"] button:not([disabled])').count()) === 0,
    "disabled maintenance");
  await viewerContext.close();

  // 8b. Designer Studio: tasks stay readable, audit events are explicitly
  // permission-limited (backend omits audit; UI renders a recoverable notice).
  const designerContext = await browser.newContext({ baseURL: designerBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const designerPage = await designerContext.newPage();
  track(designerPage);
  await designerPage.goto(`${designerBase}/#/node?id=worker-a`);
  await designerPage.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
  const designerBoot = await designerPage.evaluate(async () => (await (await fetch("/api/v1/studio")).json()).result);
  await designerPage.getByTestId("node-tab-tasks").click();
  await designerPage.getByTestId("node-current-list").waitFor({ state: "visible" });
  await designerPage.getByTestId("node-history-list").waitFor({ state: "visible" });
  ok("designer.node-tasks-readable",
    designerBoot.caller?.role === "designer"
    && (await designerPage.getByTestId("node-current-list").innerText()).includes("t04-live-probe"), "designer tasks");
  await designerPage.getByTestId("node-tab-events").click();
  await designerPage.getByTestId("node-events-restricted").waitFor({ state: "visible" });
  const designerEventsText = (await designerPage.getByTestId("node-tab-body").innerText()).replace(/\s+/g, " ");
  const designerUiEvents = await designerPage.evaluate(async () => {
    const response = await fetch("/api/v1/nodes/worker-a/events");
    return { status: response.status, body: await response.json() };
  });
  ok("designer.node-events-restricted",
    designerEventsText.includes("无权限读取审计事件") && designerEventsText.includes("节点生命周期")
    && !designerEventsText.includes("resources.get") && !designerEventsText.includes("admin")
    && designerUiEvents.status === 403 && designerUiEvents.body?.error?.code === "permission_denied",
    JSON.stringify({ status: designerUiEvents.status, code: designerUiEvents.body?.error?.code }));
  await designerContext.close();

  // 9. Not-found / invalid id / load failure retry.
  await page.goto(`${base}/#/node?id=worker-does-not-exist`);
  await page.getByTestId("node-error").waitFor({ state: "visible" });
  ok("ui.node-not-found-recoverable",
    (await page.getByTestId("node-error").innerText()).includes("不存在")
    && (await page.getByTestId("node-error-back").count()) === 1,
    "not found state");
  await page.goto(`${base}/#/node`);
  await page.getByTestId("node-missing-id").waitFor({ state: "visible" });
  ok("ui.node-missing-id", (await page.getByTestId("node-missing-id").innerText()).includes("未指定 Worker"), "missing id");
  // Failure on first detail load shows retry that recovers.
  const failPage = await context.newPage();
  track(failPage);
  failPage.setDefaultTimeout(15000);
  let failOnce = true;
  await failPage.route("**/api/v1/nodes/worker-a", async (route) => {
    if (failOnce) { failOnce = false; await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "injected_failure", kind: "failed", retryable: true, message: "injected T04 load failure" } }) }); }
    else await route.continue();
  });
  await failPage.goto(`${base}/#/node?id=worker-a`);
  await failPage.getByTestId("node-error").waitFor({ state: "visible" });
  ok("ui.node-load-failure-explicit",
    (await failPage.getByTestId("node-error").innerText()).includes("injected_failure")
    && (await failPage.getByTestId("node-error").getByRole("button", { name: "重试" }).count()) === 1,
    "load failure");
  await failPage.getByTestId("node-error").getByRole("button", { name: "重试" }).click();
  await failPage.getByTestId("node-title").waitFor({ state: "visible" });
  ok("ui.node-load-failure-retry", (await failPage.getByTestId("node-title").innerText()) === "worker-a", "retry recovered");
  await failPage.close();

  // 9b. Node list pagination with a real 13-Worker directory: ten extra
  // Workers register and disconnect sequentially (real mTLS + directory
  // retention), then the list is paged with includeOffline=1.
  for (const id of EXTRA_WORKERS) {
    const extra = await startWorker(id);
    await waitNodes((items) => items.some((item) => item.id === id), `${id} registered`, 15000);
    await extra.stop();
    await waitNodes((items) => !items.some((item) => item.id === id), `${id} offline`, 10000);
  }
  await page.goto(`${base}/#/nodes?includeOffline=1`);
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 12);
  const pagerFacts1 = await page.evaluate(() => ({
    cards: document.querySelectorAll(".node-card").length,
    pager: document.querySelector('[data-testid="pager-info"]')?.textContent,
    cardIds: [...document.querySelectorAll(".node-card")].map((card) => card.getAttribute("data-testid")),
  }));
  ok("ui.nodes-list-pagination-page1",
    pagerFacts1.cards === 12 && pagerFacts1.pager?.includes("第 1 / 2 页") && pagerFacts1.pager?.includes("13 项")
    && pagerFacts1.cardIds.includes("node-card-worker-a") && pagerFacts1.cardIds.includes("node-card-worker-m") === false
    && page.url().includes("includeOffline=1"),
    JSON.stringify(pagerFacts1));
  await page.getByTestId("pager-next").click();
  await page.waitForFunction(() => location.hash.includes("page=2"));
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 1);
  const pagerFacts2 = await page.evaluate(() => ({
    cards: document.querySelectorAll(".node-card").length,
    pager: document.querySelector('[data-testid="pager-info"]')?.textContent,
    cardIds: [...document.querySelectorAll(".node-card")].map((card) => card.getAttribute("data-testid")),
    hash: location.hash,
  }));
  ok("ui.nodes-list-pagination-page2",
    pagerFacts2.cards === 1 && pagerFacts2.cardIds[0] === "node-card-worker-m"
    && pagerFacts2.pager?.includes("第 2 / 2 页") && pagerFacts2.hash.includes("includeOffline=1")
    && pagerFacts2.hash.includes("page=2"),
    JSON.stringify(pagerFacts2));
  await page.reload();
  await page.getByTestId("nodes-grid").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 1);
  ok("ui.nodes-list-pagination-deep-link",
    page.url().includes("page=2") && page.url().includes("includeOffline=1")
    && (await page.getByTestId("pager-info").innerText()).includes("第 2 / 2 页")
    && (await page.getByTestId("pager-next").isDisabled()) === true,
    page.url());
  await page.getByTestId("pager-prev").click();
  await page.waitForFunction(() => document.querySelectorAll(".node-card").length === 12);
  ok("ui.nodes-list-pagination-back",
    page.url().includes("includeOffline=1") && !page.url().includes("page=2")
    && (await page.getByTestId("pager-info").innerText()).includes("第 1 / 2 页"),
    page.url());

  // 10. Browser health.
  await page.waitForTimeout(150);
  const seriousConsole = report.consoleErrors.filter((text) => !/Failed to load resource/.test(text));
  ok("browser.no-page-errors", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  ok("browser.no-unexpected-console-errors", seriousConsole.length === 0, JSON.stringify(seriousConsole.slice(0, 5)));
  report.ok = true;
  console.log(JSON.stringify({
    ok: true,
    flow: report.flow,
    report: path.relative(repoRoot, path.join(evidenceDir, "report.json")).replaceAll("\\", "/"),
    screenshots: report.screenshots.length,
    extraScreenshots: report.extraScreenshots.length,
    assertions: Object.keys(report.assertions).length,
  }));
} catch (error) {
  report.error = error.message;
  report.failures.push(error.message);
  if (page) {
    try {
      const failureFile = path.join(evidenceDir, "failure.png");
      await page.screenshot({ path: failureFile, fullPage: true, animations: "disabled" });
      report.failureScreenshot = path.relative(repoRoot, failureFile).replaceAll("\\", "/");
      report.failureUrl = page.url();
      report.failureBody = (await page.locator("body").innerText()).slice(0, 1800);
    } catch { /* best effort */ }
  }
  console.error(`T04 E2E failed: ${error.stack || error}`);
  if (report.failureUrl) console.error(`URL: ${report.failureUrl}\nBODY: ${report.failureBody}`);
  process.exitCode = 1;
} finally {
  report.seriousConsoleErrors = report.consoleErrors.filter((text) => !/Failed to load resource/.test(text));
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2) + "\n");
  if (browser) await browser.close().catch(() => {});
  for (const proc of procs.reverse()) await proc.stop().catch(() => {});
  fs.rmSync(tmp, { recursive: true, force: true });
  if (report.ok) fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });
}
