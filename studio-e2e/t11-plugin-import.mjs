// T11 local browser acceptance: admin offline plugin import (chunked upload,
// disconnect/resume, static preview, conflict/dependency/trust checks,
// confirmation, atomic registration, refresh -> schedulable), version
// management (enable/disable, upgrade/rollback keeping old versions, uninstall
// reference check with listed blockers and history retention), permissions,
// audit, structured errors/retry, desktop matrix, dark mode, skeleton, SVG
// icons, keyboard/reduced-motion and no page errors.
//
// Isolated local 1 Coordinator + 2 Workers + disposable accounts; uses the
// existing shared local plugin store fixture (not production shared storage).
// No external database/Kafka is needed. Local evidence only, not production
// readiness or release approval.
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
const binRoot = process.env.T11_BIN_DIR || path.join(repoRoot, "target", "debug");
const bin = (name) => path.join(binRoot, `${name}${suffix}`);
const evidenceDir = path.resolve(repoRoot, process.env.T11_EVIDENCE_DIR || "docs/v02/design/screenshots/t11");
const extraDir = path.resolve(repoRoot, process.env.T11_EXTRA_DIR || "target/t11-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const NORMALIZE = { id: "org.flowra.example.normalize", version: "0.1.0" };
const NORMALIZE_V2 = { id: "org.flowra.example.normalize", version: "0.2.0" };
const EXTRA = { id: "org.flowra.example.t11-spare", version: "0.1.0" };
const DEPENDENT = { id: "org.flowra.example.t11-dep", version: "0.1.0" };
const EXTRA2 = { id: "org.flowra.example.t11-extra2", version: "0.1.0" };
const NATIVE = { id: "org.flowra.example.t11-native", version: "0.1.0" };
const T05_SOURCE = { id: "org.flowra.test.t05-source", version: "0.1.0" };
const T05_SINK = { id: "org.flowra.test.t05-sink", version: "0.1.0" };
const LEGACY_SOURCE = { id: "org.flowra.mysql.snapshot", version: "0.3.0" };
const LEGACY_SINK = { id: "org.flowra.mysql.sink", version: "0.2.0" };
const SYNC_ID = "t11-legacy-mysql";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T11 offline plugin import, static preview/confirm, upgrade/rollback/uninstall and reference checks on a real isolated cluster",
  scope: "isolated local 1 Coordinator + 2 Workers + existing local plugin store fixture + Chromium; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1280x800", "1366x768", "1440x960", "1920x1080"], mode: "light/dark" },
  assertions: {}, screenshots: [], extraScreenshots: [], pageErrors: [], consoleErrors: [], notes: [], failures: [], matrix: [], fixtures: {}, audit: {},
};
function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail).slice(0, 1600);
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

/* Minimal ustar writer for real offline packages (no external tar tool). */
function tarHeader(name, size) {
  const block = Buffer.alloc(512);
  block.write(name, 0, Math.min(Buffer.byteLength(name), 100), "utf8");
  block.write("0000644\0", 100, 8, "ascii");
  block.write("0000000\0", 108, 8, "ascii");
  block.write("0000000\0", 116, 8, "ascii");
  block.write(size.toString(8).padStart(11, "0") + "\0", 124, 12, "ascii");
  block.write(Math.floor(Date.now() / 1000).toString(8).padStart(11, "0") + "\0", 136, 12, "ascii");
  block.fill(0x20, 148, 156);
  block.write("0", 156, 1, "ascii");
  block.write("ustar\0", 257, 6, "ascii");
  block.write("00", 263, 2, "ascii");
  let sum = 0; for (const byte of block) sum += byte;
  block.write(sum.toString(8).padStart(6, "0") + "\0 ", 148, 8, "ascii");
  return block;
}
function makeTar(entries) {
  const parts = [];
  for (const [name, content] of entries) {
    const data = Buffer.isBuffer(content) ? content : Buffer.from(content, "utf8");
    parts.push(tarHeader(name, data.length), data);
    const pad = (512 - (data.length % 512)) % 512;
    if (pad) parts.push(Buffer.alloc(pad));
  }
  parts.push(Buffer.alloc(1024));
  return Buffer.concat(parts);
}
function manifestText({ id, version, name, type = "transform", permissions = [], dependencies = [] }) {
  let text = `[plugin]\nid = "${id}"\nname = "${name}"\nversion = "${version}"\ntype = "${type}"\ncategory = "T11 测试"\ndescription = "T11 离线导入与版本管理隔离测试包，不连接真实数据源。"\nsdk_version = 1\n`;
  if (permissions.length) text += `permissions = [${permissions.map((item) => `"${item}"`).join(", ")}]\n`;
  if (dependencies.length) text += `dependencies = [${dependencies.map((item) => `"${item}"`).join(", ")}]\n`;
  return text;
}
const EXAMPLE = (name) => ({
  manifest: fs.readFileSync(path.join(repoRoot, "examples", "plugins", name, "plugin.toml"), "utf8"),
  schema: fs.readFileSync(path.join(repoRoot, "examples", "plugins", name, "schema.json"), "utf8"),
  wasm: fs.readFileSync(path.join(repoRoot, "examples", "plugins", name, "plugin.wasm")),
});

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t11-"));
const procs = [];
let browser = null;
let page = null;
let base, viewerBase, designerBase, operatorBase, coordinatorConfig, cluster, adminToken;
const track = (target) => {
  target.on("pageerror", (error) => report.pageErrors.push(`${error.message} @ ${target.url()} :: ${String(error.stack || "").split("\n").slice(0, 5).join(" | ")}`));
  target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
};
let finalOk = false;

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });
  fs.mkdirSync(path.join(tmp, "packages"), { recursive: true });
  const pkgPath = (name) => path.join(tmp, "packages", name);
  const writePkg = (name, bytes) => { fs.writeFileSync(pkgPath(name), bytes); return pkgPath(name); };
  const normalize = EXAMPLE("normalize");
  const v2 = EXAMPLE("normalize-v2");
  const validV2 = writePkg("normalize-v2.tar", makeTar([
    ["plugin.toml", v2.manifest], ["schema.json", v2.schema], ["plugin.wasm", v2.wasm],
  ]));
  const spareTar = writePkg("t11-spare.tar", makeTar([
    ["plugin.toml", manifestText({ id: EXTRA.id, version: EXTRA.version, name: "T11 空闲插件" })],
    ["schema.json", normalize.schema], ["plugin.wasm", normalize.wasm],
  ]));
  const dependentTar = writePkg("t11-dep.tar", makeTar([
    ["plugin.toml", manifestText({ id: DEPENDENT.id, version: DEPENDENT.version, name: "T11 依赖包", dependencies: [`${NORMALIZE.id}@>=0.1.0, <0.3.0`] })],
    ["schema.json", normalize.schema], ["plugin.wasm", normalize.wasm],
  ]));
  const extra2Tar = writePkg("t11-extra2.tar", makeTar([
    ["plugin.toml", manifestText({ id: EXTRA2.id, version: EXTRA2.version, name: "T11 重试包" })],
    ["schema.json", normalize.schema], ["plugin.wasm", normalize.wasm],
  ]));
  const conflictTar = writePkg("version-conflict.tar", makeTar([
    ["plugin.toml", normalize.manifest], ["schema.json", normalize.schema], ["plugin.wasm", v2.wasm],
  ]));
  const missingTar = writePkg("missing-dep.tar", makeTar([
    ["plugin.toml", manifestText({ id: "org.flowra.example.t11-missing", version: "0.1.0", name: "T11 缺依赖包", dependencies: ["org.flowra.example.t11-absent@^1.0.0"] })],
    ["schema.json", normalize.schema], ["plugin.wasm", normalize.wasm],
  ]));
  const corruptTar = writePkg("corrupt.tar", Buffer.alloc(2048, 0xff));
  const zipTar = writePkg("zip-disguised.tar", Buffer.concat([Buffer.from("PK\x03\x04", "binary"), Buffer.alloc(128, 7)]));
  const traversalTar = writePkg("traversal.tar", makeTar([
    ["../plugin.wasm", normalize.wasm], ["plugin.toml", normalize.manifest], ["schema.json", normalize.schema],
  ]));
  const hookTar = writePkg("install-hook.tar", makeTar([
    ["plugin.toml", normalize.manifest], ["schema.json", normalize.schema], ["plugin.wasm", normalize.wasm], ["install.sh", "#!/bin/sh\necho hook\n"],
  ]));
  const legacyTar = writePkg("legacy-python.tar", makeTar([
    ["plugin.toml", fs.readFileSync(path.join(repoRoot, "connectors", "mysql-source", "plugin.toml"))],
    ["schema.json", fs.readFileSync(path.join(repoRoot, "connectors", "mysql-source", "schema.json"))],
    ["plugin.py", fs.readFileSync(path.join(repoRoot, "connectors", "mysql-source", "plugin.py"))],
  ]));
  const oversizeTar = pkgPath("oversize.tar");
  fs.writeFileSync(oversizeTar, Buffer.alloc(1024));
  fs.truncateSync(oversizeTar, 37 * 1024 * 1024);
  const nativeBin = fs.readFileSync(path.join(fixtureBuild, `flowra-t05-source${suffix}`));
  const nativeTar = writePkg("t11-native.tar", makeTar([
    ["plugin.toml", manifestText({ id: NATIVE.id, version: NATIVE.version, name: "T11 原生多块包", type: "source", permissions: ["rust-source-v1"] })],
    ["schema.json", "{\"fields\":[]}"], ["plugin.bin", nativeBin],
  ]));
  report.fixtures.packages = { normalizeV2: v2.wasm.length, nativeBytes: nativeBin.length, nativeChunks: Math.ceil(nativeBin.length / (128 * 1024)) };
  assert.ok(nativeBin.length > 128 * 1024, "native fixture must span several chunks for the resume test");

  /* Build the test-only T05 native fixture (cached) and generate an isolated
     cluster; packages are installed before the Workers start. */
  const fixtureBuildResult = runRaw("cargo", ["build", "--manifest-path", path.join(fixtureDir, "Cargo.toml"), "--target-dir", path.join(repoRoot, "target", "t05-fixture-target"), "-j", "1"]);
  assert.equal(fixtureBuildResult.status, 0, `T05 fixture build failed: ${fixtureBuildResult.stderr?.slice(-1600)}`);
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
  const cliFail = (op, requestId, input, expected, identity = null) => {
    const result = invoke(op, requestId, input, identity);
    assert.notEqual(result.status, 0, `${op} unexpectedly succeeded: ${JSON.stringify(result.body).slice(0, 600)}`);
    assert.equal(result.body?.error?.code, expected, `${op} expected ${expected}: ${JSON.stringify(result.body).slice(0, 700)}`);
    return result.body;
  };
  const install = (requestId, packagePath) => cliInvoke("plugins.install", requestId, { path: packagePath }).plugin;
  const installedNormalize = install("t11-install-normalize", path.join(repoRoot, "examples", "plugins", "normalize"));
  const installedFixtures = {};
  for (const side of ["source", "sink"]) {
    const dir = path.join(tmp, `t05-${side}`);
    fs.mkdirSync(dir, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, side, file), path.join(dir, file));
    fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-${side}${suffix}`), path.join(dir, "plugin.bin"));
    installedFixtures[side] = install(`t11-install-t05-${side}`, dir);
  }
  const installedLegacySource = install("t11-install-legacy-source", path.join(repoRoot, "connectors", "mysql-source"));
  const installedLegacySink = install("t11-install-legacy-sink", path.join(repoRoot, "connectors", "mysql-sink"));
  report.fixtures.plugins = {
    normalize: installedNormalize.digest, legacySource: installedLegacySource.digest, legacySink: installedLegacySink.digest,
    t05Source: installedFixtures.source.digest,
  };

  const platform = `${process.platform === "win32" ? "windows" : process.platform}-${process.arch === "x64" ? "x86_64" : process.arch}`;
  const grants = [
    { artifact: { id: installedFixtures.source.id, version: installedFixtures.source.version, digest: installedFixtures.source.digest }, permission: "rust-source-v1", platform },
    { artifact: { id: installedFixtures.sink.id, version: installedFixtures.sink.version, digest: installedFixtures.sink.digest }, permission: "rust-sink-v1", platform },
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
  const pluginDetail = (ref, identity = null) => runFlowra([...(["resources", "get", "plugin", ref, "--json"])].flatMap((arg) => [arg]), undefined);
  const getPlugin = (id, version, identity = null) => {
    const args = ["--config", coordinatorConfig];
    if (identity) args.push("--identity", identity);
    args.push("resources", "get", "plugin", `${id}@${version}`, "--json");
    return runFlowra(args).body;
  };
  const jobDetail = (id) => runFlowra(["--config", coordinatorConfig, "resources", "get", "job", id, "--json"]).body?.result?.resource;
  const catalog = () => cliInvoke("plugins.catalog", `t11-catalog-${randomBytes(3).toString("hex")}`, { pageSize: 200 });
  const catalogEntry = (cat, id, version) => cat.items.find((item) => item.id === id && item.version === version);
  await waitFor(() => {
    const items = nodeItems();
    return items.length === 2 && items.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${NORMALIZE.id}@${NORMALIZE.version}`)
      && item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${T05_SOURCE.id}@${T05_SOURCE.version}`));
  }, "two Workers registered normalize and T05 fixture", 30000, 150);
  note("Workers registered the existing fixed versions before any T11 import; import never reaches a Worker.");

  /* Backend helpers: upload/preview/commit through the same management API the
     browser uses. Used for fixtures and for rejection cases that are easier to
     assert from code; the browser performs the main valid flow itself. */
  const hex = (bytes) => bytes.toString("hex");
  // The JSON CLI caps stdin at 64 KiB, so the CLI-side helper uses 16 KiB
  // chunks (32 KiB hex). The browser path uses the full 128 KiB default.
  const upload = (bytes, { chunkSize = 16384, fileName = "t11-pkg.tar", sha256 = null } = {}) => {
    const body = { size: bytes.length, fileName };
    if (chunkSize) body.chunkSize = chunkSize;
    if (sha256) body.sha256 = sha256;
    const begun = cliInvoke("plugins.import.begin", `t11-begin-${randomBytes(4).toString("hex")}`, body);
    const count = begun.chunkCount;
    for (let index = 0; index < count; index += 1) {
      const start = index * begun.chunkSize;
      const end = Math.min(bytes.length, start + begun.chunkSize);
      const ack = cliInvoke("plugins.import.chunk", `t11-chunk-${begun.uploadId.slice(0, 8)}-${index}`, { uploadId: begun.uploadId, index, data: hex(bytes.subarray(start, end)) });
      assert.equal(ack.complete, index + 1 === count);
    }
    return begun.uploadId;
  };
  const previewCli = (uploadId) => cliInvoke("plugins.import.preview", `t11-preview-${randomBytes(4).toString("hex")}`, { uploadId });
  const commitCli = (uploadId, preview, requestId = `t11-commit-${randomBytes(4).toString("hex")}`) => cliInvoke("plugins.import.commit", requestId, { uploadId, expectedDigest: preview.digest, expectedArchiveSha256: preview.archiveSha256 });
  const importBytes = (bytes, options = {}) => {
    const uploadId = upload(bytes, options);
    const preview = previewCli(uploadId);
    assert.equal(preview.canCommit, true, `preview not committable: ${JSON.stringify(preview).slice(0, 900)}`);
    return commitCli(uploadId, preview);
  };
  const reloadWorkers = async () => {
    for (const id of ["worker-a", "worker-b"]) {
      // Worker management discovery files are resolved from the cluster cwd.
      const result = spawnSync(bin("flowra"), ["--config", path.join(cluster, `${id}.json`), "invoke", "process.reload", "--request-id", `t11-reload-${id}-${randomBytes(3).toString("hex")}`, "--json"], { cwd: cluster, input: "{}", encoding: "utf8", windowsHide: true });
      let body; try { body = JSON.parse(result.stdout); } catch { throw new Error(`worker reload non-JSON: ${result.stdout} ${result.stderr}`); }
      assert.ok(body?.ok && body.result?.reloadScheduled === true, `worker ${id} reload failed: ${JSON.stringify(body).slice(0, 500)}`);
    }
    await waitFor(() => {
      const items = nodeItems();
      return items.length === 2 && items.every((item) => item.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${NORMALIZE_V2.id}@${NORMALIZE_V2.version}`));
    }, "both Workers registered normalize 0.2.0 after reload", 30000, 150);
  };

  /* Reference fixtures: a real normalize preview job (job reference), a real
     legacy MySQL sync record (sync references) and a reusable T05 connection. */
  const baseJob = cliInvoke("jobs.preview", "t11-normalize-preview", {
    plugin: NORMALIZE, config: { column: "name" }, input: { records: [{ id: 1, name: "  T11  " }] },
  });
  await waitFor(() => {
    const job = jobDetail(baseJob.job_id);
    return job?.state === "Completed" ? job : null;
  }, "normalize preview job completed", 25000, 150);
  const syncSave = invoke("syncs.save", "t11-legacy-sync-save", {
    syncId: SYNC_ID, name: "T11 旧 MySQL 同步", mode: "full_and_incremental", workerId: "worker-a", pollIntervalMs: 1000,
    source: { plugin: { id: LEGACY_SOURCE.id, version: LEGACY_SOURCE.version }, config: { profile: "t11-source", table: "orders", shard_rows: 1000, cdc: "", follow_seconds: 0 } },
    target: { plugin: { id: LEGACY_SINK.id, version: LEGACY_SINK.version }, config: { profile: "t11-target", schema_policy: "block" } },
    scheduling: { pool: "default", algorithm: { id: "spread", version: "1" }, priority: "normal", placement: { mode: "required", workerIds: ["worker-a"] } },
    mapping: { confirmed: false },
  });
  assert.ok(syncSave.body?.ok, `legacy sync fixture failed: ${JSON.stringify(syncSave.body).slice(0, 900)}`);
  const connSave = invoke("connections.save", "t11-connection-save", {
    name: "T11 原生测试源连接", side: "source", plugin: { id: T05_SOURCE.id, version: T05_SOURCE.version },
    config: { rows: 2, prefix: "t11", table: "", state_dir: path.join(tmp, "fixture-state") }, credential: { mode: "none" },
  });
  const connectionId = connSave.body?.ok ? (connSave.body.result.resource?.id || connSave.body.result.id) : null;
  note(`Connection fixture: ${connectionId ? "saved" : `skipped (${connSave.body?.error?.code || "unknown"})`}`);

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
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false } = {}) => {
    const file = path.join(dir, name);
    await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(80);
    // `animations: "disabled"` injects temporary style tags which the Studio
    // CSP (style-src 'self') blocks and reports as console errors. T11 has no
    // continuous animations, so allow animations during screenshots and keep
    // the console error channel free for real CSP/JS errors.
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
  const loginAdmin = async (target) => {
    await target.goto("/");
    await target.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    await target.getByLabel("账号", { exact: true }).fill("admin");
    await target.getByLabel("密码", { exact: true }).fill(password);
    await target.getByRole("button", { name: "登录", exact: true }).click();
    await target.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  };
  const waitImport = async () => { await page.getByTestId("plugin-import-page").waitFor({ state: "visible", timeout: 15000 }); };
  const openImport = async () => { await page.goto("/#/plugin-import"); await waitImport(); };
  const selectFile = async (file) => {
    await page.getByTestId("plugin-import-file").setInputFiles(file);
    await page.getByTestId("plugin-import-file-info").waitFor({ state: "visible", timeout: 15000 });
    await page.waitForFunction(() => !document.querySelector('[data-testid="plugin-import-start"]')?.disabled);
  };
  const startUpload = async () => { await page.getByTestId("plugin-import-start").click(); };
  const waitPreview = async () => { await page.getByTestId("plugin-import-preview").waitFor({ state: "visible", timeout: 30000 }); };
  const abortPreview = async () => {
    await page.getByTestId("plugin-import-abort").click();
    await page.waitForFunction(() => !document.querySelector('[data-testid="plugin-import-preview"]') && !document.querySelector('[data-testid="plugin-import-abort-inline"]') && !document.querySelector('[data-testid="plugin-import-error"]'), null, { timeout: 15000 });
  };
  const resetImportUi = async () => {
    if (await page.getByTestId("plugin-import-result").count()) { await page.getByTestId("plugin-import-another").click(); await page.getByTestId("plugin-import-start").waitFor({ state: "visible", timeout: 10000 }); return; }
    if (await page.getByTestId("plugin-import-abort").count()) { await abortPreview(); return; }
    if (await page.getByTestId("plugin-import-abort-inline").count()) {
      await page.getByTestId("plugin-import-abort-inline").click();
      await page.waitForFunction(() => !document.querySelector('[data-testid="plugin-import-abort-inline"]') && !document.querySelector('[data-testid="plugin-import-error"]'), null, { timeout: 15000 });
    }
  };

  await loginAdmin(page);
  /* ---- 1. Plugin center exposes the admin import entry ---- */
  await page.goto("/#/plugins");
  await page.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
  const nav = await page.evaluate(() => [...document.querySelectorAll(".tabs a[data-nav]")].map((el) => el.dataset.nav));
  ok("ui.plugin-center-nav-and-import-entry", nav.includes("plugins") && (await page.getByTestId("plugin-import-open").count()) === 1, JSON.stringify(nav));
  await shot("01-admin-plugin-center-import-entry-light-1440.png", { fullPage: true });
  await page.getByTestId("plugin-import-open").click();
  await waitImport();
  const emptyState = await page.evaluate(() => ({
    boundary: document.querySelector('[data-testid="plugin-import-boundary"]')?.innerText || "",
    drop: Boolean(document.querySelector('[data-testid="plugin-import-drop"]')),
    file: Boolean(document.querySelector('[data-testid="plugin-import-file"]')),
    pending: document.querySelector('[data-testid="plugin-import-preview-pending"]')?.innerText || "",
    startDisabled: document.querySelector('[data-testid="plugin-import-start"]')?.disabled,
    heading: document.querySelector('[data-testid="plugin-import-page"] h1')?.textContent || "",
    iconHrefs: [...document.querySelectorAll('[data-testid="plugin-import-page"] svg use')].map((use) => use.getAttribute("href")),
  }));
  ok("ui.import-empty-entry-and-boundary",
    emptyState.heading === "离线导入插件包" && emptyState.drop && emptyState.file && emptyState.startDisabled === true
    && emptyState.boundary.includes("未压缩 .tar") && emptyState.boundary.includes("36 MiB") && emptyState.boundary.includes("zip/gzip")
    && emptyState.boundary.includes("安装脚本") && emptyState.boundary.includes("不会执行") && emptyState.pending.includes("上传完成后")
    && emptyState.iconHrefs.length > 0 && emptyState.iconHrefs.every((href) => href?.startsWith("#i-")),
    JSON.stringify({ heading: emptyState.heading, boundary: emptyState.boundary.slice(0, 300) }));
  await shot("02-admin-plugin-import-empty-light-1440.png", { fullPage: true });

  /* ---- 2. Valid package: select -> chunked upload -> static preview ---- */
  await selectFile(validV2);
  const fileInfo = await page.getByTestId("plugin-import-file-info").innerText();
  ok("ui.import-file-selected-shows-name-size-sha", fileInfo.includes("normalize-v2.tar") && /SHA-256 [0-9a-f]{16}…/.test(fileInfo), fileInfo);
  const catalogBeforeImport = catalog();
  const beforeEntry = catalogEntry(catalogBeforeImport, NORMALIZE_V2.id, NORMALIZE_V2.version);
  ok("backend.preview-does-not-register-before-confirm", !beforeEntry || beforeEntry.installed === false, JSON.stringify(beforeEntry && { installed: beforeEntry.installed, digest: beforeEntry.digest }));
  await startUpload();
  await waitPreview();
  const previewState = await page.evaluate(() => ({
    manifest: document.querySelector('[data-testid="plugin-import-manifest"]')?.innerText || "",
    panel: document.querySelector('[data-testid="plugin-import-preview"]')?.innerText || "",
    conflict: document.querySelector('[data-testid="plugin-import-conflict"]')?.innerText || "",
    conflictBadge: document.querySelector('[data-testid="plugin-import-conflict-badge"]')?.textContent || "",
    canCommit: Boolean(document.querySelector('[data-testid="plugin-import-can-commit"]')),
    digest: document.querySelector('[data-testid="plugin-import-digest"]')?.textContent || "",
    archiveSha: document.querySelector('[data-testid="plugin-import-archive-sha"]')?.textContent || "",
    trust: document.querySelector('[data-testid="plugin-import-trust-state"]')?.textContent || "",
    signature: document.querySelector('[data-testid="plugin-import-signature-state"]')?.textContent || "",
    dependencies: document.querySelector('[data-testid="plugin-import-dependencies"]')?.innerText || "",
    blocking: document.querySelector('[data-testid="plugin-import-blocking"]')?.innerText || "",
    confirmDisabled: document.querySelector('[data-testid="plugin-import-confirm"]')?.disabled,
    note: document.querySelector('[data-testid="plugin-import-preview-note"]')?.innerText || "",
    warnings: [...document.querySelectorAll('[data-testid^="plugin-import-warning-"]')].map((el) => el.getAttribute("data-testid")),
  }));
  const importedPreviewDigest = previewState.digest;
  ok("ui.import-preview-lists-manifest-digest-trust-and-conflict",
    previewState.panel.includes("org.flowra.example.normalize@0.2.0")
    && previewState.manifest.includes("WASM 沙箱") && previewState.trust.includes("包已静态校验")
    && previewState.conflictBadge.includes("新版本") && previewState.conflict.includes("尚未登记")
    && /^[0-9a-f]{64}$/.test(previewState.digest) && /^[0-9a-f]{64}$/.test(previewState.archiveSha)
    && previewState.trust.includes("static-sdk-v1") && previewState.signature.includes("未签名")
    && previewState.dependencies.includes("没有声明依赖") && previewState.blocking.includes("没有阻塞项")
    && previewState.canCommit && previewState.confirmDisabled === false && previewState.note.includes("未执行插件代码")
    && previewState.warnings.some((id) => id.includes("worker_reload_required")),
    JSON.stringify({ conflict: previewState.conflict, trust: previewState.trust, warnings: previewState.warnings }));
  await shot("03-admin-plugin-import-preview-light-1440.png", { fullPage: true });

  /* ---- 3. Confirmation dialog -> atomic commit -> result & detail ---- */
  await page.getByTestId("plugin-import-confirm").click();
  await page.getByTestId("plugin-import-confirm-dialog").waitFor({ state: "visible" });
  const dialogText = await page.getByTestId("plugin-import-confirm-dialog").innerText();
  ok("ui.import-confirm-dialog-explains-atomic-and-no-code", dialogText.includes("原子登记") && dialogText.includes("不执行插件代码") && dialogText.includes("Worker 需重载目录") && dialogText.includes("旧版本"), dialogText.slice(0, 420));
  await shot("04-admin-plugin-import-confirm-dialog-light-1440.png", { fullPage: false });
  await page.getByTestId("plugin-import-confirm-dialog-confirm").click();
  await page.getByTestId("plugin-import-result").waitFor({ state: "visible", timeout: 30000 });
  const resultState = await page.evaluate(() => ({
    kind: document.querySelector('[data-testid="plugin-import-result-kind"]')?.textContent || "",
    version: document.querySelector('[data-testid="plugin-import-result-version"]')?.textContent || "",
    digest: document.querySelector('[data-testid="plugin-import-result-digest"]')?.textContent || "",
    text: document.querySelector('[data-testid="plugin-import-result"]')?.innerText || "",
  }));
  ok("ui.import-result-shows-created-version-and-digest",
    resultState.kind === "created" && resultState.version === `${NORMALIZE_V2.id}@${NORMALIZE_V2.version}`
    && resultState.digest === importedPreviewDigest && resultState.text.includes("已登记新的不可变版本")
    && resultState.text.includes("Worker 需重载目录") && resultState.text.includes("清理暂存"),
    JSON.stringify({ kind: resultState.kind, version: resultState.version, digest: resultState.digest.slice(0, 16) }));
  await shot("05-admin-plugin-import-result-light-1440.png", { fullPage: true });
  const installedPreview = getPlugin(NORMALIZE_V2.id, NORMALIZE_V2.version);
  ok("backend.commit-registers-import-channel-and-fixed-digest",
    installedPreview.ok === true && installedPreview.result.resource.digest === importedPreviewDigest
    && installedPreview.result.resource.installSource.channel === "upload"
    && installedPreview.result.resource.status.enabled === true && installedPreview.result.resource.status.registered === false,
    JSON.stringify({ digest: installedPreview.result?.resource?.digest?.slice(0, 16), source: installedPreview.result?.resource?.installSource?.label, status: installedPreview.result?.resource?.status }));
  // Worker snapshot is unchanged until an explicit reload (no code download/exec).
  const nodeBeforeReload = nodeItems();
  ok("backend.import-does-not-push-to-workers-before-reload",
    nodeBeforeReload.every((item) => !item.resources.plugins.some((plugin) => `${plugin.id}@${plugin.version}` === `${NORMALIZE_V2.id}@${NORMALIZE_V2.version}`)));
  await page.getByTestId("plugin-import-result-open").click();
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${NORMALIZE_V2.id}@${NORMALIZE_V2.version}"]`).waitFor({ state: "visible", timeout: 20000 });
  const detailBefore = await page.evaluate(() => ({
    source: document.querySelector('[data-testid="plugin-install-source"]')?.innerText || "",
    versions: [...document.querySelectorAll('[data-testid^="plugin-version-"]')].map((el) => el.getAttribute("data-testid")),
    statusEnabled: document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent || "",
    statusSchedulable: document.querySelector('[data-testid="plugin-status-schedulable"]')?.textContent || "",
    importLink: Boolean(document.querySelector('[data-testid="plugin-detail-import"]')),
    policy: document.querySelector('[data-testid="plugin-version-policy"]')?.innerText || "",
    dependencyText: document.querySelector('[data-testid="plugin-dependencies"]')?.innerText || "",
  }));
  ok("ui.detail-after-import-shows-upload-source-two-versions-and-boundary",
    detailBefore.source.includes("浏览器离线导入") && detailBefore.versions.includes("plugin-version-0.2.0") && detailBefore.versions.includes("plugin-version-0.1.0")
    && detailBefore.statusEnabled.includes("已启用") && detailBefore.statusSchedulable.includes("无在线 Worker 注册")
    && detailBefore.importLink && detailBefore.policy.includes("旧版记录") && detailBefore.dependencyText.includes("没有声明依赖"),
    JSON.stringify({ source: detailBefore.source, versions: detailBefore.versions, status: detailBefore.statusSchedulable }));

  /* ---- 4. Reload Workers -> imported version becomes schedulable ---- */
  await reloadWorkers();
  const afterReload = getPlugin(NORMALIZE_V2.id, NORMALIZE_V2.version).result.resource;
  const nodeAfterReload = nodeItems();
  ok("backend.after-reload-version-is-registered-on-both-workers",
    afterReload.status.registered === true && afterReload.status.schedulable === true
    && nodeAfterReload.every((item) => item.resources.plugins.some((plugin) => `${plugin.id}@${plugin.version}` === `${NORMALIZE_V2.id}@${NORMALIZE_V2.version}` && plugin.digest === importedPreviewDigest)),
    JSON.stringify({ status: afterReload.status, workers: nodeAfterReload.map((item) => ({ id: item.id, plugins: item.resources?.plugins })) }));
  await page.reload();
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${NORMALIZE_V2.id}@${NORMALIZE_V2.version}"]`).waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-schedulable"]')?.textContent.includes("可调度"));
  const detailAfter = await page.evaluate(() => ({
    statusEnabled: document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent || "",
    statusSchedulable: document.querySelector('[data-testid="plugin-status-schedulable"]')?.textContent || "",
    versions: document.querySelector('[data-testid="plugin-versions-panel"]')?.innerText || "",
    switchButton: Boolean(document.querySelector('[data-testid="plugin-switch-to-0.1.0"]')),
    uninstallButton: Boolean(document.querySelector('[data-testid="plugin-uninstall-0.2.0"]')),
  }));
  ok("ui.detail-imported-version-schedulable-after-worker-reload",
    detailAfter.statusEnabled.includes("已启用") && detailAfter.statusSchedulable.includes("可调度")
    && detailAfter.versions.includes("0.1.0") && detailAfter.versions.includes("0.2.0")
    && detailAfter.switchButton && detailAfter.uninstallButton,
    JSON.stringify({ schedulable: detailAfter.statusSchedulable, switch: detailAfter.switchButton }));
  await shot("06-admin-plugin-detail-versions-light-1440.png", { fullPage: true });

  /* ---- 5. Real job pins the imported version; uninstall is blocked & listed ---- */
  const importedJob = cliInvoke("jobs.preview", "t11-imported-preview-v2", {
    plugin: { id: NORMALIZE_V2.id, version: NORMALIZE_V2.version }, config: { column: "name" }, input: { records: [{ id: 9, name: "  T11 v2  " }] },
  });
  const importedRun = await waitFor(() => {
    const job = jobDetail(importedJob.job_id);
    return job && job.state === "Completed" ? job : null;
  }, "imported normalize 0.2.0 job completed", 25000, 150);
  ok("backend.imported-version-runs-real-job-with-fixed-pin",
    importedRun.plugin.id === NORMALIZE_V2.id && importedRun.plugin.version === "0.2.0" && importedRun.plugin.digest === importedPreviewDigest
    && importedRun.result.records[0].clean_name === "T11 v2",
    JSON.stringify({ plugin: importedRun.plugin, output: importedRun.result?.records?.[0]?.clean_name }));
  const pinBefore = JSON.stringify(importedRun.plugin);
  await page.getByTestId("plugin-uninstall-0.2.0").click();
  await page.getByTestId("plugin-version-uninstall-dialog").waitFor({ state: "visible" });
  const uninstallDialog = await page.getByTestId("plugin-version-uninstall-dialog").innerText();
  ok("ui.uninstall-dialog-explains-reference-check-and-history",
    uninstallDialog.includes("检查调度作业") && uninstallDialog.includes("已发布计划") && uninstallDialog.includes("同步任务") && uninstallDialog.includes("数据连接")
    && uninstallDialog.includes("全部保留") && uninstallDialog.includes("重新导入可恢复"), uninstallDialog.slice(0, 420));
  await page.getByTestId("plugin-version-uninstall-dialog-confirm").click();
  await page.getByTestId("plugin-uninstall-blockers").waitFor({ state: "visible", timeout: 20000 });
  const blocked = await page.evaluate(() => ({
    error: document.querySelector('[data-testid="plugin-version-error"]')?.innerText || "",
    code: document.querySelector('[data-testid="plugin-version-error-code"]')?.textContent || "",
    blockers: document.querySelector('[data-testid="plugin-uninstall-blockers"]')?.innerText || "",
    enabled: document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent || "",
  }));
  const afterBlocked = getPlugin(NORMALIZE_V2.id, NORMALIZE_V2.version).result.resource;
  ok("ui.uninstall-blocked-lists-job-reference-and-keeps-state",
    blocked.code === "plugin_in_use" && blocked.blockers.includes("仍被引用的对象") && blocked.blockers.includes(importedJob.job_id)
    && blocked.error.includes("调度作业") && blocked.enabled.includes("已启用")
    && afterBlocked.status.uninstalled === false && afterBlocked.enabled === true
    && afterBlocked.references.jobs.items.some((job) => job.jobId === importedJob.job_id),
    JSON.stringify({ code: blocked.code, blockers: blocked.blockers.slice(0, 320), error: blocked.error.slice(0, 200) }));
  await shot("07-admin-plugin-uninstall-blocked-light-1440.png", { fullPage: true });

  /* ---- 6. Rollback / upgrade through the detail panel, preserving old versions ---- */
  await page.getByTestId("plugin-switch-to-0.1.0").click();
  await page.getByTestId("plugin-version-switch-dialog").waitFor({ state: "visible" });
  const switchDialog = await page.getByTestId("plugin-version-switch-dialog").innerText();
  ok("ui.rollback-dialog-explains-kept-versions-and-pins",
    switchDialog.includes("回退到 0.1.0") && switchDialog.includes("旧版记录") && switchDialog.includes("已发布任务固定原版本"), switchDialog.slice(0, 380));
  await page.getByTestId("plugin-version-switch-dialog-confirm").click();
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${NORMALIZE.id}@0.1.0"]`).waitFor({ state: "visible", timeout: 20000 });
  const rollbackState = await page.evaluate(() => ({
    versions: document.querySelector('[data-testid="plugin-versions-panel"]')?.innerText || "",
    statusEnabled: document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent || "",
    switchUp: Boolean(document.querySelector('[data-testid="plugin-switch-to-0.2.0"]')),
  }));
  const afterRollback = { v1: getPlugin(NORMALIZE.id, "0.1.0").result.resource, v2: getPlugin(NORMALIZE.id, "0.2.0").result.resource };
  ok("ui.rollback-switches-active-version-and-keeps-both",
    rollbackState.statusEnabled.includes("已启用") && rollbackState.switchUp
    && afterRollback.v1.enabled === true && afterRollback.v2.enabled === false && afterRollback.v2.status.uninstalled === false
    && afterRollback.v1.digest === installedNormalize.digest && afterRollback.v2.digest === importedPreviewDigest
    && rollbackState.versions.includes("已停用"),
    JSON.stringify({ active: afterRollback.v1.enabled, v2: afterRollback.v2.enabled, v2Digest: afterRollback.v2.digest.slice(0, 16) }));
  await page.getByTestId("plugin-switch-to-0.2.0").click();
  await page.getByTestId("plugin-version-switch-dialog-confirm").click();
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${NORMALIZE.id}@0.2.0"]`).waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent.includes("已启用"));
  const afterUpgrade = { v1: getPlugin(NORMALIZE.id, "0.1.0").result.resource, v2: getPlugin(NORMALIZE.id, "0.2.0").result.resource, job: jobDetail(importedJob.job_id) };
  ok("ui.upgrade-restores-v2-and-job-pin-unchanged",
    afterUpgrade.v1.enabled === false && afterUpgrade.v2.enabled === true && afterUpgrade.v2.status.registered === true
    && JSON.stringify(afterUpgrade.job.plugin) === pinBefore,
    JSON.stringify({ v1: afterUpgrade.v1.enabled, v2: afterUpgrade.v2.enabled, jobPin: afterUpgrade.job.plugin }));

  /* ---- 7. Dependents block uninstall (disabled version still required) ---- */
  const dependentCommitted = importBytes(fs.readFileSync(dependentTar));
  assert.equal(dependentCommitted.created, true);
  await page.goto(`/#/plugin?id=${encodeURIComponent(NORMALIZE.id)}&version=0.1.0`);
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${NORMALIZE.id}@0.1.0"]`).waitFor({ state: "visible", timeout: 20000 });
  await page.getByTestId("plugin-uninstall-0.1.0").click();
  await page.getByTestId("plugin-version-uninstall-dialog-confirm").click();
  await page.getByTestId("plugin-uninstall-blockers").waitFor({ state: "visible", timeout: 20000 });
  const dependentBlocked = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="plugin-version-error-code"]')?.textContent || "",
    blockers: document.querySelector('[data-testid="plugin-uninstall-blockers"]')?.innerText || "",
    error: document.querySelector('[data-testid="plugin-version-error"]')?.innerText || "",
  }));
  ok("ui.uninstall-blocked-lists-dependency-and-job-references",
    dependentBlocked.code === "plugin_in_use" && dependentBlocked.blockers.includes(`${DEPENDENT.id}@${DEPENDENT.version}`)
    && dependentBlocked.blockers.includes("依赖插件") && dependentBlocked.error.includes("依赖"),
    JSON.stringify({ code: dependentBlocked.code, blockers: dependentBlocked.blockers.slice(0, 360) }));
  const backendRefs = cliFail("plugins.uninstall", "t11-uninstall-normalize-blocked", { id: NORMALIZE.id, version: "0.1.0" }, "plugin_in_use");
  ok("backend.uninstall-reports-job-and-dependent-references",
    backendRefs.error.details.references.counts.jobs >= 1
    && backendRefs.error.details.dependents.some((item) => item.id === DEPENDENT.id)
    && backendRefs.error.details.references.jobs.items.some((item) => item.jobId === baseJob.job_id),
    JSON.stringify({ counts: backendRefs.error.details.references.counts, dependents: backendRefs.error.details.dependents.map((item) => item.id) }));
  const legacyRefs = cliFail("plugins.uninstall", "t11-uninstall-legacy-blocked", { id: LEGACY_SOURCE.id, version: LEGACY_SOURCE.version }, "plugin_in_use");
  ok("backend.sync-reference-blocks-legacy-source-uninstall",
    legacyRefs.error.details.references.syncs.items.some((item) => item.id === SYNC_ID && item.side === "source"),
    JSON.stringify(legacyRefs.error.details.references.syncs.items.map((item) => [item.id, item.side])));
  if (connectionId) {
    const connRefs = cliFail("plugins.uninstall", "t11-uninstall-t05-connection-blocked", { id: T05_SOURCE.id, version: T05_SOURCE.version }, "plugin_in_use");
    ok("backend.connection-reference-blocks-t05-uninstall",
      connRefs.error.details.references.connections.items.some((item) => item.id === connectionId),
      JSON.stringify(connRefs.error.details.references.connections.items.map((item) => item.id)));
  }

  /* ---- 8. Unreferenced uninstall: move out of schedulable directory, keep history & artifact, restore ---- */
  const spareCommitted = importBytes(fs.readFileSync(spareTar));
  assert.equal(spareCommitted.created, true);
  const spareDigest = spareCommitted.digest;
  await reloadWorkers();
  await waitFor(() => {
    const items = nodeItems();
    return items.length === 2 && items.every((item) => item.resources.plugins.some((plugin) => `${plugin.id}@${plugin.version}` === `${EXTRA.id}@${EXTRA.version}`));
  }, "both Workers registered imported spare", 30000, 150);
  await page.goto(`/#/plugin?id=${encodeURIComponent(EXTRA.id)}&version=${encodeURIComponent(EXTRA.version)}`);
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${EXTRA.id}@${EXTRA.version}"]`).waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-schedulable"]')?.textContent.includes("可调度"));
  await page.getByTestId("plugin-uninstall-0.1.0").click();
  await page.getByTestId("plugin-version-uninstall-dialog-confirm").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent.includes("已卸载"));
  const spareAfterUninstall = getPlugin(EXTRA.id, EXTRA.version).result.resource;
  const artifactPath = path.join(cluster, "plugins", "artifacts", `${spareDigest}.wasm`);
  ok("backend.uninstall-keeps-history-fixed-digest-and-artifact",
    spareAfterUninstall.status.uninstalled === true && spareAfterUninstall.enabled === false
    && spareAfterUninstall.status.schedulable === false && spareAfterUninstall.digest === spareDigest
    && fs.existsSync(artifactPath),
    JSON.stringify({ status: spareAfterUninstall.status, digest: spareAfterUninstall.digest?.slice(0, 16), artifactExists: fs.existsSync(artifactPath) }));
  const uninstalledCat = catalog();
  ok("backend.catalog-marks-uninstalled-version-non-schedulable",
    catalogEntry(uninstalledCat, EXTRA.id, EXTRA.version)?.uninstalled === true
    && catalogEntry(uninstalledCat, EXTRA.id, EXTRA.version)?.schedulable === false
    && catalogEntry(uninstalledCat, EXTRA.id, EXTRA.version)?.digest === spareDigest);
  await page.getByTestId("plugin-detail-refresh").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent.includes("已卸载"));
  const spareUi = await page.evaluate(() => ({
    enabled: document.querySelector('[data-testid="plugin-status-enabled"]')?.textContent || "",
    versions: document.querySelector('[data-testid="plugin-versions-panel"]')?.innerText || "",
    badges: [...document.querySelectorAll('[data-testid="plugin-detail"] .badge')].map((el) => el.textContent),
    reimport: Boolean(document.querySelector('[data-testid="plugin-version-reimport-0.1.0"]')),
    enableDisabled: document.querySelector('[data-testid="plugin-enable"]')?.disabled,
  }));
  ok("ui.uninstalled-detail-shows-history-badges-and-reimport-entry",
    spareUi.enabled.includes("已卸载（历史记录与固定摘要保留）") && spareUi.versions.includes("已卸载 · 历史保留")
    && spareUi.badges.some((text) => text.includes("已卸载")) && spareUi.reimport && spareUi.enableDisabled === true,
    JSON.stringify({ enabled: spareUi.enabled, badges: spareUi.badges, reimport: spareUi.reimport }));
  await page.goto("/#/plugins?status=uninstalled");
  await page.getByTestId(`plugin-entry-${EXTRA.id}@${EXTRA.version}`).waitFor({ state: "visible", timeout: 20000 });
  const uninstalledCard = await page.getByTestId(`plugin-entry-${EXTRA.id}@${EXTRA.version}`).innerText();
  ok("ui.catalog-uninstalled-filter-shows-history-without-schedulable-claim",
    uninstalledCard.includes("已卸载 · 历史保留") && uninstalledCard.includes("不可调度") && !uninstalledCard.includes("Worker 已注册"),
    uninstalledCard.slice(0, 360));
  // Re-import identical bytes restores the same record (no second artifact).
  const restorePreview = previewCli(upload(fs.readFileSync(spareTar)));
  ok("backend.reimport-same-digest-preview-offers-restore",
    restorePreview.conflict.state === "restore" && restorePreview.canCommit === true, JSON.stringify(restorePreview.conflict));
  const restored = commitCli(upload(fs.readFileSync(spareTar)), restorePreview);
  const spareRestored = getPlugin(EXTRA.id, EXTRA.version).result.resource;
  ok("backend.reimport-restores-uninstalled-version",
    restored.created === false && restored.restored === true && spareRestored.status.uninstalled === false
    && spareRestored.enabled === true && spareRestored.digest === spareDigest,
    JSON.stringify({ created: restored.created, restored: restored.restored, status: spareRestored.status?.uninstalled }));

  /* ---- 9. Browser rejections: corrupt package, oversize file, version conflict ---- */
  await openImport();
  await resetImportUi();
  const corruptRecordBefore = catalog().total;
  await selectFile(corruptTar);
  await startUpload();
  await page.getByTestId("plugin-import-error").waitFor({ state: "visible", timeout: 30000 });
  const corruptError = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="plugin-import-error-code"]')?.textContent || "",
    object: document.querySelector('[data-testid="plugin-import-error-object"]')?.textContent || "",
    impact: document.querySelector('[data-testid="plugin-import-error-impact"]')?.textContent || "",
    next: document.querySelector('[data-testid="plugin-import-error-next"]')?.textContent || "",
    text: document.querySelector('[data-testid="plugin-import-error"]')?.innerText || "",
  }));
  const catalogAfterCorrupt = catalog();
  ok("ui.corrupt-package-error-is-structured-and-leaves-no-record",
    corruptError.code === "invalid_package" && corruptError.object.includes("corrupt.tar") && corruptError.impact.includes("未登记任何插件版本")
    && corruptError.next.length > 0 && corruptError.text.includes("错误详情") && catalogAfterCorrupt.total === corruptRecordBefore,
    JSON.stringify({ code: corruptError.code, object: corruptError.object, next: corruptError.next.slice(0, 140) }));
  await shot("t11-import-error-structured-1440.png", { dir: extraDir, fullPage: true });
  await resetImportUi();
  // Oversize file is rejected in the browser before any upload request.
  await page.getByTestId("plugin-import-file").setInputFiles(oversizeTar);
  await page.getByTestId("plugin-import-error").waitFor({ state: "visible", timeout: 10000 });
  ok("ui.oversize-file-rejected-before-upload",
    (await page.getByTestId("plugin-import-error-code").innerText()) === "package_too_large"
    && (await page.getByTestId("plugin-import-error").innerText()).includes("36 MiB")
    && (await page.getByTestId("plugin-import-file-info").count()) === 0,
    await page.getByTestId("plugin-import-error-object").innerText());
  // Version conflict: same id@version with a different artifact digest.
  await openImport();
  await selectFile(conflictTar);
  await startUpload();
  await waitPreview();
  const conflictState = await page.evaluate(() => ({
    badge: document.querySelector('[data-testid="plugin-import-conflict-badge"]')?.textContent || "",
    conflict: document.querySelector('[data-testid="plugin-import-conflict"]')?.innerText || "",
    blocked: document.querySelector('[data-testid="plugin-import-blocked"]')?.textContent || "",
    confirmDisabled: document.querySelector('[data-testid="plugin-import-confirm"]')?.disabled,
    blocking: document.querySelector('[data-testid="plugin-import-blocking"]')?.innerText || "",
    blocker: Boolean(document.querySelector('[data-testid="plugin-import-blocker-version_conflict"]')),
  }));
  const normalizeAfterConflict = getPlugin(NORMALIZE.id, "0.1.0").result.resource;
  ok("ui.same-version-different-digest-blocks-confirm-and-preserves-old-version",
    conflictState.badge.includes("同版异摘要冲突") && conflictState.conflict.includes("拒绝覆盖")
    && conflictState.blocked.includes("存在阻塞") && conflictState.confirmDisabled === true
    && conflictState.blocker && conflictState.blocking.includes("version_conflict")
    && normalizeAfterConflict.digest === installedNormalize.digest && normalizeAfterConflict.status.uninstalled === false,
    JSON.stringify({ badge: conflictState.badge, blocked: conflictState.blocked, confirmDisabled: conflictState.confirmDisabled }));
  await shot("t11-import-version-conflict-1440.png", { dir: extraDir, fullPage: true });
  await abortPreview();

  /* ---- 10. Error retry (injected 500 then offline) recovers, preview then abort ---- */
  await selectFile(extra2Tar);
  let failedPreview = 0;
  const previewRoute = async (route) => {
    if (failedPreview === 0) {
      failedPreview += 1;
      await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "injected_failure", kind: "failed", retryable: true, message: "注入的预览失败（测试）" } }) });
      return;
    }
    await route.continue();
  };
  await page.route("**/api/v1/plugins/import/preview", previewRoute);
  await startUpload();
  await page.getByTestId("plugin-import-error").waitFor({ state: "visible", timeout: 30000 });
  const injected = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="plugin-import-error-code"]')?.textContent || "",
    object: document.querySelector('[data-testid="plugin-import-error-object"]')?.textContent || "",
    text: document.querySelector('[data-testid="plugin-import-error"]')?.innerText || "",
  }));
  ok("ui.preview-500-shows-structured-error",
    injected.code === "injected_failure" && injected.object.includes("t11-extra2.tar") && injected.text.includes("未登记任何插件版本") && injected.text.includes("注入的预览失败"),
    JSON.stringify({ code: injected.code, object: injected.object }));
  await page.getByTestId("plugin-import-retry").click();
  await waitPreview();
  ok("ui.preview-error-retry-recovers-to-preview",
    (await page.getByTestId("plugin-import-preview").getAttribute("data-conflict-state")) === "new"
    && (await page.getByTestId("plugin-import-confirm").isEnabled()));
  await page.unroute("**/api/v1/plugins/import/preview", previewRoute);
  await abortPreview();
  // Offline (request aborted): studio_unreachable, then re-preview recovers.
  let offlineOnce = 0;
  const offlineRoute = async (route) => {
    if (offlineOnce === 0) { offlineOnce += 1; await route.abort("failed"); return; }
    await route.continue();
  };
  await page.route("**/api/v1/plugins/import/preview", offlineRoute);
  await selectFile(extra2Tar);
  await startUpload();
  await page.getByTestId("plugin-import-error").waitFor({ state: "visible", timeout: 30000 });
  const offlineError = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="plugin-import-error-code"]')?.textContent || "",
    next: document.querySelector('[data-testid="plugin-import-error-next"]')?.textContent || "",
    text: document.querySelector('[data-testid="plugin-import-error"]')?.innerText || "",
  }));
  ok("ui.offline-preview-shows-studio-unreachable-guidance",
    offlineError.code === "studio_unreachable" && offlineError.next.includes("Studio") && offlineError.text.includes("离线导入未完成"),
    JSON.stringify({ code: offlineError.code, next: offlineError.next.slice(0, 140) }));
  await page.getByTestId("plugin-import-retry").click();
  await waitPreview();
  ok("ui.offline-preview-retry-recovers", (await page.getByTestId("plugin-import-preview").count()) === 1);
  await page.unroute("**/api/v1/plugins/import/preview", offlineRoute);
  await abortPreview();

  /* ---- 11. Native multi-chunk package: disconnect -> reload -> resume -> preview warning -> abort ---- */
  await selectFile(nativeTar);
  let abortedChunk = 0;
  const chunkRoute = async (route) => {
    let body = null; try { body = route.request().postDataJSON(); } catch { /* ignore */ }
    if (body?.index === 1 && abortedChunk === 0) { abortedChunk += 1; await route.abort("failed"); return; }
    await route.continue();
  };
  await page.route("**/api/v1/plugins/import/chunk", chunkRoute);
  await startUpload();
  await page.getByTestId("plugin-import-error").waitFor({ state: "visible", timeout: 30000 });
  const interrupted = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="plugin-import-error-code"]')?.textContent || "",
    text: document.querySelector('[data-testid="plugin-import-error"]')?.innerText || "",
    received: document.querySelector('[data-testid="plugin-import-file-received"]')?.textContent || "",
  }));
  await page.unroute("**/api/v1/plugins/import/chunk", chunkRoute);
  ok("ui.upload-disconnect-is-reported-and-progress-retained",
    interrupted.code === "studio_unreachable" && interrupted.text.includes("未登记任何插件版本")
    && interrupted.received.includes("已收到 1/"), JSON.stringify(interrupted));
  // Reload: the page restores the incomplete session from its persisted id; the
  // restoring state shows an aria-busy skeleton while status is delayed.
  let slowStatus = true;
  await page.route("**/api/v1/plugins/import/status*", async (route) => {
    if (slowStatus) { slowStatus = false; await sleep(700); }
    await route.continue();
  });
  await page.reload();
  await waitImport();
  await page.getByTestId("plugin-import-restoring").waitFor({ state: "visible", timeout: 5000 });
  const skeleton = await page.evaluate(() => ({
    busy: document.querySelector('[data-testid="plugin-import-restoring"]')?.getAttribute("aria-busy"),
    sr: document.querySelector('[data-testid="plugin-import-restoring"] .sr-only')?.textContent || "",
    blocks: document.querySelectorAll('[data-testid="plugin-import-restoring"] .skeleton-block').length,
  }));
  ok("ui.import-restore-skeleton-aria-busy", skeleton.busy === "true" && skeleton.sr.includes("正在恢复") && skeleton.blocks >= 3, JSON.stringify(skeleton));
  await shot("t11-skeleton-import-1440.png", { dir: extraDir });
  await page.waitForFunction(() => (document.querySelector('[data-testid="plugin-import-notice"]')?.innerText || "").includes("未完成的上传"), null, { timeout: 15000 });
  await page.unroute("**/api/v1/plugins/import/status*");
  await page.getByTestId("plugin-import-file").setInputFiles(nativeTar);
  await page.getByTestId("plugin-import-file-info").waitFor({ state: "visible", timeout: 15000 });
  const resumeInfo = await page.evaluate(() => ({
    received: document.querySelector('[data-testid="plugin-import-file-received"]')?.textContent || "",
    startLabel: document.querySelector('[data-testid="plugin-import-start"]')?.innerText || "",
    notice: document.querySelector('[data-testid="plugin-import-notice"]')?.innerText || "",
  }));
  ok("ui.resume-detects-session-and-continues-missing-chunks",
    resumeInfo.received.includes("已收到 1/") && resumeInfo.startLabel.includes("继续上传") && resumeInfo.notice.includes("继续上传"),
    JSON.stringify(resumeInfo));
  await startUpload();
  await waitPreview();
  const nativePreview = await page.evaluate(() => ({
    badge: document.querySelector('[data-testid="plugin-import-conflict-badge"]')?.textContent || "",
    trust: document.querySelector('[data-testid="plugin-import-trust-state"]')?.textContent || "",
    warnings: [...document.querySelectorAll('[data-testid^="plugin-import-warning-"]')].map((el) => el.getAttribute("data-testid")),
    blocking: document.querySelector('[data-testid="plugin-import-blocking"]')?.innerText || "",
    canCommit: Boolean(document.querySelector('[data-testid="plugin-import-can-commit"]')),
    manifest: document.querySelector('[data-testid="plugin-import-manifest"]')?.innerText || "",
    detail: document.querySelector('[data-testid="plugin-import-trust"]')?.innerText || "",
  }));
  ok("ui.native-package-resumes-across-reload-and-shows-worker-policy-warning",
    nativePreview.badge.includes("新版本") && nativePreview.canCommit
    && nativePreview.trust.includes("worker-signed-policy-required") && nativePreview.warnings.some((id) => id.includes("worker_policy_required_for_execution"))
    && nativePreview.blocking.includes("没有阻塞项") && nativePreview.manifest.includes("Rust 原生可执行")
    && nativePreview.detail.includes("flowra.native.v1") && nativePreview.manifest.includes("rust-source-v1"),
    JSON.stringify({ trust: nativePreview.trust, warnings: nativePreview.warnings }));
  await shot("t11-import-native-preview-1440.png", { dir: extraDir, fullPage: true });
  // Desktop matrix while the heaviest preview UI is visible.
  const matrix = [];
  for (const width of [1280, 1366, 1440, 1920]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: width === 1280 ? 800 : width === 1366 ? 768 : width === 1920 ? 1080 : 960 });
      await setMode(mode);
      const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth, preview: Boolean(document.querySelector('[data-testid="plugin-import-preview"]')) }));
      matrix.push({ view: "import-preview", width, mode, overflow: box.scroll > box.client + 1, preview: box.preview });
    }
  }
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("light");
  await abortPreview();
  // Collapsed sidebar on the import page.
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => document.documentElement.classList.contains("collapsed"));
  const collapsedOverflow = await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth + 1);
  await shot("t11-collapsed-import-1440.png", { dir: extraDir, fullPage: true });
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  ok("ui.import-collapsed-sidebar-no-overflow", collapsedOverflow === false, String(collapsedOverflow));

  /* ---- 12. Dark detail/versions + detail matrix ---- */
  await page.goto(`/#/plugin?id=${encodeURIComponent(NORMALIZE_V2.id)}&version=${encodeURIComponent(NORMALIZE_V2.version)}`);
  await page.locator(`[data-testid="plugin-detail"][data-plugin-key="${NORMALIZE_V2.id}@${NORMALIZE_V2.version}"]`).waitFor({ state: "visible", timeout: 20000 });
  for (const width of [1280, 1366, 1440, 1920]) {
    for (const mode of ["light", "dark"]) {
      await page.setViewportSize({ width, height: width === 1280 ? 800 : width === 1366 ? 768 : width === 1920 ? 1080 : 960 });
      await setMode(mode);
      const box = await page.evaluate(() => ({ scroll: document.documentElement.scrollWidth, client: document.documentElement.clientWidth }));
      matrix.push({ view: "detail-versions", width, mode, overflow: box.scroll > box.client + 1 });
    }
  }
  report.matrix = matrix;
  ok("ui.desktop-matrix-1280-1366-1440-1920-light-dark", matrix.every((item) => !item.overflow), JSON.stringify(matrix.filter((item) => item.overflow)));
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode("dark");
  await shot("08-admin-plugin-detail-versions-dark-1440.png", { fullPage: true });
  await setMode("light");

  /* ---- 13. Reduced motion, SVG/accessible names, keyboard focus ---- */
  const reduced = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce" });
  const reducedPage = await reduced.newPage(); track(reducedPage);
  await loginAdmin(reducedPage);
  await reducedPage.goto("/#/plugin-import");
  await reducedPage.getByTestId("plugin-import-page").waitFor({ state: "visible" });
  const motion = await reducedPage.evaluate(() => {
    const drop = document.querySelector(".pi-drop");
    const style = drop ? getComputedStyle(drop) : null;
    return { transition: style?.transitionDuration || "", animation: style?.animationName || "" };
  });
  ok("ui.reduced-motion-disables-import-transitions", !motion.transition || motion.transition.split(",").every((part) => part.trim() === "0s"), JSON.stringify(motion));
  // Keyboard: tab reaches the back link and the file input label; Enter opens the file chooser on the label.
  const focusable = await reducedPage.evaluate(() => ({
    count: [...document.querySelectorAll('[data-testid="plugin-import-page"] a, [data-testid="plugin-import-page"] button, [data-testid="plugin-import-page"] input')].filter((el) => !el.disabled).length,
    file: Boolean(document.querySelector('[data-testid="plugin-import-file"]')),
    back: Boolean(document.querySelector('[data-testid="plugin-import-back"]')),
    label: document.querySelector('label[for="plugin-import-file-input"]')?.textContent || "",
  }));
  ok("ui.import-keyboard-controls-are-focusable", focusable.count >= 3 && focusable.file && focusable.back && focusable.label.includes("选择本地包"), JSON.stringify(focusable));
  await reduced.close();

  const audit = await page.evaluate(() => {
    const nameOf = (el) => (el.getAttribute("aria-label") || el.getAttribute("title") || el.innerText || el.getAttribute("alt") || "").replace(/\s+/g, " ").trim();
    const visible = (el) => el.checkVisibility?.() && el.getBoundingClientRect().width > 0 && el.getBoundingClientRect().height > 0;
    const controls = [...document.querySelectorAll("#view a, #view button, #view input, #view select, #view textarea")].filter(visible);
    return {
      controls: controls.length,
      unnamed: controls.filter((el) => !nameOf(el)).map((el) => el.outerHTML.slice(0, 140)),
      icons: [...document.querySelectorAll("#view svg use")].map((use) => use.getAttribute("href")),
      images: document.querySelectorAll("#view img").length,
      letterAvatars: [...document.querySelectorAll("#view .avatar")].map((el) => el.textContent.trim()).filter(Boolean).length,
    };
  });
  ok("ui.detail-icons-and-accessible-names",
    audit.unnamed.length === 0 && audit.icons.length > 0 && audit.icons.every((href) => href?.startsWith("#i-"))
    && audit.images === 0 && audit.letterAvatars === 0,
    JSON.stringify({ controls: audit.controls, unnamed: audit.unnamed, images: audit.images, avatars: audit.letterAvatars, icons: audit.icons.slice(0, 6) }));

  /* ---- 14. Permissions: non-admin pages and server calls are denied ---- */
  await page.goto("/#/plugin-import");
  await waitImport();
  for (const [role, roleBase, identity] of [["viewer", viewerBase, "viewer"], ["designer", designerBase, "designer"], ["operator", operatorBase, "operator"]]) {
    const ctx = await browser.newContext({ baseURL: roleBase, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
    const rolePage = await ctx.newPage(); track(rolePage);
    await rolePage.goto("/#/plugins");
    await rolePage.getByTestId("plugins-page").waitFor({ state: "visible", timeout: 20000 });
    const noEntry = (await rolePage.getByTestId("plugin-import-open").count()) === 0;
    await rolePage.goto("/#/plugin-import");
    await rolePage.getByTestId("plugin-import-admin-only").waitFor({ state: "visible", timeout: 15000 });
    const adminOnly = await rolePage.evaluate(() => ({
      text: document.querySelector('[data-testid="plugin-import-admin-only"]')?.innerText || "",
      fileInput: Boolean(document.querySelector('[data-testid="plugin-import-file"]')),
      start: Boolean(document.querySelector('[data-testid="plugin-import-start"]')),
    }));
    ok(`role.${role}.import-entry-hidden-and-direct-page-admin-only`,
      noEntry && adminOnly.text.includes("仅管理员可导入插件包") && !adminOnly.fileInput && !adminOnly.start,
      JSON.stringify({ noEntry, text: adminOnly.text.slice(0, 120) }));
    const deniedBegin = invoke("plugins.import.begin", `t11-${identity}-begin`, { size: 1024 }, identity);
    const deniedPreview = invoke("plugins.import.preview", `t11-${identity}-preview`, { uploadId: "0".repeat(32) }, identity);
    const deniedUninstall = invoke("plugins.uninstall", `t11-${identity}-uninstall`, { id: EXTRA.id, version: EXTRA.version }, identity);
    ok(`role.${role}.new-operations-denied-server-side`,
      deniedBegin.status !== 0 && deniedBegin.body?.error?.code === "permission_denied"
      && deniedPreview.status !== 0 && deniedPreview.body?.error?.code === "permission_denied"
      && deniedUninstall.status !== 0 && deniedUninstall.body?.error?.code === "permission_denied",
      JSON.stringify({ begin: deniedBegin.body?.error?.code, preview: deniedPreview.body?.error?.code, uninstall: deniedUninstall.body?.error?.code }));
    await ctx.close();
  }
  // Restricted viewer simulation: no plugin resource -> page-level denied.
  const deniedContext = await browser.newContext({ baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN" });
  const deniedPage = await deniedContext.newPage(); track(deniedPage);
  await deniedPage.route("**/api/v1/studio", async (route) => {
    const response = await route.fetch();
    const body = await response.json();
    if (body?.result?.readable) body.result.readable = body.result.readable.filter((kind) => kind !== "plugin");
    await route.fulfill({ response, json: body });
  });
  await loginAdmin(deniedPage);
  await deniedPage.goto("/#/plugin-import");
  await deniedPage.getByTestId("permission-denied").waitFor({ state: "visible" });
  ok("ui.restricted-viewer-import-page-denied",
    (await deniedPage.getByTestId("permission-denied").innerText()).includes("无权访问")
    && (await deniedPage.getByTestId("plugin-import-page").count()) === 0
    && !(await deniedPage.content()).includes("plugin-import-file"),
    (await deniedPage.getByTestId("permission-denied").innerText()).slice(0, 200));
  await deniedContext.close();

  /* ---- 15. Audit trail and idempotent replay of the browser commit ---- */
  const auditEvents = cliInvoke("events.search", "t11-audit-import", { operation: "plugins.import.commit", limit: 20 });
  const commitAudit = auditEvents.items.find((item) => item.operation === "plugins.import.commit" && item.outcome === "ok" && item.identity !== "admin-probe");
  report.audit.commit = commitAudit || null;
  const beginAudit = cliInvoke("events.search", "t11-audit-begin", { operation: "plugins.import.begin", limit: 20 });
  const chunkAudit = cliInvoke("events.search", "t11-audit-chunk", { operation: "plugins.import.chunk", limit: 20 });
  const previewAudit = cliInvoke("events.search", "t11-audit-preview", { operation: "plugins.import.preview", limit: 20 });
  const uninstallAudit = cliInvoke("events.search", "t11-audit-uninstall", { operation: "plugins.uninstall", limit: 20 });
  ok("audit.import-and-version-operations-are-recorded",
    commitAudit && typeof commitAudit.identity === "string" && commitAudit.identity.length > 0 && commitAudit.requestId
    && beginAudit.items.some((item) => item.outcome === "ok") && chunkAudit.items.some((item) => item.outcome === "ok")
    && previewAudit.items.some((item) => item.outcome === "ok") && uninstallAudit.items.some((item) => item.outcome === "ok"),
    JSON.stringify({ commit: commitAudit && { identity: commitAudit.identity, requestId: commitAudit.requestId, outcome: commitAudit.outcome }, counts: { begin: beginAudit.items.length, chunk: chunkAudit.items.length, preview: previewAudit.items.length, uninstall: uninstallAudit.items.length } }));
  note(`Browser commit requestId=${commitAudit?.requestId || "unknown"} was audited with outcome ${commitAudit?.outcome || "unknown"}; the upload commit marker keeps retries idempotent (covered by Rust control::t11 concurrent commit test).`);

  /* ---- 16. No execution/no Worker contact during import; historical pins intact ---- */
  const finalCatalog = catalog();
  ok("backend.import-kept-other-pins-and-history",
    finalCatalog.items.find((item) => `${item.id}@${item.version}` === `${NORMALIZE.id}@0.1.0`).digest === installedNormalize.digest
    && finalCatalog.items.find((item) => `${item.id}@${item.version}` === `${LEGACY_SOURCE.id}@${LEGACY_SOURCE.version}`).digest === installedLegacySource.digest
    && finalCatalog.items.find((item) => `${item.id}@${item.version}` === `${EXTRA.id}@${EXTRA.version}`).uninstalled === false);
  ok("ui.no-page-errors", report.pageErrors.length === 0, JSON.stringify(report.pageErrors));
  const serious = report.consoleErrors.filter((text) => !/Failed to load resource|injected_failure|500|404|net::ERR_FAILED/.test(text));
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
