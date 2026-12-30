// T06 local browser acceptance: reusable data connections, controlled
// credential references, real Worker probes, first-use onboarding, optimistic
// concurrency, rotation (with failure retention), references, in-use deletion
// guard, role gates, skeleton/theme/desktop matrix and secret non-echo.
//
// Isolated 1 Coordinator + 2 Workers (worker-a granted the T05 native source/
// sink fixtures, worker-b without plugin policy), disposable pgserver/S3
// shared storage so the created sync task can be tested by a real Worker, and
// the real AES-256-GCM management vault. Test fixture secrets are throwaway.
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
const evidenceDir = path.resolve(repoRoot, process.env.T06_EVIDENCE_DIR || "docs/v02/design/screenshots/t06");
const extraDir = path.resolve(repoRoot, process.env.T06_EXTRA_DIR || "target/t06-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const SOURCE = "org.flowra.test.t05-source";
const SINK = "org.flowra.test.t05-sink";
const ORPHAN = "org.flowra.test.t06-orphan";
const SECRET_OLD = "t06-e2e-old-secret-4c1f9a";
const SECRET_NEW = "t06-e2e-new-secret-b7d2e8";
const SECRET_OTHER = "t06-e2e-other-secret-91a3c0";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T06 connections lifecycle, first-use onboarding, controlled credential refs, real Worker probes, rotation, references, permissions and desktop evidence",
  scope: "isolated local 1 Coordinator + 2 Workers + test-only T05 native source/sink + local pgserver/S3 + Chromium; local evidence only, not production readiness",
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
function escapeRegExp(text) { return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"); }

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t06-"));
const procs = [];
let services = null, browser = null, page = null, viewerPage = null, designerPage = null, operatorPage = null, reducedPage = null;
let base, viewerBase, designerBase, operatorBase, coordinatorConfig, cluster, stateDir, vault, vaultKey;
let adminPassword, sourceId, sinkId, orphanId, excludedId, taskSyncId;
const expectExpectedConsole = (text) => /Failed to load resource: the server responded with a status of (400|401|403|404|409|500|503)|net::ERR_FAILED|ERR_ABORTED|injected_failure/.test(text);

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* 1. Build the test-only native fixtures and disposable shared services. */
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

  /* 2. Disposable cluster with shared storage, management vault, identities. */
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
  for (const id of ["designer", "operator"]) {
    fs.writeFileSync(path.join(cluster, `${id}.token`), randomBytes(32).toString("hex"), { mode: 0o600 });
    coord.management.identities[id] = { role: id, tokenFile: `${id}.token` };
  }
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coord, null, 2));
  vault = path.join(cluster, "vault.json"); vaultKey = path.join(cluster, "master.key");
  for (const args of [["vault-keygen", vaultKey], ["vault-init", vault, "--key-file", vaultKey]]) {
    const result = runRaw(bin("flowra"), ["security", ...args]);
    assert.equal(result.status, 0, `security ${args[0]} failed: ${result.stderr}`);
  }
  for (const [name, value] of [["metadata-password", "t06-disposable-pg"], ["objects-access", svc.accessKey], ["objects-secret", svc.secretKey]]) {
    const result = runRaw(bin("flowra"), ["security", "vault-set", vault, "--key-file", vaultKey, "--name", name], `${value}\n`);
    assert.equal(result.status, 0, `vault-set ${name} failed: ${result.stderr}`);
  }

  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started", 20000);

  // Install source/sink plus an un-granted copy used for the "no eligible
  // Worker" recovery path (installed but not registered/authorized anywhere).
  const pluginDirs = {};
  for (const side of ["source", "sink"]) {
    const dir = path.join(tmp, `plugin-${side}`);
    fs.mkdirSync(dir, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, side, file), path.join(dir, file));
    fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-${side}${suffix}`), path.join(dir, "plugin.bin"));
    pluginDirs[side] = dir;
  }
  const orphanDir = path.join(tmp, "plugin-orphan");
  fs.mkdirSync(orphanDir, { recursive: true });
  const orphanManifest = fs.readFileSync(path.join(fixtureDir, "source", "plugin.toml"), "utf8")
    .replace(`id = "${SOURCE}"`, `id = "${ORPHAN}"`).replace('name = "T05 测试源（仅隔离测试）"', 'name = "T06 未授权来源（仅隔离测试）"');
  fs.writeFileSync(path.join(orphanDir, "plugin.toml"), orphanManifest);
  fs.copyFileSync(path.join(fixtureDir, "source", "schema.json"), path.join(orphanDir, "schema.json"));
  fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-source${suffix}`), path.join(orphanDir, "plugin.bin"));
  // Make the orphan manifest id replacement deterministic even on CRLF checkouts.
  if (!fs.readFileSync(path.join(orphanDir, "plugin.toml"), "utf8").includes(`id = "${ORPHAN}"`)) {
    throw new Error("orphan manifest id replacement failed");
  }
  const installed = {};
  for (const [key, dir] of [["source", pluginDirs.source], ["sink", pluginDirs.sink], ["orphan", orphanDir]]) {
    const result = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t06-install-${key}`, "--json"], { path: dir });
    assert.ok(result.body?.ok, `${key} plugin install failed: ${JSON.stringify(result.body)}`);
    installed[key] = result.body.result.plugin;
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
    cfg.storage = coord.storage;
    if (id === "worker-a") cfg.control.native_policy = "policy.json";
    fs.writeFileSync(configPath, JSON.stringify(cfg, null, 2));
  }

  /* 3. Studios: admin password login, viewer/designer/operator dev identities. */
  adminPassword = randomBytes(18).toString("base64url");
  const accountsFile = path.join(tmp, "accounts.json");
  fs.writeFileSync(accountsFile, JSON.stringify({ accounts: { admin: { password: hashPassword(adminPassword) } } }), { mode: 0o600 });
  for (const [name, extra] of [["admin", ["--auth-file", accountsFile]], ["viewer", ["--identity", "viewer"]], ["designer", ["--identity", "designer"]], ["operator", ["--identity", "operator"]]]) {
    const studio = new Proc(`${name}-studio`, bin("flowra-studio"), ["--development", "--config", coordinatorConfig, "--listen", "127.0.0.1:0", ...extra], cluster);
    procs.push(studio);
    const event = await studio.waitFor((item) => item.event === "studio_started", `${name} studio started`, 20000);
    if (name === "admin") base = event.address; else if (name === "viewer") viewerBase = event.address; else if (name === "designer") designerBase = event.address; else operatorBase = event.address;
  }
  report.environment.base = base.replace(/:\d+$/, ":<临时回环端口>");

  /* 4. Browser contexts and helpers. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const makePage = async (url, options = {}) => {
    const context = await browser.newContext({ baseURL: url, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference", ...options });
    const target = await context.newPage(); target.setDefaultTimeout(15000);
    target.on("pageerror", (error) => { report.pageErrors.push(error.message); });
    target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
    target.on("request", (request) => {
      if (request.method() === "GET" || !request.url().includes("/api/v1/connections")) return;
      let body = null;
      try { body = JSON.parse(request.postData() || "null"); } catch { body = null; }
      const scrub = (value) => {
        if (Array.isArray(value)) return value.map(scrub);
        if (!value || typeof value !== "object") return value;
        for (const key of Object.keys(value)) {
          if (["secret", "confirm", "token"].includes(key)) value[key] = "<redacted>";
          else if (key === "requestId") value[key] = "<request-id>";
          else scrub(value[key]);
        }
        return value;
      };
      (report.connectionRequests ||= []).push({
        method: request.method(), url: request.url().replace(/\?.*$/, ""), body: scrub(body),
      });
    });
    target.on("response", async (response) => {
      if (response.request().method() !== "POST" || !/\/api\/v1\/connections\/[^/]+\/(delete|rotate)$/.test(response.url())) return;
      let body = null;
      try { body = await response.json(); } catch { body = null; }
      if (body?.result?.confirmation?.token) body.result.confirmation.token = "<redacted>";
      (report.actionResponses ||= []).push({ url: response.url().replace(/\?.*$/, ""), status: response.status(), body });
    });
    return target;
  };
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false } = {}) => {
    const file = path.join(dir, name);
    await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(80);
    await target.screenshot({ path: file, fullPage, animations: "disabled" });
    const rel = path.relative(repoRoot, file).replaceAll("\\", "/");
    if (dir === evidenceDir) report.screenshots.push(rel); else report.extraScreenshots.push(rel);
    return rel;
  };
  const setMode = async (target, mode) => {
    const current = await target.evaluate(() => document.documentElement.dataset.mode);
    if (current === mode) return;
    await target.locator("#mode-toggle").click();
    await target.locator(`html[data-mode=${mode}]`).waitFor();
  };
  const connectionDetail = (id, identity = null) => {
    const args = ["--config", coordinatorConfig];
    if (identity) args.push("--identity", identity);
    args.push("resources", "get", "connection", id, "--json");
    return runFlowra(args).body;
  };
  const vaultExport = (name, dest, expectOk = true) => {
    const result = runRaw(bin("flowra"), ["security", "vault-export", vault, "--key-file", vaultKey, "--name", name, "--output", dest]);
    if (expectOk) assert.equal(result.status, 0, `vault-export failed: ${result.stderr || result.stdout}`);
    return result;
  };
  const backButton = (testId) => page.getByTestId(testId);

  page = await makePage(base);
  await page.goto("/");
  await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
  await page.getByLabel("账号", { exact: true }).fill("admin");
  await page.getByLabel("密码", { exact: true }).fill(adminPassword);
  await page.getByRole("button", { name: "登录", exact: true }).click();
  await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
  await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });

  /* 5. First use with no Workers: empty state must give executable recovery. */
  await page.locator('[data-nav="connections"]').click();
  await page.getByTestId("connections-empty").waitFor({ state: "visible" });
  const emptyNoWorkers = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="connections-empty"]')?.innerText || "",
    noWorkers: Boolean(document.querySelector('[data-testid="connections-no-workers"]')),
    nodesLink: document.querySelector('[data-testid="connections-check-nodes"]')?.getAttribute("href"),
    onboarding: document.querySelectorAll('[data-testid="connections-onboarding"] li').length,
    createHref: document.querySelector('[data-testid="connection-new-empty"]')?.getAttribute("href"),
    createDisabled: document.querySelector('[data-testid="connection-new"]')?.getAttribute("aria-disabled"),
  }));
  ok("ui.empty-no-workers-executable-recovery",
    emptyNoWorkers.noWorkers && emptyNoWorkers.nodesLink === "#/nodes" && emptyNoWorkers.onboarding === 3
    && emptyNoWorkers.createHref === "#/connection?new=1" && emptyNoWorkers.createDisabled === "false"
    && emptyNoWorkers.text.includes("创建首个连接") && emptyNoWorkers.text.includes("真实 Worker") && emptyNoWorkers.text.includes("检查集群节点"),
    JSON.stringify(emptyNoWorkers));
  await shot("01-connections-empty-no-workers-light-1440.png");

  /* 6. Start Workers, refresh node directory + empty state. */
  const workerA = new Proc("worker-a", bin("flowra-worker"), ["--config", path.join(cluster, "worker-a.json"), "--console"], cluster);
  const workerB = new Proc("worker-b", bin("flowra-worker"), ["--config", path.join(cluster, "worker-b.json"), "--console"], cluster);
  procs.push(workerA, workerB);
  await workerA.waitFor((event) => event.event === "started", "worker-a started");
  await workerB.waitFor((event) => event.event === "started", "worker-b started");
  await waitFor(() => {
    const nodes = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]).body?.result?.items || [];
    return nodes.length === 2 && nodes.some((node) => node.id === "worker-a" && node.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${SOURCE}@0.1.0`) && node.resources?.plugins?.some((plugin) => `${plugin.id}@${plugin.version}` === `${SINK}@0.1.0`));
  }, "worker-a registered with source/sink plugins", 30000, 150);
  await page.getByTestId("connections-refresh").click();
  await page.getByTestId("connections-ready-workers").waitFor({ state: "visible", timeout: 15000 });
  const readyText = await page.getByTestId("connections-ready-workers").innerText();
  ok("ui.empty-ready-worker-recovery", readyText.includes("worker-a") && readyText.includes("1 台 Worker"), readyText);
  note("worker-b registered without a native plugin policy and is therefore not eligible; no eligible Worker id is fabricated.");

  /* 7. Create the vault-backed source connection through the wizard. */
  await page.getByTestId("connection-new-empty").click();
  await page.getByTestId("connection-form").waitFor({ state: "visible" });
  await page.getByTestId("connection-plugin").selectOption(`${SOURCE}@0.1.0`);
  await page.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await page.getByTestId("connection-name").fill("T06 订单源（受控密钥）");
  await page.getByTestId("connection-credential-vault").check();
  await page.getByTestId("connection-credential-secret").waitFor({ state: "visible" });
  await page.getByTestId("connection-credential-secret").fill(SECRET_OLD);
  const configBefore = await page.evaluate(() => ({
    rows: document.querySelector('[data-testid="connection-config-rows"]')?.value,
    prefix: document.querySelector('[data-testid="connection-config-prefix"]')?.value,
    taskHidden: Boolean(document.querySelector('[data-testid="connection-config-table"]')),
    tableNote: document.querySelector('[data-testid="connection-task-params-note"]')?.textContent || "",
  }));
  ok("ui.form-distinguishes-connection-config-and-task-params",
    configBefore.rows === "4" && configBefore.prefix === "row" && configBefore.taskHidden === false
    && configBefore.tableNote.includes("任务参数不存入连接") && configBefore.tableNote.includes("表名"),
    JSON.stringify(configBefore));
  await shot("04-connection-new-light-1440.png", { fullPage: true });
  await page.getByTestId("connection-save-test").click();
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 25000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-worker"]')?.textContent === "worker-a", null, { timeout: 15000 });
  sourceId = new URL(page.url()).hash.match(/id=([^&]+)/)?.[1];
  assert.ok(sourceId, `connection id missing from ${page.url()}`);
  const sourceAfterCreate = connectionDetail(sourceId);
  const createdSource = sourceAfterCreate.result.resource;
  const testedAt = createdSource.lastTest?.testedAtMs;
  ok("ui.source-vault-test-real-worker-and-time",
    createdSource.credential.mode === "vault" && createdSource.credential.ref === `connection.${sourceId}`
    && createdSource.credential.version === 1 && createdSource.lastTest?.state === "ok"
    && createdSource.lastTest?.workerId === "worker-a" && typeof testedAt === "number" && testedAt > 0
    && createdSource.lastTest?.operation === "discover",
    JSON.stringify({ credential: createdSource.credential, lastTest: createdSource.lastTest }));
  ok("ui.source-save-no-secret-echo",
    !(await page.locator("body").innerText()).includes(SECRET_OLD)
    && (await page.getByTestId("connection-credential-secret").inputValue()) === ""
    && Boolean(await page.getByTestId("connection-vault-existing").count()),
    "secret must not be echoed in DOM or refilled");
  await page.getByTestId("connection-view").waitFor({ state: "visible" });
  await shot("05-connection-test-passed-light-1440.png", { fullPage: true });
  const sourceVaultExport = path.join(tmp, "source-vault-export.secret");
  vaultExport(`connection.${sourceId}`, sourceVaultExport);
  const clusterPlaintext = fs.readdirSync(cluster).filter((name) => fs.statSync(path.join(cluster, name)).isFile())
    .filter((name) => fs.readFileSync(path.join(cluster, name)).toString("latin1").includes(SECRET_OLD));
  ok("backend.vault-stores-secret-ciphertext-outside-record",
    fs.readFileSync(sourceVaultExport, "utf8").trim() === SECRET_OLD
    && clusterPlaintext.length === 0
    && !fs.readFileSync(vault, "utf8").includes(SECRET_OLD),
    "vault entry decrypts to the secret while SQLite/vault JSON contain no plaintext");

  /* 8. Reopen keeps non-sensitive fields and never refills the secret. */
  await page.reload();
  await page.getByTestId("connection-view").waitFor({ state: "visible" });
  await page.getByTestId("connection-test-result").waitFor({ state: "visible" });
  const reopened = await page.evaluate(() => ({
    name: document.querySelector('[data-testid="connection-name"]')?.value,
    plugin: document.querySelector('[data-testid="connection-plugin"]')?.value,
    rows: document.querySelector('[data-testid="connection-config-rows"]')?.value,
    secret: document.querySelector('[data-testid="connection-credential-secret"]')?.value,
    vaultExisting: Boolean(document.querySelector('[data-testid="connection-vault-existing"]')),
    worker: document.querySelector('[data-testid="connection-test-worker"]')?.textContent,
    time: document.querySelector('[data-testid="connection-test-time"]')?.textContent,
    credentialMode: document.querySelector('[data-testid="connection-credential-vault"]')?.checked,
  }));
  ok("ui.reopen-keeps-nonsensitive-fields-and-hides-secret",
    reopened.name === "T06 订单源（受控密钥）" && reopened.plugin === `${SOURCE}@0.1.0` && reopened.rows === "4"
    && reopened.secret === "" && reopened.vaultExisting && reopened.worker === "worker-a"
    && reopened.time.includes("20") && reopened.credentialMode === true,
    JSON.stringify(reopened));

  /* 9. Create the sink connection using a Worker-private alias reference. */
  await page.locator('[data-nav="connections"]').click();
  await page.getByTestId("connection-new").click();
  await page.getByTestId("connection-form").waitFor({ state: "visible" });
  await page.getByTestId("connection-side").selectOption("sink");
  await page.waitForFunction((expected) => document.querySelector('[data-testid="connection-plugin"]')?.value === expected, `${SINK}@0.1.0`, { timeout: 15000 });
  await page.getByTestId("connection-plugin").selectOption(`${SINK}@0.1.0`);
  await page.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await page.getByTestId("connection-name").fill("T06 订单目标（Worker 别名）");
  await page.getByTestId("connection-credential-worker-alias").check();
  await page.getByTestId("connection-credential-alias").fill("orders.t06.write");
  await page.getByTestId("connection-save-test").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });
  sinkId = new URL(page.url()).hash.match(/id=([^&]+)/)?.[1];
  assert.ok(sinkId);
  const createdSink = connectionDetail(sinkId).result.resource;
  ok("ui.sink-worker-alias-test-real-worker",
    createdSink.credential.mode === "worker-alias" && createdSink.credential.ref === "orders.t06.write"
    && createdSink.lastTest?.state === "ok" && createdSink.lastTest?.workerId === "worker-a"
    && createdSink.lastTest?.operation === "test" && !JSON.stringify(createdSink).includes(SECRET_OLD),
    JSON.stringify({ credential: createdSink.credential, lastTest: createdSink.lastTest }));

  /* 10. Test failure: certificate rejection focuses the field, keeps input. */
  await page.locator('[data-nav="connections"]').click();
  await page.getByTestId("connection-new").click();
  await page.getByTestId("connection-plugin").selectOption(`${SOURCE}@0.1.0`);
  await page.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await page.getByTestId("connection-name").fill("T06 证书失败（隔离夹具）");
  await page.getByTestId("connection-config-fail_test").fill("tls_certificate_rejected");
  await page.getByTestId("connection-save-test").click();
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 25000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.getAttribute("data-error-code") === "tls_certificate_rejected" || document.querySelector('[data-testid="connection-test-error"]')?.getAttribute("data-error-code") === "tls_certificate_rejected", null, { timeout: 25000 });
  await sleep(250);
  const failureState = await page.evaluate(() => ({
    errorCode: document.querySelector('[data-testid="connection-test-result"]')?.getAttribute("data-error-code") || document.querySelector('[data-testid="connection-test-error"]')?.getAttribute("data-error-code"),
    object: document.querySelector('[data-testid="connection-test-error-object"]')?.textContent,
    impact: document.querySelector('[data-testid="connection-test-error-impact"]')?.textContent,
    next: document.querySelector('[data-testid="connection-test-error-next"]')?.textContent,
    activeTestId: document.activeElement?.dataset?.testid,
    invalid: document.querySelector('[data-testid="connection-config-fail_test"]')?.getAttribute("aria-invalid"),
    name: document.querySelector('[data-testid="connection-name"]')?.value,
    failTest: document.querySelector('[data-testid="connection-config-fail_test"]')?.value,
    worker: document.querySelector('[data-testid="connection-test-worker"]')?.textContent,
  }));
  ok("ui.test-failure-structured-focus-and-input-retained",
    failureState.errorCode === "tls_certificate_rejected"
    && failureState.object?.includes("真实 Worker 测试") && failureState.object?.includes("worker-a")
    && failureState.impact?.includes("未建立受信任连接")
    && failureState.next?.includes("证书") && failureState.activeTestId === "connection-config-fail_test"
    && failureState.invalid === "true" && failureState.name === "T06 证书失败（隔离夹具）"
    && failureState.failTest === "tls_certificate_rejected" && failureState.worker === "worker-a",
    JSON.stringify(failureState));
  await shot("06-connection-test-failed-focused-light-1440.png", { fullPage: true });
  // Fix the field, save, retest -> ok. Non-sensitive input is preserved.
  await page.getByTestId("connection-config-fail_test").fill("");
  await page.getByTestId("connection-save").click();
  await page.getByTestId("connection-saved").waitFor({ state: "visible", timeout: 15000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-save"]')?.disabled === true, null, { timeout: 15000 });
  await page.getByTestId("connection-test").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });
  const fixed = connectionDetail(new URL(page.url()).hash.match(/id=([^&]+)/)?.[1] || "").result.resource;
  ok("ui.test-failure-fix-retest-succeeds",
    fixed.lastTest?.state === "ok" && fixed.config?.fail_test === "" && fixed.lastTest?.workerId === "worker-a",
    JSON.stringify({ lastTest: fixed.lastTest, fail_test: fixed.config?.fail_test }));

  /* 11. Sensitive config values are rejected and not persisted; focus field. */
  const certId = fixed.id;
  await page.getByTestId("connection-config-prefix").fill("postgres://user:pw@db.internal/app");
  await page.getByTestId("connection-save").click();
  await page.getByTestId("connection-form-error").waitFor({ state: "visible", timeout: 15000 });
  await sleep(200);
  const sensitiveState = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="connection-form-error"]')?.getAttribute("data-error-code"),
    activeTestId: document.activeElement?.dataset?.testid,
    invalid: document.querySelector('[data-testid="connection-config-prefix"]')?.getAttribute("aria-invalid"),
    value: document.querySelector('[data-testid="connection-config-prefix"]')?.value,
    text: document.querySelector('[data-testid="connection-config-prefix-error"]')?.textContent || "",
  }));
  const afterSensitive = connectionDetail(certId).result.resource;
  ok("ui.sensitive-value-rejected-focus-and-not-saved",
    sensitiveState.code === "sensitive_value_rejected" && sensitiveState.activeTestId === "connection-config-prefix"
    && sensitiveState.invalid === "true" && sensitiveState.value === "postgres://user:pw@db.internal/app"
    && sensitiveState.text.includes("sensitive_value_rejected")
    && afterSensitive.config?.prefix === "row",
    JSON.stringify({ sensitiveState, storedPrefix: afterSensitive.config?.prefix }));
  await page.getByTestId("connection-config-prefix").fill("row");
  await page.getByTestId("connection-save").click();
  await page.getByTestId("connection-saved").waitFor({ state: "visible", timeout: 15000 });
  await page.waitForFunction(() => !document.querySelector('[data-testid="connection-form-error"]') && document.querySelector('[data-testid="connection-save"]')?.disabled === true, null, { timeout: 15000 });
  note("Sensitive config rejection is verified in the browser against the real management API; secret values themselves go only through vault/worker-alias.");

  /* 12. Optimistic concurrency: stale editor is rejected and keeps its input. */
  await page.goto(`/#/connection?id=${sourceId}`);
  await page.getByTestId("connection-view").waitFor({ state: "visible" });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-title"]')?.textContent === "T06 订单源（受控密钥）", null, { timeout: 15000 });
  const beforeConflict = connectionDetail(sourceId).result.resource;
  const cliUpdate = runFlowra(["--config", coordinatorConfig, "invoke", "connections.save", "--request-id", "t06-e2e-cli-update", "--json"], {
    id: sourceId, name: "T06 订单源（另一会话已更新）", config: { rows: 6, prefix: "row", behavior: "normal", fail_test: "" }, expectedRevision: beforeConflict.revision,
  });
  assert.ok(cliUpdate.body?.ok, `concurrent CLI update failed: ${JSON.stringify(cliUpdate.body)}`);
  await page.getByTestId("connection-name").fill("T06 订单源（页面旧修订）");
  await page.getByTestId("connection-save").click();
  await page.getByTestId("connection-form-error").waitFor({ state: "visible", timeout: 15000 });
  await sleep(200);
  const conflictState = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="connection-form-error"]')?.getAttribute("data-error-code"),
    activeTestId: document.activeElement?.dataset?.testid,
    name: document.querySelector('[data-testid="connection-name"]')?.value,
    reload: Boolean(document.querySelector('[data-testid="connection-reload"]')),
  }));
  const afterConflict = connectionDetail(sourceId).result.resource;
  ok("ui.concurrent-edit-conflict-preserves-input-and-server",
    conflictState.code === "connection_revision_conflict" && conflictState.name === "T06 订单源（页面旧修订）"
    && conflictState.reload === true && afterConflict.name === "T06 订单源（另一会话已更新）"
    && afterConflict.revision === beforeConflict.revision + 1 && afterConflict.config?.rows === 6,
    JSON.stringify({ conflictState, stored: { name: afterConflict.name, revision: afterConflict.revision, rows: afterConflict.config?.rows } }));
  await page.getByTestId("connection-reload").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-title"]')?.textContent === "T06 订单源（另一会话已更新）", null, { timeout: 15000 });
  ok("ui.concurrent-conflict-reload-adopts-latest", (await page.getByTestId("connection-name").inputValue()) === "T06 订单源（另一会话已更新）");

  /* 13. Rotation: modal keyboard/focus, stale revision retains old secret, then success. */
  await page.getByTestId("connection-rotate").click();
  await page.getByTestId("connection-rotate-dialog").waitFor({ state: "visible" });
  const dialogFocus = await page.evaluate(() => Boolean(document.querySelector("dialog[open]")?.contains(document.activeElement)));
  await page.keyboard.press("Escape");
  await page.getByTestId("connection-rotate-dialog").waitFor({ state: "detached" });
  const focusReturn = await page.evaluate(() => document.activeElement?.dataset?.testid);
  ok("ui.rotate-dialog-keyboard-and-focus-return", dialogFocus && focusReturn === "connection-rotate", JSON.stringify({ dialogFocus, focusReturn }));
  const preRotate = connectionDetail(sourceId).result.resource;
  const preRotateExport = path.join(tmp, "pre-rotate.secret"); vaultExport(`connection.${sourceId}`, preRotateExport);
  // Bump the revision after the page loaded to force a stale preview failure.
  const bump = runFlowra(["--config", coordinatorConfig, "invoke", "connections.save", "--request-id", "t06-e2e-cli-bump", "--json"], {
    id: sourceId, name: "T06 订单源（另一会话已更新）", config: { rows: 6, prefix: "row", behavior: "normal", fail_test: "" }, expectedRevision: preRotate.revision,
  });
  assert.ok(bump.body?.ok, JSON.stringify(bump.body));
  await page.getByTestId("connection-rotate").click();
  await page.getByTestId("connection-rotate-dialog").waitFor({ state: "visible" });
  await page.getByTestId("connection-rotate-secret").fill(SECRET_NEW);
  await page.getByTestId("connection-rotate-preview").click();
  await page.getByTestId("connection-action-error").waitFor({ state: "visible", timeout: 15000 });
  await sleep(200);
  const rotateFailure = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="connection-action-error"]')?.getAttribute("data-error-code"),
    text: document.querySelector('[data-testid="connection-action-error"]')?.innerText || "",
  }));
  const failedExport = path.join(tmp, "after-failed-rotate.secret"); vaultExport(`connection.${sourceId}`, failedExport);
  const afterFailedRotate = connectionDetail(sourceId).result.resource;
  ok("ui.rotate-conflict-preserves-old-secret-and-revision",
    rotateFailure.code === "connection_revision_conflict" && rotateFailure.text.includes("未覆盖") === false
    && fs.readFileSync(failedExport, "utf8").trim() === SECRET_OLD
    && afterFailedRotate.revision === preRotate.revision + 1
    && afterFailedRotate.credential.version === 1
    && !(await page.locator("body").innerText()).includes(SECRET_OLD) && !(await page.locator("body").innerText()).includes(SECRET_NEW),
    JSON.stringify({ rotateFailure, revision: afterFailedRotate.revision, credential: afterFailedRotate.credential }));
  await page.getByTestId("connection-reload").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-form-error"]') == null && !document.querySelector('[data-testid="connection-action-error"]'), null, { timeout: 15000 });
  // Successful rotation with a fresh revision.
  await page.getByTestId("connection-rotate").click();
  await page.getByTestId("connection-rotate-dialog").waitFor({ state: "visible" });
  await page.getByTestId("connection-rotate-secret").fill(SECRET_NEW);
  await page.getByTestId("connection-rotate-preview").click();
  await page.getByTestId("connection-rotate-confirm").waitFor({ state: "visible", timeout: 15000 });
  const confirmDialogText = await page.getByTestId("connection-rotate-confirm").innerText();
  ok("ui.rotate-confirm-shows-effect-without-secrets",
    confirmDialogText.includes("确认轮换密钥") && !confirmDialogText.includes(SECRET_OLD) && !confirmDialogText.includes(SECRET_NEW)
    && confirmDialogText.includes("旧密钥立即失效"),
    confirmDialogText.slice(0, 400));
  await shot("rotate-confirm-dark-1440.png", { target: page, dir: extraDir });
  await page.getByTestId("connection-rotate-confirm-ok").click();
  await page.getByTestId("connection-rotated").waitFor({ state: "visible", timeout: 15000 });
  const rotated = connectionDetail(sourceId).result.resource;
  const rotatedExport = path.join(tmp, "after-rotate.secret"); vaultExport(`connection.${sourceId}`, rotatedExport);
  ok("ui.rotate-success-version-no-echo-and-old-invalid",
    rotated.revision === preRotate.revision + 2 && rotated.credential.version === 2
    && rotated.lastTest == null && fs.readFileSync(rotatedExport, "utf8").trim() === SECRET_NEW
    && !(await page.locator("body").innerText()).includes(SECRET_OLD) && !(await page.locator("body").innerText()).includes(SECRET_NEW),
    JSON.stringify({ revision: rotated.revision, credential: rotated.credential, lastTest: rotated.lastTest }));
  await page.getByTestId("connection-test-empty").waitFor({ state: "visible" });
  // Retest after rotation so the connection carries a fresh real Worker proof.
  await page.getByTestId("connection-test").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });

  /* 14. Create the first sync task from the connection and reuse both refs. */
  await page.getByTestId("connection-create-task").click();
  await page.getByTestId("sync-wizard").waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="sync-source-connection"]')?.value !== "", null, { timeout: 15000 });
  taskSyncId = new URL(page.url()).hash.match(/syncId=([^&]+)/)?.[1];
  assert.ok(taskSyncId, `sync id missing from ${page.url()}`);
  const wizardInitial = await page.evaluate(() => ({
    sourceConn: document.querySelector('[data-testid="sync-source-connection"]')?.value,
    sourcePlugin: document.querySelector('[data-testid="sync-source-plugin"]')?.value,
    sourceProof: document.querySelector('[data-testid="sync-source-connection-proof"]')?.textContent || "",
    targetConn: document.querySelector('[data-testid="sync-target-connection"]')?.value,
  }));
  ok("ui.create-task-preselects-source-connection-and-proof",
    wizardInitial.sourceConn === sourceId && wizardInitial.sourcePlugin === `${SOURCE}@0.1.0`
    && wizardInitial.sourceProof.includes("worker-a") && wizardInitial.sourceProof.includes("测试通过")
    && wizardInitial.targetConn === "",
    JSON.stringify(wizardInitial));
  await page.getByTestId("sync-target-connection").selectOption(sinkId);
  await page.waitForFunction((expected) => document.querySelector('[data-testid="sync-target-plugin"]')?.value === expected, `${SINK}@0.1.0`, { timeout: 15000 });
  const targetProof = await page.getByTestId("sync-target-connection-proof").innerText();
  ok("ui.create-task-target-connection-prefills-and-shows-proof",
    targetProof.includes("worker-a") && targetProof.includes("测试通过"), targetProof);
  await page.getByTestId("sync-name").fill("T06 首个同步任务");
  await page.getByTestId("sync-test-button").click();
  await waitFor(() => {
    const record = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", taskSyncId, "--json"]).body?.result?.resource;
    return record && record.checks?.source?.state === "ok" && record.checks?.target?.state === "ok";
  }, "sync connection checks through selected connections", 30000, 250);
  const syncRecord = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", taskSyncId, "--json"]).body.result.resource;
  ok("backend.sync-save-pins-both-connection-revisions",
    syncRecord.connections?.source?.id === sourceId && syncRecord.connections?.target?.id === sinkId
    && syncRecord.connections?.source?.revision === rotated.revision && syncRecord.connections?.target?.revision === createdSink.revision
    && syncRecord.source?.plugin?.id === SOURCE && syncRecord.target?.plugin?.id === SINK
    && syncRecord.source?.config?.rows === 6 && syncRecord.checks?.source?.state === "ok" && syncRecord.checks?.target?.state === "ok"
    && !JSON.stringify(syncRecord).includes(SECRET_OLD) && !JSON.stringify(syncRecord).includes(SECRET_NEW),
    JSON.stringify({ connections: syncRecord.connections, source: syncRecord.source?.plugin, checks: [syncRecord.checks?.source?.state, syncRecord.checks?.target?.state] }));

  /* 15. Connection references, down-drill to task/Worker/job and back context. */
  await page.goto(`/#/connection?id=${sourceId}`);
  await page.getByTestId("connection-references").waitFor({ state: "visible", timeout: 15000 });
  const refsState = await page.evaluate(() => ({
    count: document.querySelector('[data-testid="connection-reference-count"]')?.textContent,
    link: document.querySelector('[data-testid="connection-reference-link-"]') ? true : Boolean(document.querySelector(`[data-testid="connection-reference-link-${document.querySelector('[data-testid="connection-references"] tbody tr')?.innerText.split(/\s/)[0]}"]`)),
    rows: document.querySelectorAll('[data-testid="connection-references"] tbody tr').length,
    text: document.querySelector('[data-testid="connection-references"]')?.innerText || "",
    related: [...document.querySelectorAll('[data-testid^="connection-related-worker-"]')].map((el) => el.textContent),
  }));
  const refRow = page.locator('[data-testid="connection-references"] tbody tr').first();
  const refRowText = await refRow.innerText();
  const taskLink = page.getByTestId(`connection-reference-link-${taskSyncId}`);
  ok("ui.connection-detail-lists-real-task-reference-and-workers",
    refsState.count.includes("1 处引用") && refsState.rows === 1 && (await taskLink.count()) === 1
    && refRowText.includes("T06 首个同步任务") && refRowText.includes("来源") && refRowText.includes("worker-a")
    && refRowText.includes("最新") && refRowText.includes("连接测试") === false
    && refsState.related.some((text) => text.includes("worker-a") && text.includes("测试") && text.includes("1 任务")),
    JSON.stringify({ refsState, refRowText }));
  await shot("07-connection-references-task-light-1440.png", { fullPage: true });
  await taskLink.click();
  await page.getByTestId("sync-connections").waitFor({ state: "visible", timeout: 15000 });
  const syncDetailState = await page.evaluate(() => ({
    mode: document.querySelector('[data-testid="sync-connections-mode"]')?.textContent,
    source: document.querySelector('[data-testid="sync-connection-source"]')?.textContent,
    target: document.querySelector('[data-testid="sync-connection-target"]')?.textContent,
    sourceHref: document.querySelector('[data-testid="sync-connection-source"]')?.getAttribute("href"),
    targetHref: document.querySelector('[data-testid="sync-connection-target"]')?.getAttribute("href"),
  }));
  ok("ui.sync-detail-shows-connection-refs-and-back-to-connection",
    syncDetailState.mode === "已固定连接引用" && syncDetailState.source?.includes("T06 订单源") && syncDetailState.target?.includes("T06 订单目标")
    && syncDetailState.sourceHref?.includes(`id=${sourceId}`) && syncDetailState.targetHref?.includes(`id=${sinkId}`),
    JSON.stringify(syncDetailState));
  await page.getByTestId("sync-context-back").click();
  await page.getByTestId("connection-view").waitFor({ state: "visible", timeout: 15000 });
  ok("ui.task-to-connection-back-preserves-context",
    page.url().includes(`#/connection?id=${sourceId}`) && (await page.getByTestId("connection-title").innerText()) === "T06 订单源（另一会话已更新）");
  await page.getByTestId("connection-related-worker-worker-a").click();
  await page.getByTestId("node-back").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("node-title").waitFor({ state: "visible", timeout: 15000 });
  const nodeBack = await page.evaluate(() => ({ label: document.querySelector('[data-testid="node-back"]')?.innerText || "", href: document.querySelector('[data-testid="node-back"]')?.getAttribute("href") || "", title: document.querySelector('[data-testid="node-title"]')?.textContent || "" }));
  ok("ui.connection-to-worker-and-back-context",
    nodeBack.href.includes(`id=${sourceId}`) && nodeBack.label.includes("返回数据连接") && nodeBack.title.includes("worker-a"),
    JSON.stringify(nodeBack));
  await page.getByTestId("node-back").click();
  await page.getByTestId("connection-view").waitFor({ state: "visible", timeout: 15000 });
  // Job reference link (last probe job recorded in sync history).
  const jobLink = page.locator('[data-testid^="connection-reference-job-"]').first();
  const hasJobLink = (await jobLink.count()) > 0;
  if (hasJobLink) {
    await jobLink.click();
    await page.getByTestId("job-title").waitFor({ state: "visible", timeout: 15000 });
    await page.getByTestId("job-back").waitFor({ state: "visible", timeout: 15000 });
    const jobBack = await page.getByTestId("job-back").innerText();
    ok("ui.connection-to-job-and-back-context", jobBack.includes("返回数据连接"), jobBack);
    await page.getByTestId("job-back").click();
    await page.getByTestId("connection-view").waitFor({ state: "visible", timeout: 15000 });
  } else {
    ok("ui.connection-to-job-and-back-context", false, "reference row has no lastJobId after sync test");
  }

  /* 16. Deleting an in-use connection is blocked with references retained. */
  await page.getByTestId("connection-delete").click();
  await page.getByTestId("connection-action-error").waitFor({ state: "visible", timeout: 15000 });
  await sleep(200);
  const deleteBlocked = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="connection-action-error"]')?.getAttribute("data-error-code"),
    text: document.querySelector('[data-testid="connection-action-error"]')?.innerText || "",
  }));
  const stillPresent = connectionDetail(sourceId).result.resource;
  ok("ui.delete-in-use-blocked-with-references",
    deleteBlocked.code === "connection_in_use" && deleteBlocked.text.includes("connection_in_use")
    && stillPresent.id === sourceId && stillPresent.referenceCount === 1
    && page.url().includes(`#/connection?id=${sourceId}`),
    JSON.stringify({ deleteBlocked, referenceCount: stillPresent.referenceCount }));

  /* 17. No eligible Worker for an installed-but-not-granted plugin; no fake node. */
  await page.locator('[data-nav="connections"]').click();
  await page.getByTestId("connection-new").click();
  await page.getByTestId("connection-plugin").selectOption(`${ORPHAN}@0.1.0`);
  await page.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await page.getByTestId("connection-name").fill("T06 无合格 Worker（未授权插件）");
  await page.getByTestId("connection-save").click();
  await page.waitForFunction(() => location.hash.includes("#/connection?id="), null, { timeout: 15000 });
  await page.getByTestId("connection-view").waitFor({ state: "visible" });
  orphanId = new URL(page.url()).hash.match(/id=([^&]+)/)?.[1];
  assert.ok(orphanId);
  await page.getByTestId("connection-no-eligible-workers").waitFor({ state: "visible", timeout: 15000 });
  const orphanBefore = connectionDetail(orphanId).result.resource;
  ok("ui.no-eligible-worker-empty-state-without-fabrication",
    orphanBefore.eligibleWorkers.length === 0 && orphanBefore.lastTest == null
    && (await page.getByTestId("connection-summary-worker").innerText()) === "—"
    && (await page.getByTestId("connection-summary-time").innerText()) === "—",
    JSON.stringify({ eligible: orphanBefore.eligibleWorkers, lastTest: orphanBefore.lastTest }));
  await page.getByTestId("connection-test").click();
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 15000 });
  await sleep(200);
  const noWorkerState = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="connection-test-result"]')?.getAttribute("data-error-code"),
    text: document.querySelector('[data-testid="connection-test-result"]')?.innerText || "",
  }));
  const orphanAfter = connectionDetail(orphanId).result.resource;
  ok("ui.test-with-no-eligible-worker-returns-structured-error-and-no-test",
    noWorkerState.code === "no_eligible_worker" && noWorkerState.text.includes("no_eligible_worker")
    && noWorkerState.text.includes("没有") && noWorkerState.text.includes("Worker")
    && orphanAfter.lastTest == null && orphanAfter.eligibleWorkers.length === 0,
    JSON.stringify({ noWorkerState, lastTest: orphanAfter.lastTest }));

  /* 18. Delete an unreferenced connection successfully (orphan connection). */
  await page.getByTestId("connection-delete").click();
  await page.getByTestId("connection-delete-dialog").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("connection-delete-confirm").click();
  await waitFor(() => page.url().includes("#/connections") && stateOnConnectionsList(), "return to connections list after delete", 15000, 150);
  function stateOnConnectionsList() { return true; }
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  const listAfterDelete = runFlowra(["--config", coordinatorConfig, "resources", "list", "connection", "--json"]).body.result.items;
  const afterDeleteGet = connectionDetail(orphanId);
  ok("ui.delete-unreferenced-connection-succeeds",
    !listAfterDelete.some((item) => item.id === orphanId)
    && afterDeleteGet.ok === false && ["resource_not_found", "connection_not_found"].includes(afterDeleteGet.error?.code),
    JSON.stringify({ ids: listAfterDelete.map((item) => item.id), orphanId, afterDeleteGet }));

  /* 19. List skeleton -> loaded same viewport; detail skeleton; reduced motion. */
  await page.goto("about:blank");
  let listDelay = true;
  await page.route(/\/api\/v1\/connections(\?.*)?$/, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    if (listDelay) { listDelay = false; await sleep(750); }
    return route.continue();
  });
  await page.goto(`${base}/#/connections`);
  await page.waitForFunction(() => document.querySelector('[data-testid="connections-skeleton"]'), null, { timeout: 5000 });
  const skeletonState = await page.evaluate(() => ({
    busy: document.querySelector('[data-testid="connections-view"]')?.getAttribute("aria-busy"),
    ariaHidden: document.querySelector('[data-testid="connections-skeleton"]')?.querySelector('.connection-skeleton-row')?.getAttribute("aria-hidden"),
    rows: document.querySelectorAll('[data-testid="connections-skeleton"] .connection-skeleton-row').length,
    rowHeight: document.querySelector('[data-testid="connections-skeleton"] .connection-skeleton-row')?.getBoundingClientRect().height,
    srOnly: document.querySelector('[data-testid="connections-skeleton"] .sr-only')?.textContent || "",
    animation: getComputedStyle(document.querySelector('[data-testid="connections-skeleton"] .skeleton-block')).animationName,
  }));
  ok("ui.list-skeleton-geometry-aria-and-delay",
    skeletonState.busy === "true" && skeletonState.ariaHidden === "true" && skeletonState.rows === 4
    && skeletonState.srOnly.includes("正在加载数据连接") && skeletonState.rowHeight <= 120 && skeletonState.animation === "skeleton-pulse",
    JSON.stringify(skeletonState));
  await shot("02-connections-skeleton-light-1440.png");
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  const loadedRowHeight = await page.evaluate(() => document.querySelector('[data-testid="connection-list"] .connection-card')?.getBoundingClientRect().height);
  ok("ui.list-skeleton-card-geometry-matches-loaded",
    typeof loadedRowHeight === "number" && Math.abs(loadedRowHeight - skeletonState.rowHeight) <= 14,
    JSON.stringify({ skeleton: skeletonState.rowHeight, loaded: loadedRowHeight }));
  await page.unroute(/\/api\/v1\/connections(\?.*)?$/);
  await sleep(100);
  await shot("03-connections-list-loaded-light-1440.png");

  // Detail skeleton + loaded same viewport (saved in extra evidence).
  await page.route(new RegExp(`/api/v1/connections/${escapeRegExp(sourceId)}(\\?.*)?$`), async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await sleep(750);
    return route.continue();
  });
  await page.goto("/#/nodes");
  await page.locator("#view h1").first().waitFor({ state: "visible" });
  await page.goto(`/#/connection?id=${sourceId}`);
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-skeleton"]'), null, { timeout: 5000 });
  const detailSkeleton = await page.evaluate(() => ({
    busy: document.querySelector('[data-testid="connection-skeleton"]')?.getAttribute("aria-busy"),
    cards: document.querySelectorAll('[data-testid="connection-skeleton"] .connection-skeleton-card').length,
    animation: getComputedStyle(document.querySelector('[data-testid="connection-skeleton"] .skeleton-block')).animationName,
  }));
  await shot("detail-skeleton-1440.png", { target: page, dir: extraDir });
  await page.getByTestId("connection-view").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 15000 });
  const detailLoaded = await page.evaluate(() => ({
    cards: document.querySelectorAll('.connection-form-card, .connection-refs-card, .connection-side-card').length,
    skeletonGone: document.querySelector('[data-testid="connection-skeleton"]') === null,
    worker: document.querySelector('[data-testid="connection-test-worker"]')?.textContent,
  }));
  ok("ui.detail-skeleton-aria-geometry-and-loaded-state",
    detailSkeleton.busy === "true" && detailSkeleton.cards === 4 && detailSkeleton.animation === "skeleton-pulse"
    && detailLoaded.cards >= 4 && detailLoaded.skeletonGone && detailLoaded.worker === "worker-a",
    JSON.stringify({ detailSkeleton, detailLoaded }));
  await shot("detail-loaded-1440.png", { target: page, dir: extraDir });
  await page.unroute(new RegExp(`/api/v1/connections/${escapeRegExp(sourceId)}(\\?.*)?$`));

  // Reduced motion: skeleton animation/transition must be disabled.
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("about:blank");
  let reducedDelay = true;
  await page.route(/\/api\/v1\/connections(\?.*)?$/, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    if (reducedDelay) { reducedDelay = false; await sleep(700); }
    return route.continue();
  });
  await page.goto(`${base}/#/connections`);
  await page.waitForFunction(() => document.querySelector('[data-testid="connections-skeleton"]'), null, { timeout: 5000 });
  const reduced = await page.evaluate(() => {
    const block = document.querySelector('[data-testid="connections-skeleton"] .skeleton-block');
    return { animation: getComputedStyle(block).animationName, transition: getComputedStyle(block).transitionDuration };
  });
  ok("ui.reduced-motion-disables-skeleton-animation", reduced.animation === "none" && reduced.transition === "0s", JSON.stringify(reduced));
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  await page.unroute(/\/api\/v1\/connections(\?.*)?$/);
  await page.emulateMedia({ reducedMotion: "no-preference" });

  /* 20. Load failure / offline-like errors with retry. */
  let abortList = true;
  const listPattern = /\/api\/v1\/connections(\?.*)?$/;
  await page.route(listPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    if (abortList) { abortList = false; return route.abort("failed"); }
    return route.continue();
  });
  await page.reload();
  await page.getByTestId("connections-error").waitFor({ state: "visible", timeout: 15000 });
  const offlineState = await page.evaluate(() => ({
    code: document.querySelector('[data-testid="connections-error"]')?.getAttribute("data-error-code"),
    text: document.querySelector('[data-testid="connections-error"]')?.innerText || "",
  }));
  ok("ui.list-offline-error-has-retry",
    offlineState.code === "studio_unreachable" && offlineState.text.includes("studio_unreachable") && offlineState.text.includes("重试"),
    JSON.stringify(offlineState));
  await page.getByTestId("connections-error").getByRole("button", { name: "重试" }).click();
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  await page.unroute(listPattern);
  let fail500 = true;
  await page.route(listPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    if (fail500) {
      fail500 = false;
      return route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ apiVersion: "v1", ok: false, error: { code: "injected_failure", kind: "failed", retryable: true, message: "注入的列表读取失败" } }) });
    }
    return route.continue();
  });
  await page.reload();
  await page.getByTestId("connections-error").waitFor({ state: "visible", timeout: 15000 });
  const failureCode = await page.getByTestId("connections-error").getAttribute("data-error-code");
  ok("ui.list-load-failure-explicit", failureCode === "injected_failure", failureCode);
  await page.getByTestId("connections-error").getByRole("button", { name: "重试" }).click();
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  await page.unroute(listPattern);

  /* 21. Responsive/theme matrix, collapsed sidebar, SVG and 1920 dark shot. */
  await page.goto(`/#/connection?id=${sourceId}`);
  await page.getByTestId("connection-test-result").waitFor({ state: "visible", timeout: 15000 });
  const matrix = [];
  for (const width of [1280, 1366, 1440, 1920]) {
    await page.setViewportSize({ width, height: width === 1920 ? 1080 : width === 1366 ? 768 : 800 });
    for (const mode of ["light", "dark"]) {
      await setMode(page, mode);
      await sleep(120);
      const info = await page.evaluate(() => ({
        overflow: document.documentElement.scrollWidth - window.innerWidth,
        layout: document.querySelector(".connection-layout")?.getBoundingClientRect().width,
        side: document.querySelector(".connection-side")?.getBoundingClientRect().width,
        title: document.querySelector('[data-testid="connection-title"]')?.textContent,
        test: Boolean(document.querySelector('[data-testid="connection-test-card"]')),
        refs: Boolean(document.querySelector('[data-testid="connection-references-card"]')),
      }));
      matrix.push({ width, mode, ...info });
      if (width === 1920 && mode === "dark") {
        await shot("08-connection-detail-dark-1920.png", { fullPage: true });
      } else if (width === 1440 && mode === "dark") {
        await shot("detail-dark-1440.png", { target: page, dir: extraDir });
      } else if (width === 1280) {
        await shot(`detail-${mode}-1280.png`, { target: page, dir: extraDir });
      } else if (width === 1366) {
        await shot(`detail-${mode}-1366.png`, { target: page, dir: extraDir });
      }
    }
  }
  ok("ui.desktop-matrix-1280-1366-1440-1920-light-dark",
    matrix.every((entry) => entry.overflow <= 1 && entry.layout > 400 && entry.side > 260 && entry.test && entry.refs
      && entry.title === "T06 订单源（另一会话已更新）"),
    JSON.stringify(matrix));
  await page.setViewportSize({ width: 1440, height: 960 });
  await setMode(page, "light");
  const svgState = await page.evaluate(() => ({
    icons: [...document.querySelectorAll('[data-testid="connection-view"] svg use')].map((use) => use.getAttribute("href")),
    images: document.querySelectorAll('[data-testid="connection-view"] img').length,
    avatars: [...document.querySelectorAll('[data-testid="connection-view"] .letter-avatar, [data-testid="connection-view"] .avatar')].map((el) => el.textContent.trim()).filter(Boolean),
  }));
  ok("ui.connection-icons-local-svg-no-letter-avatars",
    svgState.icons.length >= 8 && svgState.icons.every((href) => href?.startsWith("#i-")) && svgState.images === 0 && svgState.avatars.length === 0,
    JSON.stringify({ count: svgState.icons.length, images: svgState.images, avatars: svgState.avatars }));
  await page.locator("#panel-toggle").click();
  await sleep(200);
  const collapsed = await page.evaluate(() => ({
    collapsed: document.documentElement.classList.contains("collapsed"),
    overflow: document.documentElement.scrollWidth - window.innerWidth,
    view: Boolean(document.querySelector('[data-testid="connection-view"]')),
  }));
  ok("ui.collapsed-sidebar-1440-no-overflow", collapsed.collapsed && collapsed.overflow <= 1 && collapsed.view, JSON.stringify(collapsed));
  await shot("detail-collapsed-1440.png", { target: page, dir: extraDir });
  await page.locator("#panel-toggle").click();
  await sleep(150);

  /* 22. Role gates: operator/designer/viewer Studio and AI CLI. */
  operatorPage = await makePage(operatorBase);
  await operatorPage.goto("/#/connections");
  await operatorPage.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  const operatorList = await operatorPage.evaluate(() => ({
    newDisabled: document.querySelector('[data-testid="connection-new"]')?.getAttribute("aria-disabled"),
    readonly: Boolean(document.querySelector('[data-testid="connections-readonly"]')),
  }));
  await operatorPage.getByTestId(`connection-link-${sourceId}`).click();
  await operatorPage.getByTestId("connection-view").waitFor({ state: "visible" });
  const operatorDetail = await operatorPage.evaluate(() => ({
    testDisabled: document.querySelector('[data-testid="connection-test"]')?.disabled,
    saveDisabled: document.querySelector('[data-testid="connection-save"]')?.disabled,
    rotateDisabled: document.querySelector('[data-testid="connection-rotate"]')?.disabled,
    deleteDisabled: document.querySelector('[data-testid="connection-delete"]')?.disabled,
    adminNote: document.querySelector('[data-testid="connection-admin-only-note"]')?.textContent || "",
  }));
  ok("operator.can-test-not-admin-actions",
    operatorList.newDisabled === "false" && operatorList.readonly === false
    && operatorDetail.testDisabled === false && operatorDetail.saveDisabled === true
    && operatorDetail.rotateDisabled === true && operatorDetail.deleteDisabled === true
    && operatorDetail.adminNote.includes("仅管理员"), JSON.stringify({ operatorList, operatorDetail }));
  const operatorRotate = runFlowra(["--config", coordinatorConfig, "--identity", "operator", "invoke", "connections.rotate", "--request-id", "t06-e2e-operator-rotate", "--json"], { id: sourceId, expectedRevision: rotated.revision, secret: "x" });
  ok("operator.rotate-denied-server-side",
    operatorRotate.status === 3 && operatorRotate.body?.error?.code === "permission_denied",
    JSON.stringify(operatorRotate.body?.error));
  // Operator creates and tests a fresh connection through the real UI.
  await operatorPage.locator('[data-nav="connections"]').click();
  await operatorPage.getByTestId("connection-new").click();
  await operatorPage.getByTestId("connection-plugin").selectOption(`${SOURCE}@0.1.0`);
  await operatorPage.getByTestId("connection-config-rows").waitFor({ state: "visible" });
  await operatorPage.getByTestId("connection-name").fill("T06 运维员创建（无可复用密钥）");
  await operatorPage.getByTestId("connection-save-test").click();
  await operatorPage.waitForFunction(() => document.querySelector('[data-testid="connection-test-result"]')?.innerText.includes("连接测试通过"), null, { timeout: 25000 });
  const operatorConnId = new URL(operatorPage.url()).hash.match(/id=([^&]+)/)?.[1];
  const operatorConn = connectionDetail(operatorConnId).result.resource;
  ok("operator.create-and-test-connection-through-studio",
    operatorConn.createdBy === "operator" && operatorConn.credential.mode === "none"
    && operatorConn.lastTest?.state === "ok" && operatorConn.lastTest?.workerId === "worker-a",
    JSON.stringify({ createdBy: operatorConn.createdBy, lastTest: operatorConn.lastTest }));

  designerPage = await makePage(designerBase);
  await designerPage.goto("/#/connections");
  await designerPage.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  const designerList = await designerPage.evaluate(() => ({
    readonly: Boolean(document.querySelector('[data-testid="connections-readonly"]')),
    newDisabled: document.querySelector('[data-testid="connection-new"]')?.getAttribute("aria-disabled"),
    cards: document.querySelectorAll('[data-testid^="connection-card-"]').length,
  }));
  await designerPage.getByTestId(`connection-link-${sourceId}`).click();
  await designerPage.getByTestId("connection-view").waitFor({ state: "visible" });
  const designerDetail = await designerPage.evaluate(() => ({
    readonly: Boolean(document.querySelector('[data-testid="connection-readonly"]')),
    testDisabled: document.querySelector('[data-testid="connection-test"]')?.disabled,
    rotateDisabled: document.querySelector('[data-testid="connection-rotate"]')?.disabled,
    deleteDisabled: document.querySelector('[data-testid="connection-delete"]')?.disabled,
    nameDisabled: document.querySelector('[data-testid="connection-name"]')?.disabled,
  }));
  const designerWrite = await designerPage.evaluate(async () => {
    const response = await fetch("/api/v1/connections", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: "designer-denied", side: "source", plugin: { id: "org.flowra.test.t05-source", version: "0.1.0" }, config: {}, requestId: "t06-e2e-designer-denied" }) });
    return { status: response.status, body: await response.json() };
  });
  ok("designer.read-only-connections-and-server-denies-write",
    designerList.readonly && designerList.newDisabled === "true" && designerList.cards >= 3
    && designerDetail.readonly && designerDetail.testDisabled && designerDetail.rotateDisabled && designerDetail.deleteDisabled && designerDetail.nameDisabled
    && designerWrite.status === 403 && designerWrite.body?.error?.code === "permission_denied",
    JSON.stringify({ designerList, designerDetail, designerWrite: { status: designerWrite.status, code: designerWrite.body?.error?.code } }));

  viewerPage = await makePage(viewerBase);
  await viewerPage.goto("/#/connections");
  await viewerPage.getByTestId("permission-denied").waitFor({ state: "visible", timeout: 15000 });
  const viewerDom = await viewerPage.evaluate(() => ({ text: document.body.innerText, denied: Boolean(document.querySelector('[data-testid="permission-denied"]')) }));
  await viewerPage.goto(`/#/connection?id=${sourceId}`);
  await viewerPage.getByTestId("permission-denied").waitFor({ state: "visible", timeout: 15000 });
  const viewerApi = await viewerPage.evaluate(async (id) => {
    const list = await fetch("/api/v1/connections");
    const detail = await fetch(`/api/v1/connections/${encodeURIComponent(id)}`);
    return { list: { status: list.status, body: await list.json() }, detail: { status: detail.status, body: await detail.json() } };
  }, sourceId);
  ok("viewer.cannot-enumerate-or-read-connections-in-page-or-api",
    viewerDom.denied && !viewerDom.text.includes("T06 订单源") && !viewerDom.text.includes(sourceId)
    && viewerApi.list.status === 403 && viewerApi.list.body?.error?.code === "permission_denied"
    && viewerApi.detail.status === 403 && viewerApi.detail.body?.error?.code === "permission_denied"
    && !JSON.stringify(viewerApi).includes("T06 订单源"),
    JSON.stringify({ denied: viewerDom.denied, list: viewerApi.list.status, detail: viewerApi.detail.status }));
  const viewerCli = runFlowra(["--config", coordinatorConfig, "--identity", "viewer", "resources", "get", "connection", sourceId, "--json"]);
  const designerCli = runFlowra(["--config", coordinatorConfig, "--identity", "designer", "invoke", "connections.test", "--request-id", "t06-e2e-designer-test", "--json"], { id: sinkId });
  const viewerListCli = runFlowra(["--config", coordinatorConfig, "--identity", "viewer", "resources", "list", "connection", "--json"]);
  ok("ai-cli.same-role-denials",
    viewerCli.status === 3 && viewerCli.body?.error?.code === "permission_denied"
    && viewerListCli.status === 3 && viewerListCli.body?.error?.code === "permission_denied"
    && designerCli.status === 3 && designerCli.body?.error?.code === "permission_denied",
    JSON.stringify({ viewerGet: viewerCli.body?.error?.code, viewerList: viewerListCli.body?.error?.code, designerTest: designerCli.body?.error?.code }));

  /* 23. Admin deletes the operator-created connection; in-use references untouched. */
  await page.goto(`/#/connection?id=${operatorConnId}`);
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-title"]')?.textContent === "T06 运维员创建（无可复用密钥）", null, { timeout: 15000 });
  await page.waitForFunction(() => document.querySelector('[data-testid="connection-delete"]')?.disabled === false, null, { timeout: 15000 });
  await page.getByTestId("connection-delete").click();
  await page.getByTestId("connection-delete-dialog").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("connection-delete-confirm").click();
  await page.getByTestId("connection-list").waitFor({ state: "visible", timeout: 15000 });
  const listAfterAdminDelete = runFlowra(["--config", coordinatorConfig, "resources", "list", "connection", "--json"]).body.result.items;
  ok("admin.delete-operator-connection-and-keep-in-use",
    !listAfterAdminDelete.some((item) => item.id === operatorConnId)
    && listAfterAdminDelete.some((item) => item.id === sourceId) && listAfterAdminDelete.some((item) => item.id === sinkId),
    JSON.stringify(listAfterAdminDelete.map((item) => item.id)));

  /* 24. Static secret boundary checks on cluster files and API surfaces. */
  const secrets = [SECRET_OLD, SECRET_NEW, SECRET_OTHER];
  const scanFiles = [];
  for (const name of fs.readdirSync(cluster)) {
    const file = path.join(cluster, name);
    if (!fs.statSync(file).isFile()) continue;
    const bytes = fs.readFileSync(file);
    const text = bytes.toString("latin1");
    scanFiles.push({ name, plaintext: secrets.some((secret) => text.includes(secret)) });
  }
  ok("security.no-plaintext-secret-in-cluster-files",
    scanFiles.every((entry) => !entry.plaintext), JSON.stringify(scanFiles.filter((entry) => entry.plaintext)));
  const allConnections = runFlowra(["--config", coordinatorConfig, "resources", "list", "connection", "--json"]).body;
  const allEvents = runFlowra(["--config", coordinatorConfig, "events", "list", "--limit", "200", "--json"]).body;
  const allOps = runFlowra(["--config", coordinatorConfig, "resources", "list", "operation", "--limit", "200", "--json"]).body;
  const syncDetail = runFlowra(["--config", coordinatorConfig, "resources", "get", "sync", taskSyncId, "--json"]).body;
  const corpus = JSON.stringify([allConnections, allEvents, allOps, syncDetail]);
  ok("security.no-plaintext-secret-in-api-audit-operations-or-sync",
    secrets.every((secret) => !corpus.includes(secret))
    && allEvents.result.items.some((event) => event.operation === "connections.rotate")
    && allEvents.result.items.some((event) => event.operation === "connections.delete"),
    JSON.stringify({ events: allEvents.result.items.filter((event) => event.operation?.startsWith("connections.")).map((event) => event.operation) }));

  /* 25. Console/page error accounting. */
  const seriousConsole = report.consoleErrors.filter((text) => !expectExpectedConsole(text));
  ok("ui.no-page-errors-or-serious-console-errors",
    report.pageErrors.length === 0 && seriousConsole.length === 0,
    JSON.stringify({ pageErrors: report.pageErrors, seriousConsole, expected: report.consoleErrors.length }));
  note("Expected console errors are limited to injected 401/403/404/409/500 and aborted requests; pageErrors must stay zero.");
  note("Test fixture plugins are not production connectors; no real database/MQ is connected by the fixture. Vault, roles, sync checkpoints and Worker execution use the real local cluster path.");
  report.ok = true;
} catch (error) {
  report.failures.push(String(error?.stack || error));
  try { if (page) await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: true }); } catch { /* best effort */ }
  console.error(error);
  process.exitCode = 1;
} finally {
  try {
    for (const proc of [...procs].reverse()) await proc.stop();
    if (services) { try { services.stdin.write("stop\n"); } catch { /* closed */ } }
    if (browser) await browser.close();
  } catch (error) { report.cleanupError = String(error); }
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2));
  await sleep(250);
  try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* Windows file lock */ }
  if (report.ok) {
    const extra = Object.keys(report.assertions).length;
    console.log(JSON.stringify({ ok: true, assertions: extra, screenshots: report.screenshots.length, extraScreenshots: report.extraScreenshots.length, pageErrors: report.pageErrors.length, consoleErrors: report.consoleErrors.length }));
  } else {
    console.error(JSON.stringify({ ok: false, failures: report.failures, pageErrors: report.pageErrors }));
  }
}
