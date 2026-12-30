// T07 local browser acceptance: workflow canvas editing, node library
// metadata/compatibility, live graph diagnostics, autosave/offline recovery,
// conflict comparison, worker-backed step preview (zero target writes),
// immutable plan publishing, permissions, loading/retry skeleton and desktop
// light/dark/collapsed coverage.
//
// Isolated 1 Coordinator + 1 Worker (worker-a, granted the T05 native test
// sink plus installed normalize 0.1.0/0.2.0 and synthetic source WASM plugins),
// real management API/Studio sessions (admin password + viewer/designer/
// operator dev identities), disposable temp cluster. T07 local only, not
// production readiness.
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
const evidenceDir = path.resolve(repoRoot, process.env.T07_EVIDENCE_DIR || "docs/v02/design/screenshots/t07");
const extraDir = path.resolve(repoRoot, process.env.T07_EXTRA_DIR || "target/t07-evidence/screens");
const fixtureDir = path.join(repoRoot, "studio-e2e", "fixtures", "t05-native-sync");
const fixtureBuild = path.join(repoRoot, "target", "t05-fixture-target", "debug");
const SINK = "org.flowra.test.t05-sink";
const NORMALIZE = "org.flowra.example.normalize";
const SYNTHETIC = "org.flowra.example.synthetic";
const MISSING = "org.flowra.test.t07-missing";
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const report = {
  ok: false,
  flow: "T07 workflow canvas editing, diagnostics, preview, conflict/offline recovery, publish and desktop evidence",
  scope: "isolated local 1 Coordinator + 1 Worker + installed WASM test plugins + T05 native sink fixture + Chromium; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1440x960", "1280x800", "1366x768", "1920x1080"], mode: "light/dark" },
  assertions: {}, screenshots: [], extraScreenshots: [], pageErrors: [], consoleErrors: [], notes: [], failures: [],
  previewRequests: [], matrix: [],
};
function ok(name, condition, detail = true) {
  assert.ok(condition, `${name}${detail && detail !== true ? `: ${detail}` : ""}`);
  report.assertions[name] = detail === true ? true : String(detail).slice(0, 1200);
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

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t07-"));
const procs = [];
let browser = null, summary = null, adminPassword = null, coordinatorConfig = null, cluster = null, base = null;
let viewerBase = null, designerBase = null, operatorBase = null;
let page = null, viewerPage = null, designerPage = null, operatorPage = null;
const expectExpectedConsole = (text) => /Failed to load resource: the server responded with a status of (400|401|403|404|409|500|503)|net::ERR_FAILED|ERR_ABORTED|net::ERR_CONNECTION|t07-injected/.test(text);

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.mkdirSync(extraDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });

  /* 1. Build the test-only native sink fixture (cached target) and disposable cluster. */
  const fixtureBuildResult = runRaw("cargo", ["build", "--manifest-path", path.join(fixtureDir, "Cargo.toml"), "--target-dir", path.join(repoRoot, "target", "t05-fixture-target"), "-j", "1"]);
  assert.equal(fixtureBuildResult.status, 0, `fixture build failed: ${fixtureBuildResult.stderr?.slice(-2000)}`);
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  cluster = path.join(tmp, "run", "cluster");
  coordinatorConfig = path.join(cluster, "coordinator.json");
  const coord = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coord.control.address = "127.0.0.1:0";
  coord.mode = "development";
  for (const id of ["designer", "operator"]) {
    fs.writeFileSync(path.join(cluster, `${id}.token`), randomBytes(32).toString("hex"), { mode: 0o600 });
    coord.management.identities[id] = { role: id, tokenFile: `${id}.token` };
  }
  fs.writeFileSync(coordinatorConfig, JSON.stringify(coord, null, 2));
  const coordinator = new Proc("coordinator", bin("flowra-coordinator"), ["--config", coordinatorConfig, "--console"], cluster);
  procs.push(coordinator);
  const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started", 20000);
  report.environment.cluster = "1 Coordinator + worker-a (local development control, isolated temp cluster)";

  /* 2. Install normalize v0.1.0/v0.2.0, synthetic source and the T05 native sink fixture. */
  const installed = {};
  for (const [key, dir] of [
    ["normalize", path.join(repoRoot, "examples", "plugins", "normalize")],
    ["normalize2", path.join(repoRoot, "examples", "plugins", "normalize-v2")],
    ["synthetic", path.join(repoRoot, "examples", "plugins", "synthetic-source")],
  ]) {
    const result = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t07-install-${key}`, "--json"], { path: dir });
    assert.ok(result.body?.ok, `${key} plugin install failed: ${JSON.stringify(result.body)}`);
    installed[key] = result.body.result.plugin;
  }
  const sinkDir = path.join(tmp, "plugin-sink");
  fs.mkdirSync(sinkDir, { recursive: true });
  for (const file of ["plugin.toml", "schema.json"]) fs.copyFileSync(path.join(fixtureDir, "sink", file), path.join(sinkDir, file));
  fs.copyFileSync(path.join(fixtureBuild, `flowra-t05-sink${suffix}`), path.join(sinkDir, "plugin.bin"));
  const sinkInstall = runFlowra(["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", "t07-install-sink", "--json"], { path: sinkDir });
  assert.ok(sinkInstall.body?.ok, `sink fixture install failed: ${JSON.stringify(sinkInstall.body)}`);
  installed.sink = sinkInstall.body.result.plugin;
  const platform = `${process.platform === "win32" ? "windows" : process.platform}-${process.arch === "x64" ? "x86_64" : process.arch}`;
  fs.writeFileSync(path.join(cluster, "policy.json"), JSON.stringify([
    { artifact: { id: installed.sink.id, version: installed.sink.version, digest: installed.sink.digest }, permission: "rust-sink-v1", platform },
  ]));
  const workerAConfig = path.join(cluster, "worker-a.json");
  const workerCfg = JSON.parse(fs.readFileSync(workerAConfig, "utf8"));
  workerCfg.control.address = started.control_address;
  workerCfg.control.native_policy = "policy.json";
  fs.writeFileSync(workerAConfig, JSON.stringify(workerCfg, null, 2));
  const workerA = new Proc("worker-a", bin("flowra-worker"), ["--config", workerAConfig, "--console"], cluster);
  procs.push(workerA);
  await workerA.waitFor((event) => event.event === "started", "worker-a started", 20000);
  workerA.send("reload");
  await workerA.waitFor((event) => event.action === "reload" && event.ok === true, "worker-a reload", 15000);
  await waitFor(() => {
    const nodes = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]).body?.result?.items || [];
    const node = nodes.find((item) => item.id === "worker-a");
    const refs = (node?.resources?.plugins || []).map((plugin) => `${plugin.id}@${plugin.version}`);
    return refs.includes(`${NORMALIZE}@0.1.0`) && refs.includes(`${NORMALIZE}@0.2.0`) && refs.includes(`${SYNTHETIC}@0.1.0`) && refs.includes(`${SINK}@0.1.0`);
  }, "worker-a registered with T07 plugins", 30000, 150);

  /* 3. Studios: admin password login plus viewer/designer/operator dev identities. */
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

  /* 4. Browser helpers. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const makePage = async (url, options = {}) => {
    const context = await browser.newContext({ baseURL: url, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "no-preference", ...options });
    const target = await context.newPage(); target.setDefaultTimeout(18000);
    target.on("pageerror", (error) => { report.pageErrors.push(error.message); });
    target.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });
    target.on("dialog", (dialog) => { dialog.accept().catch(() => {}); });
    target.on("request", (request) => {
      if (request.method() !== "POST" || !request.url().endsWith("/api/v1/jobs/preview")) return;
      let parsed = null; try { parsed = JSON.parse(request.postData() || "null"); } catch { parsed = null; }
      (report.previewRequests ||= []).push({ plugin: parsed?.plugin ? `${parsed.plugin.id}@${parsed.plugin.version}` : null, operation: parsed?.operation || null });
    });
    return target;
  };
  const shot = async (name, { target = page, dir = evidenceDir, fullPage = false, keepScroll = false } = {}) => {
    const file = path.join(dir, name);
    await target.locator("#toast").waitFor({ state: "hidden", timeout: 6000 }).catch(() => {});
    if (!keepScroll) await target.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
    await sleep(120);
    await target.screenshot({ path: file, fullPage, animations: "disabled" });
    const rel = path.relative(repoRoot, file).replaceAll("\\", "/");
    if (dir === evidenceDir) report.screenshots.push(rel); else report.extraScreenshots.push(rel);
    return rel;
  };
  const api = async (target, method, requestPath, body, expect = null) => {
    const result = await target.evaluate(async ({ method, requestPath, body }) => {
      const response = await fetch(requestPath, { method, headers: body === undefined ? {} : { "Content-Type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
      let data = null; try { data = await response.json(); } catch { data = null; }
      return { status: response.status, body: data };
    }, { method, requestPath, body });
    if (expect !== null) assert.equal(result.status, expect, `${method} ${requestPath} expected ${expect} got ${result.status}: ${JSON.stringify(result.body).slice(0, 400)}`);
    return result;
  };
  const readDraft = async (target, id) => (await api(target, "GET", `/api/v1/drafts/${encodeURIComponent(id)}`, undefined, 200)).body.result.resource;
  const waitDraft = (target, id, predicate, label, timeoutMs = 12000) => waitFor(async () => {
    const draft = await readDraft(target, id);
    return predicate(draft) ? draft : null;
  }, label, timeoutMs, 160);
  const login = async (target) => {
    await target.goto("/", { waitUntil: "domcontentloaded" });
    await target.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    await target.getByLabel("账号", { exact: true }).fill("admin");
    await target.getByLabel("密码", { exact: true }).fill(adminPassword);
    await target.getByRole("button", { name: "登录", exact: true }).click();
    await target.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
    await target.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible", timeout: 20000 });
  };
  const openBuilder = async (target, draftId, nodeId = null, origin = base) => {
    const hash = `#/builder?draft=${encodeURIComponent(draftId)}${nodeId ? `&node=${encodeURIComponent(nodeId)}` : ""}`;
    await target.goto(`${origin}/${hash}`, { waitUntil: "domcontentloaded" });
    await target.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  };
  const clickNode = async (target, id) => {
    await target.locator(`[data-canvas-node="${id}"]`).click({ position: { x: 92, y: 22 } });
    await target.waitForFunction((nodeId) => new URLSearchParams(location.hash.split("?")[1] || "").get("node") === nodeId, id);
  };
  const nodeIds = async (target) => target.evaluate(() => [...document.querySelectorAll("[data-canvas-node]")].map((el) => el.dataset.nodeId));
  const statusText = async (target) => (await target.getByTestId("workflow-preview-status").innerText()).trim();
  const waitDiagnostics = async (target, predicate, label, timeoutMs = 12000) => waitFor(async () => {
    const state = await target.evaluate(() => {
      const summary = document.querySelector('[data-testid="diagnostics-summary"]')?.textContent || "";
      const issues = [...document.querySelectorAll('[data-testid^="diagnostic-issue-"]')].map((el) => ({ code: el.dataset.code, path: el.dataset.path, text: el.innerText }));
      return { summary, issues };
    });
    return predicate(state) ? state : null;
  }, label, timeoutMs, 150);
  const saveAndWait = async (target, id) => {
    const before = await readDraft(target, id);
    await target.getByTestId("save-draft").click();
    await target.waitForFunction(() => document.querySelector("#save-state")?.textContent?.includes("已保存"), null, { timeout: 12000 });
    return waitDraft(target, id, (draft) => draft.revision > before.revision, "draft revision increased after save");
  };

  /* 5. Admin login and main editor flow. */
  page = await makePage(base);
  await login(page);
  await page.getByTestId("new-draft").click();
  await page.getByTestId("draft-bar").waitFor({ state: "visible" });
  await page.waitForFunction(() => location.hash.includes("draft="));
  const draftId = new URL(page.url()).hash.match(/draft=([^&]+)/)?.[1];
  assert.ok(draftId, `new draft id missing from ${page.url()}`);
  await page.getByTestId("canvas-empty").waitFor({ state: "visible" });
  ok("ui.new-draft-empty-canvas", await page.getByTestId("canvas-empty").isVisible() && (await page.getByTestId("draft-name").inputValue()) === "未命名草稿");

  // Node library: search, category, I/O descriptions, version and compatibility.
  await page.getByTestId("catalog-search").fill("合成");
  await page.getByTestId("plugin-card-org.flowra.example.synthetic@0.1.0").waitFor({ state: "visible" });
  const libraryInfo = await page.evaluate(() => {
    const card = document.querySelector('[data-testid="plugin-card-org.flowra.example.synthetic@0.1.0"]');
    const normalize = document.querySelector('[data-testid="plugin-card-org.flowra.example.normalize@0.1.0"]');
    const sink = document.querySelector('[data-testid="plugin-card-org.flowra.test.t05-sink@0.1.0"]');
    return {
      cardText: card?.innerText || "",
      io: document.querySelector('[data-testid="plugin-io-org.flowra.example.synthetic@0.1.0"]')?.innerText || "",
      input: document.querySelector('[data-testid="plugin-input-org.flowra.example.synthetic@0.1.0"]')?.textContent || "",
      output: document.querySelector('[data-testid="plugin-output-org.flowra.example.synthetic@0.1.0"]')?.textContent || "",
      compat: document.querySelector('[data-testid="plugin-compat-org.flowra.example.synthetic@0.1.0"]')?.innerText || "",
      normalizeVisible: Boolean(normalize && normalize.offsetParent !== null),
      sinkVisible: Boolean(sink && sink.offsetParent !== null),
    };
  });
  ok("library.search-io-version-compat",
    libraryInfo.cardText.includes("合成行数据源") && libraryInfo.cardText.includes("v0.1.0")
    && libraryInfo.cardText.includes("数据源") && libraryInfo.io.includes("输入") && libraryInfo.io.includes("输出")
    && libraryInfo.input.includes("无") && libraryInfo.output.includes("记录流")
    && libraryInfo.compat.includes("可预览") && libraryInfo.compat.includes("逻辑计划")
    && !libraryInfo.compat.includes("Worker 尚未注册") && !libraryInfo.normalizeVisible,
    JSON.stringify(libraryInfo));
  await page.getByTestId("add-node-org.flowra.example.synthetic@0.1.0").click();
  await page.locator("[data-canvas-node]").first().waitFor({ state: "visible" });
  let draft = await waitDraft(page, draftId, (value) => value.nodes.length === 1, "source node saved");
  const srcId = draft.nodes[0].id;
  ok("ui.add-source-node-saved", draft.nodes[0].plugin.id === SYNTHETIC);

  await page.getByTestId("catalog-search").fill("");
  await page.getByTestId("catalog-stage-transform").click();
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  const categoryFilter = await page.evaluate(() => ({
    synthetic: Boolean(document.querySelector('[data-testid="plugin-card-org.flowra.example.synthetic@0.1.0"]')?.offsetParent),
    normalize: Boolean(document.querySelector('[data-testid="plugin-card-org.flowra.example.normalize@0.1.0"]')?.offsetParent),
    pressed: document.querySelector('[data-testid="catalog-stage-transform"]')?.getAttribute("aria-pressed"),
    allPressed: document.querySelector('[data-testid="catalog-stage-all"]')?.getAttribute("aria-pressed"),
  }));
  ok("library.category-filter", !categoryFilter.synthetic && categoryFilter.normalize && categoryFilter.pressed === "true" && categoryFilter.allPressed === "false", JSON.stringify(categoryFilter));
  // Keyboard adds the second node (native button Enter).
  await page.getByTestId("add-node-org.flowra.example.normalize@0.1.0").focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  draft = await waitDraft(page, draftId, (value) => value.nodes.length === 2, "normalize node saved");
  const normId = draft.nodes.find((node) => node.plugin.id === NORMALIZE)?.id;
  assert.ok(normId, "normalize node id missing");
  await page.getByTestId("catalog-stage-all").click();

  // Keyboard-only connection through the output/input ports.
  await page.getByTestId(`port-out-${srcId}`).focus();
  await page.keyboard.press("Enter");
  await page.waitForFunction(() => (document.querySelector("#canvas-connect-status")?.textContent || "").includes("连线模式"));
  await page.getByTestId(`port-in-${normId}`).focus();
  await page.keyboard.press("Enter");
  await page.locator(`[data-testid="edge-${srcId}-${normId}"]`).waitFor({ state: "attached" });
  const keyboardConnect = await page.evaluate(() => ({ count: document.querySelector('[data-testid="canvas-count"]')?.textContent || "", status: document.querySelector("#canvas-connect-status")?.textContent || "" }));
  ok("ui.keyboard-port-connect", keyboardConnect.count.includes("2 个节点") && keyboardConnect.count.includes("1 条连线"), JSON.stringify(keyboardConnect));
  const edgeGeometry = await page.evaluate(() => {
    const line = document.querySelector(".canvas-edge .edge-line");
    const rect = line?.getBoundingClientRect();
    return { width: Math.round(rect?.width || 0), height: Math.round(rect?.height || 0), stroke: line ? getComputedStyle(line).stroke : "", lineCount: document.querySelectorAll(".canvas-edge .edge-line").length };
  });
  ok("ui.edge-svg-visible", (edgeGeometry.width + edgeGeometry.height) >= 12 && edgeGeometry.stroke !== "none" && edgeGeometry.lineCount === 1, JSON.stringify(edgeGeometry));
  // Configure source (prefix + read operation) and normalize (column/output).
  await clickNode(page, srcId);
  await page.getByTestId("node-io").waitFor({ state: "visible" });
  const nodeIo = await page.getByTestId("node-io").innerText();
  ok("ui.node-panel-io-description", nodeIo.includes("输入") && nodeIo.includes("输出") && nodeIo.includes("记录流"), nodeIo);
  await page.getByTestId("field-prefix").fill("  Ada  ");
  await page.getByTestId("source-operation").selectOption("read");
  await clickNode(page, normId);
  await page.getByTestId("field-column").selectOption("name");
  await page.getByTestId("field-output").fill("clean_v1");
  await page.locator(`[data-testid="edge-row-${srcId}-${normId}"]`).waitFor({ state: "attached" });
  const connectionPanel = await page.getByTestId("node-connections").innerText();
  ok("ui.node-panel-connection-selection", connectionPanel.includes("上游输入（1）") && connectionPanel.includes("下游输出（0）"), connectionPanel.slice(0, 240));
  draft = await saveAndWait(page, draftId);
  const normConfig = draft.nodes.find((node) => node.id === normId)?.config || {};
  const srcConfig = draft.nodes.find((node) => node.id === srcId)?.config || {};
  ok("ui.config-persisted", normConfig.column === "name" && normConfig.output === "clean_v1" && srcConfig.prefix === "  Ada  " && draft.edges.length === 1, JSON.stringify({ normConfig, srcConfig, edges: draft.edges }));

  // Reload / deep link keeps draft, selection context and edge.
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  await page.waitForFunction(() => new URLSearchParams(location.hash.split("?")[1] || "").get("node") === new URLSearchParams(location.hash.split("?")[1] || "").get("node"));
  const reopened = await page.evaluate(() => ({
    hash: location.hash, active: [...document.querySelectorAll("[data-canvas-node].active")].map((el) => el.dataset.nodeId),
    count: document.querySelector('[data-testid="canvas-count"]')?.textContent || "",
    column: document.querySelector('[data-testid="field-column"]')?.value || "",
    output: document.querySelector('[data-testid="field-output"]')?.value || "",
    pinned: document.querySelector('[data-testid="node-panel"] h2')?.textContent || "",
    hasEdge: Boolean(document.querySelector(`[data-testid="edge-${CSS.escape(document.querySelector("[data-canvas-node]")?.dataset.nodeId || "")}"]`)),
  }));
  ok("ui.reload-restores-draft-selection-edge", reopened.hash.includes(`draft=${draftId}`) && reopened.hash.includes(`node=${normId}`)
    && reopened.active.length === 1 && reopened.active[0] === normId && reopened.count.includes("2 个节点") && reopened.count.includes("1 条连线")
    && reopened.column === "name" && reopened.output === "clean_v1", JSON.stringify(reopened));

  // Modify -> undo -> redo with real history.
  await page.getByTestId("field-output").fill("clean_v2");
  await page.waitForFunction(() => document.querySelector("#save-state")?.textContent?.includes("未保存"));
  await clickNode(page, normId);
  await page.keyboard.press("Control+z");
  await page.waitForFunction(() => document.querySelector('[data-testid="field-output"]')?.value === "clean_v1");
  const afterUndo = await page.evaluate(() => ({ output: document.querySelector('[data-testid="field-output"]')?.value, redoEnabled: !document.querySelector('[data-testid="redo-button"]')?.disabled, undoTitle: document.querySelector('[data-testid="undo-button"]')?.title || "" }));
  await page.keyboard.press("Control+Shift+z");
  await page.waitForFunction(() => document.querySelector('[data-testid="field-output"]')?.value === "clean_v2");
  ok("ui.undo-redo-config", afterUndo.output === "clean_v1" && afterUndo.redoEnabled, JSON.stringify(afterUndo));
  await clickNode(page, srcId);
  await page.getByTestId("source-operation").selectOption("read");
  await clickNode(page, normId);
  ok("ui.redo-restores-config", (await page.getByTestId("field-output").inputValue()) === "clean_v2");

  // Copy / paste / delete via keyboard.
  await page.keyboard.press("Control+c");
  await page.keyboard.press("Control+v");
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 3);
  const pastedIds = await nodeIds(page);
  const pastedId = pastedIds.find((id) => ![srcId, normId].includes(id));
  assert.ok(pastedId, "pasted node id missing");
  const pastedInfo = await page.evaluate((id) => {
    const el = document.querySelector(`[data-canvas-node="${id}"]`);
    return { active: el?.classList.contains("active"), column: document.querySelector('[data-testid="field-column"]')?.value || "", output: document.querySelector('[data-testid="field-output"]')?.value || "" };
  }, pastedId);
  ok("ui.copy-paste-node", pastedInfo.active && pastedInfo.column === "name" && pastedInfo.output === "clean_v2", JSON.stringify(pastedInfo));
  await clickNode(page, pastedId);
  await page.keyboard.press("Delete");
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  ok("ui.delete-pasted-node", (await nodeIds(page)).length === 2);

  // Multi-select (Shift+click) and clear on empty canvas.
  await clickNode(page, srcId);
  await page.locator(`[data-canvas-node="${normId}"]`).click({ position: { x: 92, y: 22 }, modifiers: ["Shift"] });
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node].active").length === 2);
  const multi = await page.evaluate(() => ({ hash: location.hash, active: document.querySelectorAll("[data-canvas-node].active").length, total: document.querySelectorAll("[data-canvas-node]").length }));
  ok("ui.multi-select-shift-click", multi.active === 2 && multi.hash.includes("sel="), JSON.stringify(multi));
  await page.getByTestId("canvas-viewport").click({ position: { x: 30, y: 420 } });
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node].active").length === 0);
  ok("ui.empty-canvas-clears-selection", (await page.locator("[data-canvas-node].active").count()) === 0);

  // Drag a node with the mouse and persist its position.
  const beforeDrag = await readDraft(page, draftId);
  const beforePos = beforeDrag.nodes.find((node) => node.id === normId).position || { x: 260, y: 40 };
  const normBox = await page.locator(`[data-canvas-node="${normId}"]`).boundingBox();
  await page.mouse.move(normBox.x + 90, normBox.y + 18);
  await page.mouse.down();
  await page.mouse.move(normBox.x + 130, normBox.y + 46, { steps: 8 });
  await page.mouse.up();
  await page.waitForFunction(() => document.querySelector("#save-state")?.textContent?.includes("未保存"));
  draft = await saveAndWait(page, draftId);
  const afterPos = draft.nodes.find((node) => node.id === normId).position;
  ok("ui.mouse-drag-persists-position", afterPos && (afterPos.x !== beforePos.x || afterPos.y !== beforePos.y), JSON.stringify({ beforePos, afterPos }));

  // Keyboard move + zoom/fit/locate + shortcut help availability.
  await clickNode(page, normId);
  const beforeKeyPos = await page.evaluate((id) => { const el = document.querySelector(`[data-canvas-node="${id}"]`); return { top: el.style.top, left: el.style.left }; }, normId);
  await page.locator(`[data-canvas-node="${normId}"]`).focus();
  await page.keyboard.press("ArrowDown");
  await page.keyboard.press("Shift+ArrowRight");
  const afterKeyPos = await page.evaluate((id) => { const el = document.querySelector(`[data-canvas-node="${id}"]`); return { top: el.style.top, left: el.style.left }; }, normId);
  ok("ui.keyboard-move-node", parseFloat(afterKeyPos.top) === parseFloat(beforeKeyPos.top) + 12 && parseFloat(afterKeyPos.left) === parseFloat(beforeKeyPos.left) + 24, JSON.stringify({ beforeKeyPos, afterKeyPos }));
  const zoomBefore = await page.getByTestId("canvas-zoom").innerText();
  await page.getByTestId("canvas-zoom-in").click();
  const zoomIn = await page.getByTestId("canvas-zoom").innerText();
  await page.getByTestId("canvas-fit-button").click();
  const zoomFit = await page.evaluate(() => ({ zoom: document.querySelector("#canvas-viewport")?.dataset.zoom, panX: document.querySelector("#canvas-viewport")?.dataset.panX, panY: document.querySelector("#canvas-viewport")?.dataset.panY }));
  await page.getByTestId("canvas-locate-button").click();
  const zoomLocate = await page.evaluate(() => ({ panX: document.querySelector("#canvas-viewport")?.dataset.panX, panY: document.querySelector("#canvas-viewport")?.dataset.panY }));
  ok("ui.zoom-fit-locate", parseInt(zoomIn, 10) > parseInt(zoomBefore, 10) && zoomFit.zoom && zoomLocate.panX !== zoomFit.panX, JSON.stringify({ zoomBefore, zoomIn, zoomFit, zoomLocate }));
  await page.getByTestId("shortcut-help-button").click();
  await page.getByTestId("shortcut-help-dialog").waitFor({ state: "visible" });
  const help = await page.evaluate(() => ({
    rows: [...document.querySelectorAll('[data-testid^="shortcut-row-"]')].map((el) => ({ keys: el.querySelector(".shortcut-keys")?.textContent || "", available: el.dataset.available, text: el.innerText })),
    aria: document.querySelector('[data-testid="shortcut-help-dialog"]')?.getAttribute("aria-label") || "",
  }));
  const redoRow = help.rows.find((row) => row.keys.includes("Ctrl+Shift+Z"));
  const copyRow = help.rows.find((row) => row.keys === "Ctrl+C");
  const deleteRow = help.rows.find((row) => row.keys.includes("Delete"));
  ok("ui.shortcut-help-availability",
    help.rows.length >= 12 && redoRow && redoRow.available === "false" && redoRow.text.includes("当前没有可重做操作")
    && copyRow && copyRow.available === "true" && copyRow.text.includes("已选") && deleteRow && deleteRow.available === "true"
    && help.aria.includes("快捷键"),
    JSON.stringify({ count: help.rows.length, redoRow, copyRow, deleteRow }).slice(0, 900));
  await shot("shortcut-help-1440.png", { dir: extraDir });
  await page.keyboard.press("Escape");
  await page.getByTestId("shortcut-help-dialog").waitFor({ state: "detached" });
  await page.waitForFunction(() => document.activeElement?.dataset?.testid === "shortcut-help-button");
  ok("ui.shortcut-help-focus-return", await page.evaluate(() => document.activeElement?.dataset?.testid === "shortcut-help-button"));
  draft = await saveAndWait(page, draftId);

  // Reload again to restore persisted positions/config, then add the sink node.
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  draft = await readDraft(page, draftId);
  const reloadedPos = draft.nodes.find((node) => node.id === normId).position;
  ok("ui.reload-persists-dragged-keyboard-position", reloadedPos && reloadedPos.x === afterKeyPos.left.replace("px", "") * 1 && reloadedPos.y === afterKeyPos.top.replace("px", "") * 1, JSON.stringify({ reloadedPos, afterKeyPos }));

  await page.getByTestId("catalog-search").fill("t05");
  await page.getByTestId("plugin-card-org.flowra.test.t05-sink@0.1.0").waitFor({ state: "visible" });
  const sinkCompat = await page.evaluate(() => ({
    compat: document.querySelector('[data-testid="plugin-compat-org.flowra.test.t05-sink@0.1.0"]')?.innerText || "",
    io: document.querySelector('[data-testid="plugin-io-org.flowra.test.t05-sink@0.1.0"]')?.innerText || "",
  }));
  ok("library.sink-preview-and-publish-limits", sinkCompat.compat.includes("不预览") && sinkCompat.compat.includes("T24/T29") && sinkCompat.io.includes("记录流"), JSON.stringify(sinkCompat));
  await page.getByTestId("add-node-org.flowra.test.t05-sink@0.1.0").click();
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 3);
  draft = await waitDraft(page, draftId, (value) => value.nodes.length === 3, "sink node saved");
  const sinkId = draft.nodes.find((node) => node.plugin.id === SINK)?.id;
  assert.ok(sinkId, "sink node id missing");
  const markerDir = path.join(tmp, "t07-sink-marker");
  fs.mkdirSync(markerDir, { recursive: true });
  await clickNode(page, sinkId);
  await page.getByTestId("field-state_dir").fill(markerDir);
  await page.getByTestId("field-fail_syncs").fill("t07-nowrite");
  await page.getByTestId("catalog-search").fill("");
  // Move the new sink node into free canvas space with the keyboard before wiring it.
  await page.locator(`[data-canvas-node="${sinkId}"]`).focus();
  for (let i = 0; i < 4; i += 1) await page.keyboard.press("Shift+ArrowRight");
  for (let i = 0; i < 2; i += 1) await page.keyboard.press("Shift+ArrowDown");
  // Mouse drag: normalize output port -> sink input port.
  const outBox = await page.getByTestId(`port-out-${normId}`).boundingBox();
  const inBox = await page.getByTestId(`port-in-${sinkId}`).boundingBox();
  const fromPort = { x: outBox.x + outBox.width / 2, y: outBox.y + outBox.height / 2 };
  const toPort = { x: inBox.x + inBox.width / 2, y: inBox.y + inBox.height / 2 };
  await page.mouse.move(fromPort.x - 2, fromPort.y);
  await page.mouse.down();
  await page.mouse.move((fromPort.x + toPort.x) / 2, (fromPort.y + toPort.y) / 2, { steps: 6 });
  await page.mouse.move(toPort.x, toPort.y, { steps: 6 });
  await page.mouse.up();
  await page.waitForFunction((sink) => Boolean(document.querySelector(`[data-testid="edge-${CSS.escape(sink)}"]`)) || document.querySelectorAll('[data-testid^="edge-"]').length >= 2, sinkId, { timeout: 8000 }).catch(() => {});
  await page.waitForFunction(() => document.querySelectorAll('[data-testid^="edge-"][data-edge-key]').length >= 2, null, { timeout: 8000 });
  await waitDiagnostics(page, (state) => state.issues.some((issue) => issue.code === "unsupported_plugin_kind"), "sink publish diagnostic");
  const sinkDiag = await waitDiagnostics(page, (state) => state.issues.some((issue) => issue.code === "unsupported_plugin_kind"), "sink publish blocker");
  ok("ui.sink-connected-and-diagnosed", sinkDiag.issues.some((issue) => issue.code === "unsupported_plugin_kind" && issue.text.includes("T24/T29")) && sinkDiag.summary.includes("阻断"), JSON.stringify(sinkDiag).slice(0, 500));

  // Workflow preview: source read -> normalize transform -> sink skipped (zero target writes).
  await clickNode(page, srcId);
  await page.getByTestId("source-operation").selectOption("read");
  const previewCountBefore = report.previewRequests.length;
  await page.getByTestId("workflow-preview-run").click();
  await page.waitForFunction(() => {
    const text = document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "";
    return ["已完成", "有步骤失败", "已阻断", "已取消"].some((value) => text.includes(value));
  }, null, { timeout: 40000 });
  const previewState = await page.evaluate(() => ({
    status: document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "",
    steps: [...document.querySelectorAll(".workflow-step")].map((el) => ({ id: el.dataset.testid, status: el.dataset.status, text: el.innerText })),
    worker: [...document.querySelectorAll('[data-testid^="workflow-step-worker-"]')].map((el) => el.textContent),
  }));
  const stepOf = (id) => previewState.steps.find((step) => step.id === `workflow-step-${id}`);
  const srcStep = stepOf(srcId), normStep = stepOf(normId), sinkStep = stepOf(sinkId);
  ok("ui.workflow-preview-real-worker-steps",
    previewState.status.includes("已完成") && previewState.steps.length === 3
    && srcStep?.status === "completed" && normStep?.status === "completed" && sinkStep?.status === "skipped"
    && previewState.worker.some((text) => text.includes("Worker worker-a"))
    && normStep.text.includes("输入") && normStep.text.includes("3 条记录")
    && normStep.text.includes("clean_v2") && normStep.text.includes("Ada")
    && sinkStep.text.includes("目标端零写入") && sinkStep.text.includes("写入目标未执行"),
    JSON.stringify(previewState).slice(0, 1400));
  const previewRequests = report.previewRequests.slice(previewCountBefore);
  ok("preview.chain-requests-only-executable-nodes", previewRequests.length === 2
    && previewRequests.every((entry) => entry.plugin !== `${SINK}@0.1.0` && !["apply", "snapshot"].includes(entry.operation))
    && previewRequests.some((entry) => entry.plugin === `${SYNTHETIC}@0.1.0` && entry.operation === "read")
    && previewRequests.some((entry) => entry.plugin === `${NORMALIZE}@0.1.0` && entry.operation === "transform"),
    JSON.stringify(previewRequests));
  const jobsAfterPreview = (await api(page, "GET", "/api/v1/jobs?limit=200", undefined, 200)).body.result.items || [];
  ok("preview.zero-target-write-no-sink-or-apply-jobs",
    !jobsAfterPreview.some((job) => job.plugin?.id === SINK)
    && fs.readdirSync(markerDir).length === 0,
    JSON.stringify({ jobs: jobsAfterPreview.map((job) => ({ plugin: job.plugin?.id })), marker: fs.readdirSync(markerDir) }));
  const jobsAfterPreviewCount = jobsAfterPreview.length;
  await page.getByTestId("workflow-preview-card").scrollIntoViewIfNeeded();
  await shot("04-builder-workflow-preview-light-1440.png", { keepScroll: true });

  // Step error: column "text" exists in the transform sample but not in the upstream source records.
  await clickNode(page, normId);
  await page.getByTestId("field-column").selectOption("text");
  await page.getByTestId("workflow-preview-run").click();
  await page.waitForFunction(() => {
    const text = document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "";
    return ["已完成", "有步骤失败", "已阻断", "已取消"].some((value) => text.includes(value));
  }, null, { timeout: 40000 });
  const errorStep = await page.evaluate((nodeId) => {
    const el = document.querySelector('[data-testid="workflow-step-error-' + CSS.escape(nodeId) + '"]');
    return { status: document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "", errorText: el?.innerText || "" };
  }, normId);
  await clickNode(page, normId);
  const fieldError = await page.evaluate(() => {
    const wrapper = document.querySelector('.field[data-field="column"]');
    return {
      invalid: wrapper?.classList.contains("invalid"), aria: wrapper?.querySelector("select")?.getAttribute("aria-invalid"),
      error: wrapper?.querySelector(".field-error")?.textContent || "",
      value: document.querySelector('[data-testid="field-column"]')?.value,
      previewStatus: document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "",
    };
  });
  ok("preview.field-error-inline-and-step",
    errorStep.status.includes("有步骤失败") && fieldError.invalid && fieldError.aria === "true"
    && fieldError.error.includes("unknown_column") && fieldError.error.includes("/input/records/0/text") && fieldError.value === "text",
    JSON.stringify({ errorStep, fieldError }).slice(0, 1200));
  await page.getByTestId("workflow-preview-card").scrollIntoViewIfNeeded();
  await shot("preview-field-error-1440.png", { dir: extraDir, keepScroll: true });
  // Fix the field and rerun: errors clear and the chain completes again.
  await clickNode(page, normId);
  await page.getByTestId("field-column").selectOption("name");
  await page.getByTestId("workflow-preview-run").click();
  await page.waitForFunction(() => {
    const text = document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "";
    return ["已完成", "有步骤失败", "已阻断", "已取消"].some((value) => text.includes(value));
  }, null, { timeout: 40000 });
  const fixedState = await page.evaluate(() => ({
    status: document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "",
    errorVisible: Boolean(document.querySelector('[data-testid^="workflow-step-error-"]')),
    invalid: document.querySelector('.field[data-field="column"]')?.classList.contains("invalid") || false,
    column: document.querySelector('[data-testid="field-column"]')?.value,
  }));
  ok("preview.fix-field-then-success", fixedState.status.includes("已完成") && !fixedState.errorVisible && !fixedState.invalid && fixedState.column === "name", JSON.stringify(fixedState));
  draft = await saveAndWait(page, draftId);
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.getByTestId("canvas-fit-button").click();
  await shot("01-builder-canvas-light-1440.png", { keepScroll: true });

  // Publish preflight is blocked while the sink node is present; nothing is published.
  await page.getByTestId("publish-plan-button").click();
  await page.getByTestId("publish-result").waitFor({ state: "visible", timeout: 12000 });
  const blockedPublish = await page.evaluate(() => ({
    result: document.querySelector('[data-testid="publish-result"]')?.innerText || "",
    plans: null,
  }));
  const plansWhileBlocked = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  ok("publish.blocked-by-diagnostics-no-plan", blockedPublish.result.includes("发布已阻断") && plansWhileBlocked.length === 0, JSON.stringify({ result: blockedPublish.result, plans: plansWhileBlocked }));
  const diagForBlock = await waitDiagnostics(page, (state) => state.issues.some((issue) => issue.code === "unsupported_plugin_kind"), "diagnostics before publish");
  ok("publish.blocked-diagnostics-located", diagForBlock.issues.some((issue) => issue.code === "unsupported_plugin_kind" && issue.text.includes("修复建议")), JSON.stringify(diagForBlock).slice(0, 500));

  // Remove the sink node: diagnostics turn clean and publishing works.
  await clickNode(page, sinkId);
  await page.keyboard.press("Delete");
  await page.waitForFunction(() => document.querySelectorAll("[data-canvas-node]").length === 2);
  const cleanDiag = await waitDiagnostics(page, (state) => state.summary.includes("未发现阻断问题"), "clean diagnostics after removing sink");
  ok("diagnostics.clean-after-fix", cleanDiag.issues.length === 0 && cleanDiag.summary.includes("可发布"), JSON.stringify(cleanDiag));
  await saveAndWait(page, draftId);
  const draftBeforePublish = await readDraft(page, draftId);
  const jobsBeforePublish = (await api(page, "GET", "/api/v1/jobs?limit=200", undefined, 200)).body.result.items || [];
  const previewRequestsBeforePublish = report.previewRequests.length;
  await page.getByTestId("publish-plan-button").click();
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "visible", timeout: 15000 });
  const publishDialog = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="publish-confirm-dialog"]')?.innerText || "",
    preflight: document.querySelector('[data-testid="publish-preflight"]')?.innerText || "",
    impact: document.querySelector('[data-testid="publish-impact"]')?.innerText || "",
    focusedInside: Boolean(document.querySelector('[data-testid="publish-confirm-dialog"]')?.contains(document.activeElement)),
  }));
  ok("publish.confirm-shows-pins-digest-and-impact",
    publishDialog.preflight.includes("固定插件版本") && publishDialog.preflight.includes(`${NORMALIZE}@0.1.0`)
    && publishDialog.preflight.includes(`${SYNTHETIC}@0.1.0`) && publishDialog.preflight.includes("规范化摘要")
    && publishDialog.impact.includes("不启动") && publishDialog.impact.includes("不写目标") && publishDialog.impact.includes("不会改变已发布版本")
    && publishDialog.focusedInside,
    JSON.stringify(publishDialog).slice(0, 1400));
  await shot("07-builder-publish-confirm-light-1440.png");
  // Focus trap + Escape cancels without publishing.
  for (let i = 0; i < 3; i += 1) {
    await page.keyboard.press("Tab");
    const inside = await page.evaluate(() => Boolean(document.querySelector('[data-testid="publish-confirm-dialog"]')?.contains(document.activeElement)));
    ok(`publish.dialog-focus-trap-${i}`, inside);
  }
  await page.keyboard.press("Escape");
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "detached" });
  await page.waitForFunction(() => document.activeElement?.dataset?.testid === "publish-plan-button");
  const plansAfterCancel = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  ok("publish.cancel-no-version-and-focus-return", plansAfterCancel.length === 0 && await page.evaluate(() => document.activeElement?.dataset?.testid === "publish-plan-button"));
  // Confirm publish.
  await page.getByTestId("publish-plan-button").click();
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("publish-confirm").click();
  await page.getByTestId("publish-result").waitFor({ state: "visible", timeout: 20000 });
  let plans = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  const published1 = plans[0];
  const draftAfterPublish = await readDraft(page, draftId);
  const jobsAfterPublish = (await api(page, "GET", "/api/v1/jobs?limit=200", undefined, 200)).body.result.items || [];
  ok("publish.creates-immutable-v1-without-jobs",
    plans.length === 1 && published1.version === 1 && published1.planId === `${draftId}@1` && /^[0-9a-f]{64}$/.test(published1.digest)
    && published1.nodeCount === 2 && draftAfterPublish.revision === draftBeforePublish.revision
    && jobsAfterPublish.length === jobsBeforePublish.length && report.previewRequests.length === previewRequestsBeforePublish,
    JSON.stringify({ plans, draftBefore: draftBeforePublish.revision, draftAfter: draftAfterPublish.revision, jobsBefore: jobsBeforePublish.length, jobsAfter: jobsAfterPublish.length }).slice(0, 1200));
  const plan1 = runFlowra(["--config", coordinatorConfig, "resources", "get", "plan", `${draftId}@1`, "--json"]).body?.result?.resource;
  const normPin1 = plan1?.nodes?.find((node) => node.id === normId)?.plugin;
  ok("publish.v1-pins-plugin-version-and-digest",
    normPin1?.id === NORMALIZE && normPin1?.version === "0.1.0" && normPin1?.digest === installed.normalize.digest
    && plan1?.nodes?.find((node) => node.id === srcId)?.plugin?.version === "0.1.0" && plan1?.digest === published1.digest,
    JSON.stringify({ normPin1, installed: installed.normalize.digest, digest: plan1?.digest }));
  const publishedText = await page.getByTestId("publish-result").innerText();
  ok("ui.publish-result-shows-plan", publishedText.includes(`${draftId}@1`) && publishedText.includes("不可变版本"), publishedText);
  await page.getByTestId("published-plans").waitFor({ state: "visible" });
  ok("ui.published-plans-list-visible", (await page.getByTestId(`published-plan-${draftId}@1`).count()) === 1);

  // Idempotent republish.
  await page.getByTestId("publish-plan-button").click();
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "visible", timeout: 15000 });
  await page.getByTestId("publish-confirm").click();
  await page.waitForFunction(() => (document.querySelector('[data-testid="publish-result"]')?.innerText || "").includes("幂等"), null, { timeout: 20000 });
  plans = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  ok("publish.idempotent-same-digest", plans.length === 1 && plans[0].version === 1 && plans[0].digest === published1.digest, JSON.stringify(plans));

  // Change the transform to v0.2.0: v1 stays immutable, v2 pins the new artifact.
  await clickNode(page, normId);
  await page.getByTestId("version-select").selectOption("0.2.0");
  await page.getByTestId("version-prompt").waitFor({ state: "visible" });
  const versionPromptText = await page.getByTestId("version-prompt").innerText();
  await page.getByTestId("confirm-version-switch").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="version-select"]')?.value === "0.2.0");
  draft = await saveAndWait(page, draftId);
  ok("ui.version-switch-keeps-config",
    draft.nodes.find((node) => node.id === normId)?.plugin?.version === "0.2.0"
    && draft.nodes.find((node) => node.id === normId)?.config?.column === "name"
    && draft.nodes.find((node) => node.id === normId)?.config?.output === "clean_v2"
    && versionPromptText.includes("v0.2.0"),
    JSON.stringify({ versionPromptText: versionPromptText.slice(0, 160), node: draft.nodes.find((node) => node.id === normId) }));
  await waitDiagnostics(page, (state) => state.summary.includes("未发现阻断问题"), "diagnostics after version switch");
  await page.getByTestId("publish-plan-button").click();
  await page.getByTestId("publish-confirm-dialog").waitFor({ state: "visible", timeout: 15000 });
  const preflight2 = await page.getByTestId("publish-preflight").innerText();
  await page.getByTestId("publish-confirm").click();
  await page.waitForFunction((task) => Boolean(document.querySelector(`[data-testid="published-plan-${CSS.escape(task)}@2"]`)), draftId, { timeout: 20000 });
  plans = (await api(page, "GET", `/api/v1/plans?taskId=${encodeURIComponent(draftId)}`, undefined, 200)).body.result.items || [];
  const plan1After = runFlowra(["--config", coordinatorConfig, "resources", "get", "plan", `${draftId}@1`, "--json"]).body?.result?.resource;
  const plan2 = runFlowra(["--config", coordinatorConfig, "resources", "get", "plan", `${draftId}@2`, "--json"]).body?.result?.resource;
  ok("publish.v2-pins-v2-and-v1-unchanged",
    plans.length === 2 && plans.some((plan) => plan.version === 2) && preflight2.includes(`${NORMALIZE}@0.2.0`)
    && plan2.nodes.find((node) => node.id === normId).plugin.version === "0.2.0"
    && plan2.nodes.find((node) => node.id === normId).plugin.digest === installed.normalize2.digest
    && plan2.digest !== plan1.digest
    && plan1After.digest === plan1.digest && plan1After.nodes.find((node) => node.id === normId).plugin.version === "0.1.0"
    && plan1After.nodes.find((node) => node.id === normId).plugin.digest === installed.normalize.digest,
    JSON.stringify({ plans, preflight2: preflight2.slice(0, 200), plan1: plan1After?.digest, plan2: plan2?.digest, pins: plan2?.nodes?.map((node) => node.plugin) }).slice(0, 1200));

  /* 6. Structural diagnostics on a deliberately invalid draft (nothing is truncated or silently fixed). */
  const invalidPayload = {
    id: "t07-invalid",
    name: "T07 诊断草稿",
    nodes: [
      { id: "src", plugin: { id: SYNTHETIC, version: "0.1.0" }, config: { count: 3, prefix: "row" } },
      { id: "a", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "clean_a" } },
      { id: "b", plugin: { id: NORMALIZE, version: "0.1.0" }, config: {} },
      { id: "orphan", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "clean_o" } },
      { id: "ghost", plugin: { id: MISSING, version: "0.9.9" }, config: { keep: true } },
      { id: "sink", plugin: { id: SINK, version: "0.1.0" }, config: { state_dir: markerDir } },
    ],
    edges: [
      { from: "src", to: "a" },
      { from: "a", to: "b" },
      { from: "b", to: "a" },
      { from: "a", to: "src" },
      { from: "sink", to: "b" },
    ],
  };
  const invalidCreated = await api(page, "POST", "/api/v1/drafts", invalidPayload, 200);
  assert.equal(invalidCreated.body.result.id, "t07-invalid");
  await openBuilder(page, "t07-invalid", "ghost");
  await page.locator("[data-canvas-node]").first().waitFor({ state: "visible", timeout: 20000 });
  const invalidDiag = await waitDiagnostics(page, (state) => state.issues.length >= 6 && state.issues.some((issue) => issue.code === "plugin_not_found"), "invalid draft diagnostics", 15000);
  const diagCodes = new Set(invalidDiag.issues.map((issue) => issue.code));
  const requiredCodes = ["cycle_detected", "invalid_edge", "unsupported_plugin_kind", "missing_input", "plugin_not_found", "too_many_inputs", "required_field"];
  ok("diagnostics.all-problem-classes-located", requiredCodes.every((code) => diagCodes.has(code)), JSON.stringify(invalidDiag.issues.map((issue) => ({ code: issue.code, path: issue.path }))));
  const ghostNode = await page.evaluate(() => ({
    text: document.querySelector('[data-canvas-node="ghost"]')?.innerText || "",
    raw: document.querySelector('[data-testid="raw-config"]')?.innerText || "",
    missing: Boolean(document.querySelector('[data-testid="missing-plugin"]')),
    issues: document.querySelector('[data-canvas-node="ghost"] [data-node-issue]')?.textContent || "",
    hasError: Boolean(document.querySelector('[data-canvas-node="ghost"]')?.classList.contains("has-error")),
  }));
  ok("diagnostics.missing-plugin-visible-and-preserved", ghostNode.missing && ghostNode.hasError && ghostNode.raw.includes("keep") && ghostNode.issues.includes("问题"), JSON.stringify(ghostNode));
  const issueFor = (code) => invalidDiag.issues.find((issue) => issue.code === code);
  ok("diagnostics.have-suggestion-and-location",
    ["cycle_detected", "invalid_edge", "unsupported_plugin_kind", "missing_input", "plugin_not_found", "too_many_inputs", "required_field"].every((code) => {
      const issue = issueFor(code);
      return issue && issue.text.includes("修复建议") && issue.path && issue.text.includes("建议");
    }), JSON.stringify(invalidDiag.issues.map((issue) => issue.code)));
  // Locate from diagnostics: missing input -> orphan node; field error -> focus the config field.
  await page.getByTestId("diagnostic-locate-0").scrollIntoViewIfNeeded();
  const orphanIssueIndex = invalidDiag.issues.findIndex((issue) => issue.code === "missing_input");
  await page.getByTestId("diagnostics-card").scrollIntoViewIfNeeded();
  await shot("03-builder-diagnostics-light-1440.png", { keepScroll: true });
  await page.locator(`[data-testid="diagnostic-locate-${orphanIssueIndex}"]`).click();
  await page.waitForFunction(() => new URLSearchParams(location.hash.split("?")[1] || "").get("node") === "orphan");
  const orphanSelected = await page.evaluate(() => ({ active: document.querySelector("[data-canvas-node].active")?.dataset.nodeId, title: document.querySelector('[data-testid="node-panel"] h2')?.textContent || "" }));
  ok("diagnostics.locate-node", orphanSelected.active === "orphan", JSON.stringify(orphanSelected));
  // Preview and publish are blocked without creating jobs or plans.
  const previewBeforeInvalid = report.previewRequests.length;
  await page.getByTestId("workflow-preview-run").click();
  await page.waitForFunction(() => (document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "").includes("已阻断"), null, { timeout: 12000 });
  await page.getByTestId("publish-plan-button").click();
  await page.getByTestId("publish-result").waitFor({ state: "visible", timeout: 12000 });
  const invalidBlocked = await page.evaluate(() => ({ preview: document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "", publish: document.querySelector('[data-testid="publish-result"]')?.innerText || "" }));
  const invalidAfter = await readDraft(page, "t07-invalid");
  ok("diagnostics.block-preview-publish-without-mutation",
    invalidBlocked.preview.includes("已阻断") && invalidBlocked.publish.includes("发布已阻断")
    && report.previewRequests.length === previewBeforeInvalid
    && invalidAfter.nodes.length === 6 && invalidAfter.edges.length === 5
    && invalidAfter.nodes.find((node) => node.id === "ghost")?.plugin?.id === MISSING
    && invalidAfter.nodes.find((node) => node.id === "ghost")?.config?.keep === true
    && invalidAfter.nodes.find((node) => node.id === "b")?.config?.column === undefined,
    JSON.stringify({ invalidBlocked, nodes: invalidAfter.nodes.length, edges: invalidAfter.edges.length }));

  /* 7. Conflict comparison: never overwrite another editor's newer revision. */
  const conflictCreated = await api(page, "POST", "/api/v1/drafts", {
    id: "t07-conflict", name: "T07 冲突草稿",
    nodes: [{ id: "n1", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "clean_base" } }],
    edges: [],
  }, 200);
  assert.equal(conflictCreated.body.result.revision, 1);
  await openBuilder(page, "t07-conflict", "n1");
  await page.getByTestId("field-output").waitFor({ state: "visible" });
  // Another editor updates the draft to revision 2 through the same API.
  const serverUpdate = await api(page, "PUT", "/api/v1/drafts/t07-conflict", {
    name: "服务器修订", expectedRevision: 1,
    nodes: [{ id: "n1", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "server_clean" } }], edges: [],
  }, 200);
  assert.equal(serverUpdate.body.result.revision, 2);
  await page.getByTestId("draft-name").fill("本机修订");
  await page.getByTestId("field-output").fill("local_clean");
  await page.getByTestId("save-draft").click();
  await page.getByTestId("draft-conflict-dialog").waitFor({ state: "visible", timeout: 15000 });
  const conflict = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="draft-conflict-dialog"]')?.innerText || "",
    localRevision: document.querySelector('[data-testid="conflict-local-revision"]')?.textContent || "",
    serverRevision: document.querySelector('[data-testid="conflict-server-revision"]')?.textContent || "",
    items: [...document.querySelectorAll('[data-testid^="conflict-item-"]')].map((el) => ({ kind: el.dataset.kind, text: el.innerText })),
    store: { ...localStorage },
  }));
  const serverDuringConflict = await readDraft(page, "t07-conflict");
  ok("conflict.dialog-shows-local-vs-server-diff",
    conflict.localRevision.includes("本机修改") && conflict.localRevision.includes("基于修订 1")
    && conflict.serverRevision.includes("服务器当前") && conflict.serverRevision.includes("修订 2")
    && conflict.items.some((item) => item.kind === "name" && item.text.includes("本机修订") && item.text.includes("服务器修订"))
    && conflict.items.some((item) => item.kind === "node-config" && item.text.includes("local_clean") && item.text.includes("server_clean")),
    JSON.stringify({ localRevision: conflict.localRevision, serverRevision: conflict.serverRevision, items: conflict.items.map((item) => item.kind) }));
  ok("conflict.server-draft-not-overwritten",
    serverDuringConflict.revision === 2 && serverDuringConflict.name === "服务器修订"
    && serverDuringConflict.nodes[0].config.output === "server_clean",
    JSON.stringify({ revision: serverDuringConflict.revision, name: serverDuringConflict.name, output: serverDuringConflict.nodes[0].config.output }));
  await shot("05-builder-conflict-compare-light-1440.png");
  // Focus trap, then save local edits as a copy; the server draft stays at revision 2.
  for (let i = 0; i < 3; i += 1) {
    await page.keyboard.press("Tab");
    const inside = await page.evaluate(() => Boolean(document.querySelector('[data-testid="draft-conflict-dialog"]')?.contains(document.activeElement)));
    ok(`conflict.dialog-focus-trap-${i}`, inside);
  }
  await page.getByTestId("conflict-save-copy").click();
  await page.waitForFunction(() => {
    const id = new URLSearchParams(location.hash.split("?")[1] || "").get("draft");
    return id && id !== "t07-conflict";
  }, null, { timeout: 15000 });
  const copyId = new URLSearchParams(new URL(page.url()).hash.split("?")[1] || "").get("draft");
  const copyDraft = await waitDraft(page, copyId, (value) => value.revision >= 1, "copy draft created");
  const serverAfterCopy = await readDraft(page, "t07-conflict");
  ok("conflict.save-copy-preserves-local-and-server",
    copyDraft.name.includes("本机修订") && copyDraft.name.includes("本机副本") && copyDraft.nodes[0].config.output === "local_clean"
    && serverAfterCopy.revision === 2 && serverAfterCopy.name === "服务器修订" && serverAfterCopy.nodes[0].config.output === "server_clean",
    JSON.stringify({ copy: { id: copyId, name: copyDraft.name, output: copyDraft.nodes[0].config.output }, server: { revision: serverAfterCopy.revision, name: serverAfterCopy.name, output: serverAfterCopy.nodes[0].config.output } }));

  // Second conflict: load the server version, discarding local edits.
  await openBuilder(page, "t07-conflict", "n1");
  await page.getByTestId("field-output").waitFor({ state: "visible" });
  await api(page, "PUT", "/api/v1/drafts/t07-conflict", {
    name: "服务器修订 3", expectedRevision: 2,
    nodes: [{ id: "n1", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "server_clean_3" } }], edges: [],
  }, 200);
  await page.getByTestId("field-output").fill("local_again");
  await page.getByTestId("save-draft").click();
  await page.getByTestId("draft-conflict-dialog").waitFor({ state: "visible", timeout: 15000 });
  const conflict2 = await page.evaluate(() => ({ local: document.querySelector('[data-testid="conflict-local-revision"]')?.textContent || "", server: document.querySelector('[data-testid="conflict-server-revision"]')?.textContent || "" }));
  await page.getByTestId("conflict-load-server").click();
  await page.getByTestId("draft-conflict-dialog").waitFor({ state: "detached", timeout: 15000 });
  await waitFor(async () => (await page.evaluate(() => document.querySelector('#draft-revision')?.textContent || "")).includes("修订 3"), "server revision 3 loaded", 12000, 150);
  const loadedServer = await page.evaluate(() => ({ output: document.querySelector('[data-testid="field-output"]')?.value, name: document.querySelector('[data-testid="draft-name"]')?.value, revision: document.querySelector('#draft-revision')?.textContent || "" }));
  const serverAfterLoad = await readDraft(page, "t07-conflict");
  ok("conflict.load-server-version", conflict2.local.includes("基于修订 2") && conflict2.server.includes("修订 3")
    && loadedServer.output === "server_clean_3" && loadedServer.name === "服务器修订 3" && loadedServer.revision.includes("修订 3")
    && serverAfterLoad.revision === 3 && serverAfterLoad.nodes[0].config.output === "server_clean_3",
    JSON.stringify({ conflict2, loadedServer, serverAfterLoad: serverAfterLoad.revision }));

  /* 8. Offline autosave + local backup recovery. */
  const offlineCreated = await api(page, "POST", "/api/v1/drafts", {
    id: "t07-offline", name: "T07 离线草稿",
    nodes: [
      { id: "src", plugin: { id: SYNTHETIC, version: "0.1.0" }, config: { count: 3, prefix: "row" } },
      { id: "n1", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "clean_base" } },
    ],
    edges: [{ from: "src", to: "n1" }],
  }, 200);
  assert.equal(offlineCreated.body.result.revision, 1);
  await openBuilder(page, "t07-offline", "n1");
  await page.getByTestId("field-output").waitFor({ state: "visible" });
  let offlineMode = false;
  const putPattern = /\/api\/v1\/drafts\/t07-offline$/;
  await page.route(putPattern, async (route) => {
    if (route.request().method() === "PUT" && offlineMode) await route.abort("failed");
    else await route.continue();
  });
  offlineMode = true;
  await page.getByTestId("draft-name").fill("离线本机修改");
  await page.getByTestId("field-output").fill("offline_clean");
  await page.waitForFunction(() => {
    const text = document.querySelector("#save-state")?.textContent || "";
    return text.includes("本机暂存") && (text.includes("离线") || text.includes("等待自动保存"));
  }, null, { timeout: 12000 });
  await page.waitForFunction(() => (document.querySelector("#save-state")?.textContent || "").includes("离线"), null, { timeout: 12000 });
  const offlineState = await page.evaluate(() => ({
    state: document.querySelector("#save-state")?.textContent || "",
    dataState: document.querySelector("#save-state")?.dataset.state,
    keys: Object.keys(localStorage).filter((key) => key.startsWith("flowra-studio-draft-backup:")),
  }));
  const serverBeforeOfflineRecovery = await readDraft(page, "t07-offline");
  ok("offline.edit-kept-locally-server-unchanged",
    offlineState.state.includes("离线") && (offlineState.state.includes("暂存本机") || offlineState.state.includes("本机暂存")) && offlineState.keys.length >= 1
    && serverBeforeOfflineRecovery.revision === 1 && serverBeforeOfflineRecovery.name === "T07 离线草稿" && serverBeforeOfflineRecovery.nodes[1].config.output === "clean_base",
    JSON.stringify({ offlineState, server: { revision: serverBeforeOfflineRecovery.revision, name: serverBeforeOfflineRecovery.name } }));
  const backupValue = await page.evaluate(() => {
    const key = Object.keys(localStorage).find((item) => item.startsWith("flowra-studio-draft-backup:") && item.endsWith(":t07-offline"));
    return key ? JSON.parse(localStorage.getItem(key)) : null;
  });
  ok("offline.local-backup-contains-unsaved-draft",
    backupValue?.draftId === "t07-offline" && backupValue?.baseRevision === 1
    && backupValue?.draft?.name === "离线本机修改" && backupValue?.draft?.nodes?.find((node) => node.id === "n1")?.config?.output === "offline_clean"
    && backupValue?.draft?.edges?.length === 1,
    JSON.stringify(backupValue).slice(0, 600));
  // Reload while offline; the retained backup must offer recovery instead of silently losing edits.
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.getByTestId("recovery-dialog").waitFor({ state: "visible", timeout: 20000 });
  const recovery = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="recovery-dialog"]')?.innerText || "",
    local: document.querySelector('[data-testid="conflict-local-revision"]')?.textContent || "",
    server: document.querySelector('[data-testid="conflict-server-revision"]')?.textContent || "",
    items: [...document.querySelectorAll('[data-testid^="conflict-item-"]')].map((el) => el.dataset.kind),
    restoreVisible: Boolean(document.querySelector('[data-testid="recovery-restore"]')),
    title: document.querySelector('[data-testid="recovery-dialog"] h2')?.textContent || "",
  }));
  ok("recovery.dialog-after-reload",
    recovery.title.includes("本机未同步") && recovery.local.includes("基于修订 1") && recovery.server.includes("修订 1")
    && recovery.items.includes("name") && recovery.items.includes("node-config") && recovery.restoreVisible,
    JSON.stringify(recovery).slice(0, 800));
  await page.evaluate(() => document.getElementById("mode-toggle").click());
  await page.locator("html[data-mode=dark]").waitFor();
  await shot("06-builder-recovery-offline-dark-1440.png");
  await page.evaluate(() => document.getElementById("mode-toggle").click());
  await page.locator("html[data-mode=light]").waitFor();
  await page.unroute(putPattern);
  offlineMode = false;
  await page.getByTestId("recovery-restore").click();
  await page.getByTestId("recovery-dialog").waitFor({ state: "detached", timeout: 15000 });
  const recovered = await waitDraft(page, "t07-offline", (value) => value.revision >= 2 && value.name === "离线本机修改", "offline draft synced after restore", 15000);
  await page.waitForFunction(() => (document.querySelector("#save-state")?.textContent || "").includes("已保存"), null, { timeout: 12000 });
  const backupAfterRestore = await page.evaluate(() => Object.keys(localStorage).filter((key) => key.startsWith("flowra-studio-draft-backup:")));
  ok("offline.restore-syncs-and-clears-backup",
    recovered.nodes.length === 2 && recovered.edges.length === 1 && recovered.nodes.find((node) => node.id === "n1").config.output === "offline_clean"
    && backupAfterRestore.length === 0,
    JSON.stringify({ revision: recovered.revision, name: recovered.name, output: recovered.nodes.find((node) => node.id === "n1").config.output, backups: backupAfterRestore }));

  /* 9. Permissions: viewer readonly, designer edit/preview but no publish, operator denied. */
  viewerPage = await makePage(viewerBase);
  await viewerPage.goto(`${viewerBase}/#/builder?draft=t07-offline&node=n1`, { waitUntil: "domcontentloaded" });
  await viewerPage.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await viewerPage.getByTestId("node-panel").waitFor({ state: "visible" });
  await waitDiagnostics(viewerPage, (state) => state.summary.includes("只读") || state.summary.includes("只读本地检查"), "viewer readonly diagnostics");
  const viewerUi = await viewerPage.evaluate(() => ({
    saveDisabled: document.querySelector('[data-testid="save-draft"]')?.disabled,
    addDisabled: document.querySelector('[data-testid="add-node-org.flowra.example.normalize@0.1.0"]')?.disabled,
    publishDisabled: document.querySelector('[data-testid="publish-plan-button"]')?.disabled,
    publishTitle: document.querySelector('[data-testid="publish-plan-button"]')?.title || "",
    nameDisabled: document.querySelector('[data-testid="draft-name"]')?.disabled,
    formDisabled: [...document.querySelectorAll('[data-testid="plugin-form"] input, [data-testid="plugin-form"] select')].every((el) => el.disabled),
    portDisabled: [...document.querySelectorAll(".canvas-port")].every((el) => el.disabled),
    readonlyNote: document.querySelector('[data-testid="diagnostics-readonly"]')?.textContent || "",
    nodeCount: document.querySelectorAll("[data-canvas-node]").length,
  }));
  ok("permission.viewer-readonly-ui",
    viewerUi.saveDisabled && viewerUi.addDisabled && viewerUi.publishDisabled && viewerUi.publishTitle.includes("只读")
    && viewerUi.nameDisabled && viewerUi.formDisabled && viewerUi.portDisabled && viewerUi.readonlyNote.includes("只读") && viewerUi.nodeCount === 2,
    JSON.stringify(viewerUi));
  const viewerWrite = await api(viewerPage, "PUT", "/api/v1/drafts/t07-offline", { name: "hack", expectedRevision: recovered.revision, nodes: recovered.nodes, edges: recovered.edges }, 403);
  const viewerDiagnose = await api(viewerPage, "POST", "/api/v1/plans/diagnose", { draftId: "t07-offline" });
  const viewerPublish = await api(viewerPage, "POST", "/api/v1/plans/publish", { draftId: "t07-offline", requestId: "viewer-publish" }, 403);
  const draftsAfterViewer = await readDraft(viewerPage, "t07-offline");
  ok("permission.viewer-writes-rejected",
    viewerWrite.body.error.code === "permission_denied" && viewerPublish.body.error.code === "permission_denied"
    && viewerDiagnose.status === 200 && viewerDiagnose.body.ok === true && viewerDiagnose.body.result.valid === true
    && draftsAfterViewer.revision === recovered.revision && draftsAfterViewer.name === recovered.name
    && viewerWrite.body.ok !== true,
    JSON.stringify({ write: viewerWrite.body.error.code, publish: viewerPublish.body.error.code, diagnose: viewerDiagnose.status, revision: draftsAfterViewer.revision }));
  await shot("viewer-readonly-1440.png", { target: viewerPage, dir: extraDir });

  designerPage = await makePage(designerBase);
  await api(page, "POST", "/api/v1/drafts", {
    id: "t07-designer", name: "T07 设计者草稿",
    nodes: [
      { id: "src", plugin: { id: SYNTHETIC, version: "0.1.0" }, config: { count: 3, prefix: "row" } },
      { id: "n1", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "clean_designer" } },
    ],
    edges: [{ from: "src", to: "n1" }],
  }, 200);
  await openBuilder(designerPage, "t07-designer", "n1", designerBase);
  await designerPage.getByTestId("field-output").waitFor({ state: "visible" });
  await designerPage.getByTestId("field-output").fill("designer_edit");
  await designerPage.getByTestId("save-draft").click();
  await designerPage.waitForFunction(() => (document.querySelector("#save-state")?.textContent || "").includes("已保存"), null, { timeout: 12000 });
  const designerDraft = await waitDraft(designerPage, "t07-designer", (value) => value.revision >= 2 && value.nodes[1].config.output === "designer_edit", "designer save");
  const designerPublishDisabled = await designerPage.getByTestId("publish-plan-button").isDisabled();
  const designerPublishTitle = await designerPage.getByTestId("publish-plan-button").getAttribute("title");
  const designerPublishApi = await api(designerPage, "POST", "/api/v1/plans/publish", { draftId: "t07-designer", requestId: "designer-publish" }, 403);
  const designerPreview = await designerPage.evaluate(() => Boolean(document.querySelector('[data-testid="workflow-preview-run"]') && !document.querySelector('[data-testid="workflow-preview-run"]')?.disabled));
  const designerPublishUI = await designerPage.evaluate(() => ({ hasPublish: Boolean(document.querySelector('[data-testid="publish-plan-button"]')), disabled: document.querySelector('[data-testid="publish-plan-button"]')?.disabled, title: document.querySelector('[data-testid="publish-plan-button"]')?.title || "" }));
  ok("permission.designer-can-edit-preview-diagnose-not-publish",
    designerDraft.nodes[1].config.output === "designer_edit" && designerPublishDisabled && designerPublishTitle.includes("管理员")
    && designerPublishApi.body.error.code === "permission_denied" && designerPreview
    && designerPublishUI.disabled && designerPublishUI.title.includes("管理员"),
    JSON.stringify({ revision: designerDraft.revision, designerPublishDisabled, designerPublishTitle, publishApi: designerPublishApi.body.error.code, designerPreview }));
  await waitDiagnostics(designerPage, (state) => state.summary.includes("未发现阻断问题"), "designer can diagnose");
  await clickNode(designerPage, "src");
  await designerPage.getByTestId("source-operation").selectOption("read");
  await designerPage.getByTestId("workflow-preview-run").click();
  await designerPage.waitForFunction(() => (document.querySelector('[data-testid="workflow-preview-status"]')?.textContent || "").includes("已完成"), null, { timeout: 40000 });
  const designerPreviewStatus = await designerPage.getByTestId("workflow-preview-status").innerText();
  ok("permission.designer-real-preview", designerPreviewStatus.includes("已完成"), designerPreviewStatus);

  operatorPage = await makePage(operatorBase);
  await operatorPage.goto(`${operatorBase}/#/builder?draft=t07-designer&node=n1`, { waitUntil: "domcontentloaded" });
  await operatorPage.getByTestId("permission-denied").waitFor({ state: "visible", timeout: 20000 });
  const operatorUi = await operatorPage.evaluate(() => ({ text: document.querySelector("#view")?.innerText || "", hasDraft: Boolean(document.querySelector('[data-testid="draft-bar"]')), denied: Boolean(document.querySelector('[data-testid="permission-denied"]')) }));
  const operatorRead = await api(operatorPage, "GET", "/api/v1/drafts/t07-designer", undefined, 403);
  ok("permission.operator-denied-builder", operatorUi.denied && !operatorUi.hasDraft && !operatorUi.text.includes("clean_designer") && operatorRead.body.error.code === "permission_denied", JSON.stringify({ operatorUi: operatorUi.text.slice(0, 120), read: operatorRead.body.error.code }));

  /* 10. Loading skeleton (slow real GET), load failure + retry, reduced motion, desktop matrix. */
  await api(page, "POST", "/api/v1/drafts", {
    id: "t07-skeleton", name: "T07 骨架草稿",
    nodes: [{ id: "n1", plugin: { id: NORMALIZE, version: "0.1.0" }, config: { column: "name", output: "clean_s" } }], edges: [],
  }, 200);
  const skeletonPage = await makePage(base, { reducedMotion: "reduce" });
  await login(skeletonPage);
  let releaseDraft = null;
  const draftGate = new Promise((resolve) => { releaseDraft = resolve; });
  const skeletonPattern = /\/api\/v1\/drafts\/t07-skeleton$/;
  await skeletonPage.route(skeletonPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await draftGate;
    await route.continue();
  });
  const skeletonStart = Date.now();
  await skeletonPage.goto("/#/builder?draft=t07-skeleton&node=n1", { waitUntil: "domcontentloaded" });
  await skeletonPage.getByTestId("builder-skeleton").waitFor({ state: "visible", timeout: 10000 });
  const skeletonDelay = Date.now() - skeletonStart;
  await sleep(80);
  const skeletonInfo = await skeletonPage.evaluate(() => {
    const skeleton = document.querySelector('[data-testid="builder-skeleton"]');
    const block = skeleton?.querySelector(".skeleton-block");
    const style = block ? getComputedStyle(block) : null;
    return {
      ariaBusy: skeleton?.getAttribute("aria-busy"), role: skeleton?.getAttribute("role"),
      srOnly: skeleton?.querySelector(".sr-only")?.textContent || "",
      decorative: [...(skeleton?.querySelectorAll(".skeleton-block") || [])].every((el) => el.getAttribute("aria-hidden") === "true"),
      blocks: skeleton?.querySelectorAll(".skeleton-block").length || 0,
      bar: Math.round(skeleton?.querySelector(".skeleton-builder-bar")?.getBoundingClientRect().height || 0),
      canvas: Math.round(skeleton?.querySelector(".skeleton-builder-canvas")?.getBoundingClientRect().height || 0),
      animationName: style?.animationName || "", transition: style?.transitionDuration || "",
      overflow: document.documentElement.scrollWidth <= innerWidth + 1,
    };
  });
  await shot("02-builder-skeleton-light-1440.png", { target: skeletonPage });
  ok("skeleton.slow-load-reduced-motion-static",
    skeletonDelay >= 140 && skeletonInfo.ariaBusy === "true" && skeletonInfo.role === "status"
    && skeletonInfo.srOnly.includes("正在加载") && skeletonInfo.decorative && skeletonInfo.blocks >= 4
    && skeletonInfo.animationName === "none" && skeletonInfo.transition === "0s" && skeletonInfo.overflow,
    JSON.stringify({ skeletonDelay, skeletonInfo }));
  releaseDraft();
  await skeletonPage.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  await skeletonPage.waitForFunction(() => !document.querySelector('[data-testid="builder-skeleton"]'));
  await sleep(120);
  const loadedGeometry = await skeletonPage.evaluate(() => ({
    bar: Math.round(document.querySelector('[data-testid="draft-bar"]')?.getBoundingClientRect().height || 0),
    canvas: Math.round(document.querySelector('[data-testid="workflow-canvas"]')?.getBoundingClientRect().height || 0),
    skeletonGone: !document.querySelector('[data-testid="builder-skeleton"]'),
    overflow: document.documentElement.scrollWidth <= innerWidth + 1,
  }));
  ok("skeleton.geometry-close-to-loaded",
    loadedGeometry.skeletonGone && Math.abs(loadedGeometry.bar - skeletonInfo.bar) <= 8 && Math.abs(loadedGeometry.canvas - skeletonInfo.canvas) <= 60,
    JSON.stringify({ skeletonInfo: { bar: skeletonInfo.bar, canvas: skeletonInfo.canvas }, loadedGeometry }));
  await skeletonPage.context().close();

  // Fast load must not flash the skeleton.
  await page.goto(`${base}/#/builder?draft=t07-designer&node=n1`, { waitUntil: "domcontentloaded" });
  const fastSkeleton = await page.evaluate(() => Boolean(document.querySelector('[data-testid="builder-skeleton"]')));
  await page.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  ok("skeleton.fast-load-no-flash", !fastSkeleton);

  // Load failure + retry.
  await api(page, "POST", "/api/v1/drafts", { id: "t07-retry", name: "T07 重试草稿", nodes: [], edges: [] }, 200);
  let failDraftGet = true;
  const retryPattern = /\/api\/v1\/drafts\/t07-retry$/;
  await page.route(retryPattern, async (route) => {
    if (route.request().method() === "GET" && failDraftGet) {
      await route.fulfill({ status: 500, contentType: "application/json", body: JSON.stringify({ ok: false, error: { code: "management_store_error", kind: "failed", retryable: true, message: "t07-injected draft read failure" } }) });
    } else await route.continue();
  });
  await page.goto(`${base}/#/builder?draft=t07-retry`, { waitUntil: "domcontentloaded" });
  await page.getByTestId("builder-error").waitFor({ state: "visible", timeout: 15000 });
  const retryState = await page.evaluate(() => ({
    text: document.querySelector('[data-testid="builder-error"]')?.innerText || "",
    retry: Boolean(document.querySelector('[data-testid="builder-retry"]')),
    noDraftBar: !document.querySelector('[data-testid="draft-bar"]'),
    errorCode: document.querySelector('[data-testid="builder-error-notice-code"]')?.textContent || "",
  }));
  ok("load-failure.shows-structured-error-and-retry", retryState.retry && retryState.noDraftBar && retryState.errorCode === "management_store_error" && retryState.text.includes("对象") && retryState.text.includes("影响") && retryState.text.includes("下一步"), JSON.stringify(retryState).slice(0, 500));
  await shot("load-failure-retry-1440.png", { dir: extraDir });
  failDraftGet = false;
  await page.getByTestId("builder-retry").click();
  await page.getByTestId("draft-bar").waitFor({ state: "visible", timeout: 20000 });
  ok("load-failure.retry-recovers", (await page.getByTestId("draft-name").inputValue()) === "T07 重试草稿");
  await page.unroute(retryPattern);

  // Desktop matrix: 1280/1366/1440/1920, light/dark, expanded/collapsed, main native draft.
  await openBuilder(page, "t07-offline", "n1");
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  await sleep(150);
  const matrix = [];
  for (const viewport of [{ width: 1280, height: 800 }, { width: 1366, height: 768 }, { width: 1440, height: 960 }, { width: 1920, height: 1080 }]) {
    await page.setViewportSize(viewport);
    for (const mode of ["light", "dark"]) {
      const currentMode = await page.evaluate(() => document.documentElement.dataset.mode);
      if (currentMode !== mode) { await page.locator("#mode-toggle").click(); await page.locator(`html[data-mode=${mode}]`).waitFor(); }
      for (const collapsed of [false, true]) {
        const isCollapsed = await page.evaluate(() => document.documentElement.classList.contains("collapsed"));
        if (isCollapsed !== collapsed) { await page.locator("#panel-toggle").click(); await page.waitForFunction((want) => document.documentElement.classList.contains("collapsed") === want, collapsed); await sleep(260); }
        await sleep(120);
        const metrics = await page.evaluate(() => {
          const canvas = document.querySelector('[data-testid="workflow-canvas"]')?.getBoundingClientRect();
          const bar = document.querySelector('[data-testid="draft-bar"]')?.getBoundingClientRect();
          const catalog = document.querySelector(".catalog-panel")?.getBoundingClientRect();
          return {
            overflow: document.documentElement.scrollWidth <= innerWidth + 1,
            scrollWidth: document.documentElement.scrollWidth, innerWidth,
            sidebar: Math.round(document.querySelector(".sidebar")?.getBoundingClientRect().width || 0),
            canvasWidth: Math.round(canvas?.width || 0), canvasHeight: Math.round(canvas?.height || 0),
            barWidth: Math.round(bar?.width || 0), barTop: Math.round(bar?.top || 0),
            catalogWidth: Math.round(catalog?.width || 0),
            h1: Boolean(document.querySelector("#view h1")),
          };
        });
        matrix.push({ ...viewport, mode, collapsed, ...metrics });
        if (viewport.width === 1920 && mode === "dark" && !collapsed) await shot("08-builder-canvas-dark-1920.png");
      }
    }
  }
  report.matrix = matrix;
  ok("design.desktop-matrix-1280-1366-1440-1920-light-dark-collapsed",
    matrix.every((entry) => entry.overflow && entry.canvasWidth >= 300 && entry.canvasHeight >= 280 && entry.sidebar === (entry.collapsed ? 64 : entry.width <= 1240 ? 174 : 208) && entry.barWidth > 300),
    JSON.stringify(matrix.filter((entry) => !(entry.overflow && entry.canvasWidth >= 300 && entry.canvasHeight >= 280 && entry.sidebar === (entry.collapsed ? 64 : entry.width <= 1240 ? 174 : 208)))));
  // Restore 1440 light expanded for remaining checks.
  await page.setViewportSize({ width: 1440, height: 960 });
  const modeNow = await page.evaluate(() => document.documentElement.dataset.mode);
  if (modeNow !== "light") { await page.locator("#mode-toggle").click(); await page.locator("html[data-mode=light]").waitFor(); }
  if (await page.evaluate(() => document.documentElement.classList.contains("collapsed"))) { await page.locator("#panel-toggle").click(); await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed")); }

  // SVG / no character-icon / no image / no letter-avatar audit on the editor and dialog.
  const iconAudit = await page.evaluate(() => {
    const canvas = document.querySelector('[data-testid="workflow-canvas"]');
    const all = [...document.querySelectorAll("svg use")].map((use) => use.getAttribute("href") || "");
    return {
      localSprites: all.length > 0 && all.every((href) => href.startsWith("#i-")),
      canvasSvgs: [...(canvas?.querySelectorAll("svg use") || [])].every((use) => (use.getAttribute("href") || "").startsWith("#i-")),
      images: document.querySelectorAll("img").length,
      canvasCharIcons: [...(canvas?.querySelectorAll("button, .canvas-node-heading strong") || [])].filter((el) => /^[\p{Emoji}]$/u.test((el.textContent || "").trim())).length,
      portSvgs: [...document.querySelectorAll(".canvas-port")].every((el) => Boolean(el.querySelector("svg use"))),
      letterAvatars: [...document.querySelectorAll(".avatar")].filter((el) => /^[A-Za-z]$/.test((el.textContent || "").trim())).length,
      undoIcon: document.querySelector('[data-testid="undo-button"] svg use')?.getAttribute("href") || "",
    };
  });
  ok("design.local-lucide-svg-no-images-or-char-icons", iconAudit.localSprites && iconAudit.canvasSvgs && iconAudit.images === 0 && iconAudit.canvasCharIcons === 0 && iconAudit.portSvgs && iconAudit.letterAvatars === 0 && iconAudit.undoIcon === "#i-undo-2", JSON.stringify(iconAudit));

  // Motion/reduced-motion + focus/aria accessibility audit.
  const reducedPage = await makePage(base, { reducedMotion: "reduce" });
  await login(reducedPage);
  await openBuilder(reducedPage, "t07-offline", "n1");
  await reducedPage.getByTestId("node-panel").waitFor({ state: "visible" });
  await sleep(150);
  const motionAudit = await reducedPage.evaluate(() => {
    const node = document.querySelector("[data-canvas-node].active") || document.querySelector("[data-canvas-node]");
    const port = node?.querySelector(".canvas-port") || document.querySelector(".canvas-port");
    const dialog = document.querySelector(".modal-dialog");
    return {
      nodeTransition: node ? getComputedStyle(node).transitionDuration : "",
      portTransition: port ? getComputedStyle(port).transitionDuration : "",
      canvasViewport: document.querySelector('[data-testid="canvas-viewport"]')?.getAttribute("role"),
      nodeRole: node?.getAttribute("role"), nodeLabel: node?.getAttribute("aria-label") || "",
      nodeSelected: node?.getAttribute("aria-selected"),
      portLabel: port?.getAttribute("aria-label") || "",
      portDisabled: port?.disabled, dialogOpen: Boolean(dialog),
      nodesContainer: document.querySelector('[data-testid="node-strip"]')?.getAttribute("role"),
      canvasLabel: document.querySelector('[data-testid="canvas-viewport"]')?.getAttribute("aria-label") || "",
    };
  });
  ok("a11y.canvas-roles-labels-and-reduced-motion",
    motionAudit.nodeTransition.split(",").every((value) => value.trim() === "0s")
    && motionAudit.portTransition.split(",").every((value) => value.trim() === "0s")
    && motionAudit.canvasViewport === "application" && motionAudit.nodeRole === "option"
    && motionAudit.nodeLabel.includes("节点") && motionAudit.nodeLabel.includes("已选中") && motionAudit.nodeSelected === "true"
    && motionAudit.portLabel.includes("输入端口") && motionAudit.portDisabled === false
    && motionAudit.nodesContainer === "listbox" && motionAudit.canvasLabel.includes("快捷键"),
    JSON.stringify(motionAudit));
  await reducedPage.context().close();

  // Keyboard: ? opens help from the canvas; Tab reaches toolbar; Esc restores focus.
  await page.getByTestId("canvas-viewport").focus();
  await page.keyboard.press("?");
  await page.getByTestId("shortcut-help-dialog").waitFor({ state: "visible" });
  await page.keyboard.press("Escape");
  await page.getByTestId("shortcut-help-dialog").waitFor({ state: "detached" });
  ok("a11y.keyboard-question-mark-opens-help", true);
  await page.getByTestId("canvas-viewport").focus();
  await page.keyboard.press("f");
  const fitByKey = await page.evaluate(() => document.querySelector("#canvas-viewport")?.dataset.zoom || "");
  ok("a11y.canvas-keyboard-fit", Number(fitByKey) >= 0.5, fitByKey);

  /* 11. Final console/pageError and report. */
  const seriousConsole = report.consoleErrors.filter((text) => !expectExpectedConsole(text));
  report.seriousConsoleErrors = seriousConsole;
  report.pageErrors = [...new Set(report.pageErrors)];
  report.ok = report.pageErrors.length === 0 && seriousConsole.length === 0 && report.assertions && Object.keys(report.assertions).length > 0;
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2) + "\n");
  summary = {
    ok: report.ok, assertions: Object.keys(report.assertions).length, screenshots: report.screenshots.length,
    extraScreenshots: report.extraScreenshots.length, pageErrors: report.pageErrors.length,
    seriousConsoleErrors: seriousConsole.length, consoleErrors: report.consoleErrors.length,
    matrixChecked: report.matrix.length, previewRequests: report.previewRequests.length,
  };
  console.log(JSON.stringify(summary));
  if (!report.ok) {
    assert.deepEqual(report.pageErrors, [], "pageErrors");
    assert.deepEqual(seriousConsole, [], "serious console errors");
  }
} catch (error) {
  report.failures.push({ message: error.message, stack: String(error.stack || "").slice(0, 2500) });
  report.ok = false;
  try {
    if (page && !page.isClosed()) {
      await page.evaluate(() => window.scrollTo(0, 0)).catch(() => {});
      await page.screenshot({ path: path.join(evidenceDir, "failure.png") }).catch(() => {});
    }
    fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2) + "\n");
  } catch { /* best effort */ }
  console.error(`T07 canvas acceptance failed: ${error.message}`);
  console.error(JSON.stringify({ assertions: Object.keys(report.assertions).length, pageErrors: report.pageErrors, consoleErrors: report.consoleErrors.slice(-6), previewRequests: report.previewRequests.slice(-6) }, null, 2));
  process.exitCode = 1;
} finally {
  if (browser) await browser.close().catch(() => {});
  for (const proc of [...procs].reverse()) await proc.stop().catch(() => {});
  try { fs.rmSync(tmp, { recursive: true, force: true }); } catch { /* best effort */ }
}
