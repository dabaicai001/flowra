// T03 local browser acceptance: naming dictionary, purpose search, sync selection,
// error guidance/copy and desktop evidence.
// Isolated disposable dev_cluster + local built plugins + headless Chromium.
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
const evidenceDir = path.resolve(repoRoot, process.env.T03_EVIDENCE_DIR || "docs/v02/design/screenshots/t03");

const report = {
  ok: false,
  flow: "T03 naming, guidance, error facts and compatibility aliases",
  scope: "isolated local dev_cluster + disposable accounts + local built plugin packages; local evidence only, not production readiness",
  environment: { browser: null, node: process.version, viewports: ["1440x960", "1366x768", "1280x800", "1920x1080"], mode: "light/dark, reduced-motion" },
  assertions: {},
  screenshots: [],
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

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-t03-"));
const procs = [];
let browser;
let page;
let base;
let coordinatorConfig;

try {
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.rmSync(path.join(evidenceDir, "failure.png"), { force: true });
  /* 1. Disposable cluster + local built plugin packages. */
  const generated = spawnSync(bin("examples/dev_cluster"), [], { cwd: tmp, encoding: "utf8", windowsHide: true });
  assert.equal(generated.status, 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
  const cluster = path.join(tmp, "run", "cluster");
  coordinatorConfig = path.join(cluster, "coordinator.json");
  const coordinatorJson = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
  coordinatorJson.control.address = "127.0.0.1:0";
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

  const installPackage = (pkgPath, label) => {
    const installed = runFlowra(
      ["--config", coordinatorConfig, "--timeout-ms", "30000", "invoke", "plugins.install", "--request-id", `t03-${label}-${randomUUID()}`, "--json"],
      { path: pkgPath },
    );
    assert.ok(installed.body?.ok, `${label} plugin install failed: ${JSON.stringify(installed.body)}`);
    return installed.body.result?.plugin || installed.body.result;
  };
  installPackage(path.join(repoRoot, "examples", "plugins", "normalize"), "normalize");
  const nativeSpecs = [
    ["kafka-sink", "kafka-sink-rust", "flowra-kafka-sink"],
    ["kafka-source", "kafka-source-rust", "flowra-kafka-source"],
    ["kafka-mirror", "kafka-mirror-rust", "flowra-kafka-mirror"],
    ["mysql-source", "mysql-source-rust", "flowra-mysql-source"],
  ];
  for (const [key, folder, binary] of nativeSpecs) {
    const pkg = path.join(tmp, "packages", key);
    fs.mkdirSync(pkg, { recursive: true });
    for (const file of ["plugin.toml", "schema.json"]) {
      fs.copyFileSync(path.join(repoRoot, "connectors", folder, file), path.join(pkg, file));
    }
    fs.copyFileSync(bin(binary), path.join(pkg, "plugin.bin"));
    installPackage(pkg, key);
  }
  for (const worker of Object.values(workers)) {
    worker.send("reload");
    await worker.waitFor((event) => event.action === "reload" && event.ok === true, "worker reload", 15000);
  }
  let workersRegisteredPlugins = false;
  try {
    await waitFor(() => {
      const nodes = runFlowra(["--config", coordinatorConfig, "resources", "list", "node", "--json"]);
      const items = nodes.body?.result?.items || [];
      return items.length >= 2 && items.every((node) => (node.resources?.plugins || []).some((p) => p.id === "org.flowra.kafka.sink"));
    }, "kafka plugins registered on both workers", 10000);
    workersRegisteredPlugins = true;
  } catch { /* catalog search does not require worker runtime registration; recorded below */ }
  report.workerRegisteredPlugins = workersRegisteredPlugins;

  /* 2. Disposable account. */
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

  /* 3. Headless browser with clipboard permissions. */
  browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_PATH || undefined });
  report.environment.browser = browser.version();
  const context = await browser.newContext({
    baseURL: base, viewport: { width: 1440, height: 960 }, locale: "zh-CN", reducedMotion: "reduce",
    permissions: ["clipboard-read", "clipboard-write"],
  });
  await context.grantPermissions(["clipboard-read", "clipboard-write"], { origin: base }).catch(() => {});
  page = await context.newPage();
  page.setDefaultTimeout(15000);
  page.on("pageerror", (error) => report.pageErrors.push(error.message));
  page.on("console", (message) => { if (message.type() === "error") report.consoleErrors.push(message.text()); });

  const shotViewport = async (name, { fullPage = false } = {}) => {
    const file = path.join(evidenceDir, name);
    await page.screenshot({ path: file, fullPage, animations: "disabled" });
    report.screenshots.push(path.relative(repoRoot, file).replaceAll("\\", "/"));
  };
  const waitToastHidden = () => page.waitForFunction(
    () => document.querySelector("#toast")?.hidden === true, null, { timeout: 6000 },
  ).catch(() => {});
  const setMode = async (mode) => {
    const current = await page.evaluate(() => document.documentElement.dataset.mode);
    if (current === mode) return;
    await page.locator("#mode-toggle").click();
    await page.locator(`html[data-mode=${mode}]`).waitFor();
    await page.evaluate(() => window.scrollTo(0, 0));
  };
  const countText = (text, needle) => String(text || "").split(needle).length - 1;
  const api = async (method, url, body, expected = 200) => {
    const options = { method, headers: {} };
    if (body !== undefined) { options.data = body; options.headers["Content-Type"] = "application/json"; }
    const response = await page.request.fetch(`/api/v1/${url}`, options);
    const data = await response.json();
    assert.equal(response.status(), expected, `${method} ${url}: ${JSON.stringify(data.error || data).slice(0, 240)}`);
    return data;
  };
  const fillLogin = async (user) => {
    await page.getByLabel("账号", { exact: true }).waitFor({ state: "visible" });
    await page.getByLabel("账号", { exact: true }).fill(user);
    await page.getByLabel("密码", { exact: true }).fill(password);
    await page.getByRole("button", { name: "登录", exact: true }).click();
    await page.getByTestId("session-account").waitFor({ state: "visible", timeout: 20000 });
    await page.locator("#view h1").first().waitFor({ state: "visible", timeout: 20000 });
  };
  const visiblePluginCards = () => page.locator(".plugin-card").evaluateAll((cards) =>
    cards.filter((el) => el.offsetParent !== null).map((el) => el.getAttribute("data-testid")));
  const copyCodeFrom = async (scopeSelector) => {
    const scope = page.locator(scopeSelector);
    const button = scope.locator('[data-testid="error-copy-code"]').first();
    await button.click();
    await page.waitForFunction(() => (document.querySelector("#toast")?.textContent || "").includes("已复制错误码"));
    return page.evaluate(() => navigator.clipboard.readText());
  };

  /* 4. Login and raw catalog facts. */
  await page.goto("/");
  await fillLogin("admin");
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  const accountAvatar = await page.evaluate(() => {
    const trigger = document.querySelector('[data-testid="session-account"]');
    const avatar = trigger?.querySelector(".avatar");
    const svg = avatar?.querySelector("svg");
    return {
      triggerLabel: trigger?.getAttribute("aria-label") || "",
      avatarText: (avatar?.textContent || "").trim(),
      href: avatar?.querySelector("svg use")?.getAttribute("href") || "",
      avatarHidden: avatar?.getAttribute("aria-hidden") || "",
      svgHidden: svg?.getAttribute("aria-hidden") || "",
      focusable: svg?.getAttribute("focusable") || "",
      avatarBox: (() => { const r = avatar?.getBoundingClientRect(); return r ? { width: Math.round(r.width), height: Math.round(r.height) } : null; })(),
    };
  });
  ok("icons.account-avatar-svg",
    accountAvatar.href === "#i-user" && accountAvatar.avatarText === ""
    && accountAvatar.avatarHidden === "true" && accountAvatar.svgHidden === "true"
    && accountAvatar.focusable === "false" && accountAvatar.triggerLabel.includes("admin")
    && accountAvatar.avatarBox?.width >= 20 && accountAvatar.avatarBox?.height >= 20,
    JSON.stringify(accountAvatar));
  const catalog = await api("GET", "plugins?limit=200");
  const catalogItems = catalog.result.items || [];
  const rawNames = Object.fromEntries(catalogItems.map((item) => [`${item.id}@${item.version}`, item.name]));
  ok("catalog.raw-machine-names-unchanged",
    rawNames["org.flowra.kafka.sink@0.1.0"] === "Kafka CDC 批量写入"
    && rawNames["org.flowra.kafka.source@0.1.0"] === "Kafka 分区变更读取"
    && rawNames["org.flowra.kafka.mirror@0.1.0"] === "Kafka → MySQL / PostgreSQL 按键镜像",
    JSON.stringify(rawNames));
  const catalogDigests = Object.fromEntries(catalogItems.map((item) => [`${item.id}@${item.version}`, item.digest]));
  report.rawCatalog = { count: catalogItems.length, names: rawNames, digests: catalogDigests };

  /* 5. Search and selection by goal phrase. */
  await page.getByTestId("intent-to-kafka").click();
  await page.getByTestId("intent-guidance").waitFor({ state: "visible" });
  await page.getByTestId("plugin-direction-org.flowra.kafka.sink@0.1.0").waitFor({ state: "visible" });
  await setMode("light");
  await page.evaluate(() => window.scrollTo(0, 0));
  const toKafka = await page.evaluate(() => ({
    search: document.querySelector(".search-input")?.value,
    cards: [...document.querySelectorAll(".plugin-card")].filter((el) => el.offsetParent !== null).map((el) => el.getAttribute("data-testid")),
    cardText: document.querySelector('[data-testid="plugin-card-org.flowra.kafka.sink@0.1.0"]')?.innerText || "",
    direction: document.querySelector('[data-testid="plugin-direction-org.flowra.kafka.sink@0.1.0"]')?.textContent || "",
    limits: document.querySelector('[data-testid="plugin-limits-org.flowra.kafka.sink@0.1.0"]')?.textContent || "",
    guidance: document.querySelector('[data-testid="intent-guidance"]')?.innerText || "",
    summary: document.querySelector('[data-testid="intent-summary"]')?.innerText || "",
    badge: (() => {
      const el = document.querySelector('[data-testid="intent-flow-badge"]');
      return {
        text: (el?.innerText || "").replace(/\s+/g, " ").trim(),
        raw: el?.textContent || "",
        label: el?.getAttribute("aria-label") || "",
        href: el?.querySelector("svg use")?.getAttribute("href") || "",
        iconHidden: el?.querySelector("svg")?.getAttribute("aria-hidden") || "",
      };
    })(),
    catalogVisible: document.querySelector("#catalog-scroll")?.innerText || "",
  }));
  ok("catalog.intent-to-kafka-selection",
    toKafka.search === "将订单发到 Kafka"
    && JSON.stringify(toKafka.cards) === JSON.stringify(["plugin-card-org.flowra.kafka.sink@0.1.0"])
    && toKafka.cardText.includes("写入 Kafka（数据库变更）")
    && toKafka.direction.includes("数据库变更 → Kafka 主题")
    && toKafka.limits.includes("至少一次") && toKafka.limits.includes("按事件 ID 去重") && toKafka.limits.includes("不写回数据库")
    && toKafka.summary.includes("数据库数据源") && toKafka.summary.includes("下方结果")
    && toKafka.summary.includes("添加节点") && !toKafka.summary.includes("点 +") && !toKafka.summary.includes("+")
    && toKafka.guidance.includes("目标：将订单发到 Kafka") && !toKafka.guidance.includes("→"),
    JSON.stringify(toKafka));
  ok("icons.intent-flow-badge-svg",
    toKafka.badge.href === "#i-arrow-right" && toKafka.badge.iconHidden === "true"
    && toKafka.badge.text.includes("数据库变更") && toKafka.badge.text.includes("Kafka")
    && toKafka.badge.label.includes("数据库变更") && toKafka.badge.label.includes("Kafka")
    && !toKafka.badge.raw.includes("→") && toKafka.badge.raw.trim().length > 0,
    JSON.stringify(toKafka.badge));
  ok("dedup.to-kafka-visible-once",
    countText(toKafka.catalogVisible, "不写回数据库") === 1
    && countText(toKafka.catalogVisible, "至少一次") === 1
    && countText(toKafka.catalogVisible, "按事件 ID 去重") === 1
    && countText(toKafka.catalogVisible, "单分区") === 1
    && countText(toKafka.catalogVisible, "写入 Kafka（数据库变更）") === 1
    && countText(toKafka.catalogVisible, "Flowra JSON") === 0
    && countText(toKafka.catalogVisible, "org.flowra") === 0
    && !toKafka.guidance.includes("限制") && !toKafka.guidance.includes("不写回数据库")
    && !toKafka.guidance.includes("至少一次") && !toKafka.guidance.includes("org.flowra.kafka"),
    JSON.stringify({ catalogVisible: toKafka.catalogVisible, guidance: toKafka.guidance }));
  await page.getByTestId("plugin-meta-org.flowra.kafka.sink@0.1.0").locator("summary").click();
  const sinkMeta = await page.getByTestId("plugin-meta-org.flowra.kafka.sink@0.1.0").innerText();
  const disclosureInfo = await page.evaluate(() => {
    const summaries = [...document.querySelectorAll("summary")];
    const openIcon = document.querySelector('[data-testid="plugin-meta-org.flowra.kafka.sink@0.1.0"] summary .disclosure-icon');
    return {
      count: summaries.length,
      missingIcon: summaries.filter((summary) => summary.querySelector(".disclosure-icon svg use")?.getAttribute("href") !== "#i-chevron-down").length,
      glyphs: summaries.filter((summary) => /[▸▾▶▼△▽]/.test(summary.textContent || "")).length,
      openRotate: openIcon ? getComputedStyle(openIcon).transform : "",
      marker: summaries[0] ? getComputedStyle(summaries[0]).listStyleType : "",
    };
  });
  ok("icons.disclosure-svg-indicators",
    disclosureInfo.count >= 2 && disclosureInfo.missingIcon === 0 && disclosureInfo.glyphs === 0
    && disclosureInfo.marker === "none" && disclosureInfo.openRotate.includes("-1"),
    JSON.stringify(disclosureInfo));
  ok("catalog.to-kafka-format-and-id-on-demand",
    sinkMeta.includes("格式：Flowra JSON v1 / Canal JSON / Debezium JSON")
    && sinkMeta.includes("协议/运行时：Rust 原生")
    && sinkMeta.includes("org.flowra.kafka.sink@0.1.0")
    && sinkMeta.includes("原清单名称（兼容检索）：Kafka CDC 批量写入"), sinkMeta.slice(0, 320));
  await page.getByTestId("plugin-meta-org.flowra.kafka.sink@0.1.0").locator("summary").click();
  await shotViewport("01-kafka-write-search-light.png");
  await setMode("dark");
  await shotViewport("02-kafka-write-search-dark.png");
  await setMode("light");

  await page.getByTestId("intent-consume-db").click();
  await page.waitForFunction(() => document.querySelector('[data-testid="intent-guidance"]')?.innerText.includes("消费后写回数据库"));
  await page.getByTestId("plugin-direction-org.flowra.kafka.mirror@0.1.0").waitFor({ state: "visible" });
  const consumeDb = await page.evaluate(() => ({
    search: document.querySelector(".search-input")?.value,
    cards: [...document.querySelectorAll(".plugin-card")].filter((el) => el.offsetParent !== null).map((el) => el.getAttribute("data-testid")).sort(),
    sourceText: document.querySelector('[data-testid="plugin-card-org.flowra.kafka.source@0.1.0"]')?.innerText || "",
    mirrorText: document.querySelector('[data-testid="plugin-card-org.flowra.kafka.mirror@0.1.0"]')?.innerText || "",
    sourceDirection: document.querySelector('[data-testid="plugin-direction-org.flowra.kafka.source@0.1.0"]')?.textContent || "",
    sourceLimits: document.querySelector('[data-testid="plugin-limits-org.flowra.kafka.source@0.1.0"]')?.textContent || "",
    mirrorDirection: document.querySelector('[data-testid="plugin-direction-org.flowra.kafka.mirror@0.1.0"]')?.textContent || "",
    mirrorLimits: document.querySelector('[data-testid="plugin-limits-org.flowra.kafka.mirror@0.1.0"]')?.textContent || "",
    guidance: document.querySelector('[data-testid="intent-guidance"]')?.innerText || "",
    summary: document.querySelector('[data-testid="intent-summary"]')?.innerText || "",
    badge: (() => {
      const el = document.querySelector('[data-testid="intent-flow-badge"]');
      return {
        text: (el?.innerText || "").replace(/\s+/g, " ").trim(),
        raw: el?.textContent || "",
        label: el?.getAttribute("aria-label") || "",
        href: el?.querySelector("svg use")?.getAttribute("href") || "",
        iconHidden: el?.querySelector("svg")?.getAttribute("aria-hidden") || "",
      };
    })(),
    catalogVisible: document.querySelector("#catalog-scroll")?.innerText || "",
  }));
  ok("catalog.intent-consume-db-selection",
    consumeDb.search === "消费后写回数据库"
    && JSON.stringify(consumeDb.cards) === JSON.stringify([
      "plugin-card-org.flowra.kafka.mirror@0.1.0", "plugin-card-org.flowra.kafka.source@0.1.0",
    ])
    && consumeDb.sourceText.includes("读取 Kafka 变更")
    && consumeDb.sourceDirection.includes("Kafka 分区 → 共享变更批次（读取消息）")
    && consumeDb.sourceLimits.includes("仅独立作业，尚未接入托管同步") && consumeDb.sourceLimits.includes("不写回数据库")
    && consumeDb.mirrorText.includes("Kafka → 数据库专用镜像表")
    && consumeDb.mirrorDirection.includes("按主键写入专用镜像表") && consumeDb.mirrorDirection.includes("仅保留最新值")
    && consumeDb.mirrorLimits.includes("不是任意业务表复制")
    && consumeDb.mirrorLimits.includes("不是完整审计日志")
    && consumeDb.summary.includes("分别用于读取与写入") && consumeDb.summary.includes("添加节点")
    && consumeDb.summary.includes("读取插件") && consumeDb.summary.includes("镜像表插件")
    && !consumeDb.summary.includes("点 +") && !consumeDb.summary.includes("+")
    && consumeDb.guidance.includes("目标：消费后写回数据库") && !consumeDb.guidance.includes("→"),
    JSON.stringify(consumeDb));
  ok("icons.intent-flow-badge-consume-svg",
    consumeDb.badge.href === "#i-arrow-right" && consumeDb.badge.iconHidden === "true"
    && consumeDb.badge.text.includes("读取 Kafka") && consumeDb.badge.text.includes("专用镜像表")
    && consumeDb.badge.label.includes("读取 Kafka") && consumeDb.badge.label.includes("专用镜像表")
    && !consumeDb.badge.raw.includes("→") && consumeDb.badge.raw.trim().length > 0,
    JSON.stringify(consumeDb.badge));
  ok("dedup.consume-db-guidance-concise",
    !consumeDb.guidance.includes("限制") && !consumeDb.guidance.includes("仅独立作业")
    && !consumeDb.guidance.includes("托管同步") && !consumeDb.guidance.includes("不是任意业务表")
    && !consumeDb.guidance.includes("至少一次") && !consumeDb.guidance.includes("Flowra JSON")
    && !consumeDb.guidance.includes("org.flowra") && !consumeDb.guidance.includes("Kafka → 数据库专用镜像表"),
    JSON.stringify({ guidance: consumeDb.guidance, summary: consumeDb.summary }));
  ok("dedup.consume-db-visible-once",
    countText(consumeDb.catalogVisible, "仅独立作业，尚未接入托管同步") === 2
    && countText(consumeDb.sourceText, "仅独立作业，尚未接入托管同步") === 1
    && countText(consumeDb.mirrorText, "仅独立作业，尚未接入托管同步") === 1
    && countText(consumeDb.catalogVisible, "按事件 ID/主键去重") === 1
    && countText(consumeDb.catalogVisible, "不是任意业务表复制") === 1
    && countText(consumeDb.catalogVisible, "不是完整审计日志") === 1
    && countText(consumeDb.catalogVisible, "仅保留最新值") === 1
    && countText(consumeDb.catalogVisible, "Flowra JSON") === 0
    && countText(consumeDb.catalogVisible, "org.flowra") === 0,
    JSON.stringify(consumeDb.catalogVisible));
  await page.getByTestId("plugin-meta-org.flowra.kafka.mirror@0.1.0").locator("summary").click();
  const mirrorMeta = await page.getByTestId("plugin-meta-org.flowra.kafka.mirror@0.1.0").innerText();
  ok("catalog.mirror-format-on-demand",
    mirrorMeta.includes("格式：仅 Flowra JSON v1")
    && mirrorMeta.includes("协议/运行时：Rust 原生")
    && mirrorMeta.includes("org.flowra.kafka.mirror@0.1.0")
    && mirrorMeta.includes("原清单名称（兼容检索）：Kafka → MySQL / PostgreSQL 按键镜像"), mirrorMeta.slice(0, 320));
  await page.getByTestId("plugin-meta-org.flowra.kafka.mirror@0.1.0").locator("summary").click();
  await page.evaluate(() => window.scrollTo(0, 0));
  await setMode("light");
  await shotViewport("03-kafka-mirror-search-light.png", { fullPage: true });
  await setMode("dark");
  await shotViewport("04-kafka-mirror-search-dark.png", { fullPage: true });
  await setMode("light");

  /* Manual phrase search (without intent chip) and legacy alias search. */
  await page.getByTestId("intent-clear").click();
  await page.locator(".search-input").fill("将订单发到 Kafka");
  await page.waitForFunction(() => document.querySelectorAll(".plugin-card").length === 1);
  const manualToKafka = await visiblePluginCards();
  await page.locator(".search-input").fill("消费后写回数据库");
  await page.waitForFunction(() => document.querySelectorAll(".plugin-card").length === 2);
  const manualConsume = (await visiblePluginCards()).sort();
  ok("catalog.manual-phrase-search",
    JSON.stringify(manualToKafka) === JSON.stringify(["plugin-card-org.flowra.kafka.sink@0.1.0"])
    && JSON.stringify(manualConsume) === JSON.stringify([
      "plugin-card-org.flowra.kafka.mirror@0.1.0", "plugin-card-org.flowra.kafka.source@0.1.0",
    ]), JSON.stringify({ manualToKafka, manualConsume }));

  const aliasChecks = {};
  for (const [query, expected] of [
    ["Kafka CDC 批量写入", "plugin-card-org.flowra.kafka.sink@0.1.0"],
    ["Kafka → MySQL / PostgreSQL 按键镜像", "plugin-card-org.flowra.kafka.mirror@0.1.0"],
    ["Kafka 分区变更读取", "plugin-card-org.flowra.kafka.source@0.1.0"],
    ["转换算子", "plugin-card-org.flowra.example.normalize@0.1.0"],
  ]) {
    await page.locator(".search-input").fill(query);
    await page.getByTestId(expected).waitFor({ state: "visible" });
    aliasChecks[query] = await visiblePluginCards();
    ok(`catalog.legacy-alias-${query}`, aliasChecks[query].includes(expected), JSON.stringify(aliasChecks[query]));
  }
  report.aliasChecks = aliasChecks;
  const legacySourceText = await page.getByTestId("plugin-card-org.flowra.kafka.sink@0.1.0").count();
  await page.locator(".search-input").fill("Kafka CDC 批量写入");
  await page.getByTestId("plugin-card-org.flowra.kafka.sink@0.1.0").locator("summary").click();
  const legacyVisible = await page.getByTestId("plugin-card-org.flowra.kafka.sink@0.1.0").innerText();
  ok("catalog.legacy-name-retained-in-details", legacySourceText >= 0
    && legacyVisible.includes("原清单名称（兼容检索）：Kafka CDC 批量写入")
    && legacyVisible.includes("写入 Kafka（数据库变更）"), legacyVisible.slice(0, 240));

  /* Help text + terminology scan on rendered pages. */
  await page.getByTestId("intent-clear").click();
  await page.locator('[data-testid="naming-help"] summary').click();
  const helpText = await page.getByTestId("naming-help").innerText();
  ok("help.flows-drain-and-staging",
    helpText.includes("三种 Kafka 方向不要混用")
    && helpText.includes("读取 Kafka") && helpText.includes("写入 Kafka") && helpText.includes("Kafka → 数据库专用镜像表")
    && helpText.includes("暂停请求后不再拉取新批次")
    && helpText.includes("已读取并在途的批次仍会先完成目标提交")
    && helpText.includes("停止（排空）仅在无在途批次、无“输出待确认”时可用")
    && helpText.includes("共享暂存是跨主机可恢复的持久暂存，不是可丢缓存")
    && helpText.includes("目标账本记录已应用批次与键，用于幂等去重"), helpText.slice(0, 500));
  await page.evaluate(() => window.scrollTo(0, 0));
  await shotViewport("10-naming-help-light.png");
  const builderVisibleText = await page.locator("body").innerText();
  ok("scan.builder-no-legacy-main-labels",
    !builderVisibleText.includes("转换算子") && !builderVisibleText.includes("行动算子")
    && !builderVisibleText.includes("等待 Worker 加载") && !builderVisibleText.includes("永久删除"),
    builderVisibleText.slice(0, 400));
  report.visibleScan = { builder: builderVisibleText.slice(0, 800) };

  /* Desktop width matrix on the new guidance surfaces. */
  const matrix = [];
  for (const width of [1280, 1366, 1440, 1920]) {
    await page.setViewportSize({ width, height: width === 1440 ? 960 : 800 });
    await page.getByTestId("intent-consume-db").click();
    await page.getByTestId("intent-guidance").waitFor({ state: "visible" });
    const metrics = await page.evaluate(() => {
      const guidance = document.querySelector('[data-testid="intent-guidance"]')?.getBoundingClientRect();
      const card = document.querySelector(".plugin-card")?.getBoundingClientRect();
      return {
        scrollWidth: document.documentElement.scrollWidth, innerWidth,
        guidanceRight: Math.round(guidance?.right || 0), guidanceLeft: Math.round(guidance?.left || 0),
        cardRight: Math.round(card?.right || 0), cardLeft: Math.round(card?.left || 0),
        guidanceWidth: Math.round(guidance?.width || 0),
      };
    });
    matrix.push({ width, ...metrics });
    ok(`layout.width-${width}`, metrics.scrollWidth <= metrics.innerWidth + 1
      && metrics.guidanceLeft >= 0 && metrics.guidanceRight <= metrics.innerWidth + 1
      && metrics.cardLeft >= 0 && metrics.cardRight <= metrics.innerWidth + 1
      && metrics.guidanceWidth > 240, JSON.stringify(metrics));
  }
  report.layoutMatrix = matrix;
  await page.setViewportSize({ width: 1440, height: 960 });

  /* 6. Sync wizard selection consistency. */
  await api("POST", "syncs", { syncId: "t03-draft", name: "T03 选型核对" });
  await page.goto(`${base}/#/sync?syncId=t03-draft&step=1`);
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  await page.waitForFunction(() => [...document.querySelectorAll('[data-testid="sync-target-plugin"] option')]
    .some((option) => option.value === "org.flowra.kafka.sink@0.1.0"));
  const initialOptions = await page.evaluate(() => ({
    source: [...document.querySelectorAll('[data-testid="sync-source-plugin"] option')].map((o) => ({ value: o.value, text: o.textContent.trim() })),
    target: [...document.querySelectorAll('[data-testid="sync-target-plugin"] option')].map((o) => ({ value: o.value, text: o.textContent.trim() })),
  }));
  ok("wizard.option-display-names",
    initialOptions.source.some((o) => o.value === "org.flowra.mysql.source@1.3.1"
      && o.text.includes("MySQL 数据源（快照 + 实时增量）") && o.text.includes("v1.3.1") && o.text.includes("Rust 原生"))
    && initialOptions.source.some((o) => o.value === "org.flowra.kafka.source@0.1.0"
      && o.text.includes("读取 Kafka 变更") && o.text.includes("v0.1.0") && o.text.includes("Rust 原生"))
    && initialOptions.target.some((o) => o.value === "org.flowra.kafka.sink@0.1.0"
      && o.text.includes("写入 Kafka（数据库变更）") && o.text.includes("v0.1.0") && o.text.includes("Rust 原生"))
    && initialOptions.target.some((o) => o.value === "org.flowra.kafka.mirror@0.1.0"
      && o.text.includes("Kafka → 数据库专用镜像表") && o.text.includes("v0.1.0") && o.text.includes("Rust 原生"))
    && [...initialOptions.source, ...initialOptions.target].every((o) => !o.text.includes("org.flowra.") && !o.text.includes("@")),
    JSON.stringify(initialOptions));

  const draftDetail = await api("GET", "syncs/t03-draft");
  const draftRecord = draftDetail.result.resource || draftDetail.result;
  await page.route("**/api/v1/syncs/t03-group-child", async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await route.fulfill({
      status: 200, contentType: "application/json",
      body: JSON.stringify({ ok: true, result: { resource: {
        ...draftRecord, id: "t03-group-child", name: "T03 群组子任务", groupParent: "t03-draft",
      } } }),
    });
  });
  await page.goto(`${base}/?case=group-parent#/sync?syncId=t03-group-child`);
  await page.getByTestId("group-parent").waitFor({ state: "visible" });
  const groupParentInfo = await page.evaluate(() => {
    const link = document.querySelector('[data-testid="group-parent"]');
    return {
      text: (link?.innerText || "").replace(/\s+/g, " ").trim(),
      href: link?.querySelector("svg use")?.getAttribute("href") || "",
      raw: link?.textContent || "",
      svgHidden: link?.querySelector("svg")?.getAttribute("aria-hidden") || "",
    };
  });
  ok("icons.group-parent-back-svg",
    groupParentInfo.href === "#i-arrow-left" && groupParentInfo.text.includes("返回群组 t03-draft")
    && groupParentInfo.svgHidden === "true"
    && !groupParentInfo.raw.includes("←") && !groupParentInfo.raw.includes("→"),
    JSON.stringify(groupParentInfo));
  await page.unroute("**/api/v1/syncs/t03-group-child");
  await page.goto(`${base}/?case=wizard-back#/sync?syncId=t03-draft&step=1`);
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  await page.waitForFunction(() => [...document.querySelectorAll('[data-testid="sync-target-plugin"] option')]
    .some((option) => option.value === "org.flowra.kafka.sink@0.1.0"));
  const wizardBackInfo = await page.evaluate(() => {
    const link = document.querySelector('[data-testid="sync-wizard-back"]');
    return {
      text: (link?.innerText || "").replace(/\s+/g, " ").trim(),
      href: link?.querySelector("svg use")?.getAttribute("href") || "",
      raw: link?.textContent || "",
      svgHidden: link?.querySelector("svg")?.getAttribute("aria-hidden") || "",
    };
  });
  ok("icons.wizard-back-svg",
    wizardBackInfo.href === "#i-arrow-left" && wizardBackInfo.text.includes("返回同步任务")
    && wizardBackInfo.svgHidden === "true"
    && !wizardBackInfo.raw.includes("←") && !wizardBackInfo.raw.includes("→"),
    JSON.stringify(wizardBackInfo));

  await page.getByTestId("sync-source-plugin").selectOption("org.flowra.mysql.source@1.3.1");
  await page.waitForFunction(() => document.querySelector('[data-testid="sync-source-guidance"]')?.innerText.includes("流向：MySQL 数据库"));
  await page.getByTestId("sync-target-plugin").selectOption("org.flowra.kafka.sink@0.1.0");
  await page.waitForFunction(() => document.querySelector('[data-testid="sync-target-guidance"]')?.innerText.includes("流向：MySQL / PostgreSQL 数据库变更"));
  const flowOk = await page.evaluate(() => ({
    source: document.querySelector('[data-testid="sync-source-guidance"]')?.innerText || "",
    target: document.querySelector('[data-testid="sync-target-guidance"]')?.innerText || "",
    warning: Boolean(document.querySelector('[data-testid="sync-flow-warning"]')),
  }));
  ok("wizard.db-to-kafka-flow-consistent",
    flowOk.source.includes("流向：MySQL 数据库 → 共享暂存批次") && flowOk.source.includes("限制：")
    && flowOk.source.includes("需 Worker 私有连接别名")
    && flowOk.target.includes("流向：MySQL / PostgreSQL 数据库变更 → Kafka 主题")
    && flowOk.target.includes("至少一次") && flowOk.target.includes("按事件 ID 去重")
    && !flowOk.warning
    && !flowOk.source.includes("MySQL 数据源（快照 + 实时增量）") && !flowOk.source.includes("org.flowra.mysql.source@1.3.1")
    && !flowOk.target.includes("写入 Kafka（数据库变更）") && !flowOk.target.includes("org.flowra.kafka.sink@0.1.0")
    && !flowOk.source.includes("MySQL 8.0 一致快照") && !flowOk.target.includes("Flowra JSON"), JSON.stringify(flowOk));
  await page.getByTestId("sync-target-meta").locator("summary").click();
  const targetMeta = await page.getByTestId("sync-target-meta").innerText();
  ok("wizard.flow-format-and-id-on-demand",
    targetMeta.includes("格式：Flowra JSON v1 / Canal JSON / Debezium JSON")
    && targetMeta.includes("协议/运行时：Rust 原生")
    && targetMeta.includes("插件版本：org.flowra.kafka.sink@0.1.0"), targetMeta.slice(0, 320));
  await page.getByTestId("sync-target-meta").locator("summary").click();
  await page.evaluate(() => window.scrollTo(0, 0));
  await setMode("light");
  await shotViewport("05-sync-wizard-flow-light.png");
  await setMode("dark");
  await shotViewport("06-sync-wizard-flow-dark.png");
  await setMode("light");

  await page.getByTestId("sync-target-plugin").selectOption("org.flowra.kafka.mirror@0.1.0");
  await page.waitForFunction(() => (document.querySelector('[data-testid="sync-flow-warning"]')?.innerText || "").includes("流向不匹配"));
  const mismatch = await page.evaluate(() => ({
    target: document.querySelector('[data-testid="sync-target-guidance"]')?.innerText || "",
    warning: document.querySelector('[data-testid="sync-flow-warning"]')?.innerText || "",
    geometry: (() => {
      const warning = document.querySelector('[data-testid="sync-flow-warning"]');
      const select = document.querySelector('[data-testid="sync-target-plugin"]');
      const targetSection = warning?.closest(".sync-endpoint");
      const selectSection = select?.closest(".sync-endpoint");
      const formGrid = targetSection?.querySelector(".form-grid");
      const wr = warning?.getBoundingClientRect();
      const sr = select?.getBoundingClientRect();
      const gr = formGrid?.getBoundingClientRect();
      return {
        warningInTarget: Boolean(warning && targetSection && targetSection === selectSection),
        distanceFromSelect: wr && sr ? Math.round(wr.top - sr.bottom) : null,
        warningBeforeFields: Boolean(wr && gr && wr.bottom <= gr.top + 1),
        warningTop: Math.round(wr?.top || 0), selectBottom: Math.round(sr?.bottom || 0), fieldsTop: Math.round(gr?.top || 0),
      };
    })(),
  }));
  ok("wizard.mirror-source-mismatch-warning",
    mismatch.target.includes("流向：Kafka 变更 → 按主键写入专用镜像表（仅保留最新值）")
    && mismatch.target.includes("不是任意业务表复制")
    && !mismatch.target.includes("Kafka → 数据库专用镜像表") && !mismatch.target.includes("org.flowra.kafka.mirror@0.1.0")
    && !mismatch.target.includes("Flowra JSON")
    && mismatch.warning.includes("需要从 Kafka 读取") && mismatch.warning.includes("流向不匹配")
    && mismatch.geometry.warningInTarget && mismatch.geometry.distanceFromSelect !== null
    && mismatch.geometry.distanceFromSelect < 260 && mismatch.geometry.warningBeforeFields, JSON.stringify(mismatch));
  await page.evaluate(() => window.scrollTo(0, 0));
  await shotViewport("07-sync-wizard-mirror-warning-light.png", { fullPage: true });

  await page.getByTestId("sync-source-plugin").selectOption("org.flowra.kafka.source@0.1.0");
  await page.waitForFunction(() => !document.querySelector('[data-testid="sync-flow-warning"]')
    && (document.querySelector('[data-testid="sync-source-guidance"]')?.innerText || "").includes("Kafka 分区"));
  const mirrorPair = await page.evaluate(() => ({
    source: document.querySelector('[data-testid="sync-source-guidance"]')?.innerText || "",
    target: document.querySelector('[data-testid="sync-target-guidance"]')?.innerText || "",
    warning: document.querySelector('[data-testid="sync-flow-warning"]')?.innerText || "",
  }));
  ok("wizard.kafka-to-mirror-flow-consistent",
    mirrorPair.source.includes("Kafka 分区 → 共享变更批次（读取消息）")
    && mirrorPair.source.includes("仅独立作业，尚未接入托管同步")
    && !mirrorPair.source.includes("读取 Kafka 变更") && !mirrorPair.source.includes("org.flowra.kafka.source@0.1.0")
    && mirrorPair.target.includes("Kafka 变更 → 按主键写入专用镜像表（仅保留最新值）")
    && mirrorPair.target.includes("按事件 ID/主键去重")
    && !mirrorPair.target.includes("Kafka → 数据库专用镜像表") && !mirrorPair.target.includes("org.flowra.kafka.mirror@0.1.0")
    && !mirrorPair.target.includes("Flowra JSON")
    && mirrorPair.warning === "", JSON.stringify(mirrorPair));
  await page.getByTestId("sync-target-meta").locator("summary").click();
  const wizardMirrorMeta = await page.getByTestId("sync-target-meta").innerText();
  ok("wizard.mirror-format-on-demand",
    wizardMirrorMeta.includes("格式：仅 Flowra JSON v1")
    && wizardMirrorMeta.includes("插件版本：org.flowra.kafka.mirror@0.1.0"), wizardMirrorMeta.slice(0, 320));
  await page.getByTestId("sync-target-meta").locator("summary").click();

  await page.getByTestId("sync-target-plugin").selectOption("org.flowra.kafka.sink@0.1.0");
  await page.waitForFunction(() => (document.querySelector('[data-testid="sync-flow-warning"]')?.innerText || "").includes("Kafka 读取结果"));
  const reverseMismatch = await page.evaluate(() => {
    const warning = document.querySelector('[data-testid="sync-flow-warning"]');
    const select = document.querySelector('[data-testid="sync-target-plugin"]');
    const wr = warning?.getBoundingClientRect();
    const sr = select?.getBoundingClientRect();
    return {
      warning: warning?.innerText || "",
      inTarget: Boolean(warning && warning.closest(".sync-endpoint") === select?.closest(".sync-endpoint")),
      distanceFromSelect: wr && sr ? Math.round(wr.top - sr.bottom) : null,
    };
  });
  ok("wizard.kafka-source-to-sink-mismatch-warning",
    reverseMismatch.warning.includes("流向不匹配") && reverseMismatch.warning.includes("Kafka 读取结果")
    && reverseMismatch.inTarget && reverseMismatch.distanceFromSelect !== null
    && reverseMismatch.distanceFromSelect < 260, JSON.stringify(reverseMismatch));

  /* 7. Error facts, original code copy and recovery. */
  await page.goto(`${base}/#/sync?syncId=t03-missing`);
  const leaveDialog = page.getByTestId("unsaved-dialog");
  await leaveDialog.waitFor({ state: "visible", timeout: 1200 }).catch(() => {});
  if (await leaveDialog.isVisible().catch(() => false)) {
    await page.getByTestId("unsaved-dialog-confirm").click();
  }
  await page.getByTestId("sync-missing-error").waitFor({ state: "visible" });
  const missingText = await page.getByTestId("sync-missing-error").innerText();
  const missingCode = await page.getByTestId("sync-missing-error-code").innerText();
  ok("error.sync-not-found-structured",
    missingCode === "resource_not_found"
    && missingText.includes("对象") && missingText.includes("影响") && missingText.includes("下一步")
    && missingText.includes("同步任务 t03-missing") && missingText.includes("核对任务 ID"), missingText);
  const copiedMissing = await copyCodeFrom('[data-testid="sync-missing-error"]');
  ok("error.copy-original-code-clipboard", copiedMissing === "resource_not_found", JSON.stringify({ copiedMissing }));
  await shotViewport("09-error-resource-not-found-light.png");

  const listPattern = /\/api\/v1\/syncs\?limit=200/;
  await page.route(listPattern, async (route) => {
    if (route.request().method() !== "GET") return route.continue();
    await route.fulfill({
      status: 503, contentType: "application/json",
      body: JSON.stringify({ ok: false, error: { code: "shared_storage_required", kind: "unavailable", retryable: true, message: "隔离测试：未启用共享存储" } }),
    });
  });
  await page.goto(`${base}/?case=t03-list-error#/syncs`);
  await page.getByTestId("syncs-error").waitFor({ state: "visible" });
  const listErrorText = await page.getByTestId("syncs-error").innerText();
  ok("error.list-structured-and-actionable",
    listErrorText.includes("shared_storage_required")
    && listErrorText.includes("对象") && listErrorText.includes("影响") && listErrorText.includes("下一步")
    && listErrorText.includes("storage.metadata") && listErrorText.includes("storage.objects"), listErrorText);
  const copiedList = await copyCodeFrom('[data-testid="syncs-error"]');
  ok("error.list-copy-code", copiedList === "shared_storage_required", copiedList);
  await page.unroute(listPattern);
  await page.getByTestId("syncs-error").getByRole("button", { name: "重试" }).click();
  await page.getByTestId("sync-list").waitFor({ state: "visible" });
  const listRecovered = await page.evaluate(() => ({
    errorGone: !document.querySelector('[data-testid="syncs-error"]'),
    codeHeader: [...document.querySelectorAll(".sync-columns span")].map((el) => el.textContent),
    subtitle: document.querySelector(".page-subtitle")?.textContent || "",
    legacySearch: document.querySelector('[data-testid="sync-search"]')?.placeholder || "",
  }));
  ok("error.list-retry-recovers-and-terms",
    listRecovered.errorGone && listRecovered.codeHeader.includes("本批确认耗时")
    && listRecovered.subtitle.includes("单表同步与多表同步（同步组）"), JSON.stringify(listRecovered));

  /* Validation error guidance with copyable code (real editor flow, isolated request mock). */
  await api("POST", "drafts", {
    id: "t03-node-draft", name: "T03 校验错误",
    nodes: [{ id: "n1", plugin: { id: "org.flowra.example.normalize", version: "0.1.0" }, config: { column: "name", output: "clean_name" } }],
    edges: [],
  });
  await page.route("**/api/v1/jobs/validate", async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    await route.fulfill({
      status: 400, contentType: "application/json",
      body: JSON.stringify({ ok: false, error: { code: "unknown_column", kind: "invalid", path: "/config/column", message: "隔离测试：列不存在" } }),
    });
  });
  await page.goto(`${base}/#/builder?draft=t03-node-draft&node=n1`);
  await page.getByTestId("node-panel").waitFor({ state: "visible" });
  await page.getByTestId("validate-button").click();
  await page.waitForFunction(() => (document.querySelector('[data-testid="validation-summary"]')?.innerText || "").includes("unknown_column"));
  const validationText = await page.getByTestId("validation-summary").innerText();
  const validationNext = await page.evaluate(() => {
    const dt = [...document.querySelectorAll('[data-testid="validation-summary"] dt')].find((el) => el.textContent === "下一步");
    return dt?.nextElementSibling?.textContent || "";
  });
  await page.getByTestId("validation-summary").scrollIntoViewIfNeeded();
  await shotViewport("08-error-unknown-column-light.png");
  ok("error.validation-structured",
    validationText.includes("unknown_column") && validationText.includes("/config/column")
    && validationText.includes("节点 org.flowra.example.normalize@0.1.0")
    && validationText.includes("对象") && validationText.includes("影响") && validationText.includes("下一步")
    && validationText.includes("配置中指定的列在源表或上游结果中不存在"), validationText);
  ok("error.unknown-column-concrete-next",
    validationNext.includes("按路径 /config/") && validationNext.includes("重新选择或填写实际存在的列名")
    && validationNext.includes("重新校验") && validationNext !== "隔离测试：列不存在"
    && !validationNext.includes("按标出的字段修正配置后重新校验"), validationNext);
  const copiedValidation = await copyCodeFrom('[data-testid="validation-summary"]');
  ok("error.validation-copy-code", copiedValidation === "unknown_column", copiedValidation);
  await waitToastHidden();
  await page.unroute("**/api/v1/jobs/validate");

  /* 8. Drain/stop help in wizard confirm step. */
  await page.goto(`${base}/#/sync?syncId=t03-draft&step=5`);
  await page.getByTestId("sync-wizard").waitFor({ state: "visible" });
  await page.getByTestId("sync-drain-help").waitFor({ state: "visible" });
  await page.locator('[data-testid="sync-drain-help"] summary').click();
  const drainText = await page.getByTestId("sync-drain-help").innerText();
  ok("help.drain-explains-inflight-batches",
    drainText.includes("已读取并在途的源批次仍会继续写入目标")
    && drainText.includes("目标确认提交后才进入“已暂停”")
    && drainText.includes("它不会提交任何新批次")
    && drainText.includes("没有在途批次、没有“输出待确认”")
    && drainText.includes("共享暂存是跨主机可恢复的持久暂存，不是可丢缓存")
    && drainText.includes("目标账本记录已应用批次与键，用于幂等去重"), drainText);
  await waitToastHidden();
  await page.getByTestId("sync-drain-help").scrollIntoViewIfNeeded();
  await shotViewport("11-drain-help-light.png");

  /* 9. Dark mode 1366 screenshot and no-overflow check. */
  await page.goto(`${base}/#/builder`);
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await page.setViewportSize({ width: 1366, height: 768 });
  await page.locator("#mode-toggle").click();
  await page.locator("html[data-mode=dark]").waitFor();
  await page.getByTestId("intent-consume-db").click();
  await page.getByTestId("intent-guidance").waitFor({ state: "visible" });
  const darkMetrics = await page.evaluate(() => ({
    mode: document.documentElement.dataset.mode,
    scrollWidth: document.documentElement.scrollWidth, innerWidth,
    guidanceWidth: Math.round(document.querySelector('[data-testid="intent-guidance"]')?.getBoundingClientRect().width || 0),
  }));
  ok("layout.dark-1366-consume-db", darkMetrics.mode === "dark"
    && darkMetrics.scrollWidth <= darkMetrics.innerWidth + 1 && darkMetrics.guidanceWidth > 240, JSON.stringify(darkMetrics));
  await waitToastHidden();
  await page.evaluate(() => window.scrollTo(0, 0));
  await shotViewport("12-kafka-mirror-search-dark-1366.png", { fullPage: true });
  await page.locator("#mode-toggle").click();
  await page.locator("html[data-mode=light]").waitFor();
  await page.setViewportSize({ width: 1440, height: 960 });

  /* 9b. Account menu/drawer icons, keyboard focus and current desktop screenshots. */
  await page.goto(`${base}/?case=account-menu#/builder`);
  await page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0").waitFor({ state: "visible" });
  await setMode("light");
  await page.getByTestId("session-account").click();
  await page.getByTestId("session-menu").waitFor({ state: "visible" });
  const accountMenuInfo = await page.evaluate(() => {
    const trigger = document.querySelector('[data-testid="session-account"]');
    const menu = document.querySelector('[data-testid="session-menu"]');
    const summaryAvatar = menu?.querySelector(".account-summary .avatar");
    const items = [...(menu?.querySelectorAll('[role="menuitem"]') || [])];
    return {
      role: menu?.getAttribute("role") || "",
      expanded: trigger?.getAttribute("aria-expanded") || "",
      triggerHref: trigger?.querySelector(".avatar svg use")?.getAttribute("href") || "",
      summaryText: (summaryAvatar?.textContent || "").trim(),
      summaryHref: summaryAvatar?.querySelector("svg use")?.getAttribute("href") || "",
      summaryHidden: summaryAvatar?.getAttribute("aria-hidden") || "",
      itemIcons: items.map((item) => item.querySelector("svg use")?.getAttribute("href") || ""),
      itemLabels: items.map((item) => (item.innerText || "").trim()),
      focused: document.activeElement?.dataset?.testid || "",
    };
  });
  await shotViewport("13-account-menu-light.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  const focusRestored = await page.evaluate(() => document.activeElement?.dataset?.testid || "");
  ok("icons.account-menu-svg-and-focus",
    accountMenuInfo.role === "menu" && accountMenuInfo.expanded === "true"
    && accountMenuInfo.triggerHref === "#i-user" && accountMenuInfo.summaryHref === "#i-user"
    && accountMenuInfo.summaryText === "" && accountMenuInfo.summaryHidden === "true"
    && accountMenuInfo.itemIcons.includes("#i-info") && accountMenuInfo.itemIcons.includes("#i-log-out")
    && accountMenuInfo.itemLabels.includes("我的权限") && accountMenuInfo.itemLabels.includes("退出登录")
    && accountMenuInfo.focused === "session-access" && focusRestored === "session-account",
    JSON.stringify({ ...accountMenuInfo, focusRestored }));
  await setMode("dark");
  await page.getByTestId("session-account").click();
  await page.getByTestId("session-menu").waitFor({ state: "visible" });
  await shotViewport("14-account-menu-dark.png");
  await page.keyboard.press("Escape");
  await page.getByTestId("session-menu").waitFor({ state: "hidden" });
  await setMode("light");
  await page.locator("#panel-toggle").click();
  await page.locator("html.collapsed").waitFor();
  const collapsedInfo = await page.evaluate(() => {
    const trigger = document.querySelector('[data-testid="session-account"]');
    const avatar = trigger?.querySelector(".avatar");
    const sidebar = document.querySelector(".sidebar");
    const ar = avatar?.getBoundingClientRect();
    return {
      collapsed: document.documentElement.classList.contains("collapsed"),
      href: avatar?.querySelector("svg use")?.getAttribute("href") || "",
      avatarText: (avatar?.textContent || "").trim(),
      avatarVisible: Boolean(ar && ar.width > 0 && ar.height > 0),
      sidebarWidth: Math.round(sidebar?.getBoundingClientRect().width || 0),
      triggerWidth: Math.round(trigger?.getBoundingClientRect().width || 0),
      label: trigger?.getAttribute("aria-label") || "",
    };
  });
  ok("icons.collapsed-sidebar-avatar-svg",
    collapsedInfo.collapsed && collapsedInfo.href === "#i-user" && collapsedInfo.avatarText === ""
    && collapsedInfo.avatarVisible && collapsedInfo.sidebarWidth <= 66
    && collapsedInfo.triggerWidth > 0 && collapsedInfo.label.includes("admin"),
    JSON.stringify(collapsedInfo));
  await shotViewport("15-sidebar-collapsed-light.png");
  await setMode("dark");
  await shotViewport("16-sidebar-collapsed-dark.png");
  await page.locator("#panel-toggle").click();
  await page.waitForFunction(() => !document.documentElement.classList.contains("collapsed"));
  await setMode("light");

  /* 10. Static dictionary/doc sync and CLI wording checks. */
  const readRepo = (rel) => fs.readFileSync(path.join(repoRoot, rel), "utf8");
  const glossary = readRepo("docs/v02/design/glossary.md");
  ok("docs.glossary-columns-and-terms",
    ["用户用语", "技术含义", "使用位置", "禁用歧义词", "兼容别名清单", "将订单发到 Kafka", "消费后写回数据库",
      "共享暂存", "目标账本", "排空并停止", "读取 Kafka", "写入 Kafka", "Kafka → 数据库专用镜像表",
      "原清单名", "目标提交待确认", "转换算子"].every((term) => glossary.includes(term))
    && glossary.includes("持久暂存，不是可丢缓存"), "glossary missing required section");
  const studioDoc = readRepo("docs/studio.md");
  ok("docs.studio-t03-section",
    studioDoc.includes("### T03 全站命名与引导") && studioDoc.includes("NAMING")
    && studioDoc.includes("排空并停止") && studioDoc.includes("对象 / 影响 / 下一步"), "studio.md missing T03");
  ok("docs.studio-icon-policy",
    studioDoc.includes("图标规范") && studioDoc.includes("#i-user")
    && studioDoc.includes("#i-arrow-left") && studioDoc.includes("#i-chevron-down")
    && studioDoc.includes("#i-arrow-right") && studioDoc.includes('icon("add")')
    && studioDoc.includes("添加节点") && !studioDoc.includes("在哪个结果点 + 添加")
    && glossary.includes("添加节点") && !glossary.includes("点 + 添加"), "studio.md 与 glossary 图标规范已同步");
  const aiDoc = readRepo("docs/ai-cli.md");
  ok("docs.ai-cli-terminology",
    aiDoc.includes("[T03]") && aiDoc.includes("output pending") && aiDoc.includes("drain / stop")
    && aiDoc.includes("Kafka mirror") && aiDoc.includes("错误响应继续保留原始 `error.code`"), "ai-cli.md missing T03");
  const cliSource = readRepo("crates/flowra/src/cli.rs");
  ok("docs.cli-help-terminology",
    cliSource.includes("Terminology (user-facing names") && cliSource.includes("output pending")
    && cliSource.includes("drain / stop") && cliSource.includes("shared staging")
    && cliSource.includes("target ledger") && cliSource.includes("Kafka write")
    && cliSource.includes("Kafka read") && cliSource.includes("Kafka mirror"), "cli.rs help missing terms");
  const catalogSource = readRepo("crates/flowra/src/management/catalog.rs");
  ok("docs.catalog-sync-wording",
    catalogSource.includes("排空并停止同步") && catalogSource.includes("移入回收站（同步）")
    && catalogSource.includes("不会提交新批次") && catalogSource.includes("用于幂等去重")
    && catalogSource.includes("来源/写入目标"), "catalog.rs missing T03 wording");
  const readmeZh = readRepo("README.md");
  const readmeEn = readRepo("README.en.md");
  ok("docs.readme-bilingual-flows",
    readmeZh.includes("写入 Kafka（数据库变更）") && readmeZh.includes("Kafka → 数据库专用镜像表")
    && readmeZh.includes("读取 Kafka 变更") && readmeZh.includes("不是任意业务表复制")
    && readmeEn.includes("Write to Kafka (database changes)") && readmeEn.includes("dedicated database mirror tables")
    && readmeEn.includes("Read Kafka changes") && readmeEn.includes("not a generic row copy"), "README terminology missing");

  const helpRun = spawnSync(bin("flowra"), ["--help"], { cwd: repoRoot, encoding: "utf8", windowsHide: true });
  ok("cli.help-run",
    helpRun.status === 0 && helpRun.stdout.includes("Terminology (user-facing names")
    && helpRun.stdout.includes("Kafka write") && helpRun.stdout.includes("Kafka mirror")
    && helpRun.stdout.includes("output pending") && helpRun.stdout.includes("drain / stop"), `status=${helpRun.status}`);
  const stopDesc = runFlowra(["--config", coordinatorConfig, "capabilities", "describe", "syncs.stop", "--json"]);
  const stopText = JSON.stringify(stopDesc.body);
  ok("cli.capabilities-stop-description",
    stopDesc.body?.ok === true && stopText.includes("排空并停止同步")
    && stopText.includes("不会提交新批次") && stopText.includes("输出待确认"), stopText.slice(0, 300));
  const syncResource = runFlowra(["--config", coordinatorConfig, "capabilities", "describe", "syncs.save", "--json"]);
  ok("cli.capabilities-save-description",
    syncResource.body?.ok === true && JSON.stringify(syncResource.body).includes("来源/写入目标插件"), JSON.stringify(syncResource.body).slice(0, 240));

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
    assertions: Object.keys(report.assertions).length,
    workerRegisteredPlugins: workersRegisteredPlugins,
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
      report.failureBody = (await page.locator("body").innerText()).slice(0, 1600);
    } catch { /* best effort */ }
  }
  console.error(`T03 E2E failed: ${error.stack || error}`);
  if (report.failureUrl) console.error(`URL: ${report.failureUrl}\nBODY: ${report.failureBody}`);
  process.exitCode = 1;
} finally {
  report.seriousConsoleErrors = report.consoleErrors.filter((text) => !/Failed to load resource/.test(text));
  fs.mkdirSync(evidenceDir, { recursive: true });
  fs.writeFileSync(path.join(evidenceDir, "report.json"), JSON.stringify(report, null, 2) + "\n");
  if (browser) await browser.close().catch(() => {});
  for (const proc of procs.reverse()) await proc.stop().catch(() => {});
  fs.rmSync(tmp, { recursive: true, force: true });
}
