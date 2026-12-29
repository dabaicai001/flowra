// Real-browser walkthrough of the Studio sync wizard for the K01 Kafka event
// sink. Called by scripts/test_kafka_export_cluster.py against a real
// Coordinator + Workers + Studio process. Phases:
//   create  – create a draft, fill the native plugin forms, observe the
//             missing export-ledger error, wait for the harness to provision it
//   finish  – reopen the draft, pass read-only checks, pick the table, confirm
//             mode and mapping, start the sync and observe applied progress
//   status  – reopen the running task after source changes, observe applied
//             progress, pause it at a batch boundary and capture light/dark
//             desktop and narrow screenshots
import assert from "node:assert/strict";
import { existsSync, mkdirSync, readFileSync } from "node:fs";
import { createServer } from "node:net";
import { spawn } from "node:child_process";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { chromium } from "playwright";

const upstream = process.argv[2];
const phase = process.argv[3] || "create";
const syncIdArg = process.argv[4] || "";
const label = process.argv[5] || process.env.FLOWRA_KAFKA_UI_LABEL || "mysql";
assert.match(upstream, /^https?:\/\/[^/]+$/);
assert.ok(["create", "finish", "status"].includes(phase), `unknown phase ${phase}`);
const evidence = process.env.FLOWRA_KAFKA_EVIDENCE;
const handshake = process.env.FLOWRA_KAFKA_UI_HANDSHAKE;
if (evidence) mkdirSync(evidence, { recursive: true });
console.log(`EVIDENCE=${evidence || "none"} HANDSHAKE=${handshake || "none"}`);

const configs = {
  mysql: {
    kind: "mysql",
    source: "org.flowra.mysql.source@1.3.1",
    target: "org.flowra.kafka.sink@0.1.0",
    worker: "worker-a",
    sourceProfile: "kafka_ui_src",
    targetProfile: "kafka_ui_out",
    format: "debezium",
    stream: "orders_ui",
    partition: 3,
    table: "orders",
  },
  pg: {
    kind: "pg",
    source: "org.flowra.postgres.cdc@0.1.0",
    target: "org.flowra.kafka.sink@0.1.0",
    worker: "worker-b",
    sourceProfile: "pg_ui_feed",
    targetProfile: "kafka_pg_ui_out",
    format: "flowra",
    stream: "orders_pg_ui",
    partition: 4,
    table: "orders",
  },
};
const cfg = configs[label];
assert.ok(cfg, `unknown label ${label}`);
console.log(`NODE_START phase=${phase} label=${label} node=${process.platform}`);

// Optional test-only bridge for Windows hosts without WSL localhost
// forwarding (same approach as p06.mjs). Never expose the fixture on a LAN.
async function forwardStudio() {
  if (process.env.FLOWRA_KAFKA_WSL_FORWARD !== "yes") return null;
  assert.equal(process.platform, "win32");
  const target = process.env.FLOWRA_KAFKA_STUDIO_TARGET || new URL(upstream).host;
  const user = process.env.FLOWRA_KAFKA_WSL_USER;
  assert.ok(user, "missing WSL fixture user");
  const distro = process.env.WSL_DISTRO_NAME;
  const relay = `import os, select, socket, sys
with socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=5) as s:
    while True:
        ready = select.select([0, s], [], [], 20)[0]
        if not ready:
            break
        if s in ready:
            data = s.recv(65536)
            if not data:
                break
            sys.stdout.buffer.write(data)
        if 0 in ready:
            data = os.read(0, 65536)
            if not data:
                break
            s.sendall(data)`;
  const server = createServer((stream) => {
    const args = [...(distro ? ["-d", distro] : []), "-u", user, "-e", "python3", "-u", "-c", relay,
      target.slice(0, target.lastIndexOf(":")), target.slice(target.lastIndexOf(":") + 1)];
    const child = spawn("wsl.exe", args, { windowsHide: true, stdio: ["pipe", "pipe", "inherit"] });
    child.on("error", () => stream.destroy());
    child.stdin.on("error", () => stream.destroy());
    stream.on("error", () => stream.destroy());
    stream.on("close", () => { child.stdin.end(); child.kill(); });
    stream.pipe(child.stdin);
    child.stdout.pipe(stream);
  });
  await new Promise((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  return server.unref();
}

const bridge = await forwardStudio();
const protocol = new URL(upstream).protocol;
const base = bridge ? `${protocol}//127.0.0.1:${bridge.address().port}` : upstream;
console.log(`BASE=${base} bridge=${Boolean(bridge)}`);
const windowsChrome = process.platform === "win32"
  ? [process.env.LOCALAPPDATA, process.env.ProgramFiles].filter(Boolean)
      .map((root) => join(root, "Google/Chrome/Application/chrome.exe")).find(existsSync)
  : undefined;
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH || windowsChrome });
console.log("BROWSER_LAUNCHED");
let page;
const errors = [];
const shot = async (name, fullPage = true) => {
  if (!evidence) return;
  let lastError;
  for (let attempt = 0; attempt < 5; attempt++) {
    try {
      await page.screenshot({ path: join(evidence, name), fullPage, animations: "disabled" });
      return;
    } catch (error) {
      lastError = error;
      await delay(400 + attempt * 300);
    }
  }
  throw lastError;
};
try {
  const certPath = process.env.FLOWRA_KAFKA_BROWSER_CERT;
  const keyPath = process.env.FLOWRA_KAFKA_BROWSER_KEY;
  const context = await browser.newContext({
    viewport: { width: 1440, height: 1100 },
    ignoreHTTPSErrors: true,
    ...(certPath && keyPath ? { clientCertificates: [{ origin: base, certPath, keyPath }] } : {}),
  });
  page = await context.newPage();
  console.log(`CONTEXT_READY origin=${base} cert=${Boolean(certPath)}`);
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => {
    // The harness deliberately triggers stream_not_provisioned; the resulting
    // 4xx resource messages are asserted through the inline UI error instead.
    if (message.type() === "error" && !message.text().includes("Failed to load resource")) {
      errors.push(`console: ${message.text()}`);
    }
  });
  const field = (name) => page.locator(`[data-testid="${name}"]`);
  const enabled = (name) => page.locator(`[data-testid="${name}"]:not([disabled])`);
  const text = async (name) => (await field(name).innerText()).trim();
  const waitText = async (name, expected, timeout = 45000) => {
    await page.waitForFunction(
      ([id, value]) => (document.querySelector(`[data-testid="${id}"]`)?.textContent || "").includes(value),
      [name, expected],
      { timeout },
    );
  };
  const waitValue = async (name, expected, timeout = 30000) => {
    await page.waitForFunction(
      ([id, value]) => document.querySelector(`[data-testid="${id}"]`)?.value === value,
      [name, expected],
      { timeout },
    );
  };
  const selectPlugin = async (name, value) => {
    await field(name).selectOption(value);
    await page.waitForFunction(
      ([id, wanted]) => document.querySelector(`[data-testid="${id}"]`)?.value === wanted,
      [name, value],
    );
  };
  const appliedSeq = async () => Number(await text("sync-applied-seq"));

  if (phase === "create") {
    await page.goto(`${base}/#/syncs`);
    await field("sync-new").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-new").click();
    let id = null;
    for (let attempt = 0; attempt < 120 && !id; attempt++) {
      id = await page.evaluate(() => new URLSearchParams(location.hash.split("?")[1] || "").get("syncId"));
      if (!id) await delay(100);
    }
    assert.ok(id, "draft created without syncId in the URL");
    console.log(`DRAFT_SYNC_ID=${id}`);
    try {
      await field("sync-wizard").waitFor({ state: "visible", timeout: 20000 });
    } catch {
      // A slow management round-trip can leave the first route on the
      // placeholder; reopening the same draft re-fetches its form.
      await page.goto(`${base}/#/sync?syncId=${encodeURIComponent(id)}&step=1`);
      await field("sync-wizard").waitFor({ state: "visible", timeout: 30000 });
    }
    await field("sync-worker").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-worker").selectOption(cfg.worker);
    await selectPlugin("sync-source-plugin", cfg.source);
    await selectPlugin("sync-target-plugin", cfg.target);
    await field("sync-source-profile").waitFor({ state: "visible", timeout: 30000 });
    await field("sync-target-profile").waitFor({ state: "visible", timeout: 30000 });
    assert.match(await field("sync-runtime-hint").innerText(), /Rust 原生/);
    await field("sync-source-profile").fill(cfg.sourceProfile);
    await field("sync-target-profile").fill(cfg.targetProfile);
    await field("sync-target-format").selectOption(cfg.format);
    assert.equal(await field("sync-target-format").inputValue(), cfg.format);
    assert.equal(await field("sync-target-schema_policy").inputValue(), "block");
    await field("sync-test-button").click();

    if (cfg.kind === "mysql") {
      await page.locator('[data-testid="sync-source-check"].notice.ok').waitFor({ state: "visible", timeout: 45000 });
      await page.locator('[data-testid="sync-target-check"].notice.error').waitFor({ state: "visible", timeout: 45000 });
      assert.match(await text("sync-target-check"), /stream_not_provisioned/);
      assert.match(await text("sync-source-check"), /发现 1 张表/);
    } else {
      await page.locator('[data-testid="sync-source-check"].notice.error').waitFor({ state: "visible", timeout: 45000 });
      await page.locator('[data-testid="sync-target-check"].notice.error').waitFor({ state: "visible", timeout: 45000 });
      assert.match(await text("sync-source-check"), /stream_not_provisioned/);
      assert.match(await text("sync-target-check"), /stream_not_provisioned/);
    }
    await field("sync-next-1").waitFor({ state: "visible" });
    assert.equal(await field("sync-next-1").isDisabled(), true, "next step must stay blocked before checks pass");
    await shot(`wizard-${label}-missing-ledger.png`);
    assert.ok(handshake, "missing handshake directory");
    console.log(`WAIT_PROVISION=${cfg.stream}`);
    const ready = join(handshake, "ready");
    for (let i = 0; i < 240; i++) {
      if (existsSync(ready)) break;
      await delay(250);
    }
    assert.ok(existsSync(ready), "ledger was not provisioned by the harness");
    console.log("PROVISION_ACK=1");
  } else if (phase === "finish") {
    const syncId = syncIdArg;
    assert.ok(syncId, "finish phase requires the draft sync id");
    await page.goto(`${base}/#/sync?syncId=${encodeURIComponent(syncId)}&step=1`);
    await field("sync-wizard").waitFor({ state: "visible", timeout: 15000 });
    await waitValue("sync-source-profile", cfg.sourceProfile);
    await waitValue("sync-target-profile", cfg.targetProfile);
    await waitValue("sync-target-format", cfg.format);
    await waitValue("sync-worker", cfg.worker);
    await field("sync-test-button").click();
    await page.locator('[data-testid="sync-source-check"].notice.ok').waitFor({ state: "visible", timeout: 60000 });
    await page.locator('[data-testid="sync-target-check"].notice.ok').waitFor({ state: "visible", timeout: 60000 });
    const targetNotice = await text("sync-target-check");
    assert.match(targetNotice, new RegExp(`事件目标已连接 · orders / ${cfg.partition} · ${cfg.format} · 至少一次交付`));
    assert.match(targetNotice, /连接检查不写入消息/);
    assert.match(await text("sync-source-check"), /发现 1 张表/);
    await enabled("sync-next-1").click();

    await field("sync-step-body-2").waitFor({ state: "visible", timeout: 15000 });
    await field(`sync-table-${cfg.table}`).waitFor({ state: "visible", timeout: 30000 });
    await field(`sync-table-${cfg.table}`).click();
    await field("sync-table-check-button").click();
    await enabled("sync-next-2").waitFor({ state: "visible", timeout: 60000 });
    await field("sync-source-columns").waitFor({ state: "visible", timeout: 15000 });
    const columns = await field("sync-source-columns").innerText();
    assert.match(columns, /price/);
    assert.match(columns, /主键/);
    assert.match(await text("sync-target-check"), new RegExp(`事件目标已连接 · orders / ${cfg.partition} · ${cfg.format}`));
    await enabled("sync-next-2").click();

    await field("sync-step-body-3").waitFor({ state: "visible", timeout: 15000 });
    const modeBody = await text("sync-step-body-3");
    assert.match(modeBody, /事件输出按顺序追加。发生重试时下游应按事件 ID 去重。/);
    assert.equal(await field("sync-mode-full_and_incremental").locator("input").isChecked(), true);
    if (cfg.kind === "pg") {
      assert.equal(await field("sync-mode-snapshot_only").locator("input").isDisabled(), true);
      assert.match(modeBody, /变更流预检/);
      assert.match(modeBody, /源代次 1 · 最早序号 0 · 下一序号 1/);
      assert.match(modeBody, /快照按页发送，请选择持续同步/);
    } else {
      assert.match(modeBody, /源日志预检与读取范围/);
      assert.match(modeBody, /FULL/);
      assert.match(modeBody, /CRC32/);
    }
    await field("sync-save-mode").click();
    await page.waitForFunction(() => !document.querySelector('[data-testid="sync-save-mode"]')?.disabled, null, { timeout: 30000 });
    await enabled("sync-next-3").click();

    await field("sync-step-body-4").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-mapping-table").waitFor({ state: "visible", timeout: 15000 });
    const mapping = await field("sync-mapping-table").innerText();
    assert.match(mapping, /price/);
    assert.match(mapping, /一致/);
    assert.match(await text("sync-step-body-4"), /事件中的源字段、输出分区和消息格式，了解重试可能重复投递/);
    assert.equal(await field("sync-existing-rows").count(), 0);
    await field("sync-mapping-confirm").check();
    await enabled("sync-confirm-mapping").click();

    await field("sync-step-body-5").waitFor({ state: "visible", timeout: 15000 });
    const summary = await text("sync-step-body-5");
    assert.match(summary, /Rust 原生 \/ Rust 原生/);
    assert.ok(summary.includes(cfg.source), `source plugin missing from summary: ${summary}`);
    assert.ok(summary.includes(cfg.target), `target plugin missing from summary: ${summary}`);
    assert.match(summary, /事件输出/);
    assert.ok(summary.includes(`orders / ${cfg.partition} · ${cfg.format} · 至少一次`), `event output summary: ${summary}`);
    assert.ok(summary.includes(`仅限 ${cfg.worker}`), `worker placement missing: ${summary}`);
    assert.match(summary, /全量 \+ 实时增量/);
    assert.match(summary, /单次插件时限 60000 ms/);
    assert.doesNotMatch(summary, /目标端覆盖与删除/);
    await shot(`wizard-${label}-summary.png`);
    await enabled("sync-start-button").click();
    await field("sync-progress").waitFor({ state: "visible", timeout: 30000 });
    await waitText("sync-status", "运行中");
    await page.waitForFunction(
      () => Number(document.querySelector('[data-testid="sync-applied-seq"]')?.textContent || "0") >= 1,
      null,
      { timeout: 90000 },
    );
    assert.match(await text("sync-last-handle"), /^[0-9a-f]{32}$/);
    await shot(`wizard-${label}-running.png`);
    console.log(`UI_STARTED=${syncId} APPLIED=${await appliedSeq()}`);
    await field("sync-back").click();
    await field("sync-list").waitFor({ state: "visible", timeout: 15000 });
    await field(`sync-card-${syncId}`).waitFor({ state: "visible", timeout: 15000 });
    assert.match(await text(`sync-card-${syncId}-status`), /运行中|同步中/);
  } else {
    const syncId = syncIdArg;
    assert.ok(syncId, "status phase requires the draft sync id");
    await page.goto(`${base}/#/sync?syncId=${encodeURIComponent(syncId)}`);
    await field("sync-progress").waitFor({ state: "visible", timeout: 30000 });
    await waitText("sync-status", "运行中");
    await page.waitForFunction(
      () => Number(document.querySelector('[data-testid="sync-applied-seq"]')?.textContent || "0") >= 2,
      null,
      { timeout: 60000 },
    );
    const seq = await appliedSeq();
    assert.match(await text("sync-last-handle"), /^[0-9a-f]{32}$/);
    await field("sync-pause").click();
    await waitText("sync-status", "已暂停");
    await field("sync-paused-notice").waitFor({ state: "visible", timeout: 15000 });
    await waitText("sync-checkpoint-pending", "已确认");
    assert.equal(await page.locator('[data-testid="sync-pending-output"]').count(), 0);
    await shot(`wizard-${label}-paused.png`);
    await page.setViewportSize({ width: 390, height: 844 });
    await field("theme-toggle").click();
    await delay(900);
    await shot(`wizard-${label}-narrow-dark.png`);
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1), true,
      "390px layout overflows horizontally");
    console.log(`UI_PAUSED=${syncId} APPLIED=${seq}`);
  }
  assert.deepEqual(errors, [], `browser errors: ${errors.join(" | ")}`);
} catch (error) {
  console.error(`KAFKA_WIZARD FAILED phase=${phase} label=${label}`, error);
  if (page) {
    try {
      if (evidence) await page.screenshot({ path: join(evidence, `failure-${label}-${phase}.png`), fullPage: true });
    } catch {}
  }
  process.exitCode = 1;
} finally {
  await browser.close();
  if (bridge) bridge.close?.();
}
