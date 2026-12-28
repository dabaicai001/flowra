// Called by scripts/test_mysql_sync.py against a private real cluster, MySQL and Studio.
import assert from "node:assert/strict";
import { chromium } from "playwright";
import { setTimeout as delay } from "node:timers/promises";

const base = process.argv[2];
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
let page;
const errors = [];
try {
  page = await browser.newPage({ viewport: { width: 1440, height: 1100 } });
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => {
    // The deliberate missing-profile check returns HTTP 400; its inline field
    // error is asserted above and Chromium logs that expected response.
    if (message.type() === "error" && !message.text().includes("Failed to load resource")) {
      errors.push(`console: ${message.text()}`);
    }
  });
  for (let attempt = 0; attempt < 60; attempt++) {
    if (await fetch(base).then((res) => res.ok, () => false)) break;
    await delay(100);
  }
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

  await page.goto(`${base}/#/syncs`);
  await field("sync-new").waitFor({ state: "visible", timeout: 15000 });
  await field("sync-new").click();
  await field("sync-wizard").waitFor({ state: "visible", timeout: 15000 });
  await field("sync-source-profile").waitFor({ state: "visible", timeout: 15000 });
  assert.equal(await field("sync-worker").inputValue(), "worker-a");
  assert.equal(await field("sync-source-shard_rows").inputValue(), "1000");
  assert.equal(await field("sync-source-plugin").inputValue(), "org.flowra.mysql.snapshot@0.3.0");
  assert.equal(await field("sync-target-plugin").inputValue(), "org.flowra.mysql.sink@0.2.0");

  // Required-field failure is located on the exact dynamic form field.
  await field("sync-test-button").click();
  await field("sync-error").waitFor({ state: "visible", timeout: 15000 });
  assert.match(await text("sync-error"), /required_field/);
  assert.match(await text("sync-error"), /\/source\/config\/profile/);
  await field("sync-source-profile-error").waitFor({ state: "visible" });
  assert.match(await field("sync-source-profile-error").innerText(), /required_field/);

  await field("sync-source-profile").fill("reader");
  await field("sync-target-profile").fill("writer_ui");
  await field("sync-test-button").click();
  await page.locator('[data-testid="sync-source-check"].notice.ok').waitFor({ state: "visible", timeout: 30000 });
  await page.locator('[data-testid="sync-target-check"].notice.ok').waitFor({ state: "visible", timeout: 30000 });
  assert.match(await text("sync-source-check"), /发现 1 张表/);
  await enabled("sync-next-1").click();

  await field("sync-step-body-2").waitFor({ state: "visible" });
  await field("sync-table-orders").waitFor({ state: "visible", timeout: 15000 });
  await field("sync-table-orders").click();
  await field("sync-table-check-button").click();
  await enabled("sync-next-2").waitFor({ state: "visible", timeout: 30000 });
  await field("sync-source-columns").waitFor({ state: "visible" });
  assert.match(await field("sync-source-columns").innerText(), /amount/);
  assert.match(await text("sync-target-check"), /表 orders 存在/);
  await field("sync-next-2").click();

  await field("sync-step-body-3").waitFor({ state: "visible" });
  assert.equal(await field("sync-mode-full_and_incremental").locator("input").isChecked(), true);
  assert.match(await field("sync-step-body-3").innerText(), /FULL/);
  assert.match(await field("sync-step-body-3").innerText(), /CRC32/);
  await enabled("sync-next-3").click();

  await field("sync-step-body-4").waitFor({ state: "visible" });
  await field("sync-mapping-table").waitFor({ state: "visible" });
  assert.equal(await page.locator('[data-testid^="sync-mapping-row-"]').count(), 3);
  assert.match(await field("sync-mapping-row-amount").innerText(), /一致/);
  await field("sync-existing-rows").waitFor({ state: "visible" });
  assert.match(await field("sync-existing-rows").innerText(), /目标表已有数据/);
  await field("sync-mapping-confirm").check();
  await field("sync-confirm-mapping").click();
  await field("sync-step-body-5").waitFor({ state: "visible", timeout: 15000 });
  assert.match(await field("sync-step-body-5").innerText(), /worker-a/);
  assert.match(await field("sync-step-body-5").innerText(), /orders/);
  assert.match(await field("sync-step-body-5").innerText(), /writer_ui/);
  assert.match(await field("sync-step-body-5").innerText(), /end_to_end_exactly_once/);
  if (process.env.FLOWRA_F13_CONFIRM_SCREENSHOT) {
    await delay(400);
    await page.screenshot({ path: process.env.FLOWRA_F13_CONFIRM_SCREENSHOT, fullPage: true });
  }
  await enabled("sync-start-button").click();

  await field("sync-progress").waitFor({ state: "visible", timeout: 15000 });
  await waitText("sync-status", "运行中");
  await waitText("sync-base-rows", "1200");
  await waitText("sync-applied-seq", "1");
  await waitText("sync-lag-state", "空闲（没有新事件）");
  const firstSeq = Number(await text("sync-applied-seq"));
  assert.ok(firstSeq >= 1, `expected applied seq, got ${firstSeq}`);

  // Pause at a safe boundary and resume from the last committed source handle.
  await field("sync-pause").click();
  await waitText("sync-status", "已暂停");
  await field("sync-paused-notice").waitFor({ state: "visible" });
  const pausedSeq = Number(await text("sync-applied-seq"));
  await field("sync-resume").click();
  await waitText("sync-status", "运行中");
  await page.waitForFunction(
    (previous) => Number(document.querySelector('[data-testid="sync-applied-seq"]')?.textContent || "0") > previous,
    pausedSeq,
    { timeout: 30000 },
  );

  // Calibration preview must be visible before a confirmation can be sent.
  await field("sync-pause").click();
  await waitText("sync-status", "已暂停");
  const beforeCalibrationSeq = Number(await text("sync-applied-seq"));
  await field("sync-calibrate-open").click();
  await field("sync-calibration-panel").waitFor({ state: "visible", timeout: 15000 });
  const panelText = await field("sync-calibration-panel").innerText();
  assert.match(panelText, /破坏性范围/);
  assert.match(panelText, /订单|orders/);
  assert.equal(await text("sync-calibration-table"), "orders");
  assert.match(panelText, /删除目标表中源端不存在的主键行/);
  assert.match(panelText, /覆盖目标表全部源键/);
  assert.match(panelText, /旧源句柄与旧目标批次保持失效/);
  assert.match(panelText, /确认前尚未执行/);
  assert.equal(await text("sync-generation"), "1");
  if (process.env.FLOWRA_F13_PANEL_SCREENSHOT) {
    await delay(400);
    await page.screenshot({ path: process.env.FLOWRA_F13_PANEL_SCREENSHOT, fullPage: true });
  }
  await field("sync-calibrate-confirm").click();
  await field("sync-calibration-panel").waitFor({ state: "hidden", timeout: 15000 });
  await waitText("sync-generation", "2");
  // Check the event while it is still in the eight most recent entries.
  // The following incremental batches can evict it before we reach idle.
  assert.match(await field("sync-history").textContent(), /calibration_started/);
  await waitText("sync-status", "运行中");
  await page.waitForFunction(
    (previous) => Number(document.querySelector('[data-testid="sync-applied-seq"]')?.textContent || "0") > previous,
    beforeCalibrationSeq,
    { timeout: 40000 },
  );
  await waitText("sync-lag-state", "空闲（没有新事件）");
  assert.match(await field("sync-diagnostics").innerText(), /同步/);
  // Routine polling must patch values in place instead of rebuilding the view
  // (rebuilding replays the enter animation and looks like a flicker).
  await page.evaluate(() => {
    window.__f13Progress = document.querySelector('[data-testid="sync-progress"]');
    window.__f13Diagnostics = document.querySelector('[data-testid="sync-diagnostics"]');
    window.__f13Seq = document.querySelector('[data-testid="sync-applied-seq"]')?.textContent;
  });
  await page.waitForFunction(
    (previous) => document.querySelector('[data-testid="sync-applied-seq"]')?.textContent !== previous,
    await page.evaluate(() => window.__f13Seq),
    { timeout: 12000 },
  );
  assert.equal(await page.evaluate(() =>
    window.__f13Progress === document.querySelector('[data-testid="sync-progress"]')
    && window.__f13Diagnostics === document.querySelector('[data-testid="sync-diagnostics"]')), true,
  "dashboard polling must not replace the view");
  await field("sync-back").click();
  await field("sync-list").waitFor({ state: "visible", timeout: 15000 });
  await page.evaluate(() => { window.__f13Cards = [...document.querySelectorAll('[data-testid="sync-list"] article')]; });
  await delay(2400);
  assert.equal(await page.evaluate(() => {
    const cards = [...document.querySelectorAll('[data-testid="sync-list"] article')];
    return cards.length === window.__f13Cards.length && cards.every((card, index) => card === window.__f13Cards[index]);
  }), true, "list polling must not replace cards");
  await page.goBack();
  await field("sync-progress").waitFor({ state: "visible", timeout: 15000 });
  assert.deepEqual(errors, []);
  if (process.env.FLOWRA_F13_SCREENSHOT) {
    await delay(500);
    await page.screenshot({ path: process.env.FLOWRA_F13_SCREENSHOT, fullPage: true });
  }
  console.log("F13 browser OK");
} catch (error) {
  console.error("F13 browser failure", { url: page?.url(), errors });
  console.error((await page?.locator("body").innerText().catch(() => "")).slice(0, 1600));
  throw error;
} finally {
  await browser.close();
}
