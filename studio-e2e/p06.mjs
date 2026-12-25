// Called by scripts/test_p06_sync.py against a private real cluster, two MySQL
// instances, PostgreSQL/RustFS, the Rust connectors and Studio.
import assert from "node:assert/strict";
import { chromium } from "playwright";
import { setTimeout as delay } from "node:timers/promises";

const base = process.argv[2];
const phase = process.argv[3] || "create";
const syncId = process.argv[4] || "";
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
assert.ok(["create", "pending"].includes(phase), `unknown phase ${phase}`);
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
let page;
const errors = [];
try {
  page = await browser.newPage({ viewport: { width: 1440, height: 1100 } });
  page.on("pageerror", (error) => errors.push(error.message));
  page.on("console", (message) => {
    // The deliberate missing-profile check returns HTTP 400; its inline field
    // error is asserted below and Chromium logs that expected response.
    if (message.type() === "error" && !message.text().includes("Failed to load resource")) {
      errors.push(`console: ${message.text()}`);
    }
  });
  for (let attempt = 0; attempt < 80; attempt++) {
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

  if (phase === "create") {
    await page.goto(`${base}/#/syncs`);
    await field("sync-new").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-new").click();
    await field("sync-wizard").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-source-profile").waitFor({ state: "visible", timeout: 15000 });
    assert.equal(await field("sync-worker").inputValue(), "worker-a");
    // Native Rust plugins are the preferred default pair and the dynamic
    // forms come from their manifests.
    assert.equal(await field("sync-source-plugin").inputValue(), "org.flowra.mysql.source@1.0.2");
    assert.equal(await field("sync-target-plugin").inputValue(), "org.flowra.mysql.sink@1.0.0");
    assert.match(await field("sync-runtime-hint").innerText(), /Rust 原生/);
    const targetOptions = await field("sync-target-plugin").innerText();
    assert.match(targetOptions, /Rust 原生/);
    assert.doesNotMatch(targetOptions, /历史进程/);

    // Required-field failure is located on the exact dynamic form field.
    await field("sync-test-button").click();
    await field("sync-error").waitFor({ state: "visible", timeout: 15000 });
    assert.match(await text("sync-error"), /required_field/);
    assert.match(await text("sync-error"), /\/source\/config\/profile/);
    await field("sync-source-profile-error").waitFor({ state: "visible" });
    assert.match(await field("sync-source-profile-error").innerText(), /required_field/);

    await field("sync-source-profile").fill("source");
    await field("sync-target-profile").fill("target");
    await field("sync-test-button").click();
    await page.locator('[data-testid="sync-source-check"].notice.ok').waitFor({ state: "visible", timeout: 45000 });
    await page.locator('[data-testid="sync-target-check"].notice.ok').waitFor({ state: "visible", timeout: 45000 });
    assert.match(await text("sync-source-check"), /发现 \d+ 张表/);
    await enabled("sync-next-1").click();

    await field("sync-step-body-2").waitFor({ state: "visible" });
    await field("sync-table-ui_orders").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-table-ui_orders").click();
    await field("sync-table-check-button").click();
    await enabled("sync-next-2").waitFor({ state: "visible", timeout: 45000 });
    await field("sync-source-columns").waitFor({ state: "visible" });
    assert.match(await field("sync-source-columns").innerText(), /label/);
    assert.match(await text("sync-target-check"), /表 ui_orders 存在/);
    await enabled("sync-next-2").click();

    await field("sync-step-body-3").waitFor({ state: "visible" });
    assert.equal(await field("sync-mode-full_and_incremental").locator("input").isChecked(), true);
    assert.match(await field("sync-step-body-3").innerText(), /FULL/);
    assert.match(await field("sync-step-body-3").innerText(), /CRC32/);
    await enabled("sync-next-3").click();

    await field("sync-step-body-4").waitFor({ state: "visible" });
    await field("sync-mapping-table").waitFor({ state: "visible" });
    assert.match(await field("sync-mapping-row-label").innerText(), /一致/);
    await field("sync-existing-rows").waitFor({ state: "visible" });
    assert.match(await field("sync-existing-rows").innerText(), /目标表已有数据/);
    await field("sync-mapping-confirm").check();
    await field("sync-confirm-mapping").click();
    await field("sync-step-body-5").waitFor({ state: "visible", timeout: 15000 });
    const summary = await field("sync-step-body-5").innerText();
    assert.match(summary, /Rust 原生/);
    assert.match(summary, /org\.flowra\.mysql\.source@1\.0\.2/);
    assert.match(summary, /org\.flowra\.mysql\.sink@1\.0\.0/);
    assert.match(summary, /end_to_end_exactly_once/);
    assert.match(summary, /单次插件时限 60000 ms/);
    await enabled("sync-start-button").click();

    await field("sync-progress").waitFor({ state: "visible", timeout: 15000 });
    await waitText("sync-status", "运行中");
    await waitText("sync-applied-seq", "1");
    // Pause at the batch boundary first so the checkpoint cursor and ledger
    // sequence are stable while the assertions run.
    await field("sync-pause").click();
    await waitText("sync-status", "已暂停");
    await field("sync-paused-notice").waitFor({ state: "visible" });
    await field("sync-checkpoint").waitFor({ state: "visible" });
    const pausedSeq = Number(await text("sync-applied-seq"));
    assert.ok(pausedSeq >= 1, `paused applied seq ${pausedSeq}`);
    assert.equal(await text("sync-checkpoint-id"), `#${pausedSeq}`);
    await waitText("sync-checkpoint-pending", "已确认");
    assert.match(await text("sync-checkpoint-run"), /^sync-/);
    assert.match(await text("sync-checkpoint-manifest"), /^[0-9a-f]{64}$/);
    assert.equal(await page.locator('[data-testid="sync-pending-output"]').count(), 0);
    await enabled("sync-calibrate-open").waitFor({ state: "visible" });
    if (process.env.FLOWRA_P06_SYNC_SCREENSHOT) {
      await page.evaluate(() => window.scrollTo(0, 0));
      await delay(400);
      await page.screenshot({ path: process.env.FLOWRA_P06_SYNC_SCREENSHOT, fullPage: true });
    }
    await field("sync-back").click();
    await field("sync-list").waitFor({ state: "visible", timeout: 15000 });
    await field("sync-list").locator(".sync-card").first().waitFor({ state: "visible" });
    await page.locator("#filter-paused").click();
    assert.ok(await page.locator(".sync-card:visible").count() > 0, "missing paused task");
    await page.locator("#filter-all").click();
    assert.equal(await page.locator("#filter-all").getAttribute("aria-pressed"), "true");
    console.log("P06 browser create OK");
  } else {
    assert.ok(syncId, "pending phase requires a syncId");
    await page.goto(`${base}/#/sync?syncId=${encodeURIComponent(syncId)}`);
    await field("sync-progress").waitFor({ state: "visible", timeout: 15000 });
    await waitText("sync-status", "已暂停");
    const before = Number(await text("sync-applied-seq"));
    await field("sync-resume").click();
    await waitText("sync-status", "失败", 45000);
    await field("sync-pending-output").waitFor({ state: "visible", timeout: 15000 });
    await waitText("sync-checkpoint-pending", "待确认");
    assert.equal(await text("sync-checkpoint-id"), `#${before + 1}`);
    assert.match(await text("sync-checkpoint-manifest"), /^[0-9a-f]{64}$/);
    assert.match(await text("sync-last-error"), /target_database_error/);
    // Pending output keeps the original decision: retry is offered, calibration
    // is neither offered in the header nor in the diagnostic quick actions.
    assert.equal(await page.locator('[data-testid="sync-calibrate-open"]').count(), 0);
    assert.equal(await page.locator('[data-testid="sync-issue-calibrate"]').count(), 0);
    await field("sync-retry-pending").waitFor({ state: "visible" });
    await field("sync-issue-resume").waitFor({ state: "visible" });
    // Narrow viewport keeps the new checkpoint card and pending notice inside
    // the single-column dashboard without horizontal scrolling.
    await page.setViewportSize({ width: 390, height: 844 });
    assert.ok(await page.evaluate(() =>
      document.documentElement.scrollWidth <= document.documentElement.clientWidth + 1),
    "pending dashboard overflows a 390px viewport");
    await field("sync-checkpoint").waitFor({ state: "visible" });
    await field("sync-pending-output").waitFor({ state: "visible" });
    await page.setViewportSize({ width: 1440, height: 1100 });
    if (process.env.FLOWRA_P06_PENDING_SCREENSHOT) {
      await page.evaluate(() => window.scrollTo(0, 0));
      await delay(400);
      await page.screenshot({ path: process.env.FLOWRA_P06_PENDING_SCREENSHOT, fullPage: true });
    }
    await field("sync-back").click();
    await page.locator("#filter-pending").click();
    const row = field(`sync-card-${syncId}`);
    await row.waitFor({ state: "visible" });
    await field(`sync-card-${syncId}-pending`).waitFor({ state: "visible" });
    await row.locator("summary").click();
    await field(`sync-card-${syncId}-summary`).waitFor({ state: "visible" });
    await page.locator("#filter-running").click();
    assert.ok(await row.isHidden(), "pending failure visible under running filter");
    await page.locator("#filter-all").click();
    await row.locator("summary").click();
    await row.locator("summary").focus();
    await page.waitForTimeout(2000);
    assert.ok(await row.locator("summary").evaluate((el) => el === document.activeElement),
      "sync list polling dropped keyboard focus");
    if (process.env.FLOWRA_P06_LIST_SCREENSHOT) {
      await page.evaluate(() => window.scrollTo(0, 0));
      await page.screenshot({ path: process.env.FLOWRA_P06_LIST_SCREENSHOT, fullPage: true });
    }
    await page.setViewportSize({ width: 390, height: 844 });
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), "sync list overflow");
    await field(`open-sync-${syncId}`).click();
    await field("sync-retry-pending").waitFor({ state: "visible" });
    await page.setViewportSize({ width: 1440, height: 1100 });
    const enabledRetry = page.locator('[data-testid="sync-retry-pending"]:not([disabled])');
    await enabledRetry.waitFor({ state: "visible", timeout: 15000 });
    await enabledRetry.focus();
    await page.waitForTimeout(1800);
    assert.ok(await enabledRetry.evaluate((el) => el === document.activeElement),
      "sync detail polling dropped keyboard focus");
    // The fixture drops the failing trigger once it observes the persisted
    // pending decision. Retry the same original decision through the UI until
    // the target confirms it; a rejected attempt remains pending.
    let recovered = false;
    for (let attempt = 0; attempt < 30 && !recovered; attempt += 1) {
      if (await page.locator('[data-testid="sync-retry-pending"]:not([disabled])').count()) {
        await page.locator('[data-testid="sync-retry-pending"]:not([disabled])').click().catch(() => {});
      }
      try {
        await page.waitForFunction(
          (previous) => Number(document.querySelector('[data-testid="sync-applied-seq"]')?.textContent || "0") > previous,
          before,
          { timeout: 1500 },
        );
        recovered = true;
      } catch {
        await delay(250);
      }
    }
    assert.ok(recovered, "pending retry did not commit and confirm the original batch");
    await waitText("sync-checkpoint-pending", "已确认");
    await page.waitForFunction(
      () => !document.querySelector('[data-testid="sync-pending-output"]'),
      null,
      { timeout: 15000 },
    );
    await field("sync-pause").click();
    await waitText("sync-status", "已暂停");
    await enabled("sync-calibrate-open").waitFor({ state: "visible", timeout: 15000 });
    const checkpoint = Number((await text("sync-checkpoint-id")).replace(/[^0-9]/g, ""));
    assert.ok(checkpoint >= 2, `checkpoint id ${checkpoint}`);
    if (process.env.FLOWRA_P06_RECOVERED_SCREENSHOT) {
      await delay(400);
      await page.screenshot({ path: process.env.FLOWRA_P06_RECOVERED_SCREENSHOT, fullPage: true });
    }
    console.log("P06 browser pending retry OK");
  }
  assert.deepEqual(errors, []);
} catch (error) {
  console.error("P06 browser failure", { phase, url: page?.url(), errors });
  console.error((await page?.locator("body").innerText().catch(() => "")).slice(0, 2000));
  throw error;
} finally {
  await browser.close();
}
