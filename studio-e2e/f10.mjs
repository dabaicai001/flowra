// Called by scripts/test_mysql_source.py against a private, seeded cluster.
import assert from "node:assert/strict";
import { chromium } from "playwright";
import { setTimeout as delay } from "node:timers/promises";

const base = process.argv[2];
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 1100 } });
  const errors = [];
  page.on("pageerror", err => errors.push(err.message));
  for (let attempt = 0; attempt < 50; attempt++) {
    if (await fetch(base).then(res => res.ok, () => false)) break;
    await delay(100);
  }
  await page.goto(base);
  const field = name => page.getByTestId(name);
  await field("add-node-org.flowra.mysql.snapshot@0.3.0").click();
  await field("field-profile").fill("reader");
  assert.equal(await field("field-shard_rows").inputValue(), "1000");
  await field("preview-button").click();
  await field("preview-result-table").getByText("orders").waitFor();
  await field("field-table").fill("orders");
  assert.equal(await field("field-cdc").inputValue(), "");
  await field("field-cdc").fill("start");
  await field("field-follow_seconds").fill("2");
  await field("save-draft").click();
  await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");
  await page.reload();
  assert.equal(await field("field-profile").inputValue(), "reader");
  assert.equal(await field("field-table").inputValue(), "orders");
  assert.equal(await field("field-cdc").inputValue(), "start");
  assert.equal(await field("field-follow_seconds").inputValue(), "2");
  await field("source-operation").selectOption("read");
  await field("preview-button").click();
  await field("preview-result-table").getByText("0.01", { exact: true }).waitFor();
  assert.match(await field("preview-panel").innerText(), /worker-a/);
  assert.deepEqual(errors, []);
  if (process.env.FLOWRA_F10_SCREENSHOT) {
    await page.screenshot({ path: process.env.FLOWRA_F10_SCREENSHOT, fullPage: true });
  }
  console.log("F10 browser OK");
} finally {
  await browser.close();
}
