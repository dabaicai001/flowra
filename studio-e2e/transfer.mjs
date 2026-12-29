import { chromium } from "playwright";
import assert from "node:assert/strict";
import { mkdirSync } from "node:fs";

const port = Number(process.argv[2]);
assert(Number.isInteger(port) && port > 0 && port <= 65535);
const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  page.setDefaultTimeout(8000);
  page.on("response", r => { if (!r.ok()) console.error(r.status(),r.url()); });
  await page.goto(`http://127.0.0.1:${port}/#/nodes`);
  const card = page.getByTestId("node-card-worker-a");
  try { await card.waitFor(); } catch (error) {
    console.error((await page.locator("body").innerText()).slice(0,450));
    throw error;
  }
  for (let n=0; n<20 && !/直传背压累计 [1-9]/.test(await card.innerText()); n++) {
    await page.getByTestId("refresh-nodes").click();
    await page.waitForTimeout(250);
  }
  const text = await card.innerText();
  assert.match(text,/直传背压累计 [1-9]/);
  assert.match(text,/在途 65536 B/);
  assert.match(await page.getByTestId("node-card-worker-b").innerText(),/直传背压累计 0 次/);
  mkdirSync("target/worker-browser",{recursive:true});
  await page.screenshot({path:"target/worker-browser/22-slow-receiver.png",fullPage:true});
  console.log(JSON.stringify({ok:true,worker:"worker-a",inFlight:65536}));
} finally {
  await browser.close();
}
