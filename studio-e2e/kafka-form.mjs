// Component test of the real Studio form and installed package schema.
import { chromium } from "playwright";
import { readFileSync, existsSync, mkdirSync } from "node:fs";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
const path = file => fileURLToPath(new URL("../" + file, import.meta.url));
const read = file => readFileSync(path(file), "utf8");
const form = JSON.parse(read("connectors/kafka-sink-rust/schema.json"));
const script = read("studio/app.js").split("/* ------------------------------- Boot")[0];
const executablePath = process.env.CHROME_PATH || ["C:/Program Files/Google/Chrome/Application/chrome.exe","/usr/bin/chromium"].find(existsSync);
const browser = await chromium.launch({executablePath});
try {
  const page = await browser.newPage();
  await page.setContent('<main class="card" id="view"></main>');
  await page.addStyleTag({content: read("studio/app.css")});
  await page.addScriptTag({content: script + `
    const plugin = {form: ${JSON.stringify(form)}};
    state.syncForm = { targetConfig: syncDefaultConfig("target",plugin) };
    window.draw = () => viewEl.replaceChildren(syncRenderPluginFields("target",plugin));
    window.draw();`});
  const field=page.getByRole("combobox",{name:/Kafka 消息格式/});
  assert.equal(await field.inputValue(),"flowra");
  for (const format of ["canal","debezium","flowra"]) {
    await field.selectOption(format);
    await page.evaluate(() => window.draw());
    assert.equal(await field.inputValue(),format);
  }
  await field.focus();
  await field.press("ArrowDown");
  assert.equal(await field.inputValue(),"canal");
  mkdirSync(path("target/kafka-form"),{recursive:true});
  for(const [mode,width] of [["light",1100],["dark",390]]) {
    await page.setViewportSize({width,height:620});
    await page.evaluate(m=>{document.documentElement.dataset.mode=m;},mode);
    assert(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));
    await page.locator("#view").screenshot({path:path("target/kafka-form/"+mode+".png")});
  }
} finally { await browser.close(); }
