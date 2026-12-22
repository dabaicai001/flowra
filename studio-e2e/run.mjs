#!/usr/bin/env node
// F06 Studio browser acceptance test. It uses real Coordinator, Worker and
// Studio binaries in a temporary cluster. No mocked UI API is involved.

import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "..");
const suffix = process.platform === "win32" ? ".exe" : "";
const targetDir = process.env.FLOWRA_TARGET_DIR || path.join(repoRoot, "target", "debug");
const bin = (name) => path.join(targetDir, `${name}${suffix}`);
const evidenceDir = process.env.F06_EVIDENCE_DIR
  ? path.resolve(repoRoot, process.env.F06_EVIDENCE_DIR)
  : null;
const keepTmp = process.env.F06_KEEP_TMP === "1";

function assert(condition, message) {
  if (!condition) throw new Error(message);
}

class Proc {
  constructor(name, command, args, cwd) {
    this.name = name;
    this.events = [];
    this.waiters = [];
    this.stderr = "";
    this.buffer = "";
    this.child = spawn(command, args, {
      cwd,
      stdio: ["pipe", "pipe", "pipe"],
      windowsHide: true,
    });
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
        try {
          event = JSON.parse(line);
        } catch {
          this.events.push({ raw: line });
          continue;
        }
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
    this.child.stderr.on("data", (chunk) => {
      this.stderr = (this.stderr + chunk).slice(-8192);
    });
    this.child.on("error", (error) => {
      this.stderr += `\nspawn error: ${error.message}`;
    });
  }

  waitFor(predicate, label, timeoutMs = 12000) {
    const existing = this.events.find(predicate);
    if (existing) return Promise.resolve(existing);
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve };
      waiter.timer = setTimeout(() => {
        const index = this.waiters.indexOf(waiter);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(
          new Error(
            `${this.name}: timed out waiting for ${label}; events=${JSON.stringify(this.events.slice(-8))}; stderr=${this.stderr}`,
          ),
        );
      }, timeoutMs);
      this.waiters.push(waiter);
    });
  }

  send(line) {
    this.child.stdin.write(`${line}\n`);
  }

  async stop() {
    if (this.child.exitCode !== null) return;
    this.child.kill();
    await new Promise((resolve) => {
      const timer = setTimeout(() => {
        try {
          this.child.kill("SIGKILL");
        } catch {
          // already gone
        }
        resolve();
      }, 2500);
      this.child.once("exit", () => {
        clearTimeout(timer);
        resolve();
      });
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
  try {
    body = JSON.parse(result.stdout);
  } catch {
    throw new Error(
      `flowra returned non-JSON stdout=${result.stdout} stderr=${result.stderr} code=${result.status}`,
    );
  }
  return { status: result.status, body, stderr: result.stderr };
}

async function waitFor(fn, label, timeoutMs = 12000, intervalMs = 80) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error(`${label} timed out${lastError ? `: ${lastError.message}` : ""}`);
}

async function main() {
  for (const required of [
    bin("flowra-coordinator"),
    bin("flowra-worker"),
    bin("flowra-studio"),
    bin("flowra"),
  ]) {
    assert(fs.existsSync(required), `missing binary ${required}; run cargo build --locked --workspace --bins --examples`);
  }
  if (evidenceDir) fs.mkdirSync(evidenceDir, { recursive: true });
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "flowra-f06-"));
  const procs = [];
  let browser;
  let page;
  let consoleErrors = [];
  let pageErrors = [];
  try {
    const generated = spawnSync(bin("examples/dev_cluster"), [], {
      cwd: tmp,
      encoding: "utf8",
      windowsHide: true,
    });
    assert(generated.status === 0, `dev_cluster failed: ${generated.stderr || generated.stdout}`);
    const cluster = path.join(tmp, "run", "cluster");
    const coordinatorConfig = path.join(cluster, "coordinator.json");
    const workerConfig = path.join(cluster, "worker-a.json");
    const coordinatorJson = JSON.parse(fs.readFileSync(coordinatorConfig, "utf8"));
    coordinatorJson.control.address = "127.0.0.1:0";
    fs.writeFileSync(coordinatorConfig, JSON.stringify(coordinatorJson, null, 2));

    const coordinator = new Proc(
      "coordinator",
      bin("flowra-coordinator"),
      ["--config", coordinatorConfig, "--console"],
      cluster,
    );
    procs.push(coordinator);
    const started = await coordinator.waitFor((event) => event.event === "started", "coordinator started");
    assert(started.control_address, `missing control address: ${JSON.stringify(started)}`);
    for (const id of ["worker-a", "worker-b"]) {
      const file = path.join(cluster, `${id}.json`);
      const config = JSON.parse(fs.readFileSync(file, "utf8"));
      config.control.address = started.control_address;
      fs.writeFileSync(file, JSON.stringify(config, null, 2));
    }
    const worker = new Proc(
      "worker-a",
      bin("flowra-worker"),
      ["--config", workerConfig, "--console"],
      cluster,
    );
    procs.push(worker);
    await worker.waitFor((event) => event.event === "started", "worker started");

    const studioProc = new Proc(
      "studio",
      bin("flowra-studio"),
      ["--config", coordinatorConfig, "--listen", "127.0.0.1:0"],
      cluster,
    );
    procs.push(studioProc);
    const studioEvent = await studioProc.waitFor((event) => event.event === "studio_started", "studio started");
    const base = studioEvent.address;
    assert(base.startsWith("http://127.0.0.1:"), `Studio must bind loopback: ${base}`);

    await waitFor(async () => {
      const response = await fetch(`${base}/api/v1/nodes`);
      const data = await response.json();
      return data.ok && data.result.items.length === 1 && data.result.items[0].id === "worker-a";
    }, "worker registration visible through Studio");

    // Worker registered before the plugin existed; its catalog snapshot is
    // intentionally stale until `reload` later in this test.
    const installed = runFlowra(
      [
        "--config",
        coordinatorConfig,
        "invoke",
        "plugins.install",
        "--request-id",
        "f06-e2e-install",
        "--json",
      ],
      { path: path.join(repoRoot, "examples", "plugins", "normalize") },
    );
    assert(installed.status === 0 && installed.body.ok === true, `plugin install failed: ${JSON.stringify(installed)}`);

    const launchOptions = { headless: true };
    if (process.env.CHROME_PATH) launchOptions.executablePath = process.env.CHROME_PATH;
    browser = await chromium.launch(launchOptions);
    const context = await browser.newContext({
      viewport: { width: 1440, height: 1100 },
      locale: "zh-CN",
      reducedMotion: "reduce",
    });
    page = await context.newPage();
    page.on("pageerror", (error) => pageErrors.push(error.message));
    page.on("console", (message) => {
      if (message.type() === "error") consoleErrors.push(message.text());
    });
    const shot = async (name) => {
      if (evidenceDir) await page.screenshot({ path: path.join(evidenceDir, name), fullPage: true });
    };

    await page.goto(base, { waitUntil: "domcontentloaded" });
    const pluginCard = page.getByTestId("plugin-card-org.flowra.example.normalize@0.1.0");
    await pluginCard.waitFor({ state: "visible", timeout: 12000 });
    await page.locator("#session").getByText("目录修订").waitFor();
    assert((await page.locator("#session").innerText()).includes("admin"), "server identity not displayed");
    await shot("01-builder-catalog.png");

    await page.getByTestId("add-node-org.flowra.example.normalize@0.1.0").click();
    await page.getByTestId("node-panel").waitFor({ state: "visible" });
    const draftId = new URL(page.url()).hash.match(/draft=([^&]+)/)?.[1];
    assert(draftId, `draft id missing from URL ${page.url()}`);
    await page.getByTestId("field-column").waitFor();
    const columnOptions = await page.getByTestId("field-column").locator("option").allTextContents();
    assert(columnOptions.includes("name"), `column options missing name: ${JSON.stringify(columnOptions)}`);
    await page.getByTestId("field-column").selectOption("name");
    assert((await page.getByTestId("field-output").inputValue()) === "clean_name", "default output was not rendered");
    await page.getByTestId("save-draft").click();
    await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");
    await page.waitForFunction(() => /修订 \d+/.test(document.querySelector("#draft-revision")?.textContent || ""));

    // Reopen after a full browser reload: schema defaults plus the explicitly
    // selected column must come back from the backend draft.
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.getByTestId("node-panel").waitFor({ state: "visible" });
    assert((await page.getByTestId("field-column").inputValue()) === "name", "column was not restored after reload");
    assert((await page.getByTestId("field-output").inputValue()) === "clean_name", "output was not restored after reload");

    // Explicit empty string must survive, not be replaced by the schema default.
    await page.getByTestId("field-output").fill("");
    await page.getByTestId("save-draft").click();
    await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.getByTestId("node-panel").waitFor({ state: "visible" });
    assert((await page.getByTestId("field-output").inputValue()) === "", "explicit empty string was not preserved");
    await page.getByTestId("field-output").fill("clean_name");
    await page.getByTestId("save-draft").click();
    await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");

    // Change the sample input so the selected column disappears. Validation
    // must point at the column field with a stable code and path and block
    // preview until the user fixes it.
    await page
      .getByTestId("sample-input")
      .fill(JSON.stringify({ records: [{ id: 1, title: "x" }] }));
    await page.getByTestId("validate-button").click();
    const fieldError = page.locator('[data-field="column"] .field-error');
    await fieldError.waitFor({ state: "visible" });
    const fieldErrorText = await fieldError.innerText();
    assert(fieldErrorText.includes("unknown_column"), `missing stable error code: ${fieldErrorText}`);
    assert(fieldErrorText.includes("/input/records/0/name"), `missing error path: ${fieldErrorText}`);
    assert((await page.getByTestId("validation-summary").innerText()).includes("unknown_column"), "summary lost error code");
    const unrelatedError = (await page.locator('[data-field="output"] .field-error').innerText()).trim();
    assert(unrelatedError === "", `error must stay localized to the failing field, got: ${unrelatedError}`);
    assert(await page.getByTestId("preview-button").isDisabled(), "preview must be blocked while validation has an error");
    await shot("02-error-localization.png");

    await page
      .getByTestId("sample-input")
      .fill(JSON.stringify({ records: [{ id: 1, name: "  Ada  " }] }, null, 2));
    await page.getByTestId("validate-button").click();
    await page.getByTestId("validation-summary").getByText("校验通过").waitFor({ timeout: 8000 });
    const validationText = await page.getByTestId("validation-summary").innerText();
    assert(validationText.includes("没有在线 Worker"), `expected plugin_unavailable guidance, got: ${validationText}`);
    assert(!(await page.getByTestId("preview-button").isDisabled()), "preview should be enabled after fixing validation");
    await shot("03-validated-waiting.png");

    // The Worker still advertises its pre-install snapshot. Preview becomes a
    // real Pending job with no reservation; it must not execute on an
    // unmatched Worker or silently fall back.
    await page.getByTestId("preview-button").click();
    await page.getByTestId("preview-status").getByText("等待调度").waitFor({ timeout: 8000 });
    const waitText = await page.getByTestId("preview-wait").innerText();
    assert(waitText.includes("没有在线 Worker 注册这个插件版本"), `missing wait reason guidance: ${waitText}`);
    assert((await page.getByTestId("preview-panel").innerText()).includes("无目标写入"), "missing no-target-write notice");
    await shot("04-preview-waiting.png");

    worker.send("reload");
    await worker.waitFor((event) => event.action === "reload" && event.ok === true, "worker reload acknowledged", 8000);
    // No page reload here: the UI must follow the already waiting job to
    // completion after the Worker reload makes it schedulable.
    await page.getByTestId("preview-status").getByText("已完成").waitFor({ timeout: 20000 });
    const resultTable = page.getByTestId("preview-result-table");
    await resultTable.waitFor({ state: "visible" });
    const tableText = await resultTable.innerText();
    assert(tableText.includes("clean_name") && tableText.includes("Ada"), `unexpected preview result: ${tableText}`);
    await shot("05-preview-completed.png");

    const catalogResponse = await (await fetch(`${base}/api/v1/plugins`)).json();
    assert(catalogResponse.ok && catalogResponse.result.revision === 1, "preview must not change the catalog revision");
    assert(catalogResponse.result.items.length === 1 && catalogResponse.result.items[0].type === "transform", "unexpected catalog content");
    const jobsAfter = runFlowra(
      ["--config", coordinatorConfig, "resources", "list", "job", "--json"],
      undefined,
    );
    assert(jobsAfter.status === 0 && jobsAfter.body.ok === true, `jobs list failed: ${JSON.stringify(jobsAfter)}`);
    assert(jobsAfter.body.result.items.length === 1, `expected exactly one preview job, got ${JSON.stringify(jobsAfter.body.result.items)}`);
    const job = jobsAfter.body.result.items[0];
    assert(job.state === "Completed" && job.job_id.startsWith("preview-"), `unexpected preview job: ${JSON.stringify(job)}`);
    assert(job.result.records[0].clean_name === "Ada", "server-side job result mismatch");

    // A newly installed plugin version is visible after an explicit catalog
    // refresh; switching the draft is a deliberate, saved pin change. The
    // completed preview job above stays on its original 0.1.0 snapshot.
    const installedV2 = runFlowra(
      [
        "--config",
        coordinatorConfig,
        "invoke",
        "plugins.install",
        "--request-id",
        "f06-e2e-install-v2",
        "--json",
      ],
      { path: path.join(repoRoot, "examples", "plugins", "normalize-v2") },
    );
    assert(installedV2.status === 0 && installedV2.body.ok === true, `v2 install failed: ${JSON.stringify(installedV2)}`);
    await page.getByTestId("refresh-catalog").click();
    await page.getByTestId("plugin-card-org.flowra.example.normalize@0.2.0").waitFor({ timeout: 8000 });
    await page.getByTestId("version-select").selectOption("0.2.0");
    await page.getByTestId("version-prompt").waitFor({ state: "visible" });
    assert((await page.getByTestId("version-prompt").innerText()).includes("v0.2.0"), "version change was not previewed");
    await page.getByTestId("confirm-version-switch").click();
    assert((await page.getByTestId("version-select").inputValue()) === "0.2.0", "version switch was not applied");
    await page.getByTestId("save-draft").click();
    await page.waitForFunction(() => document.querySelector("#save-state")?.textContent === "已保存");
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.getByTestId("node-panel").waitFor({ state: "visible" });
    assert((await page.getByTestId("version-select").inputValue()) === "0.2.0", "saved plugin version pin was lost after reload");
    assert((await page.getByTestId("field-column").inputValue()) === "name", "config was lost during version switch");
    const jobsStillOne = runFlowra(
      ["--config", coordinatorConfig, "resources", "list", "job", "--json"],
      undefined,
    );
    assert(
      jobsStillOne.body.result.items.length === 1 &&
        jobsStillOne.body.result.items[0].plugin.version === "0.1.0",
      "draft version switch must not mutate an existing job snapshot",
    );

    await page.locator('a[data-nav="nodes"]').click();
    await page.getByTestId("node-card-worker-a").waitFor({ state: "visible" });
    const nodeText = await page.getByTestId("node-card-worker-a").innerText();
    assert(nodeText.includes("worker-a") && nodeText.includes("org.flowra.example.normalize@0.1.0"), `node card missing snapshot: ${nodeText}`);
    await shot("06-cluster-nodes.png");

    await page.locator('a[data-nav="drafts"]').click();
    await page.getByTestId(`draft-card-${draftId}`).waitFor({ state: "visible" });
    const draftText = await page.getByTestId(`draft-card-${draftId}`).innerText();
    assert(draftText.includes("规范字段 草稿") && draftText.includes("1 个节点"), `draft card mismatch: ${draftText}`);
    await shot("07-drafts.png");
    await page.getByTestId(`open-draft-${draftId}`).click();
    await page.getByTestId("node-panel").waitFor({ state: "visible" });
    assert((await page.getByTestId("field-column").inputValue()) === "name", "reopening from drafts lost the saved column");
    assert((await page.getByTestId("version-select").inputValue()) === "0.2.0", "reopening from drafts lost the pinned version");

    // Material You tonal palettes are switchable and persisted locally.
    assert((await page.locator("html").getAttribute("data-theme")) === "teal", "default Material You palette missing");
    await page.getByTestId("theme-toggle").click();
    assert((await page.locator("html").getAttribute("data-theme")) === "iris", "Material You theme toggle did not advance");
    await page.reload({ waitUntil: "domcontentloaded" });
    await page.getByTestId("node-panel").waitFor({ state: "visible" });
    assert((await page.locator("html").getAttribute("data-theme")) === "iris", "selected Material You palette was not persisted");
    await page.getByTestId("theme-toggle").click();
    assert((await page.locator("html").getAttribute("data-theme")) === "amber", "third Material You palette missing");
    await page.getByTestId("theme-toggle").click();
    assert((await page.locator("html").getAttribute("data-theme")) === "teal", "Material You palette cycle did not return to teal");

    await page.waitForTimeout(300);
    const seriousConsoleErrors = consoleErrors.filter((text) => !text.includes("Failed to load resource"));
    assert(pageErrors.length === 0, `uncaught page errors: ${pageErrors.join(" | ")}`);
    assert(
      seriousConsoleErrors.length === 0,
      `browser console errors: ${seriousConsoleErrors.join(" | ")}`,
    );

    console.log(
      JSON.stringify({
        ok: true,
        flow: "F06 Studio browser acceptance",
        base,
        draftId,
        previewJob: job.job_id,
        evidenceDir: evidenceDir ? path.relative(repoRoot, evidenceDir) : null,
        screenshots: evidenceDir ? 7 : 0,
      }),
    );
  } catch (error) {
    if (page && evidenceDir) {
      try {
        await page.screenshot({ path: path.join(evidenceDir, "failure.png"), fullPage: true });
      } catch {
        // best effort
      }
    }
    console.error(`F06 E2E failed: ${error.stack || error}`);
    if (page) {
      try {
        console.error(`URL: ${page.url()}`);
        console.error(`BODY: ${(await page.locator("body").innerText()).slice(0, 4000)}`);
      } catch {
        // page may already be closed
      }
    }
    process.exitCode = 1;
  } finally {
    if (browser) await browser.close().catch(() => {});
    for (const proc of procs.reverse()) {
      await proc.stop().catch(() => {});
    }
    if (!keepTmp) fs.rmSync(tmp, { recursive: true, force: true });
    else console.error(`kept temp cluster at ${tmp}`);
  }
}

await main();
