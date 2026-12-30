// UI-02, isolated authenticated development cluster only. Passwords come from
// a disposable credential file outside the checkout, never from command args.
import assert from "node:assert/strict";
import { readFileSync, mkdirSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { chromium } from "playwright";

const base = process.env.FLOWRA_REVIEW_URL;
assert.match(base, /^http:\/\/127\.0\.0\.1:\d+$/);
const accounts = Object.fromEntries(readFileSync(process.env.FLOWRA_REVIEW_LOGINS, "utf8").trim().split(/\r?\n/).map(line => line.split(/\s+/)));
const evidence = process.env.FLOWRA_REVIEW_SHOTS;
if (evidence) mkdirSync(evidence,{recursive:true});
const browser = await chromium.launch({headless:true, executablePath:process.env.CHROME_PATH || undefined});
const page = await browser.newPage({baseURL:base, viewport:{width:1440,height:960},locale:"zh-CN",reducedMotion:"reduce"});
const errors=[];
page.on("pageerror",e=>errors.push(e.message));
page.setDefaultTimeout(15000);
const shot = async name => {
  if (evidence) await page.screenshot({path:evidence+"/"+name+".png",fullPage:true,animations:"disabled"});
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth+1),name+" overflow");
};
const openAccountMenu = async () => {
  const trigger = page.getByTestId("session-account");
  await trigger.waitFor({ state: "visible" });
  if (!(await page.getByTestId("session-menu").isVisible())) await trigger.click();
  await page.getByTestId("session-menu").waitFor({ state: "visible" });
};
// A full-page screenshot only proves the document scrolls sideways, not that a
// card kept its description. Check every plugin description stays unclipped and
// every card stays inside the viewport at both desktop and narrow widths.
const assertCardsReadable = async label => {
  const issues=await page.evaluate(()=>{
    const bad=[];
    for (const card of document.querySelectorAll(".plugin-card")) {
      const id=card.dataset.testid || card.textContent.slice(0,24);
      const description=card.querySelector(".plugin-description");
      if (!description) bad.push("missing-description:"+id);
      for (const el of card.querySelectorAll(".plugin-description, summary")) {
        if (el.scrollHeight>el.clientHeight+1 || el.scrollWidth>el.clientWidth+1) bad.push("clipped:"+id);
      }
      const box=card.getBoundingClientRect();
      if (box.left<-1 || box.right>innerWidth+1) bad.push("outside-viewport:"+id);
      for (const child of card.children) {
        const r=child.getBoundingClientRect();
        if (r.left<box.left-1 || r.right>box.right+1) bad.push("outside-card:"+id+":"+child.className);
      }
    }
    return bad;
  });
  assert.deepEqual(issues,[],label+" card layout");
};
const api = async (path,body,status=200) => {
  const url="/api/v1/"+path;
  const response=body ? await page.request.post(url,{data:body}) : await page.request.get(url);
  const data=await response.json();
  assert.equal(response.status(),status,path+" "+data.error?.code);
  return data.result;
};
const roles=["viewer","operator","designer","admin"];
try {
  await api("studio",null,401);
  await api("auth/login",{username:"admin",password:randomUUID()},401);
  await page.goto("/");
  await page.getByLabel("账号",{exact:true}).waitFor();
  await shot("login");
  for (const username of roles) {
    await page.getByLabel("账号",{exact:true}).fill(username);
    await page.getByLabel("密码",{exact:true}).fill(accounts[username]);
    await page.getByRole("button",{name:"登录",exact:true}).click();
    await page.getByTestId("session-account").waitFor({ state: "visible" });
    assert.ok(await page.getByTestId("session-menu").evaluate((el) => el.hidden), "account menu must start hidden");
    const boot=await api("studio");
    assert.equal(boot.caller.role,username);
    assert.equal(boot.limits.maxWorkerPlugins,256);
    if (username==="operator") await api("drafts",null,403);
    if (username==="designer") {
      await api("syncs",null,403);
      assert.ok(!boot.access.includes("plans.publish"));
    }
    assert.equal(boot.access.includes("syncs.save"),["admin","operator"].includes(username));
    assert.equal(boot.access.includes("plugins.install"),username==="admin");
    assert.equal(boot.access.includes("drafts.delete"),["admin","designer"].includes(username));
    if (["viewer","operator"].includes(username)) {
      await api("drafts",{name:"denied",nodes:[]},403);
      await api("drafts/probe/delete",{expectedRevision:1},403);
    }
    if (username==="designer") {
      await page.getByTestId("new-draft").click();
      await page.getByTestId("draft-name").waitFor();
      const id=new URLSearchParams(page.url().split("?")[1]).get("draft");
      assert.ok(id);
      await page.locator('[data-nav="drafts"]').click();
      const remove=page.getByTestId("delete-draft-"+id);
      await remove.click();
      const removeDialog=page.getByTestId("delete-draft-dialog");
      await removeDialog.waitFor();
      await removeDialog.getByTestId("delete-draft-dialog-cancel").click();
      await removeDialog.waitFor({state:"detached"});
      await remove.waitFor();
      await remove.click();
      await page.getByTestId("delete-draft-dialog").waitFor();
      await page.getByTestId("delete-draft-dialog-confirm").click();
      await remove.waitFor({state:"detached"});
      await api("drafts/"+id,null,404);
    }
    console.log("role",username,"verified");
    if (username==="admin") break;
    await openAccountMenu();
    await page.getByTestId("session-logout").click();
    await page.getByLabel("账号",{exact:true}).waitFor();
    await api("studio",null,401);
  }
  await page.getByRole("link",{name:"创建工作流"}).click();
  await page.getByTestId("plugin-card-org.flowra.mysql.sink@1.3.0").waitFor();
  await page.getByTestId("plugin-card-org.flowra.mysql.source@1.3.1").waitFor();
  await assertCardsReadable("library");
  const sourceCard=page.getByTestId("plugin-card-org.flowra.mysql.source@1.3.1");
  assert.ok((await sourceCard.locator(".plugin-description").innerText()).includes("P03 加密 vault"),"connector description is incomplete");
  await sourceCard.locator("summary").click();
  await sourceCard.locator("details[open] .mono").first().waitFor();
  await assertCardsReadable("library-expanded");
  await sourceCard.locator("summary").click();
  await sourceCard.locator("details[open]").waitFor({state:"detached"});
  await shot("library");
  await page.locator(".stage-choice.sink").click();
  assert.equal(await page.getByTestId("plugin-card-org.flowra.mysql.source@1.3.1").count(),0);
  await page.getByTestId("plugin-card-org.flowra.mysql.sink@1.3.0").waitFor();
  await page.locator(".stage-choice.sink").click();
  const nodes=(await api("nodes")).items;
  assert.ok(nodes.length>0);
  const eligibleFor = key => nodes.filter(n=>n.resources.plugins?.some(p=>p.id==="org.flowra.batch."+key && p.version==="1.0.1")).map(n=>n.id);
  await page.locator("#mode-toggle").click();
  await page.setViewportSize({width:390,height:844});
  await assertCardsReadable("mobile");
  await shot("mobile-dark");
  await page.setViewportSize({width:1440,height:960});
  await page.locator("#mode-toggle").click();
  const rows=[{id:1,name:"Ada"},{id:2,name:"Bob"}];
  for (const [name,config,expected] of [
    ["count",{},[{count:2}]],["sum",{column:"id"},[{sum:3}]],
    ["uppercase",{column:"name"},[{id:1,name:"ADA"},{id:2,name:"BOB"}]],
    ["lowercase",{column:"name"},[{id:1,name:"ada"},{id:2,name:"bob"}]],
    ["project",{column:"id"},[{id:1},{id:2}]], ["drop",{column:"name"},[{id:1},{id:2}]],
    ["filter",{column:"name",value:"Bob"},[rows[1]]],
    ["rename",{column:"name",output:"label"},[{id:1,label:"Ada"},{id:2,label:"Bob"}]],
    ["require",{column:"name"},rows],["unique",{column:"id"},rows],["distinct",{column:"id"},rows],
  ]){
    let job=await api("jobs/preview",{plugin:{id:"org.flowra.batch."+name,version:"1.0.1"},requestId:randomUUID(),
      config,input:{records:rows},operation:"transform"});
    const deadline=Date.now()+25000;
    while (!["Failed","Completed","Cancelled"].includes(job.state) && Date.now()<deadline){
      await new Promise(resolve=>setTimeout(resolve,250));
      job=(await api("jobs/"+job.job_id)).resource;
    }
    assert.equal(job.state,"Completed",name+" "+job.reason);
    assert.deepEqual(job.result.records,expected);
    assert.ok(eligibleFor(name).includes(job.assignments[0].worker));
    console.log(name,job.assignments[0].worker,"ok");
  }
  assert.deepEqual(errors,[]);
  await api("auth/logout",{});
} finally { await browser.close(); }
