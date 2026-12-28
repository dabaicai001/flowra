import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { admission, verifyDrill, verifyFaults, verifyRecovery, history, rejectedPressure } from "./p12-gate.mjs";

// Schema unit tests only. Never persist or supply this generated example as review evidence.
function drill() {
  const d = JSON.parse(readFileSync("docs/evidence/p10/recheck.json", "utf8"));
  d.plugins = recovery().plugins;
  const c = d.continuous;
  c.heavy = {tests:13};
  c.pressure = {caught_up_ms:1000,changes:41634,disconnects:4,transactions:81,span_ms:20000};
  c.runtime = {periodMs:500, sampledChildren:["flowra-mysql-sink","flowra-mysql-source"],
    binaries:Object.fromEntries(["worker","coordinator","mysql-source","mysql-sink"].map(
      name=>["flowra-"+name,createHash("sha256").update(name).digest("hex")]))};
  for (const s of c.samples) {
    Object.assign(s, {epoch:1+Number(s.seconds>=120)+Number(s.seconds>=420),deadlines:0,scanUs:50,
      auditHot:100,auditArchived:99,pending:false});
  }
  return d;
}
const recovery = () => JSON.parse(readFileSync("docs/evidence/p11/recovery.json", "utf8"));
test("historical ratios are recomputed separately from the candidate", () => {
  const h = history();
  assert(h.historicalScale >= 2.5 && h.historicalSinkMixed >= 5);
  assert(h.historicalSinkBase < 5);
});
test("a complete main reconciliation cannot override a failed concurrent load", () => {
  for (const name of ["unbounded","bounded"]) {
    const failed = rejectedPressure(name);
    assert.equal(failed.passed, false);
    assert(failed.lowerBoundMs > 4000);
  }
  const d = JSON.parse(readFileSync("docs/evidence/p12/unbounded-partial.json", "utf8"));
  assert.equal(d.continuous.differences, 0);
  assert.equal(d.continuous.updates, 600);
  assert.equal(d.failure.limit_ms, 4000);
  assert(d.failure.caught_up_ms >= d.failure.limit_ms);
  assert.throws(() => verifyDrill(d));
});
test("missing external review blocks admission without printing local paths", () => {
  const r = spawnSync(process.execPath, ["scripts/p12-gate.mjs", "admission", "nonexistent-directory"],
    {encoding:"utf8"});
  assert.equal(r.status, 1);
  assert.deepEqual(JSON.parse(r.stderr), {mode:"admission",checksPassed:false,releaseAuthorized:false,
    reason:"missing_evidence"});
});
test("reconciliation, limits and complete samples are mandatory", () => {
  verifyDrill(drill());
  for (const mutate of [
    d => d.status = "incomplete",
    d => d.failure = {scenario:"pressure"},
    d => d.continuous.samples.splice(2,1),
    d => d.continuous.samples[2].ledger = 33,
    d => d.continuous.samples[2].updates = null,
    d => d.continuous.samples[3].epoch--,
    d => d.continuous.pressure.caught_up_ms = 4000,
    d => d.continuous.switches[1].seconds = 30.001,
    d => d.continuous.duration = 599.99,
    d => d.continuous.differences = 1,
    d => d.continuous.runtime.sampledChildren.push("python"),
    d => d.windows[2].p99 = 0,
  ]) {
    const d = drill();
    mutate(d);
    assert.throws(() => verifyDrill(d));
  }
});
test("restore needs all artifacts, reconciliation and alert transitions", () => {
  verifyRecovery(recovery());
  for (const mutate of [r => r.restore.rtoSeconds = 121, r => r.restore.archiveBytes.pop(),
    r => r.alerts = r.alerts.filter(e => !e.cleared), r => r.restore.rpoConfirmedBatches = 1]) {
    const r = recovery();
    mutate(r);
    assert.throws(() => verifyRecovery(r));
  }
});

function faults() {
  const sample = (code, beforeSeq, pending) =>
    ({code, beforeSeq, pending, recoverySeconds:2, externalUpdates:1, differences:0});
  return {plugins:recovery().plugins, rows:12000, topology:{coordinators:3,workers:4},
    clockSkew:{seconds:-10, invalid:true, suppressed:true},
    diskFull:sample("native_staging_failed",1,false),
    sourceExit:sample("source_process_failed",2,false),
    sinkExit:sample("sink_process_failed",3,true),
    revocation:sample("native_authorization_revoked",4,true)};
}
test("faults require preserved decisions, suppressed skewed latency and unique effects", () => {
  verifyFaults(faults());
  for (const change of [d=>delete d.diskFull, d=>d.clockSkew.suppressed=false,
    d=>d.sourceExit.pending=true, d=>d.sinkExit.pending=false, d=>d.revocation.externalUpdates=2,
    d=>d.sinkExit.differences=1, d=>d.sourceExit.recoverySeconds=121, d=>d.revocation.beforeSeq=3]) {
    const d = faults();
    change(d);
    assert.throws(()=>verifyFaults(d));
  }
});

function candidate() {
  const commit = "a".repeat(40);
  const data = {};
  const reports = {};
  function set(id, extra = {}) {
    const record = { commit, task:id, status:"passed", reviewer:"reviewer", author:"author",
      evidence:["https://example.org/test"], ...extra };
    data[id] = Buffer.from(JSON.stringify(record));
    reports[id] = { status:"passed", sha256:createHash("sha256").update(data[id]).digest("hex") };
  }
  for (let n=1; n<=26; n++) set("R"+String(n).padStart(2,"0"));
  for (const id of ["P01a","P02a","P02b","P03","P06","P09","P10"]) set(id);
  const samples = n => [n,n,n];
  for (const id of ["P01b","P04","P05"]) set(id, {
    rust:{rowsPerSecond:samples(5),p99Ms:samples(1)},
    f13:{rowsPerSecond:samples(1),p99Ms:samples(3)}
  });
  set("P07",{oneWorker:samples(2),fourWorkers:samples(5)});
  set("P08",{loadedMs:samples(11),idleMs:samples(10)});
  set("P11",{drill:{...recovery(),audit:{archives:1,firstReconciled:true}}});
  set("P12",{drill:drill(), faults:faults(), checks:{sourceExit:true,sinkExit:true,workerExit:true,coordinatorExit:true,
    partition:true,storageFailure:true,diskFull:true,clockSkew:true,tlsRotation:true,noPythonRuntime:true,
    saturation:true,backupRestore:true}});
  return {check:()=>admission({commit,reports},commit,id=>data[id]),
    self:()=>admission({commit,reports,reviewMode:"self"},commit,id=>data[id],"self-review"),
    set, data, reports};
}

test("self-review requires explicit attribution and identical quantitative gates", () => {
  const c = candidate();
  assert.throws(c.self);
  for (const id of Object.keys(c.reports)) {
    c.set(id,{...JSON.parse(c.data[id]), reviewer:"author", reviewMode:"self"});
  }
  assert.throws(c.check);
  c.self();
  c.set("P11",{...JSON.parse(c.data.P11), drill:recovery()});
  assert.throws(c.self);
});

test("admission refuses stale artifacts, missing review, altered digests and below-threshold ratios", () => {
  candidate().check();
  for (const mutate of [
    c => delete c.reports.P01b,
    c => delete c.reports.R26,
    c => c.set("R23",{reviewer:"author"}),
    c => c.set("R24",{reviewer:" Author "}),
    c => c.set("R25",{evidence:["https://"]}),
    c => c.set("P10",{commit:"b".repeat(40)}),
    c => c.data.R01[0]++,
    c => c.set("P08",{loadedMs:[12,12,12],idleMs:[10,10,10]}),
    c => c.set("P07",{oneWorker:[2,2,2],fourWorkers:[4,4,4]}),
    c => c.set("P05",{rust:{rowsPerSecond:[4,4,4]},f13:{rowsPerSecond:[1,1,1]}}),
    c => c.set("P01b",{rust:{rowsPerSecond:[4,4,4],p99Ms:[2,2,2]},f13:{rowsPerSecond:[1,1,1],p99Ms:[3,3,3]}}),
    c => c.set("P12",{...JSON.parse(c.data.P12), checks:{}}),
    c => c.set("P12",{...JSON.parse(c.data.P12), faults:null}),
    c => c.set("P12",{...JSON.parse(c.data.P12), faults:{...faults(),plugins: {
      ...faults().plugins, source:{id:"org.flowra.mysql.source", version:"0.0.0"}}}}),
    c => c.set("P12",{drill:JSON.parse(readFileSync("docs/evidence/p12/unbounded-partial.json","utf8")),
      checks:JSON.parse(c.data.P12).checks}),
  ]) {
    const c = candidate();
    mutate(c);
    assert.throws(c.check);
  }
});

test("baseline gaps pass only with recorded user authorization, facts and the unchanged preset", () => {
  const gap = (measured, preset) => ({authorizedBy:"user", recordedOn:"2026-12-28", measured, preset,
    facts:"Candidate and frozen baseline measured on the same host.", gap:"Recorded measurement is below the preset."});
  const below = () => {
    const c = candidate();
    c.set("P01b", {...JSON.parse(c.data.P01b), rust:{rowsPerSecond:[2,2,2],p99Ms:[2,2,2]},
      f13:{rowsPerSecond:[1,1,1],p99Ms:[3,3,3]}});
    return c;
  };
  let c = below();
  assert.throws(c.check);
  c = below();
  c.set("P01b", {...JSON.parse(c.data.P01b),
    acceptedBaselineGaps:{steadySpeedup:gap(2,3), p99Ratio:gap(2/3,1/3)}});
  c.check();
  for (const mutate of [
    g => { delete g.p99Ratio; },
    g => { g.steadySpeedup.authorizedBy = "self"; },
    g => { g.steadySpeedup.recordedOn = ""; },
    g => { g.steadySpeedup.facts = "short"; },
    g => { g.steadySpeedup.gap = ""; },
    g => { g.steadySpeedup.measured = 2.01; },
    g => { g.steadySpeedup.preset = 2; },
  ]) {
    const t = below();
    const gaps = {steadySpeedup:gap(2,3), p99Ratio:gap(2/3,1/3)};
    mutate(gaps);
    t.set("P01b", {...JSON.parse(t.data.P01b), acceptedBaselineGaps:gaps});
    assert.throws(t.check);
  }
  let p = candidate();
  p.set("P08", {loadedMs:[12,12,12], idleMs:[10,10,10]});
  assert.throws(p.check);
  p.set("P08", {loadedMs:[12,12,12], idleMs:[10,10,10],
    acceptedBaselineGaps:{loadedLatencyRatio:gap(1.2,1.1)}});
  p.check();
  p.set("P08", {loadedMs:[12,12,12], idleMs:[10,10,10],
    acceptedBaselineGaps:{loadedLatencyRatio:{...gap(1.2,1.1), preset:1.2}}});
  assert.throws(p.check);
});
