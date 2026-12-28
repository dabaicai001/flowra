// Read-only replay. Historical evidence alone is never a candidate approval.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const read = (name) => JSON.parse(readFileSync(name, "utf8"));
const evidence = (name) => read(`docs/evidence/${name}.json`);
const positive = (v) => Number.isFinite(v) && v > 0;
const counter = v => Number.isSafeInteger(v) && v >= 0;
function verifyPlugins(d) {
  for (const kind of ["source", "sink"]) {
    assert.equal(d.plugins[kind].id, "org.flowra.mysql."+kind);
    assert.match(d.plugins[kind].version, /^\d+\.\d+\.\d+$/);
  }
}
function median(values) {
  assert(values.length >= 3 && values.every(positive), "three positive, finite samples required");
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return (sorted[mid] + sorted[sorted.length - 1 - mid]) / 2;
}

export function verifyDrill(d) {
  assert.notEqual(d.status, "incomplete");
  assert.equal(d.failure, undefined);
  verifyPlugins(d);
  assert.deepEqual(d.topology, { coordinators: 3, workers: 4, netNamespaces: 7 });
  assert.equal(d.quota.code, "staging_quota_exceeded");
  assert.equal(d.quota.differences, 0);
  assert.equal(d.quota.warning, true);
  assert.equal(d.idleStart["mysql-source.handles"], 4);
  assert.equal(d.idleEnd["mysql-source.handles"], 4);
  assert.equal(d.idleEnd["lifecycle.item"], 8);
  assert.deepEqual(d.retirement, ["stop", "delete", "takeover"]);
  assert.equal(Object.keys(d.transfer).length, 4);
  for (const w of Object.values(d.transfer)) {
    assert(w.failures === 0 && counter(w.peakInFlightBytes) && w.peakInFlightBytes <= 16777216);
    assert(counter(w.cacheBytes) && w.cacheBytes <= 67108864 && counter(w.backpressure));
  }
  assert.deepEqual(d.windows.map(w => w.rowsPerTx), [1,1,1,1,10000]);
  for (const w of d.windows) {
    assert([w.cpuMs, w.peakKiB, w.rowsPerSecond, ...w.latencyMs].every(positive));
    const times = w.latencyMs.toSorted((a,b) => a-b);
    assert.equal(times.length, 5);
    assert(times[4] <= 30000, "target visibility exceeded 30 seconds");
    assert.deepEqual([w.p50,w.p95,w.p99], [times[2],times[4],times[4]]);
  }
  const c = d.continuous;
  assert.equal(c.runtime.periodMs, 500);
  assert.deepEqual(c.runtime.sampledChildren, ["flowra-mysql-sink","flowra-mysql-source"]);
  for (const name of ["coordinator","worker","mysql-source","mysql-sink"]) {
    assert.match(c.runtime.binaries["flowra-"+name], /^[0-9a-f]{64}$/);
  }
  verifyContinuous(c);
  assert(c.heavy.tests === 13 && c.pressure.disconnects === 4 && positive(c.pressure.caught_up_ms)
    && c.pressure.caught_up_ms < 4000 && c.pressure.changes === 41634
    && c.pressure.transactions === 81 && c.pressure.span_ms >= 20000);
  return { steadyRowsPerSecond: median(d.windows.slice(1,4).map(w => w.rowsPerSecond)),
    steadyP99Ms: median(d.windows.slice(1,4).map(w => w.p99)),
    pressureRowsPerSecond:d.windows[4].rowsPerSecond, caughtUpSeconds:c.caughtUpSeconds };
}

function verifyContinuous(c) {
  assert(positive(c.duration) && c.duration >= 600 && c.updates === 600 && c.differences === 0);
  assert(positive(c.caughtUpSeconds) && c.caughtUpSeconds < 120);
  assert.equal(c.switches.length, 2);
  c.switches.forEach((s, i) => {
    assert(s.epoch === i+2 && s.old !== s.new && s.fault === "kill" && positive(s.seconds) && s.seconds <= 30);
  });
  assert.equal(c.samples.length, 19);
  c.samples.forEach((s, i) => {
    assert.equal(s.seconds, 30 * (i+1));
    assert(positive(s.bytes) && s.bytes <= 33554432 && positive(s.items) && s.items <= 128);
    assert(positive(s.handles) && s.handles <= 16 && positive(s.ledger) && s.ledger <= 32);
    assert(positive(s.peakKiB) && counter(s.updates) && s.updates >= (c.samples[i-1]?.updates ?? 0) && s.updates <= 600);
    assert.equal(s.epoch, 1 + Number(s.seconds >= 120) + Number(s.seconds >= 420));
    assert.equal(s.deadlines, 0);
    assert(Number.isFinite(s.scanUs) && s.scanUs >= 0 && typeof s.pending === "boolean");
  });
}

export function verifyFaults(d) {
  verifyPlugins(d);
  assert.equal(d.rows, 12000);
  assert.equal(d.failure, undefined);
  assert.notEqual(d.status, "incomplete");
  assert.deepEqual(d.topology, {coordinators:3, workers:4});
  assert.deepEqual(d.clockSkew, {seconds:-10, invalid:true, suppressed:true});
  let previous = 0;
  for (const [name, code, pending] of [
    ["diskFull","native_staging_failed",false],
    ["sourceExit","source_process_failed",false],
    ["sinkExit","sink_process_failed",true],
    ["revocation","native_authorization_revoked",true]
  ]) {
    const sample = d[name];
    assert.equal(sample.code, code);
    assert.equal(sample.pending, pending);
    assert(counter(sample.beforeSeq) && sample.beforeSeq > previous);
    previous = sample.beforeSeq;
    assert(positive(sample.recoverySeconds) && sample.recoverySeconds <= 120);
    assert.equal(sample.externalUpdates, 1);
    assert.equal(sample.differences, 0);
  }
}

export function verifyRecovery(d) {
  assert.notEqual(d.status, "incomplete");
  assert.equal(d.failure, undefined);
  verifyPlugins(d);
  assert(positive(d.pendingBytes) && positive(d.batchAckMs) && positive(d.sourceToAckMs) && d.sourceToAckMs >= d.batchAckMs);
  assert(d.monitorOutageReconciled === true && d.gapStopped === true && d.rows === 12000 && d.externalUpdates === 3);
  assert(d.restore.rejectedCorruption === true && d.restore.recoveredWrites === 1 && d.restore.differences === 0);
  assert(d.restore.archiveBytes.length === 3 && d.restore.archiveBytes.every(positive));
  assert(d.restore.rpoConfirmedBatches === 0 && positive(d.restore.rtoSeconds) && d.restore.rtoSeconds <= 120);
  assert(d.switches.length === 1 && positive(d.switches[0].seconds) && d.switches[0].seconds <= 30);
  for (const alert of ["Capacity","Resources","SyncFailed","CommitFailed","PendingChanges","LogGap","LeadershipChange"]) {
    const sequence = d.alerts.filter(e => e.alerts.includes("Flowra"+alert)).map(e => e.cleared);
    assert.equal(sequence[0], false, "missing alert "+alert);
    if (!["LogGap","LeadershipChange"].includes(alert)) assert(sequence.includes(true), "never cleared "+alert);
  }
}

export function history() {
  const p04 = ["f13", "rust"].map(name => evidence("p04/bench-"+name));
  assert.equal(p04[0].rows, p04[1].rows);
  const source = {};
  for (const kind of ["snapshot","cdc"]) {
    const [base, rust] = p04.map(d => {
      const records = d.records.filter(r => r.kind === kind);
      assert.deepEqual(records.map(r => r.phase), ["warmup","steady1","steady2","steady3","saturation"]);
      assert.deepEqual(records.map(r => r.lanes.length), [1,1,1,1,4]);
      assert(records.every(r => positive(r.wall_us)));
      const steady = records.slice(1,4).map(r => r.wall_us);
      return {sum:steady.reduce((a,b)=>a+b), median:median(steady), saturation:records[4].wall_us};
    });
    source[kind] = {steady:base.sum/rust.sum, median:base.median/rust.median,
      saturation:base.saturation/rust.saturation};
    assert(Object.values(source[kind]).every(x => x >= 5), "P04 "+kind);
  }
  const p05 = evidence("p05/bench");
  const baseline = p05.python_f13_baseline;
  const total = d => {
    assert(positive(d.base_seconds) && d.incremental_seconds.length === 10
      && d.incremental_seconds.every(positive));
    return d.incremental_seconds.reduce((a,b) => a+b, d.base_seconds);
  };
  assert.equal(baseline.base_rows, p05.rust.base_rows);
  assert.equal(baseline.incremental_changes_total, p05.rust.incremental_changes_total);
  const mixed = total(baseline)/total(p05.rust);
  assert(mixed >= 5 && Math.abs(mixed-p05.ratios.combined_items_throughput) < 1e-8, "P05 mixed");
  const p07 = evidence("p07/docker");
  const speed = n => median(p07.samples.filter(s => s.workers === n).map(s => s.rowsPerSecond));
  assert(speed(4)/speed(1) >= 2.5, "P07");
  const api = evidence("p08/verification").realFixture;
  assert(median(api.loadedLatencyMs)/median(api.idleLatencyMs) <= 1.1 && api.restartRecovered, "P08");
  const ha = evidence("p09/docker-r21");
  assert(ha.differences === 0 && ha.samples.length === 6 && ha.samples.every(s => positive(s.seconds) && s.seconds <= 30));
  const pg = evidence("p09/storage-r21");
  assert(pg.pendingDecisionPreserved && pg.differences === 0 && positive(pg.takeoverSeconds)
    && pg.takeoverSeconds <= 30 && positive(pg.reconciledSeconds) && pg.reconciledSeconds <= 120);
  return { historicalScale: speed(4)/speed(1), historicalSinkBase: baseline.base_seconds/p05.rust.base_seconds,
    historicalSinkMixed: mixed, historicalSource: source,
    historicalManagementRatio: median(api.loadedLatencyMs)/median(api.idleLatencyMs) };
}

// Reproduce a measured rejection from the raw samples. The pressure test
// records the final response before checking the manifest and queue depth.
// The first zero backlog response is therefore a lower bound for catch-up.
export function rejectedPressure(name) {
  const d = evidence("p12/"+name+"-partial");
  verifyContinuous(d.continuous);
  assert.equal(d.status, "incomplete");
  assert.equal(d.failure.scenario, "P04_PRESSURE");
  assert.equal(d.failure.limit_ms, 4000);
  assert.throws(() => verifyDrill(d));
  const [header, ...lines] = readFileSync("docs/evidence/p12/"+name+"-pressure.csv","utf8")
    .trim().split(/\r?\n/);
  assert.equal(header, "window,begin_us,end_us,tx,backlog_tx,cpu_ms,peak_kib,puts,bytes,wait_us,hold_us,oldest_us,newest_us");
  let last = 0, txs = 0, caughtUp, putWaitUs = 0;
  const backlog = [0,0,0,0,0];
  for (const line of lines) {
    const fields = line.split(",");
    assert.equal(fields.length, 13);
    assert(fields.every(s => /^\d+$/.test(s) && counter(Number(s))));
    const [phase,begin,end,count,queued,,peak,,,wait] = fields.map(Number);
    assert(begin >= last && end > begin && count >= 1 && count <= 4 && peak <= 128*1024);
    assert.equal(phase, Math.min(4, Math.floor(begin/4000000)));
    backlog[phase] = Math.max(backlog[phase], queued);
    if (phase === 4) {
      putWaitUs += wait;
      if (!queued) caughtUp ??= (end-16000000)/1000;
    }
    last = end;
    txs += count;
  }
  assert.equal(txs, 81);
  assert.deepEqual(backlog, d.failure.phaseBacklogs);
  assert(positive(d.failure.caught_up_ms) && d.failure.caught_up_ms >= caughtUp && caughtUp >= 4000);
  return {name, passed:false, limitMs:4000, lowerBoundMs:caughtUp,
    measuredMs:d.failure.caught_up_ms, putWaitUs};
}

// Preset thresholds stay unchanged. A below-preset measurement may pass only
// when the report carries an explicit user-authorized baseline gap that
// restates the raw measurement and the unchanged preset. Absent that record
// admission still refuses the same numbers.
export function acceptedBaselineGap(report, check, measured, preset) {
  const gap = report.acceptedBaselineGaps?.[check];
  assert(gap && typeof gap === "object", report.task + " " + check + " below preset without a recorded user-authorized gap");
  assert.equal(gap.authorizedBy, "user", check + " gap requires explicit user authorization");
  assert.match(gap.recordedOn ?? "", /^\d{4}-\d{2}-\d{2}$/, check + " gap requires a recorded date");
  assert(typeof gap.facts === "string" && gap.facts.trim().length >= 20, check + " gap requires recorded facts");
  assert(typeof gap.gap === "string" && gap.gap.trim().length >= 10, check + " gap requires the explicit difference from the preset");
  assert(Number.isFinite(gap.measured) && Math.abs(gap.measured - measured) <= 1e-9 * Math.max(1, Math.abs(measured)),
    check + " gap measured value must match the raw report");
  assert(Number.isFinite(gap.preset) && Math.abs(gap.preset - preset) <= 1e-12 * Math.max(1, Math.abs(preset)),
    check + " gap preset must remain the original threshold");
  return gap;
}

// Both review paths must identify the exact candidate. The CLI caller must
// explicitly opt in to self-review, never infer consent from a report.
// This command never publishes or changes F14 status.
export function admission(review, commit, load, mode = "admission") {
  assert(["admission", "self-review"].includes(mode));
  const self = mode === "self-review";
  assert.equal(review.reviewMode ?? "independent", self ? "self" : "independent");
  assert.match(commit, /^[a-f0-9]{40}$/);
  assert.equal(review.commit, commit);
  const required = ["P01a","P01b","P02a","P02b", ...Array.from({length:9},(_,i)=>"P"+String(i+3).padStart(2,"0")),
    ...Array.from({length:26},(_,i)=>"R"+String(i+1).padStart(2,"0")), "P12"];
  const reports = {};
  for (const id of required) {
    const entry = review.reports[id];
    assert(entry && entry.status === "passed", id+" missing or blocked");
    const bytes = load(id);
    assert.equal(createHash("sha256").update(bytes).digest("hex"), entry.sha256, id);
    const report = JSON.parse(bytes);
    assert(report.commit === commit && report.task === id && report.status === "passed", id);
    assert(typeof report.reviewer === "string" && report.reviewer.trim()
      && typeof report.author === "string" && report.author.trim()
      && (report.author.trim().toLowerCase() === report.reviewer.trim().toLowerCase()) === self,
      id+" review identity");
    assert.equal(report.reviewMode ?? "independent", self ? "self" : "independent", id);
    assert(Array.isArray(report.evidence) && report.evidence.length > 0 && report.evidence.every(
      link => typeof link === "string" && URL.canParse(link) && new URL(link).protocol === "https:"
        && !new URL(link).username && !new URL(link).password), id+" missing evidence");
    reports[id] = report;
  }
  verifyRecovery(reports.P11.drill);
  assert(reports.P11.drill.audit?.archives >= 1 && reports.P11.drill.audit.firstReconciled === true);
  verifyDrill(reports.P12.drill);
  verifyFaults(reports.P12.faults);
  assert.deepEqual(reports.P12.faults.plugins, reports.P12.drill.plugins);
  for (const s of reports.P12.drill.continuous.samples) {
    assert(counter(s.auditHot) && counter(s.auditArchived) && s.auditHot+s.auditArchived <= 10000);
  }
  assert.deepEqual(reports.P11.drill.plugins, reports.P12.drill.plugins);
  const b = reports.P01b;
  const bSpeedup = median(b.rust.rowsPerSecond) / median(b.f13.rowsPerSecond);
  const bP99Ratio = median(b.rust.p99Ms) / median(b.f13.p99Ms);
  if (bSpeedup < 3) acceptedBaselineGap(b, "steadySpeedup", bSpeedup, 3);
  if (bP99Ratio > 1/3) acceptedBaselineGap(b, "p99Ratio", bP99Ratio, 1/3);
  for (const task of ["P04","P05"]) {
    const d = reports[task];
    assert(median(d.rust.rowsPerSecond) >= 5*median(d.f13.rowsPerSecond), task);
  }
  assert(median(reports.P07.fourWorkers) >= 2.5*median(reports.P07.oneWorker));
  const p08 = reports.P08;
  const p08Ratio = median(p08.loadedMs) / median(p08.idleMs);
  if (p08Ratio > 1.1) acceptedBaselineGap(p08, "loadedLatencyRatio", p08Ratio, 1.1);
  for (const name of ["sourceExit","sinkExit","workerExit","coordinatorExit","partition","storageFailure",
    "diskFull","clockSkew","tlsRotation","noPythonRuntime","saturation","backupRestore"]) {
    assert.equal(reports.P12.checks[name], true, name);
  }
}

function run(mode, dir) {
  if (mode === "replay") {
    verifyRecovery(evidence("p11/recovery"));
    verifyRecovery(evidence("p11/ops-recheck"));
    const failures = ["unbounded", "bounded"].map(rejectedPressure);
    console.log(JSON.stringify({mode, ...history(), failures, candidatePassed:false, releaseAuthorized:false}));
  } else if (["admission", "self-review"].includes(mode) && dir) {
    admission(read(dir+"/review.json"),execFileSync("git",["rev-parse","HEAD"],{encoding:"utf8"}).trim(),
      id=>readFileSync(dir+"/"+id+".json"), mode);
    console.log(JSON.stringify({mode, checksPassed:true, releaseAuthorized:false}));
  } else throw Error("expected replay, admission REVIEW_DIRECTORY or self-review REVIEW_DIRECTORY");
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  const [mode, dir] = process.argv.slice(2);
  try {
    run(mode, dir);
  } catch (error) {
    // Do not print rejected report contents, paths or credentials in a CI log.
    console.error(JSON.stringify({mode, checksPassed:false, releaseAuthorized:false,
      reason:error.code === "ENOENT" ? "missing_evidence" : "invalid_evidence"}));
    process.exitCode = 1;
  }
}
