"""P07 real-service assertions. No business execution is performed by this harness."""
import json
import math
import os
import statistics
import subprocess
import time
from pathlib import Path

import test_p02b_shared_storage as cli

WORKERS = ["worker-" + c for c in "abcd"]
ROWS = 10000
TABLES = 12
SPEEDUP = 2.5


def percentiles(samples):
    data = sorted(samples)
    return {f"p{p}": round(data[math.ceil(p * len(data) / 100) - 1], 2) for p in [50, 95, 99]}


class Scenarios:
    def get(self, key, kind="sync"):
        return cli.ok_call(self.config, ["resources", "get", kind, key])["resource"]

    def invoke(self, key, op, **params):
        return cli.ok_invoke(self.config, "syncs." + op, dict(syncId=key, **params))

    def wait(self, key, predicate, timeout=120):
        deadline = time.monotonic() + timeout
        while True:
            record = self.get(key)
            if predicate(record):
                return record
            if record["status"] == "failed" or time.monotonic() >= deadline:
                raise AssertionError((key, record["status"], record["progress"].get("lastError"),
                                      record["checks"]["source"].get("waitReason") if record["checks"]["source"] else None,
                                      record.get("group"), record["diagnostics"]["issues"][:1]))
            time.sleep(0.07)

    def group(self, key, tables, workers, width=1, auto=False, continuous=False, poll_ms=300):
        scheduling = dict(pool="default", algorithm=dict(id="spread", version="1"),
                          placement=dict(mode="preferred" if auto else "required", workerIds=workers))
        return self.invoke(key, "save", tables=tables, autoIncludeTables=auto, rangeShards=width,
                           source=dict(plugin=self.plugins["source"], config={"profile": "source"}),
                           target=dict(plugin=self.plugins["sink"], config={"profile": "target",
                                                                             "ledger_retention_batches": 32}),
                           mode="full_and_incremental" if auto or continuous else "snapshot_only",
                           scheduling=scheduling, **({} if poll_ms is None else {"pollIntervalMs": poll_ms}))

    def prepare(self, key, tables, workers, **options):
        self.group(key, tables, workers, **options)
        if tables == ["*"]:
            self.invoke(key, "test")
            record = self.wait(key, lambda r: not r["group"]["discovering"] or
                               r["checks"]["source"]["state"] == "error")
            assert not record["group"]["discovering"], record["checks"]["source"]
        self.invoke(key, "test")
        record = self.wait(key, lambda r: all(
            not any(b["code"] == "check_running" for b in m["wizard"]["blockers"])
            for m in r["members"]))
        for m in record["members"]:
            assert m["mapping"]["status"] == "matched", (m["id"], m["wizard"])
        record = self.invoke(key, "save", expectedRevision=record["revision"], mapping={"confirmed": True})
        for m in record["members"]:
            assert m["wizard"]["readyToStart"], (m["id"], m["wizard"])
        return record

    def setup_tables(self, names, rows):
        ddl = "".join(f"CREATE TABLE {table}(id BIGINT PRIMARY KEY, label VARCHAR(128) NOT NULL) "
                      "ENGINE=InnoDB;" for table in names)
        for side in ["source", "target"]:
            self.sql(side, ddl)
        if rows:
            self.sql("source", f"SET SESSION cte_max_recursion_depth={rows + 1};" + "".join(
                f"INSERT INTO {table} WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s "
                f"WHERE i<{rows}) SELECT i,CONCAT('{table}',i,REPEAT('x',48)) FROM s;" for table in names))

    def compare(self, names):
        query = "".join(f"SELECT id,label FROM {name} ORDER BY id;" for name in names)
        assert self.sql("source", query) == self.sql("target", query), names

    def transfers(self):
        data = {}
        for node in WORKERS:
            health = cli.ok_invoke(self.configs[node], "process.health", {})
            item = health.get("transfer") or health.get("health", {}).get("transfer")
            assert item, list(health)
            assert item["peakInFlightBytes"] <= 16777216 and item["cacheBytes"] <= 67108864
            data[node] = item
        return data

    def verify(self):
        summary = {"topology": "Docker 5 network namespaces, 1 Coordinator + 4 Workers, TLS",
                   "slotsPerWorker": 1, "cpuMillis": 2000, "memoryMiB": 1024}
        names = ["orders", "invoices"]
        self.setup_tables(names, 12000)
        record = self.prepare("all", ["*"], WORKERS, width=4, auto=True)
        assert record["groupTables"] == sorted(names)
        self.invoke("all", "start")
        print("wildcard started")
        base = self.wait("all", lambda r: all(m["appliedSeq"] >= 1 for m in r["members"]))
        self.compare(names)
        jobs = {}
        for m in base["members"]:
            detail = self.get(m["id"])
            parts = detail["progress"]["ranges"]["parts"]
            assert len(parts) == 4 and all(parts)
            for h in detail["history"]:
                if h.get("jobId") and h.get("event", h.get("kind")) == "range_completed":
                    job = self.get(h["jobId"], "job")
                    jobs[h["jobId"]] = job["assignments"][0]["worker"]
        print("ranges", jobs, detail["history"][-2:])
        assert len(set(jobs.values())) >= 2, jobs
        summary["ranges"] = jobs
        self.setup_tables(["added"], 500)
        extra = self.wait("all", lambda r: len(r["members"]) == 3 and r["members"][2]["appliedSeq"] >= 1)
        assert extra["groupTables"] == sorted(names) + ["added"]
        self.compare(["added"])
        self.sql("source", "START TRANSACTION; UPDATE orders SET id=50000 WHERE id=1;"
                 "DELETE FROM invoices WHERE id=2; UPDATE orders SET label='new' WHERE id>100; COMMIT")
        self.wait("all", lambda r: all(m["incrementalChanges"] > 0 for m in r["members"][:2]))
        self.invoke("all", "pause")
        self.wait("all", lambda r: r["status"] == "paused")
        self.compare(names + ["added"])
        summary["autoIncluded"] = extra["groupTables"]
        summary["transfer"] = self.transfers()
        print("transfer", summary["transfer"])
        assert sum(t["remoteBytes"] for t in summary["transfer"].values()) > 0
        self.boundaries()
        self.faults(summary)
        self.benchmark(summary)
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(summary, indent=2) + "\n")
        assert summary["speedup"] >= SPEEDUP, summary["speedup"]

    def boundaries(self):
        self.setup_tables([f"discover_{i}" for i in range(30)], 0)
        self.group("overflow", ["*"], WORKERS)
        for n in [33, 32, 21]:
            key = "overflow" if n != 21 else "twentyone"
            if n == 21:
                self.group(key, ["*"], WORKERS)
            self.invoke(key, "test")
            record = self.wait(key, lambda r: r["checks"]["source"]["state"] != "pending")
            if n == 33:
                assert record["checks"]["source"]["error"]["code"] == "group_too_many_tables"
                assert not record["members"]
                self.sql("source", "DROP TABLE discover_29")
            else:
                assert len(record["members"]) == n
                if n == 32:
                    self.sql("source", "DROP TABLE " + ",".join(f"discover_{i}" for i in range(11)))
        print("catalog overflow, retry, 32/21 passed")

    def faults(self, summary):
        self.setup_tables(["faulted"], 240000)
        self.prepare("fault", ["faulted"], WORKERS, width=4, continuous=True)
        self.invoke("fault", "start")
        member = "fault.t0"
        # Catch an actual range attempt rather than the planning or merge step.
        def reading(record):
            p = record["progress"]
            return p.get("ranges") and p.get("activeJobId") and not any(p["ranges"]["parts"])

        record = self.wait(member, reading)
        range_job = record["progress"]["activeJobId"]
        job = self.get(range_job, "job")
        victim = job["assignments"][0]["worker"]
        t = time.monotonic()
        self.nodes[victim].kill()
        self.nodes[victim].wait(timeout=10)
        self.sql("source", "UPDATE faulted SET id=400000 WHERE id=1; DELETE FROM faulted WHERE id=200000")
        self.wait(member, lambda r: r["progress"]["applied"]["seq"] >= 1)
        cli.wait_for(lambda: self.sql("target", "SELECT COUNT(*) FROM faulted WHERE id=400000") == "1",
                     30, "moved key")
        moved = self.get(range_job, "job")["assignments"][0]["worker"]
        assert moved != victim, (job["state"], victim)
        recovered = time.monotonic() - t
        assert recovered < 120
        self.start(victim)
        print("range recovered", victim, moved, recovered)
        self.sql("target", "CREATE TRIGGER hold_change BEFORE UPDATE ON faulted "
                 "FOR EACH ROW SET @hold = SLEEP(5)")
        self.sql("source", "START TRANSACTION; UPDATE faulted SET label='edited' WHERE id=5;"
                 "INSERT INTO faulted VALUES(600000,'added'); DELETE FROM faulted WHERE id=8; COMMIT")
        self.wait(member, lambda r: r["progress"]["activeStep"] == "sink_incremental" and
                  self.sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                           "WHERE STATE='User sleep'") != "0")
        held = self.get(member)["progress"]
        assert held["checkpoint"]["pendingOutput"]
        job_id = held["activeJobId"]
        isolated = self.get(job_id, "job")["assignments"][0]["worker"]
        prefix = ["nsenter", "-t", self.hosts[isolated][1], "-n", "ip", "link", "set", "eth0"]
        t = time.monotonic()
        subprocess.run([*prefix, "down"], check=True)
        try:
            cli.wait_for(lambda: any(a["worker"] != isolated for a in self.get(job_id, "job")["assignments"]),
                         30, "node partition reassignment")
        finally:
            subprocess.run([*prefix, "up"], check=True)
        self.wait(member, lambda r: r["progress"]["applied"]["seq"] > held["applied"]["seq"])
        self.invoke("fault", "pause")
        result = self.wait("fault", lambda r: r["status"] == "paused")
        elapsed = time.monotonic() - t
        assert elapsed < 120
        self.sql("target", "DROP TRIGGER hold_change")
        self.compare(["faulted"])
        final = result["members"][0]
        assert not final["pendingOutput"]
        seq = self.sql("target", "SELECT seq FROM _flowra_sink_state WHERE sink_id='flowra_p05.faulted'")
        assert int(seq) == final["appliedSeq"]
        summary["faults"] = dict(killed=victim, takeover=moved, snapshotSeconds=round(recovered, 3),
                                 partitioned=isolated, resumeSeconds=round(elapsed, 3), ledgerSeq=int(seq))
        print("faults", summary["faults"])
        cli.wait_for(lambda: len(cli.ok_call(self.config, ["resources", "list", "node"])["items"]) >= 4,
                     30, "rejoined Workers")

    def window(self, iteration, count):
        scope = Path(os.environ["FLOWRA_CGROUP_ROOT"])

        def cpu():
            return int((scope / "cpu.stat").read_text().splitlines()[0].split()[1])

        key = f"perf{iteration}w{count}"
        names = [f"{key}_{i:02d}" for i in range(TABLES)]
        self.setup_tables(names, ROWS)
        self.prepare(key, names, WORKERS[:count], width=4)
        before = self.transfers()
        samples = []
        peak_bytes = 0
        start_cpu = cpu()
        started = time.monotonic()
        task = self.invoke(key, "start")
        while True:
            current = self.get(key)
            peak_bytes = max(peak_bytes, int((scope / "memory.current").read_text()))
            assert current["status"] != "failed", current["progress"]["lastError"]
            if current["status"] == "completed":
                break
            assert time.monotonic() - started < 300, current["group"]
            time.sleep(0.12)
        seconds = time.monotonic() - started
        used_cpu = cpu() - start_cpu
        after = self.transfers()
        for m in current["members"]:
            assert m["appliedSeq"] == 1 and not m["pendingOutput"]
            samples.append(m["progress"]["base"]["completedAtMs"] - task["updatedAtMs"])
        self.compare(names)
        workers = set()
        for entry in self.get(key + ".t0")["history"]:
            if entry.get("event") == "range_completed":
                workers.add(self.get(entry["jobId"], "job")["assignments"][0]["worker"])
        assert workers and workers.issubset(WORKERS[:count]), workers
        detail = dict(iteration=iteration, workers=count, seconds=round(seconds, 3),
                      rowsPerSecond=round(TABLES * ROWS / seconds, 1), latencyMs=percentiles(samples),
                      tableMs=samples, cpuCores=round(used_cpu / 1000000 / seconds, 3),
                      peakCgroupBytesSampled=peak_bytes,
                      peakInFlightBytes=max(m["peakInFlightBytes"] for m in after.values()),
                      remoteBytes=sum(after[w]["remoteBytes"] - before[w]["remoteBytes"] for w in WORKERS),
                      backpressure=sum(after[w]["backpressure"] - before[w]["backpressure"] for w in WORKERS))
        print("window", detail)
        return detail

    def benchmark(self, summary):
        summary.update(tables=TABLES, rowsPerTable=ROWS, rangeShards=4, samples=[], warmup=[])
        for iteration in range(4):
            for count in ([1, 4] if iteration % 2 == 0 else [4, 1]):
                data = self.window(iteration, count)
                summary["samples" if iteration else "warmup"].append(data)
                Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(summary, indent=2) + "\n")
        one, four = [statistics.median(sample["rowsPerSecond"] for sample in summary["samples"]
                                       if sample["workers"] == n) for n in [1, 4]]
        summary.update(speedup=round(four / one, 4), efficiency=round(four / one / 4, 4))
        print("speedup", four / one)
