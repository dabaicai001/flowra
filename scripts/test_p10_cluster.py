"""P10 disposable production-mode topology. Use the delegated p10 runner."""
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from p07_scenarios import percentiles
from test_p07_cluster import WORKERS, cli
from test_p09_cluster import Failover


def gap_reason(progress):
    # Limit fixture diagnostics to reasons defined by the native connector.
    error = progress.get("lastError") or {}
    if error.get("code") == "binlog_gap":
        message = (error.get("message") or "").removeprefix("binlog_gap: ")
        if message in {"head_regressed", "catalog_name", "catalog_size", "catalog_suffix",
                       "catalog_number", "catalog_sequence", "catalog_bounds", "file_missing",
                       "synthetic_position", "event_position", "rotate_position", "range_incomplete",
                       "dump_1236", "dump_1094"}:
            return message
        if message.startswith("early_eof "):
            for kind in ("budget", "partial_tx", "wrong_range"):
                if message.startswith("early_eof " + kind + " "):
                    return "early_eof_" + kind
            return "early_eof"
        return "unknown"
    return None


class Lifecycle(Failover):
    def configure(self):
        super().configure()
        for path in self.configs.values():
            config = json.loads(path.read_text())
            config["storage"].update(sync_checkpoint_history=4,
                                     lifecycle=dict(max_items=128, max_bytes=33554432,
                                                    grace_seconds=3, job_history=32))
            path.write_text(json.dumps(config))

    def counts(self):
        return json.loads(self.pg("""
            SELECT json_object_agg(scope, n) FROM (
                SELECT scope,count(*) n FROM flowra_runtime_records
                GROUP BY scope) t
        """))

    def usage(self):
        pids = [self.nodes[n].pid for n in [self.leader, *WORKERS]]
        ticks = sum(sum(map(int, Path(f"/proc/{pid}/stat").read_text().split()[13:15])) for pid in pids)
        peak = sum(int(Path(f"/proc/{pid}/status").read_text().split("VmHWM:")[1].split()[0]) for pid in pids)
        return round(ticks * 1000 / os.sysconf("SC_CLK_TCK")), peak

    def renew_workers(self, items):
        for node in WORKERS:
            process = self.nodes[node]
            process.terminate()
            process.wait(timeout=10)
            path = self.configs[node]
            config = json.loads(path.read_text())
            config["storage"]["lifecycle"]["max_items"] = items
            path.write_text(json.dumps(config))
            self.start(node)
        cli.wait_for(self.ready, 30, "workers rejoined")

    def quota(self):
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        before = self.get("ha.t0")["progress"]
        self.renew_workers(9)
        self.sql("source", "UPDATE orders SET label='quota' WHERE id=17")
        self.invoke("ha", "resume")
        failed = self.wait("ha.t0", lambda r: r["status"] == "failed")
        err = failed["progress"]["lastError"]["code"]
        print("quota", err, failed["lifecycle"])
        assert err == "staging_quota_exceeded", failed["progress"]["lastError"]
        assert failed["lifecycle"]["warning"] and failed["lifecycle"]["usage"]["maxItems"] == 9
        assert failed["progress"]["checkpoint"] == before["checkpoint"]
        assert failed["progress"]["applied"] == before["applied"]
        assert self.sql("target", "SELECT label FROM orders WHERE id=17") != "quota"
        self.wait("ha", lambda r: r["status"] == "failed")
        self.renew_workers(128)
        self.invoke("ha", "resume")
        try:
            cli.wait_for(lambda: self.sql("target", "SELECT label FROM orders WHERE id=17") == "quota",
                         30, "quota recovery")
        except AssertionError:
            for name in ("ha", "ha.t0"):
                current = self.get(name)
                p = current.get("progress") or {}
                print(dict(quotaRecovery=name, status=current["status"],
                           error=(p.get("lastError") or {}).get("code"),
                           applied=(p.get("applied") or {}).get("seq"),
                           pending=(p.get("checkpoint") or {}).get("pendingOutput"),
                           gap=gap_reason(p), lifecycle=current.get("lifecycle"),
                           exits={k: node.poll() for k, node in self.nodes.items()}))
            raise
        self.compare(["orders"])
        return dict(code=err, previousSeq=before["applied"]["seq"], warning=True, differences=0)

    def retire(self):
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        before = self.get("ha.t0")["progress"]["checkpoint"]
        results = []
        for action, expected in [("stop", "stopped"), ("delete", "deleted"), ("takeover", None)]:
            payload = {"syncId": "ha", "scopeDigest": self.get("ha")["scopeDigest"]}
            operation = ["invoke", "syncs." + action]
            preview = cli.cli(self.config, [*operation, "--dry-run", "--request-id", action+"-preview"], payload)
            assert preview["ok"]
            scope = preview["result"]["preview"]
            assert scope["startsWriter"] is False and len(scope["affected"]) == 2
            token = preview["result"]["confirmation"]["token"]
            args = [*operation, "--confirm", token, "--request-id", action+"-apply"]
            confirmed = cli.cli(self.config, args, payload)
            assert confirmed["ok"] and confirmed["result"].get("retirement") == expected
            replay = cli.cli(self.config, args, payload)
            assert replay["ok"] and replay["result"] == confirmed["result"]
            assert self.get("ha.t0")["progress"]["checkpoint"] == before
            results.append(action)
        self.invoke("ha", "resume")
        self.sql("source", "UPDATE orders SET label='resumed' WHERE id=17")
        cli.wait_for(lambda: self.sql("target", "SELECT label FROM orders WHERE id=17") == "resumed",
                     30, "same owner resume")
        self.compare(["orders"])
        return results

    def sustained(self):
        self.sql("target", "CREATE TABLE effects(seq BIGINT AUTO_INCREMENT PRIMARY KEY, "
                 "label VARCHAR(128)) ENGINE=InnoDB; CREATE TRIGGER audit_p10 AFTER UPDATE ON orders "
                 "FOR EACH ROW INSERT INTO effects(label) VALUES(NEW.label)")
        start = time.monotonic()
        stop = threading.Event()

        def write():
            for i in range(600):
                if stop.is_set():
                    return
                self.sql("source", f"UPDATE orders SET label='change{i+1}' WHERE id=17")
                stop.wait(max(0, start + i + 1 - time.monotonic()))

        samples = []
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(write)
            try:
                for t in range(30, 600, 30):
                    time.sleep(max(0, start+t-time.monotonic()))
                    if t in (120, 420):
                        self.switch("continuous-gc", "kill")
                    try:
                        r = self.get("ha.t0")
                    except Exception:
                        # Do not hide a lost lease or timeout by retrying a sample.
                        # Keep only safe health signals from the disposable hosts.
                        print(dict(seconds=t, expectedLeader=self.leader,
                                   coordinators={n: dict(exit=self.nodes[n].poll(),
                                                         listening=self.listening(n),
                                                         lostLease="coordinator_lease_lost" in
                                                         self.logs[n].read_text())
                                                 for n in self.coordinators},
                                   ioPressure=Path("/proc/pressure/io").read_text().splitlines()))
                        raise
                    assert r["status"] == "running", r["progress"]["lastError"]
                    counts = self.counts()
                    usage = r["lifecycle"]["usage"]
                    ledger = int(self.sql("target", "SELECT COUNT(*) FROM _flowra_sink_batches"))
                    assert 0 < ledger <= 32 and counts["dispatch.history"] <= 40
                    assert 0 < usage["items"] <= 128 and usage["bytes"] <= 33554432
                    assert counts["mysql-source.handles"] <= 16
                    sample = dict(seconds=t, ledger=ledger, **usage, handles=counts["mysql-source.handles"],
                                  jobs=counts["dispatch.job"], peakKiB=self.usage()[1],
                                  updates=int(self.sql("target", "SELECT COUNT(*) FROM effects")))
                    samples.append(sample)
                    print(sample)
                    self.observe_window(t, sample, r)
                future.result(timeout=60)
            finally:
                stop.set()
        elapsed = time.monotonic()-start
        assert elapsed >= 600
        self.caught_up("change600")
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        labels = self.sql("target", "SELECT label FROM effects ORDER BY seq").splitlines()
        assert labels == [f"change{i}" for i in range(1, 601)], len(labels)
        self.compare(["orders"])
        lag = time.monotonic()-start-elapsed
        assert lag < 120
        return dict(duration=round(elapsed,3), caughtUpSeconds=round(lag,3), switches=self.samples,
                    samples=samples, updates=len(labels), differences=0)

    def observe_window(self, seconds, sample, record):
        """Additional P12 checks run after each original P10 assertion."""

    def bench(self):
        windows = []
        for window, load in enumerate([1, 1, 1, 1, 10000]):
            cpu, _ = self.usage()
            start = time.monotonic()
            latencies = []
            for n in range(5):
                t = time.monotonic()
                label = f"w{window}_{n}"
                self.sql("source", f"UPDATE orders SET label='{label}' WHERE id<={load}")
                try:
                    cli.wait_for(lambda: self.sql("target", "SELECT label FROM orders WHERE id=1") == label,
                                 30, "target update")
                except Exception:
                    print(dict(failedWindow=window, sample=n, leader=self.leader,
                               ioPressure=Path("/proc/pressure/io").read_text().splitlines(),
                               processes={node: proc.poll() for node, proc in self.nodes.items()}))
                    progress = self.get("ha.t0")["progress"]
                    print(dict(step=progress["activeStep"], applied=progress["applied"]["seq"],
                               pending=progress["checkpoint"]["pendingOutput"],
                               gap=gap_reason(progress), error=(progress["lastError"] or {}).get("code")))
                    # Only numeric offsets, file indices, counts and wait durations.
                    # Never log SQL text, GTIDs, credentials or arbitrary error messages.
                    pos = progress["source"]["position"] or {}
                    logs = self.sql("source", "SHOW BINARY LOGS").splitlines()
                    high = self.sql("source", "SHOW MASTER STATUS").split()
                    print(dict(fileCount=len(logs), head=int(high[1]),
                               confirmedOffset=pos.get("offset"),
                               confirmedFileSizes=[int(line.split()[1]) for line in logs
                                                   if line.split()[0] == pos.get("file")],
                               targetHead=self.sql("target", "SELECT MAX(seq) FROM _flowra_sink_batches"),
                               targetWaiters=self.sql("target", "SELECT COUNT(*) FROM information_schema.innodb_trx "
                                                               "WHERE trx_state='LOCK WAIT'")))
                    raise
                latencies.append(round((time.monotonic() - t) * 1000, 2))
            elapsed = time.monotonic() - start
            end, peak = self.usage()
            self.compare(["orders"])
            sample = dict(rowsPerTx=load, latencyMs=latencies, **percentiles(latencies),
                          rowsPerSecond=round(5 * load / elapsed, 3), cpuMs=end-cpu,
                          peakKiB=peak, counts=self.counts())
            windows.append(sample)
            print(sample)
        return windows

    def verify(self):
        self.samples = []
        for node in self.coordinators[1:]:
            self.standby(node)
        self.setup_tables(["orders"], 12000)
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True, poll_ms=None)
        poll_ms = self.get("ha.t0")["pollIntervalMs"]
        assert poll_ms == 50
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        self.compare(["orders"])
        result = dict(pollMs=poll_ms, windows=self.bench(), transfer=self.transfers(), plugins=self.plugins,
                      topology=dict(coordinators=len(self.coordinators), workers=len(WORKERS),
                                    netNamespaces=len({os.stat(f"/proc/{self.nodes[n].pid}/ns/net").st_ino
                                                       for n in self.hosts})))
        assert result["topology"]["netNamespaces"] == 7
        self.wait("ha.t0", lambda r: not r["progress"]["checkpoint"]["pendingOutput"])
        time.sleep(6)
        result["idleStart"] = self.counts()
        time.sleep(15)
        result["idleEnd"] = self.counts()
        print(result["idleStart"], result["idleEnd"])
        assert result["idleEnd"]["mysql-source.handles"] == result["idleStart"]["mysql-source.handles"] == 4
        assert result["idleEnd"]["dispatch.history"] <= 34
        assert result["idleEnd"]["lifecycle.item"] == 8
        result["quota"] = self.quota()
        result["retirement"] = self.retire()
        if os.getenv("FLOWRA_P10_DURATION") == "600":
            result["continuous"] = self.sustained()
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    Lifecycle().run()
