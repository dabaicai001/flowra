"""Run the P10 workload with fixed R22/R23 contention and no retry on read failures."""
import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from test_p07_cluster import BIN, WORKERS, cli
from test_p10_cluster import Lifecycle


def load(heavy):
    env = dict(os.environ, FLOWRA_P04_RELEASE="1", FLOWRA_P04_SKIP_BUILD="1")
    env.pop("FLOWRA_P04_PRESSURE", None)
    device = env.pop("FLOWRA_P12_IO_DEVICE", "")
    env.pop("FLOWRA_P04_HEAVY", None)
    if heavy:
        env["FLOWRA_P04_HEAVY"] = "1"
        if device:
            env["FLOWRA_P04_HEAVY_DEVICE"] = device
    else:
        env["FLOWRA_P04_PRESSURE"] = "smoke"
        env["FLOWRA_P04_SAMPLES"] = os.environ["FLOWRA_FIXTURE_SUMMARY"] + ".pressure.csv"
    out = subprocess.check_output([sys.executable, "-Bu", "scripts/test_p04_mysql_source.py"],
                                  env=env, text=True, timeout=1200)
    if heavy:
        assert "13 passed" in out and "million_rows_and_256mib" in out
        assert "live_03_large_update_during_poll_preserves_every_boundary ... ok" in out
        return {"tests": 13, "writeMiBps": {"mysql": 8, "rustfs": 4} if device else None}
    report = json.loads(next(line.split(" ", 1)[1] for line in out.splitlines()
                             if line.startswith("P04_PRESSURE ")))
    assert report["caught_up_ms"] < 4000 and report["disconnects"] == 4
    return report


class Contention(Lifecycle):
    def configure(self):
        super().configure()
        for path in self.configs.values():
            config = json.loads(path.read_text())
            config["storage"]["audit"] = dict(hot_events=100, max_events=10000, dry_run=False)
            path.write_text(json.dumps(config))

    def lease_failure(self, node):
        for line in reversed(self.logs[node].read_text().splitlines()):
            if "coordinator_lease_lost" in line and line.startswith("{"):
                event = json.loads(line)
                return {k: event.get(k) for k in ("epoch", "reason", "renewalMs", "timeoutMs")}
        return None

    def get(self, key, kind="sync"):
        started = time.monotonic()
        try:
            return super().get(key, kind)
        except Exception:
            print(dict(readFailed=kind, elapsedMs=round(1000*(time.monotonic()-started)),
                       leader=self.leader, expectedEpoch=self.epoch,
                       hosts={node: dict(exit=self.nodes[node].poll(), listening=self.listening(node),
                                         lostLease=self.lease_failure(node))
                              for node in self.coordinators},
                       ioPressure=Path("/proc/pressure/io").read_text().splitlines()))
            raise

    def audit_processes(self, stop):
        # Only the actual runtime trees. The fixture itself is a separate process.
        binaries = ["flowra-worker", "flowra-coordinator", "flowra-mysql-source", "flowra-mysql-sink"]
        allowed = {hashlib.sha256((BIN/name).read_bytes()).hexdigest(): name for name in binaries}
        seen = set()
        while not stop.is_set():
            queue = [p.pid for p in self.nodes.values()]
            visited = set()
            while queue:
                pid = queue.pop()
                if pid in visited:
                    continue
                visited.add(pid)
                proc = Path("/proc") / str(pid)
                try:
                    exe = os.readlink(proc / "exe")
                    if exe not in (str(BIN/"flowra-worker"), str(BIN/"flowra-coordinator")):
                        with (proc/"exe").open("rb") as stream:
                            digest = hashlib.file_digest(stream, "sha256").hexdigest()
                        assert digest in allowed, "unexpected runtime executable"
                        seen.add(allowed[digest])
                    for child_list in proc.glob("task/*/children"):
                        queue.extend(map(int, child_list.read_text().split()))
                except (FileNotFoundError, ProcessLookupError):
                    continue  # A child or task exited during /proc traversal.
            stop.wait(0.5)
        assert {"flowra-mysql-source", "flowra-mysql-sink"} <= seen
        return dict(binaries={name: digest for digest, name in allowed.items()},
                    sampledChildren=sorted(seen), periodMs=500)

    def sustained(self):
        with ThreadPoolExecutor(max_workers=3) as self.pool:
            stop = threading.Event()
            audit = self.pool.submit(self.audit_processes, stop)
            try:
                result = super().sustained()
            finally:
                stop.set()
            # Retain the main reconciliation even if a concurrent acceptance assertion failed.
            Path(os.environ["FLOWRA_FIXTURE_SUMMARY"] + ".partial").write_text(
                json.dumps({"status": "incomplete", "continuous": result}, indent=2) + "\n")
            result["runtime"] = audit.result()
            result["heavy"] = self.heavy.result()
            Path(os.environ["FLOWRA_FIXTURE_SUMMARY"] + ".partial").write_text(
                json.dumps({"status": "incomplete", "continuous": result}, indent=2) + "\n")
            result["pressure"] = self.pressure.result()
        return result

    def observe_window(self, seconds, sample, record):
        if seconds == 30:
            self.heavy = self.pool.submit(load, True)
        if seconds == 150:
            assert not self.heavy.done(), "heavy workload finished before pressure started"
            self.pressure = self.pool.submit(load, False)
        observed = cli.ok_invoke(self.config, "process.observe", {"syncIds": ["ha.t0"]})
        assert observed["live"] and observed["ready"] and observed["nodeId"] == self.leader
        stats = {line.split("{")[0]: float(line.split()[-1])
                 for line in observed["prometheus"].splitlines()}
        assert stats["flowra_leader_epoch"] == self.epoch and stats["flowra_workers"] == 4
        assert stats["flowra_sync_applied_sequence"] >= record["progress"]["applied"]["seq"]
        assert stats["flowra_audit_capacity"] == 10000 and stats["flowra_audit_dry_run"] == 0
        assert stats["flowra_audit_hot"] + stats["flowra_audit_archived"] == stats["flowra_audit_events"]
        sample.update(auditHot=int(stats["flowra_audit_hot"]), auditArchived=int(stats["flowra_audit_archived"]))
        for node in self.hosts:
            exe = Path(f"/proc/{self.nodes[node].pid}/exe").resolve(strict=True)
            assert exe == BIN / ("flowra-worker" if node in WORKERS else "flowra-coordinator")
        sample.update(epoch=self.epoch, scanUs=stats["flowra_metadata_scan_microseconds"],
                      sourceGapBytes=stats.get("flowra_sync_source_gap_bytes"),
                      sourceToAckMs=stats.get("flowra_sync_source_to_ack_milliseconds"),
                      deadlines=stats["flowra_api_timeouts_total"], pending=observed["traces"][0]["pendingOutput"],
                      ioPressure=Path("/proc/pressure/io").read_text().splitlines()[0])
        print("observed", sample)


if __name__ == "__main__":
    os.environ["FLOWRA_P10_DURATION"] = "600"
    Contention().run()
