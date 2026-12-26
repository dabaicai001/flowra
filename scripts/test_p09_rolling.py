"""P09 rolling upgrade and rollback between two fencing-capable builds."""
import hashlib
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from test_p07_cluster import BIN, WORKERS, cli
from test_p09_cluster import Failover

BASE = Path(os.environ["FLOWRA_P09_FENCED_BIN_DIR"])
SECONDS = 600


def digest(directory):
    return hashlib.sha256((directory / "flowra-coordinator").read_bytes()).hexdigest()


class Rolling(Failover):
    build = BASE

    def start(self, node, *, wait=True, binaries=None):
        selected = self.build if node in self.coordinators else BIN
        if not wait:
            # Previous startup messages cannot count as a new standby.
            (self.root / (node + ".log")).write_text("")
        super().start(node, wait=wait, binaries=binaries or selected)

    def reject_bad_upgrade(self):
        node = "coord-b"
        path = self.configs[node]
        original = path.read_text()
        for reason in ("identity_mismatch", "cannot open credential"):
            config = json.loads(original)
            if reason == "identity_mismatch":
                other = json.loads(self.configs["coord-c"].read_text())
                for field in ("certificate", "key"):
                    config["control"][field] = other["control"][field]
            else:
                config["management"]["tls"]["key"] = "missing.key"
            path.write_text(json.dumps(config))
            self.start(node, wait=False, binaries=BIN)
            try:
                cli.wait_for(lambda: self.nodes[node].poll() is not None or
                             "coordinator_standby" in self.logs[node].read_text(),
                             8, "startup check")
                log = self.logs[node].read_text()
                assert "coordinator_standby" not in log and "coordinator_elected" not in log, log
                assert self.nodes[node].returncode != 0 and reason in log, log
                assert self.ready()
                print("rejected before election", reason)
            finally:
                path.write_text(original)

    def rotate(self, stage, build):
        self.build = build
        for node in self.coordinators:
            if node != self.leader:
                self.nodes[node].terminate()
                self.nodes[node].wait(timeout=8)
                self.standby(node)
                assert self.ready()
        self.switch(stage, "resign")
        for node in self.coordinators:
            assert os.path.samefile(f"/proc/{self.nodes[node].pid}/exe", build / "flowra-coordinator")

    def write_source(self, stop, start):
        number = 0
        while time.monotonic() - start < SECONDS and not stop.is_set():
            number += 1
            self.sql("source", f"UPDATE orders SET label='change{number}' WHERE id=17")
            stop.wait(max(0, start + min(number, SECONDS) - time.monotonic()))
        return number

    def verify(self):
        self.samples = []
        self.reject_bad_upgrade()
        assert digest(BASE) != digest(BIN), "requires distinct builds"
        for node in self.coordinators[1:]:
            self.standby(node)
        self.setup_tables(["orders"], 12000)
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True)
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        self.compare(["orders"])
        self.sql("target", "CREATE TABLE effects(seq BIGINT AUTO_INCREMENT PRIMARY KEY, "
                 "label VARCHAR(128)) ENGINE=InnoDB;"
                 "CREATE TRIGGER audit_p09 AFTER UPDATE ON orders FOR EACH ROW "
                 "INSERT INTO effects(label) VALUES (NEW.label)")
        stop = threading.Event()
        start = time.monotonic()
        observations = []
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.write_source, stop, start)
            try:
                for t in range(30, SECONDS, 30):
                    if future.done():
                        raise AssertionError(("writer ended early", future.result()))
                    time.sleep(max(0, start + t - time.monotonic()))
                    if t in (60, 420):
                        self.rotate("upgrade", BIN)
                    elif t == 240:
                        self.rotate("rollback", BASE)
                    record = self.get("ha.t0")
                    if record["status"] != "running":
                        # Preserve offsets and server health counters before
                        # teardown, without printing log contents or row data.
                        print("source position", self.pg(
                            "SELECT value->'runtime'->'sourcePosition' FROM flowra_runtime_records "
                            "WHERE scope='management.sync' AND key='ha.t0'"))
                        print("retained logs", self.sql("source", "SHOW BINARY LOGS"))
                        print("connection counters", self.sql("source",
                            "SHOW GLOBAL STATUS WHERE Variable_name IN "
                            "('Aborted_connects','Aborted_clients','Connection_errors_internal',"
                            "'Connection_errors_max_connections','Threads_connected')"))
                    assert record["status"] == "running", record["progress"]["lastError"]
                    batches = int(self.sql("target", "SELECT COUNT(*) FROM _flowra_sink_batches "
                                          "WHERE sink_id='flowra_p05.orders'"))
                    assert 0 < batches <= 32
                    updates = int(self.sql("target", "SELECT COUNT(*) FROM effects"))
                    samples = [int(Path(f"/proc/{self.nodes[n].pid}/status").read_text().split(
                        "VmRSS:")[1].split()[0]) for n in self.coordinators + WORKERS]
                    observations.append(dict(atSeconds=t, epoch=self.epoch, batches=batches,
                                             updates=updates, totalRssKiB=sum(samples)))
                    print(observations[-1])
                changes = future.result(timeout=60)
            finally:
                stop.set()
        written = time.monotonic() - start
        assert written >= SECONDS and changes == SECONDS, (written, changes)
        self.caught_up(f"change{changes}")
        self.invoke("ha", "pause")
        final = self.wait("ha", lambda r: r["status"] == "paused")["members"][0]
        assert not final["pendingOutput"]
        labels = self.sql("target", "SELECT label FROM effects ORDER BY seq").splitlines()
        assert labels == [f"change{i}" for i in range(1, changes + 1)], len(labels)
        ledger = self.sql("target", "SELECT COUNT(*),COUNT(DISTINCT handle),MAX(seq) FROM "
                          "_flowra_sink_batches WHERE sink_id='flowra_p05.orders'")
        seq = final["appliedSeq"]
        assert list(map(int, ledger.split())) == [32, 32, seq], (seq, ledger)
        self.compare(["orders"])
        elapsed = time.monotonic() - start - written
        assert elapsed <= 120
        result = dict(previous=digest(BASE), candidate=digest(BIN), switches=self.samples,
                      plugins=self.plugins,
                      sourceSha256=hashlib.sha256((self.root / "source/plugin.bin").read_bytes()).hexdigest(),
                      durationSeconds=round(written, 3), reconciliationSeconds=round(elapsed, 3),
                      transactions=changes, externalUpdates=len(labels), differences=0,
                      ledgerSeq=seq, retainedBatches=32, observations=observations)
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(result, indent=2) + "\n")
        print("rolling verification passed", changes, seq)


if __name__ == "__main__":
    Rolling().run()
