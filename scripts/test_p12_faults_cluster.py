"""P12 isolated process, clock and disk failures. Linux delegated service only."""
import errno
import hashlib
import json
import os
import signal
import time
from pathlib import Path

from test_p07_cluster import BIN, WORKERS, cli
from test_p10_cluster import Lifecycle


class Faults(Lifecycle):
    def configure(self):
        super().configure()
        self.results = {}
        self.scratch = Path(os.environ["FLOWRA_FAULT_SCRATCH"])
        # Refuse to fill a host filesystem or a pre-existing workspace.
        assert self.scratch.is_mount() and not list(self.scratch.iterdir())
        assert os.statvfs(self.scratch).f_blocks * os.statvfs(self.scratch).f_frsize == 256 * 1024**2
        assert any(row.split()[1:3] == [str(self.scratch), "tmpfs"]
                   for row in Path("/proc/self/mounts").read_text().splitlines())

    def start(self, node, **options):
        original = self.env
        try:
            if node in WORKERS:
                self.env = dict(original, TMPDIR=str(self.scratch))
            elif node in self.coordinators:
                # Only shift realtime for this disposable executable, never the host.
                self.env = dict(original, LD_PRELOAD=os.environ["FLOWRA_TEST_FAKETIME"],
                                FAKETIME="-10s", FAKETIME_DONT_FAKE_MONOTONIC="1")
            super().start(node, **options)
        finally:
            self.env = original

    def kill_plugin(self, side):
        expected = hashlib.sha256((BIN / ("flowra-mysql-" + side)).read_bytes()).digest()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            for worker in WORKERS:
                for children in Path(f"/proc/{self.nodes[worker].pid}/task").glob("*/children"):
                    try:
                        for pid in children.read_text().split():
                            proc = Path("/proc") / pid
                            fd = os.pidfd_open(int(pid))
                            try:
                                if not Path(os.readlink(proc / "exe")).is_relative_to(self.scratch):
                                    continue
                                with (proc / "exe").open("rb") as binary:
                                    if hashlib.file_digest(binary, "sha256").digest() != expected:
                                        continue
                                signal.pidfd_send_signal(fd, signal.SIGKILL)
                                return worker
                            finally:
                                os.close(fd)
                    except (ProcessLookupError, FileNotFoundError):
                        continue
            time.sleep(.005)
        raise AssertionError("no running " + side + " child observed")

    def failure(self, key, expected, before, pending):
        failed = self.wait("ha.t0", lambda r: r["status"] == "failed", 30)["progress"]
        self.wait("ha", lambda r: r["status"] == "failed", 30)
        error = failed["lastError"]["code"]
        assert error in expected, (key, error)
        assert failed["applied"] == before["applied"]
        assert failed["checkpoint"]["pendingOutput"] is pending
        if pending:
            assert failed["checkpoint"]["checkpointId"] == before["checkpoint"]["checkpointId"]
        assert self.sql("target", f"SELECT COUNT(*) FROM effects WHERE label='{key}'") == "0"
        self.results[key] = dict(code=error, pending=pending, beforeSeq=before["applied"]["seq"])
        print(key, self.results[key])

    def recover(self, key):
        began = time.monotonic()
        self.invoke("ha", "resume")
        self.caught_up(key)
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        elapsed = round(time.monotonic() - began, 3)
        assert elapsed <= 120
        self.results[key].update(recoverySeconds=elapsed, externalUpdates=1, differences=0)

    def verify(self):
        for node in self.coordinators[1:]:
            self.standby(node)
        self.setup_tables(["orders"], 12000)
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True, poll_ms=None)
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        self.compare(["orders"])
        self.sql("target", "CREATE TABLE effects(label VARCHAR(128)) ENGINE=InnoDB;"
                 "CREATE TRIGGER track AFTER UPDATE ON orders FOR EACH ROW INSERT INTO effects VALUES (NEW.label)")
        for key in ["diskFull", "sourceExit", "sinkExit", "revocation"]:
            before = self.get("ha.t0")["progress"]
            self.sql("source", f"UPDATE orders SET label='{key}' WHERE id=17")
            if key == "diskFull":
                with (self.scratch / "fill").open("xb", buffering=0) as volume:
                    try:
                        while volume.write(bytes(1024 * 1024)):
                            pass
                    except OSError as e:
                        assert e.errno == errno.ENOSPC
                assert os.statvfs(self.scratch).f_bavail == 0
                self.invoke("ha", "resume")
                self.failure(key, ["native_staging_failed"], before, False)
                (self.scratch / "fill").unlink()
            elif key == "sourceExit":
                self.invoke("ha", "resume")
                worker = self.kill_plugin("source")
                self.failure(key, ["source_process_failed"], before, False)
                self.results[key]["worker"] = worker
            else:
                self.sql("target", "DELIMITER //\nCREATE TRIGGER slow BEFORE UPDATE ON orders FOR EACH ROW "
                         "BEGIN DO SLEEP(6); SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test abort'; END//\nDELIMITER ;\n")
                self.invoke("ha", "resume")
                held = self.wait("ha.t0", lambda r: r["progress"]["checkpoint"]["pendingOutput"] and
                    self.sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                             "WHERE STATE='User sleep'") == "1")["progress"]
                lag = held["lag"]
                assert lag["clockInvalid"] and lag["sourceToAckMs"] is None, lag
                self.results["clockSkew"] = dict(seconds=-10, invalid=True, suppressed=True)
                if key == "sinkExit":
                    worker = self.kill_plugin("sink")
                    self.failure(key, ["sink_process_failed"], held, True)
                    self.results[key]["worker"] = worker
                else:
                    pin = self.root / "policy.json.trust"
                    saved = pin.read_bytes()
                    pin.unlink()
                    self.failure(key, ["native_authorization_revoked"], held, True)
                    assert any("native_authorization_revoked" in self.logs[w].read_text() for w in WORKERS)
                    pin.write_bytes(saved)
                self.sql("target", "DROP TRIGGER slow")
            self.recover(key)
        assert self.sql("target", "SELECT COUNT(*),COUNT(DISTINCT label) FROM effects").split() == ["4", "4"]
        self.results.update(rows=12000, plugins=self.plugins, topology=dict(coordinators=3, workers=4))
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(self.results, indent=2) + "\n")


if __name__ == "__main__":
    Faults().run()
