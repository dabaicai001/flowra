"""P09 destructive failover tests on disposable Docker hosts only."""
import hashlib
import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

from p07_scenarios import percentiles
from test_p07_cluster import Topology, WORKERS, cli


class Failover(Topology):
    coordinators = ["coordinator", "coord-b", "coord-c"]
    leader = "coordinator"
    epoch = 1

    def configure(self):
        super().configure()
        for worker in WORKERS:
            path = self.configs[worker]
            config = json.loads(path.read_text())
            config["control"]["alternates"] = [
                dict(address=self.hosts[node][0] + ":18502", server_name=node + ".internal",
                     server_id=node) for node in self.coordinators[1:]]
            path.write_text(json.dumps(config))

    def pg(self, query):
        return self.sql("metadata", query)

    def listening(self, node):
        with socket.socket() as sock:
            sock.settimeout(0.15)
            return sock.connect_ex((self.hosts[node][0], 18501)) == 0

    def ready(self):
        result = cli.ok_invoke(self.config, "process.health", {})
        health = result.get("health", result)
        assert health["leadership"]["epoch"] == self.epoch, health.get("leadership")
        return set(health["workers"]) == set(WORKERS)

    def standby(self, node):
        self.start(node, wait=False)
        cli.wait_for(lambda: "coordinator_standby" in self.logs[node].read_text().splitlines()[-1],
                     10, "standby " + node)
        assert not self.listening(node)

    def switch(self, stage, fault):
        old = self.leader
        proc = self.nodes[old]
        link = ["nsenter", "-t", self.hosts[old][1], "-n", "ip", "link", "set", "eth0"]
        start = time.monotonic()
        if fault == "network":
            subprocess.run([*link, "down"], check=True)
        else:
            proc.send_signal({"kill": signal.SIGKILL, "pause": signal.SIGSTOP,
                              "resign": signal.SIGTERM}[fault])
        try:
            self.leader = cli.wait_for(lambda: next((n for n in self.coordinators
                                                    if n != old and self.listening(n)), None),
                                       30, "election")
            self.epoch += 1
            self.config = self.configs[self.leader]
            cli.wait_for(self.ready, 30, "four reconnected workers")
            elapsed = time.monotonic() - start
            assert elapsed <= 30, elapsed
        finally:
            if fault == "network":
                subprocess.run([*link, "up"], check=True)
            elif fault == "pause":
                proc.send_signal(signal.SIGCONT)
        code = proc.wait(timeout=8)
        if fault in ("pause", "network"):
            assert code != 0 and "coordinator_lease_lost" in self.logs[old].read_text()
        if fault == "resign":
            assert code == 0
        self.standby(old)
        assert [n for n in self.coordinators if self.listening(n)] == [self.leader]
        assert all(self.nodes[n].poll() is None for n in self.coordinators)
        sample = dict(stage=stage, fault=fault, old=old, new=self.leader,
                      epoch=self.epoch, seconds=round(elapsed, 3))
        self.samples.append(sample)
        print(sample)

    def commit_window(self, pending, fault, label):
        # Hold the actual decision/ack transaction before COMMIT. A process
        # kill must roll it back. The target side effect is observed separately.
        self.pg(f"""
          CREATE FUNCTION hold_p09() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN
            IF NEW.scope='management.sync' AND NEW.key='ha.t0'
              AND NEW.value #>> '{{runtime,checkpoint,pendingOutput}}'='{pending}'
              AND (OLD.value #>> '{{runtime,checkpoint,pendingOutput}}') IS DISTINCT FROM '{pending}'
            THEN PERFORM pg_sleep(2); END IF;
            RETURN NEW;
          END $$;
          CREATE TRIGGER p09 BEFORE UPDATE ON flowra_runtime_records
          FOR EACH ROW EXECUTE FUNCTION hold_p09();
        """)
        self.sql("source", f"UPDATE orders SET label='{label}' WHERE id=17")
        cli.wait_for(lambda: self.pg("SELECT count(*) FROM pg_stat_activity "
                                     "WHERE wait_event='PgSleep'") == "1", 30, "commit window")
        assert (self.sql("target", "SELECT label FROM orders WHERE id=17") == label) == (pending == "false")
        self.switch(label, fault)
        self.pg("DROP TRIGGER p09 ON flowra_runtime_records; DROP FUNCTION hold_p09()")
        self.caught_up(label)

    def caught_up(self, label):
        cli.wait_for(lambda: self.sql("target", "SELECT label FROM orders WHERE id=17") == label,
                     30, "target " + label)
        self.wait("ha.t0", lambda r: not r["progress"]["checkpoint"]["pendingOutput"], 30)
        self.compare(["orders"])
        count = self.sql("target", f"SELECT COUNT(*) FROM effects WHERE label='{label}'")
        assert count == "1", (label, count)

    def rollback(self, seq):
        # The old binary does not implement election. Stop every participant
        # before starting that single writer, then reverse the order on upgrade.
        previous = Path(os.environ["FLOWRA_P09_PREVIOUS_BIN_DIR"])
        for node in self.coordinators:
            if node != self.leader:
                self.nodes[node].terminate()
                self.nodes[node].wait(timeout=8)
        active = self.nodes[self.leader]
        active.terminate()
        assert active.wait(timeout=10) == 0
        assert not any(self.listening(node) for node in self.coordinators)
        self.leader = "coordinator"
        self.config = self.configs[self.leader]
        self.start(self.leader, binaries=previous)
        cli.wait_for(lambda: len(cli.ok_invoke(self.config, "process.health", {})["workers"]) == 4,
                     30, "single-writer rollback")
        assert self.get("ha")["members"][0]["appliedSeq"] == seq
        self.compare(["orders"])
        self.nodes[self.leader].terminate()
        assert self.nodes[self.leader].wait(timeout=10) == 0
        self.start(self.leader)
        self.epoch += 1
        for node in self.coordinators[1:]:
            self.standby(node)
        cli.wait_for(self.ready, 30, "HA restored")
        assert self.get("ha")["members"][0]["appliedSeq"] == seq
        self.invoke("ha", "resume")
        self.sql("source", "UPDATE orders SET label='upgraded' WHERE id=17")
        self.caught_up("upgraded")
        self.invoke("ha", "pause")
        restored = self.wait("ha", lambda r: r["status"] == "paused")["members"][0]
        assert not restored["pendingOutput"] and restored["appliedSeq"] > seq
        assert self.sql("target", "SELECT COUNT(*) FROM effects") == "5"
        digest = hashlib.sha256((previous / "flowra-coordinator").read_bytes()).hexdigest()
        return dict(previousSha256=digest, restoredEpoch=self.epoch,
                    resumedSeq=restored["appliedSeq"], externalUpdates=5)

    def verify(self):
        self.samples = []
        for node in self.coordinators[1:]:
            self.standby(node)
        assert self.ready()
        self.setup_tables(["orders"], 60000)
        self.sql("target", "CREATE TABLE effects(label VARCHAR(128)) ENGINE=InnoDB;"
                 "CREATE TRIGGER audit_p09 AFTER UPDATE ON orders FOR EACH ROW "
                 "INSERT INTO effects VALUES (NEW.label)")
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True)
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"].get("ranges") and r["progress"]["activeJobId"])
        self.switch("range_dispatch", "kill")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        self.compare(["orders"])
        self.commit_window("true", "kill", "before_decision")
        self.sql("target", "CREATE TRIGGER slow BEFORE UPDATE ON orders FOR EACH ROW SET @hold=SLEEP(4)")
        self.sql("source", "START TRANSACTION; UPDATE orders SET label='during_commit' WHERE id=17;"
                 "DELETE FROM orders WHERE id=33; INSERT INTO orders VALUES(90000,'extra'); COMMIT")
        self.wait("ha.t0", lambda r: r["progress"]["checkpoint"]["pendingOutput"] and
                  self.sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                           "WHERE STATE='User sleep'") == "1")
        self.switch("pending_target", "network")
        self.sql("target", "DROP TRIGGER slow")
        self.caught_up("during_commit")
        self.commit_window("false", "kill", "after_target_commit")
        self.switch("suspended_leader", "pause")
        self.sql("source", "UPDATE orders SET label='after_resume' WHERE id=17")
        self.caught_up("after_resume")
        self.switch("handover", "resign")
        self.invoke("ha", "pause")
        record = self.wait("ha", lambda r: r["status"] == "paused")["members"][0]
        assert not record["pendingOutput"]
        seq = record["appliedSeq"]
        ledger = self.sql("target", "SELECT COUNT(*),COUNT(DISTINCT handle),MAX(seq) FROM "
                          "_flowra_sink_batches WHERE sink_id='flowra_p05.orders'")
        assert list(map(int, ledger.split())) == [seq] * 3, (seq, ledger)
        assert self.sql("target", "SELECT COUNT(*) FROM effects") == "4"
        self.compare(["orders"])
        summary = dict(samples=self.samples, seconds=percentiles([s["seconds"] for s in self.samples]),
                       workers=4, rows=60000, ledgerSeq=seq, externalUpdates=4, differences=0,
                       topology="WSL2 Docker 7 node network namespaces, TLS PostgreSQL/RustFS/MySQL x2")
        summary["rollback"] = self.rollback(seq)
        summary["transfer"] = self.transfers()
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(summary, indent=2) + "\n")
        print(summary["seconds"], "passed")


if __name__ == "__main__":
    Failover().run()
