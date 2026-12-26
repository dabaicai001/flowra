"""R19. Run only against a fresh, disposable P09 topology.

Freeze before injection: no loss of confirmed commits, no duplicate trigger
effects. Allow 30 s for Coordinator takeover and 120 s for reconciliation
including external promotion, cache loss and the object storage outage.
"""
import json
import os
import shutil
import socket
import subprocess
import time
from pathlib import Path

from test_p07_cluster import WORKERS, cli, docker
from test_p09_cluster import Failover


class StorageFailover(Failover):
    def storage(self, root, pki, password, access, secret, bucket):
        result = super().storage(root, pki, password, access, secret, bucket)
        self.primary = self.name + "-pg"
        self.replica = self.name + "-replica"
        cli.wait_for(lambda: subprocess.run(
            ["docker", "exec", self.primary, "pg_isready", "-h", self.ip(20),
             "-U", "flowra", "-d", "postgres", "-q"], timeout=5).returncode == 0,
            30, "PostgreSQL network listener")
        shutil.copyfile(root / "tls/ca.pem", root / "postgres/ca.pem")
        docker("exec", self.primary, "sh", "-ec",
               'echo "hostssl replication flowra $1/32 scram-sha-256" >> "$PGDATA/pg_hba.conf"',
               "configure", self.ip(24))
        self.pg("SELECT pg_reload_conf()")
        self.container("replica", 24, "--user", "postgres", "-v", f"{root}/postgres:/tls:ro",
                       "-e", "PGPASSWORD", "-e", "PGSSLROOTCERT=/tls/ca.pem",
                       "-e", "PGSSLMODE=verify-full", "--entrypoint", "sh", "postgres:16-alpine",
                       "-ec", """
            chmod 0700 "$PGDATA"
            pg_basebackup -w -h "$1" -U flowra -X stream -D "$PGDATA"
            touch "$PGDATA/standby.signal"
            exec postgres -c "primary_conninfo=host=$1 user=flowra application_name=p09_replica sslmode=verify-full sslrootcert=/tls/ca.pem" \
                -c ssl=on -c ssl_cert_file=/tls/server.crt -c ssl_key_file=/tls/server.key
        """, "replicate", self.ip(20), env=dict(os.environ, PGPASSWORD=password))
        # Install the primary-only policy after the base backup. Copying it
        # into the standby would make promotion wait for its own replica ID.
        cli.wait_for(lambda: self.pg("SELECT count(*) FROM pg_stat_replication "
                                     "WHERE application_name='p09_replica' AND state='streaming'") == "1",
                     30, "physical backup and WAL receiver")
        self.pg("ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (p09_replica)'")
        self.pg("SELECT pg_reload_conf()")
        cli.wait_for(lambda: self.pg("SELECT count(*) FROM pg_stat_replication r JOIN pg_stat_ssl s "
                                     "USING(pid) WHERE s.ssl AND r.sync_state='sync' AND "
                                     "r.state='streaming'") == "1", 30, "synchronous TLS replica")
        print("synchronous TLS standby ready")
        return result

    def pg(self, query):
        return docker("exec", self.primary, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                      "-U", "flowra", "-d", "postgres", "-c", query)

    def decision(self):
        return self.pg("""
            SELECT jsonb_build_array(value->'runtime'->'checkpoint',
              value->'runtime'->'sourcePosition',value->'runtime'->'sourceHandle',
              value->'source'->'plugin',value->'target'->'plugin')
            FROM flowra_runtime_records WHERE scope='management.sync' AND key='ha.t0'
        """)

    def promote(self):
        # The old primary is powered off. The stable service IP is assigned
        # to the promoted replica only after the old writer is isolated.
        assert docker("inspect", self.primary, "-f", "{{.State.Running}}") == "false"
        self.primary = self.replica
        assert self.pg("SELECT pg_promote(true, 10)") == "t"
        assert self.pg("SELECT pg_is_in_recovery()") == "f"
        assert self.pg("SHOW synchronous_standby_names") == ""
        docker("network", "disconnect", self.name, self.replica)
        docker("network", "connect", "--ip", self.ip(20), self.name, self.replica)

    def verify(self):
        for node in self.coordinators[1:]:
            self.standby(node)
        assert self.ready()
        self.setup_tables(["orders"], 12000)
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True)
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        self.compare(["orders"])
        self.sql("target", "CREATE TABLE effects(label VARCHAR(128)) ENGINE=InnoDB;"
                 "CREATE TRIGGER audit_p09 AFTER UPDATE ON orders FOR EACH ROW "
                 "INSERT INTO effects VALUES (NEW.label);"
                 "CREATE TRIGGER slow BEFORE UPDATE ON orders FOR EACH ROW SET @hold=SLEEP(12)")
        self.sql("source", "UPDATE orders SET label='r19' WHERE id=17")
        self.wait("ha.t0", lambda r: r["progress"]["checkpoint"]["pendingOutput"] and
                  self.sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                           "WHERE STATE='User sleep'") == "1")
        pending = self.decision()
        assert json.loads(pending)[0]["pendingOutput"]
        # Crash after a durable decision and during a real target transaction.
        start = time.monotonic()
        self.nodes[self.leader].kill()
        docker("kill", self.primary)
        s3 = self.name + "-s3"
        docker("network", "disconnect", self.name, s3)
        for proc in self.nodes.values():
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=8)
        self.promote()
        assert self.decision() == pending
        # Simulate a supervisor restarting processes with fresh caches.
        for name, path in self.configs.items():
            config = json.loads(path.read_text())
            config["storage"]["cache_dir"] = "fresh-" + name
            path.write_text(json.dumps(config))
        self.leader = "coord-b"
        self.config = self.configs[self.leader]
        self.start(self.leader)
        self.epoch += 1
        for node in self.coordinators:
            if node != self.leader:
                self.standby(node)
        with socket.socket() as sock:
            sock.settimeout(0.4)
            assert sock.connect_ex((self.ip(21), 9000)) != 0
        assert self.decision() == pending
        assert self.sql("target", "SELECT COUNT(*) FROM effects") == "0"
        docker("network", "connect", "--ip", self.ip(21), self.name, s3)
        for node in WORKERS:
            self.start(node)
        cli.wait_for(self.ready, 30, "workers after promotion")
        elapsed = time.monotonic() - start
        assert elapsed <= 30, elapsed
        self.sql("target", "DROP TRIGGER slow")
        self.caught_up("r19")
        self.invoke("ha", "pause")
        final = self.wait("ha", lambda r: r["status"] == "paused")["members"][0]
        assert not final["pendingOutput"]
        seq = final["appliedSeq"]
        ledger = self.sql("target", "SELECT COUNT(*),COUNT(DISTINCT handle),MAX(seq) FROM "
                          "_flowra_sink_batches WHERE sink_id='flowra_p05.orders'")
        assert list(map(int, ledger.split())) == [seq] * 3
        recovered = time.monotonic() - start
        assert recovered <= 120, recovered
        summary = dict(standby="PostgreSQL 16 TLS synchronous streaming", rows=12000,
                       restoredEpoch=self.epoch, takeoverSeconds=round(elapsed, 3),
                       reconciledSeconds=round(recovered, 3), pendingDecisionPreserved=True,
                       ledgerSeq=seq, externalUpdates=1, differences=0)
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(summary, indent=2) + "\n")
        print(summary)


if __name__ == "__main__":
    StorageFailover().run()
