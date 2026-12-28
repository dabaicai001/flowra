"""Isolated P11 operations drill. RPO=0 confirmed batches, offline RTO <=120 s."""
import contextlib
import http.server
import json
import os
import secrets
import ssl
import subprocess
import threading
import time
import urllib.request
from pathlib import Path

from p11_restore import restore
from test_p07_cluster import BIN, ROOT, WORKERS, cli, p04
from test_p10_cluster import Lifecycle


class Operations(Lifecycle):
    def connect(self, profiles, source, target, tls):
        self.target = target.name
        super().connect(profiles, source, target, tls)

    def storage(self, root, pki, password, access, secret, bucket):
        self.fixture_ca = pki
        self.s3_env = dict(RUSTFS_ACCESS_KEY=access, RUSTFS_SECRET_KEY=secret,
                           RUSTFS_CONSOLE_ENABLE="false", RUSTFS_TLS_PATH="/tls")
        return super().storage(root, pki, password, access, secret, bucket)

    def configure(self):
        super().configure()
        self.marker = secrets.token_hex(32)
        p04.security(["vault-set", str(self.root/"vault.json"), "--key-file",
                      str(self.root/"vault.key"), "--name", "monitor-token"],
                     stdin=(self.marker+"\n").encode())
        for path in self.configs.values():
            config = json.loads(path.read_text())
            config["storage"]["audit"] = dict(hot_events=100, max_events=10000, dry_run=False)
            config["management"]["identities"]["monitor"] = dict(role="viewer", tokenSecret="monitor-token")
            path.write_text(json.dumps(config))

    def collect(self):
        env = dict(os.environ, FLOWRA_CONFIG=str(self.config), FLOWRA_IDENTITY="monitor",
                   PATH=str(BIN)+":"+os.environ["PATH"])
        output = self.directory / "flowra.prom"
        trace = subprocess.check_output(["bash", "ops/collect.sh", output, "ha.t0"],
                                        text=True, timeout=20, env=env)
        assert self.marker not in trace + output.read_text()
        data = json.loads(trace)
        assert data["ready"] and data["live"] and data["nodeId"] == self.leader
        assert data["traces"][0]["runId"] and data["traces"][0]["syncId"] == "ha.t0"
        return data["traces"][0]

    def alerts(self):
        with urllib.request.urlopen(self.url + "/api/v1/alerts", timeout=2) as response:
            return {item["labels"]["alertname"] for item in json.load(response)["data"]["alerts"]
                    if item["state"] == "firing"}

    def expect(self, *names, cleared=False):
        def matches():
            fired = self.alerts()
            return fired.isdisjoint(names) if cleared else fired.issuperset(names)
        cli.wait_for(matches, 18, "cleared" if cleared else str(names))
        if "FlowraCapacity" in names:
            status = "resolved" if cleared else "firing"
            cli.wait_for(lambda: status in self.receipts, 18, "Alertmanager webhook " + status)
        self.events.append(dict(alerts=list(names), cleared=cleared))
        print(self.events[-1])

    @contextlib.contextmanager
    def notifications(self):
        # Only the isolated fixture bridge receives notifications. A dedicated
        # CA-issued leaf authenticates the receiver. Keep only transition names.
        address = self.ip(1)
        pki = self.fixture_ca
        if not self.receiver_issued:
            p04.security(["pki-issue", str(pki), "--node", "receiver", "--role", "worker",
                          "--dns", "receiver.internal", "--ip", address, "--validity-days", "2"])
            self.receiver_issued = True
        cert, key = self.root / "receiver.pem", self.root / "receiver.key"
        for command, ext, output in [("x509", "der", cert), ("pkey", "key", key)]:
            subprocess.run(["openssl", command, "-inform", "DER", "-in", pki / f"nodes/receiver.{ext}",
                            "-out", output], check=True)
        receipts = self.receipts
        route = "/" + secrets.token_hex(24)

        class Receiver(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                self.connection.settimeout(3)
                length = int(self.headers.get("Content-Length", "0"))
                if self.path != route or not 0 < length <= 65536:
                    return self.send_error(400)
                received = json.loads(self.rfile.read(length))
                for alert in received["alerts"]:
                    if alert["labels"]["alertname"] == "FlowraCapacity":
                        receipts.append(alert["status"])
                self.send_response(204)
                self.end_headers()

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_3
        context.load_cert_chain(cert, key)
        with http.server.ThreadingHTTPServer((address, 0), Receiver) as server:
            server.socket = context.wrap_socket(server.socket, server_side=True)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                hook = dict(url=f"https://{address}:{server.server_port}{route}", send_resolved=True,
                            http_config=dict(tls_config=dict(ca_file=str(self.root / "tls/ca.pem"))))
                config = dict(route=dict(receiver="fixture", group_by=["alertname"],
                                         group_wait="0s", group_interval="1s", repeat_interval="1m"),
                              receivers=[dict(name="fixture", webhook_configs=[hook])])
                path = self.root / "notifications.json"
                path.write_text(json.dumps(config))
                yield path
            finally:
                server.shutdown()
                thread.join(timeout=5)

    @contextlib.contextmanager
    def monitoring(self):
        self.directory = self.root / "textfiles"
        self.directory.mkdir(exist_ok=True)
        self.collect()
        # Local disposable monitoring processes only. Each Flowra hop uses TLS.
        exporter = f"127.0.0.1:{cli.free_port()}"
        prometheus = f"127.0.0.1:{cli.free_port()}"
        manager = f"127.0.0.1:{cli.free_port()}"
        self.url = "http://" + prometheus
        config = self.root / "prometheus.json"
        config.write_text(json.dumps({"global": dict(scrape_interval="1s", scrape_timeout="900ms",
                                                      evaluation_interval="1s"),
                                     "alerting": dict(alertmanagers=[dict(static_configs=[dict(targets=[manager])])]),
                                     "rule_files": [str(ROOT / "ops/flowra.rules.yml")],
                                     "scrape_configs": [dict(job_name="flowra",
                                                             static_configs=[dict(targets=[exporter])])]}))
        with contextlib.ExitStack() as stack:
            notifications = stack.enter_context(self.notifications())
            processes = []
            for args in [["prometheus-alertmanager", "--cluster.listen-address=",
                          f"--web.listen-address={manager}", f"--config.file={notifications}",
                          f"--storage.path={self.root}/alert-data"],
                         ["prometheus-node-exporter", "--collector.disable-defaults",
                          "--collector.textfile", f"--collector.textfile.directory={self.directory}",
                          f"--web.listen-address={exporter}"],
                         ["prometheus", f"--config.file={config}", f"--web.listen-address={prometheus}",
                          f"--storage.tsdb.path={self.root}/tsdb"]]:
                proc = subprocess.Popen(args, stdout=subprocess.DEVNULL)
                stack.callback(proc.wait, timeout=10)
                stack.callback(proc.terminate)
                processes.append(proc)
            def scraped():
                if any(proc.poll() is not None for proc in processes):
                    raise RuntimeError("monitoring process exited before first scrape")
                with urllib.request.urlopen(f"http://{manager}/-/ready", timeout=2) as status:
                    assert status.status == 200
                with urllib.request.urlopen(self.url + "/api/v1/query?query=flowra_ready", timeout=2) as r:
                    results = json.load(r)["data"]["result"]
                return any(row["metric"].get("instance") == exporter and
                           row["metric"].get("node") == self.leader and row["value"][1] == "1"
                           for row in results)
            cli.wait_for(scraped, 15, "current ready sample from Prometheus")
            yield processes

    def renew_workers(self, items):
        if items == 128:
            assert self.collect()["failed"]
            self.expect("FlowraCapacity", "FlowraResources", "FlowraSyncFailed")
        super().renew_workers(items)

    def commit_failure(self):
        self.sql("target", "CREATE TRIGGER block_update BEFORE UPDATE ON orders FOR EACH ROW "
                 "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture failure'")
        self.sql("source", "UPDATE orders SET label='blocked' WHERE id=17")
        self.wait("ha", lambda r: r["status"] == "failed")
        before = self.collect()
        assert before["pendingOutput"] and before["failed"] and before["jobId"]
        lag = self.get("ha.t0")["progress"]["lag"]
        assert lag["sourceGapBytes"] > 0 and lag["sourceCommitMs"] > 0
        assert lag["sourceToAckMs"] is None and not lag["clockInvalid"]
        self.pending_bytes = lag["sourceGapBytes"]
        self.expect("FlowraCommitFailed", "FlowraPendingChanges")
        assert self.sql("target", "SELECT COUNT(*) FROM effects") == "0"
        self.sql("target", "DROP TRIGGER block_update")
        self.invoke("ha", "resume")
        # Capture the confirming snapshot before the full-table comparison.
        # An idle source poll deliberately clears the current batch latency.
        confirmed = self.wait("ha.t0", lambda r: not r["progress"]["checkpoint"]["pendingOutput"], 30)
        progress = confirmed["progress"]
        assert progress["checkpoint"]["checkpointId"] == before["checkpointId"]
        self.ack = progress["lag"]
        assert self.ack["sourceCommitMs"] == lag["sourceCommitMs"] and not self.ack["clockInvalid"], self.ack
        assert self.ack["sourceGapBytes"] == 0 and self.ack["sourceToAckMs"] is not None, self.ack
        assert self.ack["sourceToAckMs"] >= 5000, self.ack
        self.caught_up("blocked")
        after = self.collect()
        assert not after["pendingOutput"] and after["checkpointId"] == before["checkpointId"]
        self.expect("FlowraCommitFailed", "FlowraPendingChanges", "FlowraSyncFailed", cleared=True)

    def gap(self):
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        before = self.get("ha.t0")["progress"]["applied"]
        self.sql("source", "UPDATE orders SET label='lost' WHERE id=17; FLUSH BINARY LOGS")
        current = self.sql("source", "SHOW MASTER STATUS").split()[0]
        assert current.startswith("mysql-bin.") and current.split(".")[-1].isdigit()
        self.sql("source", f"PURGE BINARY LOGS TO '{current}'")
        self.invoke("ha", "resume")
        self.wait("ha", lambda r: r["status"] == "failed")
        assert self.get("ha.t0")["progress"]["applied"] == before
        assert self.sql("target", "SELECT label FROM orders WHERE id=17") == "offline"
        self.collect()
        self.expect("FlowraLogGap", "FlowraSyncFailed")

    def verify(self):
        self.samples, self.events = [], []
        self.receipts = []
        self.receiver_issued = False
        for node in self.coordinators[1:]:
            self.standby(node)
        self.setup_tables(["orders"], 12000)
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True, poll_ms=None)
        poll_ms = self.get("ha.t0")["pollIntervalMs"]
        assert poll_ms == 50
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        self.compare(["orders"])
        for worker in WORKERS:
            sample = cli.ok_invoke(self.configs[worker], "process.observe", {})
            assert sample["ready"] and "flowra_transfer_in_flight_bytes" in sample["prometheus"]
        def oldest():
            return cli.ok_call(self.config, ["events", "list", "--limit", "1"])["items"][0]
        first = oldest()
        assert first["seq"] == 1
        for _ in range(200):
            cli.ok_invoke(self.config, "process.observe", {})
        def archived():
            return int(self.pg("SELECT count(*) FROM flowra_runtime_records "
                               "WHERE scope='management.audit.archive'"))
        cli.wait_for(lambda: archived() > 0, 20, "audit archive index")
        assert oldest() == first
        print("audit archive verified", archived())
        with self.monitoring() as processes:
            quota = self.quota()
            self.collect()
            self.expect("FlowraCapacity", "FlowraResources", "FlowraSyncFailed", cleared=True)
            self.sql("target", "CREATE TABLE effects(label VARCHAR(128)) ENGINE=InnoDB;"
                     "CREATE TRIGGER track AFTER UPDATE ON orders FOR EACH ROW "
                     "INSERT INTO effects VALUES (NEW.label)")
            self.commit_failure()
            self.switch("monitor", "kill")
            self.collect()
            self.expect("FlowraLeadershipChange")
            for proc in processes:
                proc.terminate()
                proc.wait(timeout=10)
            self.sql("source", "UPDATE orders SET label='unmonitored' WHERE id=17")
            self.caught_up("unmonitored")
            print("monitor outage reconciled")
        restored = restore(self)
        print("restored", restored)
        assert oldest() == first and archived() > 0
        with self.monitoring():
            self.gap()
        assert self.sql("target", "SELECT COUNT(*) FROM effects") == "3"
        assert all(self.marker not in path.read_text() for path in self.logs.values())
        assert self.receipts[0] == "firing" and "resolved" in self.receipts
        summary = dict(pollMs=poll_ms, alerts=self.events, capacityWebhook=self.receipts,
                       restore=restored, switches=self.samples, quota=quota,
                       audit=dict(archives=archived(), firstReconciled=True),
                       pendingBytes=self.pending_bytes, sourceToAckMs=self.ack["sourceToAckMs"],
                       batchAckMs=self.ack["endToEndLagMs"], plugins=self.plugins,
                       externalUpdates=3, monitorOutageReconciled=True, gapStopped=True, rows=12000)
        Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(summary, indent=2)+"\n")


if __name__ == "__main__":
    Operations().run()
