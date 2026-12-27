"""Compare two isolated runs of the same managed workload. Never load legacy plugins in Rust mode."""
import hashlib
import json
import os
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

from p07_scenarios import WORKERS, Scenarios, percentiles
from test_p07_cluster import BIN, cli
from test_p10_cluster import Lifecycle

F13 = "07140f8655a4fde3e01b26cec281a6cb7dd12e97"
ROWS = 12000
# Warm-up, three steady windows, large transactions and a queued burst.
LOAD = [(1, 1)] * 4 + [(10000, 1), (10000, 3)]


def measure(cluster):
    cluster.compare(["orders"])
    cluster.sql("target", "CREATE TABLE effects(kind CHAR(1), id BIGINT, label VARCHAR(128)) ENGINE=InnoDB;"
                "CREATE TRIGGER audit_update AFTER UPDATE ON orders FOR EACH ROW "
                "INSERT INTO effects VALUES ('U', NEW.id, NEW.label);"
                "CREATE TRIGGER audit_insert AFTER INSERT ON orders FOR EACH ROW "
                "INSERT INTO effects VALUES ('I', NEW.id, NEW.label);"
                "CREATE TRIGGER audit_delete AFTER DELETE ON orders FOR EACH ROW "
                "INSERT INTO effects VALUES ('D', OLD.id, OLD.label)")
    result = []
    expected = {}
    for window, (rows, burst) in enumerate(LOAD):
        samples = []
        cpu, _ = cluster.usage()
        start = time.monotonic()
        for n in range(5):
            labels = [f"w{window}_{n}_{k}" for k in range(burst)]
            expected.update(dict.fromkeys(labels, rows))
            before = time.monotonic()
            cluster.sql("source", "".join(f"UPDATE orders SET label='{label}' WHERE id<={rows};"
                                          for label in labels))
            cli.wait_for(lambda: cluster.sql("target", "SELECT label FROM orders WHERE id=1") == labels[-1],
                         30, "ordered visibility")
            ms = round((time.monotonic() - before)*1000, 2)
            assert 0 < ms <= 30000
            samples.append(ms)
        elapsed = time.monotonic() - start
        end, peak = cluster.usage()
        cluster.compare(["orders"])
        # Frozen F13 implements an update as DELETE followed by INSERT. Check
        # all three trigger channels, including the absence of extra effects.
        total = sum(expected.values())
        counts = cluster.sql("target", "SELECT kind,COUNT(*) FROM effects GROUP BY kind ORDER BY kind")
        assert counts == (f"D\t{total}\nI\t{total}" if isinstance(cluster, Legacy) else f"U\t{total}"), counts
        observed = cluster.sql("target", "SELECT label,COUNT(*),COUNT(DISTINCT id),MIN(id),MAX(id) "
                               "FROM effects WHERE kind!='D' GROUP BY label ORDER BY label")
        assert observed.splitlines() == [f"{key}\t{count}\t{count}\t1\t{count}"
                                         for key, count in sorted(expected.items())]
        entry = dict(rows=rows, burst=burst, latencyMs=samples, **percentiles(samples),
                     seconds=elapsed, rowsPerSecond=round(5*rows*burst/elapsed, 3), cpuMs=end-cpu, peakKiB=peak,
                     effects=total, triggerCounts=counts, differences=0)
        print(entry, flush=True)
        result.append(entry)
    return result


def save(kind, windows, *, poll_ms=300, **extra):
    path = Path(os.environ["FLOWRA_FIXTURE_SUMMARY"])
    report = dict(kind=kind, rows=ROWS, pollMs=poll_ms, windows=windows,
                  rowsPerSecond=[w["rowsPerSecond"] for w in windows[1:4]],
                  p99Ms=[w["p99"] for w in windows[1:4]], **extra)
    with path.open("x") as fp:
        json.dump(report, fp, indent=2)
        fp.write("\n")


class Candidate(Lifecycle):
    def configure(self):
        super().configure()
        for path in self.configs.values():
            config = json.loads(path.read_text())
            config["storage"]["audit"] = dict(hot_events=100, max_events=10000, dry_run=False)
            path.write_text(json.dumps(config))

    def verify(self):
        for node in self.coordinators[1:]:
            self.standby(node)
        self.setup_tables(["orders"], ROWS)
        # The frozen F13 comparison uses 300 ms. Exercise the product default separately.
        requested = os.environ.get("FLOWRA_P01B_POLL_MS", "300")
        assert requested in ("50", "300")
        self.prepare("ha", ["orders"], WORKERS, width=4, continuous=True,
                     poll_ms=None if requested == "50" else 300)
        actual = self.get("ha.t0")["pollIntervalMs"]
        assert actual == int(requested)
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0)
        windows = measure(self)
        self.invoke("ha", "pause")
        self.wait("ha", lambda r: r["status"] == "paused")
        self.compare(["orders"])
        save("rust", windows, poll_ms=actual, plugins=self.plugins, transfer=self.transfers(),
             binaries={n: hashlib.sha256((BIN/n).read_bytes()).hexdigest() for n in
                       ("flowra-worker", "flowra-coordinator", "flowra-mysql-source", "flowra-mysql-sink")})


class Legacy(Scenarios):
    def usage(self):
        ticks, peak = 0, 0
        for child in self.children:
            proc = Path(f"/proc/{child.pid}")
            ticks += sum(map(int, (proc/"stat").read_text().split()[13:15]))
            peak += int((proc/"status").read_text().split("VmHWM:")[1].split()[0])
        return round(ticks * 1000 / os.sysconf("SC_CLK_TCK")), peak

    def run(self, root, stack, directory):
        # Only accept the archived historical fixture and its unchanged plugins.
        for path, digest in [
            ("scripts/test_mysql_sync.py", "d00b26e0e1b5542e606614ea078e1f11747deeb5901c5f390c45b6f7cff9e3f8"),
            ("connectors/mysql-source/plugin.py", "9ba0de4d0443f5f7688ce1c7a8695796c121a3eb0e023b7e7931000117ac772d"),
            ("connectors/mysql-sink/plugin.py", "f08836c3d081c345f09ff6b6e69f006cc8f7d0d107a1bb45d2748b99536cc821"),
        ]:
            assert hashlib.sha256((root/path).read_bytes().replace(b"\r\n", b"\n")).hexdigest() == digest
        sys.path.insert(0, str(root/"scripts"))
        import test_mysql_sync as old
        from bench_p04 import fixture, sql
        assert old.ROOT == root
        old.BIN = root/"target/release"
        password = secrets.token_hex(24)
        servers = {}
        for role, variable in [("source", "FLOWRA_TEST_MYSQL_PORT"), ("target", "FLOWRA_F13_TARGET_PORT")]:
            service = fixture.Docker("flowra-f13-" + secrets.token_hex(8))
            port = fixture.free_port()
            fixture.run(["docker", "run", "-d", "--rm", "--name", service.name,
                         "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%",
                         "-p", f"127.0.0.1:{port}:3306", "mysql:8.0", "--server-id=1",
                         "--log-bin=mysql-bin", "--binlog-row-metadata=FULL",
                         "--gtid-mode=ON", "--enforce-gtid-consistency=ON"],
                        env=dict(os.environ, MYSQL_ROOT_PASSWORD=password))
            stack.callback(service.remove)
            fixture.wait_tcp(port, 120, "legacy MySQL")
            fixture.wait_until(lambda: sql(service.name, password, "SELECT 1") == "1", 90, "legacy ready")
            os.environ[variable] = str(port)
            servers[role] = service.name
        fd = os.memfd_create("f13-disposable")
        stack.callback(os.close, fd)
        os.write(fd, password.encode())
        os.environ.update(FLOWRA_DISPOSABLE_MYSQL="yes", FLOWRA_TEST_PASSWORD_FILE=f"/proc/self/fd/{fd}")
        _, _, source, target, *_ = stack.enter_context(old.database(directory))
        databases = dict(source=source, target=target)
        self.sql = lambda side, statement: sql(servers[side], password, f"USE {databases[side]};" + statement)
        for side in databases:
            self.sql(side, "DROP TABLE orders")
        self.setup_tables(["orders"], ROWS)
        subprocess.run([old.binary("examples/dev_cluster")], cwd=directory, check=True)
        address = f"127.0.0.1:{old.port()}"
        cluster = directory/"run/cluster"
        for path in cluster.glob("*.json"):
            config = json.loads(path.read_text())
            config["control"]["address"] = address
            path.write_text(json.dumps(config))

        def call(args, data=None, ready=False):
            proc = subprocess.run([old.binary("flowra"), *args, "--json"], cwd=directory,
                                  input=json.dumps(data).encode() if data else b"", capture_output=True, timeout=15)
            if ready and proc.returncode:
                return False
            response = json.loads(proc.stdout)
            assert response["ok"], response["error"]["code"]
            return response["result"]

        def invoke(operation, **data):
            return call(["invoke", operation, "--request-id", secrets.token_hex(8)], data)

        self.children = [stack.enter_context(old.process(directory, "flowra-coordinator", "--config",
                                                          cluster/"coordinator.json"))]
        old.wait(lambda: call(["capabilities"], ready=True))
        policies = {}
        for side, package, profile in [("source", old.SOURCE_PACKAGE, "profiles.json"),
                                       ("sink", old.SINK_PACKAGE, "sink-profiles.json")]:
            pin = invoke("plugins.install", path=str(package))["plugin"]
            path = directory/f"{side}-policy.json"
            path.write_text(json.dumps([dict(plugin={k: pin[k] for k in ("id", "version", "digest")},
                                             python=sys.executable, profiles=str(directory/profile))]))
            policies[side+"_policy"] = path
        self.children.append(stack.enter_context(old.process(directory, "flowra-worker", "--config",
                                                              cluster/"worker-a.json", **policies)))
        old.wait(lambda: call(["resources", "list", "node"])["items"])
        invoke("syncs.save", syncId="orders", name="orders", workerId="worker-a", table="orders",
               source=dict(plugin=old.SOURCE_PLUGIN, config=dict(profile="reader", shard_rows=1000)),
               target=dict(plugin=old.SINK_PLUGIN, config=dict(profile="writer", schema_policy="block")),
               pollIntervalMs=300)
        invoke("syncs.test", syncId="orders")

        def current():
            record = call(["resources", "get", "sync", "orders"])["resource"]
            assert record["status"] != "failed", record["progress"]["lastError"]["code"]
            return record

        old.wait(lambda: current()["mapping"]["status"] == "matched")
        invoke("syncs.save", syncId="orders", expectedRevision=current()["revision"], mapping={"confirmed": True})
        invoke("syncs.start", syncId="orders")
        old.wait(lambda: current()["progress"]["applied"]["seq"] >= 1)
        windows = measure(self)
        invoke("syncs.pause", syncId="orders")
        old.wait(lambda: current()["status"] == "paused")
        self.compare(["orders"])
        save("f13", windows, baseline=F13)


def compare(paths):
    a, b = [json.loads(Path(path).read_text()) for path in paths]
    assert a["kind"] == "f13" and a["baseline"] == F13 and b["kind"] == "rust"
    for report in (a, b):
        assert report["rows"] == ROWS and report["pollMs"] == 300
        assert len(report["windows"]) == len(LOAD)
        effects = 0
        for window, (rows, burst) in zip(report["windows"], LOAD, strict=True):
            effects += 5*rows*burst
            assert (window["rows"], window["burst"]) == (rows, burst)
            assert window["effects"] == effects and window["differences"] == 0
            assert window["triggerCounts"] == (f"D\t{effects}\nI\t{effects}" if report is a
                                               else f"U\t{effects}")
            assert window["cpuMs"] >= 0 and window["peakKiB"] > 0 and window["rowsPerSecond"] > 0
            assert len(window["latencyMs"]) == 5 and all(0 < n <= 30000 for n in window["latencyMs"])
            assert window["seconds"] * 1000 + 0.025 >= sum(window["latencyMs"])
            assert window["rowsPerSecond"] == round(5*rows*burst/window["seconds"], 3)
            assert all(window[k] == v for k, v in percentiles(window["latencyMs"]).items())
        for metric, field in [("rowsPerSecond", "rowsPerSecond"), ("p99Ms", "p99")]:
            assert report[metric] == [w[field] for w in report["windows"][1:4]]
            assert all(n > 0 for n in report[metric])
    assert len(b["transfer"]) == 4
    for item in b["transfer"].values():
        assert item["failures"] == 0 and 0 <= item["peakInFlightBytes"] <= 16777216
        assert 0 <= item["cacheBytes"] <= 67108864 and item["backpressure"] >= 0
    def rate(report):
        return statistics.median(5/w["seconds"] for w in report["windows"][1:4])
    speed = rate(b) / rate(a)
    latency = statistics.median(b["p99Ms"]) / statistics.median(a["p99Ms"])
    print(json.dumps(dict(steadySpeedup=speed, p99Ratio=latency, releaseAuthorized=False)))
    if speed < 3 or latency > 1/3:
        raise SystemExit("P01b steady gate missed")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions required")
    if sys.argv[1:] == ["rust"]:
        assert os.environ.get("FLOWRA_CGROUP_ROOT") and os.environ.get("FLOWRA_P05_RELEASE") == "1"
        Candidate().run()
    elif len(sys.argv) == 3 and sys.argv[1] == "f13":
        with ExitStack() as cleanup:
            work = Path(cleanup.enter_context(tempfile.TemporaryDirectory(prefix="flowra-f13-")))
            Legacy().run(Path(sys.argv[2]).resolve(), cleanup, work)
    elif len(sys.argv) == 4 and sys.argv[1] == "compare":
        compare(sys.argv[2:])
    else:
        raise SystemExit("expected f13 ARCHIVED_ROOT, rust, or compare F13_JSON RUST_JSON")
