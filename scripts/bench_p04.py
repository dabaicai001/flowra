"""Local P04 hot snapshot / fixed-cursor replay comparison. Never a deployment path.

Run 'f13' and 'rust' separately. Only the historical run uses the frozen
Python connector and its dependencies. Each gets its own disposable database.
"""
import hashlib
import json
import math
import os
import secrets
import select
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path

import test_p04_mysql_source as fixture

ROWS = 50_000
PHASES = [("warmup", 1, 1), ("steady1", 1, 4), ("steady2", 1, 4),
          ("steady3", 1, 4), ("saturation", 4, 3)]
LEGACY_SHA = "9ba0de4d0443f5f7688ce1c7a8695796c121a3eb0e023b7e7931000117ac772d"


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def sql(container, password, statement):
    return fixture.run(
        ["docker", "exec", "-i", "-e", "MYSQL_PWD", container, "mysql", "--protocol=tcp", "-N", "-uroot"],
        env=dict(os.environ, MYSQL_PWD=password), input_data=statement.encode(),
    ).stdout.decode().strip()


class Historical:
    def __init__(self, stack, port, password):
        self.stage = Path(stack.enter_context(tempfile.TemporaryDirectory(dir="/var/tmp")))
        self.plugin = self.stage / "plugin.py"
        data = (fixture.ROOT / "connectors/mysql-source/plugin.py").read_bytes().replace(b"\r\n", b"\n")
        require(hashlib.sha256(data).hexdigest() == LEGACY_SHA, "expected F13 07140f8")
        self.plugin.write_bytes(data)
        self.plugin.chmod(0o400)
        self.profile = os.memfd_create("f13")
        stack.callback(os.close, self.profile)
        os.write(self.profile, json.dumps({"flowra": dict(
            port=port, database="flowra_p04", stage=str(self.stage),
            user="baseline", password=password,
        )}).encode())
        self.handles = []

    def call(self, request):
        request["apiVersion"] = "v1"
        payload = json.dumps(request).encode()
        usage = self.stage / "usage"
        env = dict(os.environ, FLOWRA_SOURCE_PROFILES=f"/proc/self/fd/{self.profile}")
        result = subprocess.run(
            ["/usr/bin/time", "-o", usage, "-f", "%U %S %M", sys.executable, self.plugin],
            pass_fds=(self.profile,), env=env, input=payload, stdout=subprocess.PIPE,
            timeout=120, check=True,
        )
        user, system, peak = map(float, usage.read_text().split())
        return json.loads(result.stdout), len(payload), user + system, int(peak)

    def verify(self):
        with closing(sqlite3.connect(f"file:{self.stage}/snapshots.sqlite?mode=ro", uri=True)) as db:
            for kind, handle in self.handles:
                if kind == "snapshot":
                    pages = db.execute("SELECT data FROM shards WHERE handle=? ORDER BY seq", (handle,))
                    rows = (json.loads(line)[1] for (page,) in pages for line in page.splitlines())
                else:
                    changes = db.execute("SELECT data FROM cdc_changes WHERE handle=? ORDER BY tx,seq", (handle,))
                    rows = (json.loads(data)["after"][1] for (data,) in changes)
                count = 0
                for row in rows:
                    require(row == {"id": count, "note": "x" * 64}, "F13 row mismatch")
                    count += 1
                require(count == ROWS, "F13 count mismatch")


class Native:
    def __init__(self, stack, env):
        paths = {k: env[k] for k in ("FLOWRA_VAULT", "FLOWRA_VAULT_KEY_FILE", "FLOWRA_NATIVE_PROFILES")}
        self.child = subprocess.Popen([fixture.BIN / "flowra-mysql-source"], env=paths,
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        stack.callback(self.close)
        self.proc = Path(f"/proc/{self.child.pid}")
        self.handles = []
        self.seq = 0

    def close(self):
        self.child.stdin.close()
        try:
            require(self.child.wait(timeout=5) == 0, "native process failed")
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
            raise
        finally:
            self.child.stdout.close()

    def cpu(self):
        fields = (self.proc / "stat").read_text().split()
        return sum(map(int, fields[13:15])) / os.sysconf("SC_CLK_TCK")

    def call(self, request):
        self.seq += 1
        request.update(apiVersion="native-v1", id=self.seq)
        payload = json.dumps(request).encode()
        start = self.cpu()
        self.child.stdin.write(len(payload).to_bytes(4, "big") + payload)
        self.child.stdin.flush()
        stream = self.child.stdout
        require(select.select([stream], [], [], 120)[0], "native timeout")
        size = int.from_bytes(stream.read(4), "big")
        require(0 < size <= 4 * 1024 * 1024, "invalid response length")
        response = json.loads(stream.read(size))
        require(response["id"] == self.seq and response["apiVersion"] == "native-v1", "frame mismatch")
        peak = next(int(line.split()[1]) for line in (self.proc / "status").read_text().splitlines()
                    if line.startswith("VmHWM:"))
        return response, len(payload) + 4, self.cpu() - start, peak


def request(client, cursor, name):
    body = dict(operation="snapshot", input={"snapshotId": name},
                config=dict(profile="flowra", table="bench", shard_rows=10_000,
                            cdc=cursor, follow_seconds=0))
    start = time.perf_counter_ns()
    response, size, cpu, peak = client.call(body)
    elapsed = (time.perf_counter_ns() - start) // 1000
    require(response["ok"], response.get("error"))
    return response["result"]["snapshot"], [elapsed, round(cpu * 1000), peak, size]


def measure(clients, cursors, high):
    records = []
    for kind in ("snapshot", "cdc"):
        for phase, width, repeats in PHASES:
            def lane(index):
                samples = []
                for n in range(repeats):
                    cursor = cursors[index] if kind == "cdc" else ""
                    name = "empty" if cursor else f"{phase}-{index}-{n}"
                    result, sample = request(clients[index], cursor, name)
                    if cursor:
                        pos = result["position"]
                        require(result["changes"] == ROWS and result["transactions"] == 5
                                and result["parent"] == cursor
                                and (pos["file"], pos["offset"]) == high, "CDC mismatch")
                    else:
                        require(result["rowCount"] == ROWS and result["shardCount"] == 5, "snapshot mismatch")
                    clients[index].handles.append((kind, result["handle"]))
                    samples.append(sample)
                return samples

            with ThreadPoolExecutor(max_workers=width) as workers:
                start = time.perf_counter_ns()
                lanes = list(workers.map(lane, range(width)))
                elapsed = (time.perf_counter_ns() - start) // 1000
            records.append(dict(kind=kind, phase=phase, wall_us=elapsed, lanes=lanes))
            print(kind, phase, elapsed, file=sys.stderr, flush=True)
    return records


def run_bench(container, password, clients, env=None):
    def query(statement):
        return sql(container, password, "USE flowra_p04; " + statement)

    query("CREATE TABLE bench (id INT PRIMARY KEY, note VARCHAR(64) NOT NULL) ENGINE=InnoDB")
    cursors = [request(client, "start", "empty")[0]["handle"] for client in clients]
    for first in range(0, ROWS, 10_000):
        values = ",".join(f"({i},REPEAT('x',64))" for i in range(first, first + 10_000))
        query("INSERT INTO bench VALUES " + values)
    name, offset, *_ = query("SHOW MASTER STATUS").split("\t")
    records = measure(clients, cursors, (name, int(offset)))
    handles = [pair for client in clients for pair in client.handles]
    require(len(set(h for _, h in handles)) == len(handles), "duplicate handle")
    if env is None:
        for client in clients:
            client.verify()
    else:
        verification = fixture.run(["cargo", "test", "--locked", "--release", "-p", "flowra-mysql-source",
                     "--test", "verify_bench", "--", "--ignored", "--nocapture"],
                    env=dict(env, FLOWRA_P04_HANDLES=json.dumps(handles)), cwd=fixture.ROOT, timeout=600)
        marker = f"verified={len(handles)} max_chunk_bytes="
        require(marker in verification.stdout.decode(), "missing independent readback")
        print(verification.stdout.decode(), file=sys.stderr)
    return dict(source="rust" if env else "f13", mysql=query("SELECT VERSION()"),
                rows=ROWS, verified=len(handles), records=records)


def rust(env):
    root = env.pop("FLOWRA_P04_ROOT_PASSWORD")
    with ExitStack() as stack:
        clients = [Native(stack, env) for _ in range(4)]
        report = run_bench(env["FLOWRA_P04_MYSQL_CONTAINER"], root, clients, env)
    print(json.dumps(report))


def historical():
    with ExitStack() as stack:
        root, password = secrets.token_hex(20), secrets.token_hex(20)
        db = fixture.Docker("flowra-f13-bench-" + secrets.token_hex(6))
        port = fixture.free_port()
        fixture.run(["docker", "run", "-d", "--rm", "--name", db.name, "-e", "MYSQL_ROOT_PASSWORD",
                     "-p", f"127.0.0.1:{port}:3306", "mysql:8.0", "--server-id=1", "--log-bin=mysql-bin",
                     "--binlog-row-metadata=FULL", "--gtid-mode=ON", "--enforce-gtid-consistency=ON",
                     "--binlog-expire-logs-seconds=3600", "--max-allowed-packet=268435456"],
                    env=dict(os.environ, MYSQL_ROOT_PASSWORD=root))
        stack.callback(db.remove)
        fixture.wait_until(lambda: sql(db.name, root, "SELECT 1") == "1", 120, "historical MySQL")
        fixture.wait_tcp(port, 30, "historical MySQL TCP")
        sql(db.name, root, f"""
            CREATE DATABASE flowra_p04 CHARACTER SET utf8mb4;
            CREATE USER 'baseline'@'%' IDENTIFIED WITH mysql_native_password BY '{password}';
            GRANT SELECT ON flowra_p04.* TO 'baseline'@'%';
            GRANT REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO 'baseline'@'%';
        """)
        clients = [Historical(stack, port, password) for _ in range(4)]
        report = run_bench(db.name, root, clients)
    print(json.dumps(report))


def summarize(report):
    require(report["rows"] == ROWS and report["verified"] == 50, "unexpected scale")
    expected = [(kind, *phase) for kind in ("snapshot", "cdc") for phase in PHASES]
    groups = {}
    for record, (kind, phase, width, repeats) in zip(report["records"], expected, strict=True):
        lanes = record["lanes"]
        require((record["kind"], record["phase"]) == (kind, phase)
                and len(lanes) == width and all(len(lane) == repeats for lane in lanes),
                "wrong phase or incomplete samples")
        samples = [sample for lane in lanes for sample in lane]
        require(all(len(s) == 4 and all(isinstance(v, int) and v > 0 for v in s) for s in samples)
                and record["wall_us"] >= max(sum(s[0] for s in lane) for lane in lanes),
                "invalid timing or resource sample")
        if phase == "warmup":
            continue
        key = kind + ("_steady" if width == 1 else "_saturation")
        group = groups.setdefault(key, {"wall": 0, "samples": []})
        group["wall"] += record["wall_us"]
        group["samples"].extend(samples)
    result = {}
    for name, group in groups.items():
        samples = group["samples"]
        latency = sorted(s[0] for s in samples)
        rows = ROWS * len(samples)
        result[name] = dict(
            rows_s=rows * 1_000_000 / group["wall"],
            cpu_ns_row=sum(s[1] for s in samples) * 1_000_000 / rows,
            peak_kib=max(s[2] for s in samples), max_request_bytes=max(s[3] for s in samples),
            p_ms=[latency[math.ceil(p * len(samples)) - 1] / 1000 for p in (0.5, 0.95, 0.99)],
        )
    return result


def compare(old, new):
    a, b = [json.loads(Path(path).read_text()) for path in (old, new)]
    require((a["source"], b["source"]) == ("f13", "rust") and a["mysql"] == b["mysql"],
            "incompatible benchmarks")
    baseline, candidate = summarize(a), summarize(b)
    ok = True
    for key, current in candidate.items():
        previous = baseline[key]
        ratio = current["rows_s"] / previous["rows_s"]
        ok &= ratio >= 5 and current["cpu_ns_row"] < previous["cpu_ns_row"]
        print(json.dumps(dict(workload=key, f13=previous, rust=current, ratio=ratio)))
    if not ok:
        sys.exit("local throughput or CPU gate missed")


if __name__ == "__main__":
    if sys.argv[1:] == ["rust"] and fixture.RELEASE:
        fixture.with_services(rust)
    elif sys.argv[1:] == ["f13"]:
        historical()
    elif len(sys.argv) == 4 and sys.argv[1] == "compare":
        compare(*sys.argv[2:])
    else:
        sys.exit("use bench_p04.py f13 or FLOWRA_P04_RELEASE=1 bench_p04.py rust")
