#!/usr/bin/env python3
"""A5 fault and recovery semantics for the resident stream worker.

Suites (real Docker services, disposable test data):
  pg         PostgreSQL TLS staging/source: connection termination, server
             restart, restart while a stream_runs/batches transaction is in
             flight, read-only database refusal, then recovery by resubmission.
  blackhole  Drop worker<->PostgreSQL packets and measure whether the worker
             stops with a bounded error instead of blocking indefinitely.
  state      Near-16 MiB run state: successful commits close to the limit,
             explicit stream_state_full failure beyond it with rollback, status
             and drain still usable, retry still refused.
  coord      Continuous-v1 job scheduled on a development 1C+2W cluster:
             kill the Coordinator while streaming, verify the plugin session
             stops and the stream does not advance, restart the Coordinator,
             resubmit on another Worker, and check gap/duplicate-free resume.

The script re-executes itself inside `systemd-run -p Delegate=yes` so the
Coordinator suite's Workers can create real cgroup v2 leaf groups.

Run from WSL2/Linux (root, Docker, systemd):
    FLOWRA_F16_BIN_DIR=/root/flowra-f20-target/release \\
    FLOWRA_STREAM_FAULTS_SUMMARY=/root/flowra-e2e/stream-faults-summary.json \\
    python3 -B scripts/test_stream_faults.py

Environment:
    FLOWRA_F16_BIN_DIR             directory with flowra, flowra-coordinator,
                                   flowra-worker, flowra-stream-worker and
                                   examples/dev_cluster
    FLOWRA_STREAM_FAULTS_SUMMARY   optional JSON summary output path
    FLOWRA_STREAM_FAULTS_SUITE     pg | blackhole | state | coord | all (default all)
    FLOWRA_FAULTS_WORKER_BIN       optional overriding flowra-stream-worker binary
                                   (used to record pre-fix legacy behaviour)
    FLOWRA_FAULTS_BLACKHOLE_WAIT   seconds to wait for a bounded error (default 30)
    FLOWRA_STREAM_FAULTS_KEEP      1 keeps the workspace on failure
"""
import argparse
import hashlib
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUMMARY_PATH = os.environ.get("FLOWRA_STREAM_FAULTS_SUMMARY")
KEEP = os.environ.get("FLOWRA_STREAM_FAULTS_KEEP") == "1"
BLACKHOLE_WAIT = float(os.environ.get("FLOWRA_FAULTS_BLACKHOLE_WAIT", "30"))


def delegate() -> None:
    args = [arg for arg in sys.argv[1:] if arg != "--delegated"]
    os.makedirs("/root/flowra-io-test", exist_ok=True)
    envs = {
        "FLOWRA_F16_BIN_DIR": os.environ.get(
            "FLOWRA_F16_BIN_DIR", "/root/flowra-f20-target/release"
        ),
    }
    for name in [
        "FLOWRA_STREAM_FAULTS_SUMMARY",
        "FLOWRA_FAULTS_WORKER_BIN",
        "FLOWRA_FAULTS_BLACKHOLE_WAIT",
        "FLOWRA_STREAM_FAULTS_KEEP",
    ]:
        if os.environ.get(name):
            envs[name] = os.environ[name]
    if SUMMARY_PATH:
        envs["FLOWRA_STREAM_FAULTS_SUMMARY"] = str(Path(SUMMARY_PATH).resolve())
    unit = "flowra-stream-faults-" + secrets.token_hex(4)
    helper = Path("/root/flowra-io-test") / f"flowra-stream-faults-{secrets.token_hex(4)}.sh"
    helper.write_text(
        "\n".join(
            [
                "#!/usr/bin/env bash",
                "set -euo pipefail",
                "relative=$(sed -n 's/^0:://p' /proc/self/cgroup)",
                '[[ "$relative" == /* && "$relative" != "/" ]] || { echo "not in a delegated systemd unit" >&2; exit 64; }',
                'export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"',
                'mkdir -p "$FLOWRA_CGROUP_ROOT/harness"',
                'echo $$ > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"',
                'for c in cpu memory io; do echo "+$c" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"; done',
                'exec python3 -Bu scripts/test_stream_faults.py --delegated "$@"',
            ]
        )
        + "\n",
        newline="\n",
    )
    os.chmod(helper, 0o700)
    command = [
        "systemd-run",
        "--pipe",
        "--wait",
        "--collect",
        "-p",
        "Delegate=yes",
        f"--working-directory={ROOT}",
        f"--unit={unit}",
        "--setenv=TMPDIR=/root/flowra-io-test",
    ]
    for key, value in envs.items():
        command += ["-E", f"{key}={value}"]
    command += ["bash", str(helper), *args]
    os.execvp(command[0], command)


if "--delegated" not in sys.argv:
    delegate()

os.environ.setdefault("FLOWRA_F16_BIN_DIR", "/root/flowra-f20-target/release")
from test_f16_stream_io import BIN, ROOT as TEST_ROOT, Checks, Native, Services, run, wait_until  # noqa: E402

WORKER_BIN = Path(
    os.environ.get("FLOWRA_FAULTS_WORKER_BIN") or (BIN / "flowra-stream-worker")
).resolve()
STREAM = "faults"
WORKERS = ["worker-a", "worker-b"]


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def make_vault(tool: Path, vault: Path, key: Path, values: dict) -> None:
    run([tool, "security", "vault-keygen", key])
    run([tool, "security", "vault-init", vault, "--key-file", key])
    for name, value in values.items():
        run(
            [tool, "security", "vault-set", vault, "--key-file", key, "--name", name],
            input=(value + "\n").encode(),
        )


def expected_events(rows):
    totals = {}
    out = []
    for index, (region, amount) in enumerate(rows):
        before = totals.get(region)
        after = (before or 0) + amount
        totals[region] = after
        out.append(
            {
                "sourceSeq": index,
                "port": "output",
                "record": {
                    "before": None if before is None else {"region": region, "sum": before},
                    "after": {"region": region, "sum": after},
                },
            }
        )
    return out


class Continuous:
    """Drive one resident stream-worker process round by round."""

    def __init__(self, binary, env, config, stream):
        self.binary = Path(binary)
        self.env = env
        self.config = config
        self.stream = stream
        self.native = None
        self.thread = None
        self.halting = threading.Event()
        self.rounds = 0
        self.error = None
        self.last = None
        self.snapshots = []

    def start(self):
        self.native = Native(self.binary, self.env)
        self.halting.clear()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()
        return self

    def _loop(self):
        while not self.halting.is_set():
            try:
                response = self.native.call(
                    "snapshot", self.config, {"snapshotId": self.stream}, timeout=45
                )
            except Exception as error:
                if not self.halting.is_set():
                    self.error = {"exception": repr(error)}
                    self.last = self.error
                return
            if not response.get("ok"):
                if not self.halting.is_set():
                    self.error = response.get("error")
                    self.last = response
                return
            result = response.get("result") or {}
            if result.get("renewSession") is not True:
                if not self.halting.is_set():
                    self.error = {"code": "session_not_renewed"}
                    self.last = response
                return
            self.rounds += 1
            self.snapshots.append(result.get("snapshot"))

    def wait_error(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.error is not None:
                return self.error
            if self.thread is not None and not self.thread.is_alive():
                return self.error or {"code": "driver_stopped"}
            time.sleep(0.05)
        return None

    def stop(self):
        self.halting.set()
        if self.thread is not None:
            self.thread.join(timeout=10)
        if self.native is not None:
            self.native.close()
            self.native = None


class DirectPgSuite:
    """PostgreSQL fault, black-hole and large-state suites on one TLS PG."""

    def __init__(self, work, checks, summary):
        self.work = work
        self.checks = checks
        self.summary = summary
        self.pg_password = "sp-fault-pg-" + secrets.token_hex(12)
        self.stream_password = "sp-fault-stream-" + secrets.token_hex(12)
        self.records = {}
        self.services = Services(work)
        self.pg = None
        self.env = None
        self.profiles = None
        self.direct_worker = None

    # ---------------------------------------------------------------- setup
    def pg_exec(self, database, sql=None, file=None, extra=(), user="flowra", password=None):
        args = ["docker", "exec", "-i"]
        env = dict(os.environ)
        if password is not None:
            args += ["-e", "PGPASSWORD"]
            env["PGPASSWORD"] = password
        args += [
            self.pg,
            "psql",
            "-X",
            "-q",
            "-U",
            user,
            "-d",
            database,
            "-v",
            "ON_ERROR_STOP=1",
            *extra,
        ]
        data = None
        if file is not None:
            args += ["-f", "-"]
            data = Path(file).read_bytes()
        else:
            args += ["-Atc", sql]
        return run(args, input=data, env=env).stdout.decode()

    def wait_pg_ready(self, seconds=60):
        def ready():
            result = subprocess.run(
                [
                    "docker",
                    "exec",
                    "-e",
                    "PGPASSWORD",
                    self.pg,
                    "psql",
                    "-X",
                    "-w",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "flowra",
                    "-d",
                    "postgres",
                    "-Atqc",
                    "SELECT 1",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=5,
                env=dict(os.environ, PGPASSWORD=self.pg_password),
            )
            return result.returncode == 0 and result.stdout.strip() == b"1"

        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            try:
                if ready():
                    return
            except Exception as error:
                last = error
            time.sleep(0.3)
        raise TimeoutError(f"PostgreSQL not ready: {last}")

    def restart_pg(self):
        run(["docker", "restart", self.pg], timeout=90)
        self.wait_pg_ready()

    def setup(self):
        self.services.make_ca()
        ips = self.services.create_network()
        self.services.leaf("pg", ip=ips["pg"], dns="pg.internal")
        self.pg = self.services.start_postgres(ips["pg"], self.pg_password)
        self.wait_pg_ready()
        self.pg_ip = ips["pg"]
        self.pg_exec("postgres", f"CREATE ROLE processor LOGIN PASSWORD '{self.stream_password}'")
        for database in ["stage", "src"]:
            self.pg_exec("postgres", f"CREATE DATABASE {database}")
        self.pg_exec("stage", file=ROOT / "ops/stream-batches.sql")
        self.pg_exec("stage", file=ROOT / "ops/stream-runs.sql")
        for statement in [
            "GRANT CONNECT ON DATABASE stage TO processor",
            "GRANT USAGE ON SCHEMA flowra_io TO processor",
            "GRANT SELECT, INSERT ON flowra_io.batches, flowra_io.stream_outputs TO processor",
            "GRANT SELECT, INSERT, UPDATE ON flowra_io.stream_runs TO processor",
        ]:
            self.pg_exec("stage", statement)
        self.pg_exec(
            "src",
            "CREATE TABLE public.events(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
            "message jsonb NOT NULL)",
        )
        self.pg_exec(
            "src", file=ROOT / "ops/postgres-cdc.sql", extra=("-v", "source=public.events")
        )
        for statement in [
            "GRANT CONNECT ON DATABASE src TO processor",
            "GRANT USAGE ON SCHEMA flowra_cdc TO processor",
            "GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO processor",
        ]:
            self.pg_exec("src", statement)
        self.pg_exec("postgres", "CREATE DATABASE schedsrc")
        self.pg_exec(
            "schedsrc",
            "CREATE TABLE public.events(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
            "message jsonb NOT NULL)",
        )
        self.pg_exec(
            "schedsrc",
            file=ROOT / "ops/postgres-cdc.sql",
            extra=("-v", "source=public.events"),
        )
        for statement in [
            "GRANT CONNECT ON DATABASE schedsrc TO processor",
            "GRANT USAGE ON SCHEMA flowra_cdc TO processor",
            "GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO processor",
        ]:
            self.pg_exec("schedsrc", statement)
        vault, key = self.work / "stream.vault.json", self.work / "stream.vault.key"
        make_vault(
            BIN / "flowra",
            vault,
            key,
            {"stream_user": "processor", "stream_pass": self.stream_password},
        )
        os.chmod(vault, 0o600)
        os.chmod(key, 0o600)
        ca = str(self.services.certs / "ca.crt")
        batches = {
            "host": self.pg_ip,
            "port": 5432,
            "database": "stage",
            "ca": ca,
            "user_secret": "stream_user",
            "password_secret": "stream_pass",
        }
        self.profiles = self.work / "stream-profiles.json"
        self.profiles.write_text(
            json.dumps(
                {
                    "streams": {
                        "faults": {
                            "stream": STREAM,
                            "batches": batches,
                            "endpoint": {
                                "kind": "postgres",
                                "source": dict(batches, database="src"),
                            },
                            "worker": {
                                "binding": "faults_v1",
                                "mode": "envelope",
                                "source_generation": 1,
                                "offset": 0,
                            },
                        },
                        "bigstate": {
                            "stream": "bigstate",
                            "batches": batches,
                            "endpoint": {
                                "kind": "postgres",
                                "source": dict(batches, database="bigsrc"),
                            },
                            "worker": {
                                "binding": "bigstate_v1",
                                "mode": "envelope",
                                "source_generation": 1,
                                "offset": 0,
                            },
                        },
                        "sched": {
                            "stream": "sched",
                            "batches": batches,
                            "endpoint": {
                                "kind": "postgres",
                                "source": dict(batches, database="schedsrc"),
                            },
                            "worker": {
                                "binding": "sched_v1",
                                "mode": "envelope",
                                "source_generation": 1,
                                "offset": 0,
                            },
                        },
                    }
                },
                indent=1,
            )
        )
        os.chmod(self.profiles, 0o600)
        self.env = dict(
            os.environ,
            FLOWRA_NATIVE_PROFILES=str(self.profiles),
            FLOWRA_VAULT=str(vault),
            FLOWRA_VAULT_KEY_FILE=str(key),
            FLOWRA_NATIVE_RENEWAL="1",
        )
        self.records["workerBinary"] = str(WORKER_BIN)
        self.records["workerSha256"] = sha256_file(WORKER_BIN)
        self.records["postgresContainer"] = self.pg
        self.records["postgresIp"] = self.pg_ip

    # ----------------------------------------------------------- stream helpers
    def continuous_config(self, profile="faults", stream=STREAM, **overrides):
        config = {
            "profile": profile,
            "sql": "SELECT region, SUM(amount) FROM orders GROUP BY region",
            "sql_key": "",
            "action": "run",
            "session_mode": "continuous-v1",
            "generation": 1,
            "units": 1,
            "unit": 0,
            "run_ms": 1000,
            "poll_ms": 50,
            "page_rows": 10,
        }
        config.update(overrides)
        return config

    def once_config(self, profile="faults", stream=STREAM, **overrides):
        config = self.continuous_config(profile=profile, stream=stream, **overrides)
        config["session_mode"] = "once"
        config["run_ms"] = 0
        config["page_rows"] = 100
        return config

    def send(self, rows, database="src"):
        if not rows:
            return
        values = []
        for region, amount in rows:
            payload = json.dumps(
                {"input": "orders", "record": {"region": region, "amount": amount}}
            )
            values.append("('%s'::jsonb)" % payload.replace("'", "''"))
        self.pg_exec(database, "INSERT INTO public.events(message) VALUES " + ",".join(values))

    def stream_run(self, stream=STREAM):
        raw = self.pg_exec(
            "stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{stream}'"
        ).strip()
        return json.loads(raw) if raw else None

    def outbox(self, stream=STREAM):
        text = self.pg_exec(
            "stage",
            "SELECT s.first_seq::text || '|' || s.next_seq::text || '|' || s.handle || '|' || b.body "
            "FROM flowra_io.stream_outputs s JOIN flowra_io.batches b "
            f"ON b.stream=s.stream AND b.handle=s.handle WHERE s.stream='{stream}' ORDER BY s.first_seq",
        )
        batches = []
        for line in text.splitlines():
            if not line.strip():
                continue
            first, nxt, handle, body = line.split("|", 3)
            digest = hashlib.sha256(
                b"flowra.stream.batch@1\0" + stream.encode() + b"\0" + body.encode()
            ).hexdigest()
            if handle != digest[:32]:
                raise AssertionError(f"outbox handle mismatch: {handle}")
            batches.append(
                {
                    "first_seq": int(first),
                    "next_seq": int(nxt),
                    "handle": handle,
                    "rows": json.loads(body),
                }
            )
        return batches

    def advisory_locks(self):
        return int(
            self.pg_exec(
                "stage", "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted"
            ).strip()
        )

    def stream_plugin_pids(self):
        wanted = f"FLOWRA_NATIVE_PROFILES={self.profiles}".encode()
        found = []
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                environment = (entry / "environ").read_bytes()
            except OSError:
                continue
            if wanted in environment and b"FLOWRA_NATIVE_RENEWAL=1" in environment:
                found.append(int(entry.name))
        return sorted(found)

    def wait_state(self, stream, next_value, sent_value=None, seconds=40):
        self.wait_until(
            lambda: (lambda state: state is not None and state["next"] == next_value
                     and (sent_value is None or state["sent"] == sent_value))(self.stream_run(stream)),
            seconds,
            f"{stream} next={next_value}",
        )

    def wait_until(self, predicate, seconds, label):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            try:
                value = predicate()
                if value:
                    return value
            except Exception as error:
                last = error
            time.sleep(0.1)
        raise TimeoutError(f"{label}: {last}")

    def check_outbox(self, name, rows, stream=STREAM):
        batches = self.outbox(stream)
        flat = [row for batch in batches for row in batch["rows"]]
        boundaries = [(batch["first_seq"], batch["next_seq"]) for batch in batches]
        expected = expected_events(rows)
        contiguous = True
        expected_seq = 0
        for batch in batches:
            if batch["first_seq"] != expected_seq or batch["next_seq"] != expected_seq + len(batch["rows"]):
                contiguous = False
                break
            if [row["seq"] for row in batch["rows"]] != list(range(batch["first_seq"], batch["next_seq"])):
                contiguous = False
                break
            expected_seq = batch["next_seq"]
        self.checks.ok(
            name,
            contiguous and expected_seq == len(expected) and [row["event"] for row in flat] == expected,
            {"boundaries": boundaries, "rows": len(flat), "expected": len(expected)},
        )
        return batches, boundaries

    def stop_existing(self):
        if self.direct_worker is not None:
            self.direct_worker.close()
            self.direct_worker = None

    # ---------------------------------------------------------------- PG faults
    def pg_suite(self):
        print("[faults] PostgreSQL suite", flush=True)
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_until(lambda: driver.rounds >= 1, 20, "first continuous round")
        self.records["stages"] = []

        # Baseline: three appends via 1C+shared staging, continuous-v1 direct.
        baseline = [("east", 100), ("west", 50), ("east", 25)]
        self.send(baseline)
        self.wait_state(STREAM, 3, 3)
        self.check_outbox("continuous-v1 processes three source appends into shared staging", baseline)

        # 1) Terminate the worker's PostgreSQL sessions.
        started = time.monotonic()
        self.pg_exec(
            "postgres",
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='processor'",
        )
        error = driver.wait_error(20)
        elapsed = round(time.monotonic() - started, 3)
        driver.stop()
        self.records["stages"].append(
            {"fault": "terminate_backend", "error": error, "seconds": elapsed}
        )
        self.checks.ok(
            "connection termination makes the worker fail fast with an explicit error",
            error is not None
            and error.get("code") in ("stream_store_unavailable", "stream_conflict"),
            {"error": error, "seconds": elapsed},
        )
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release after termination")
        self.checks.ok(
            "terminated worker leaves stream offset, outputs and lock unchanged",
            self.stream_run(STREAM)["next"] == 3
            and self.stream_run(STREAM)["sent"] == 3
            and sum(len(b["rows"]) for b in self.outbox(STREAM)) == 3
            and self.advisory_locks() == 0,
            (self.stream_run(STREAM)["next"], self.advisory_locks()),
        )

        # Recovery: new process resubmits and catches up pending changes.
        pending = [("west", 75), ("north", 10)]
        self.send(pending)
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_state(STREAM, 5, 5)
        driver.stop()
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release after restart")
        self.check_outbox("resubmission after termination resumes without gaps or duplicates", baseline + pending)

        # 2) Restart the PostgreSQL server while the continuous stream is live.
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_until(lambda: driver.rounds >= 1, 20, "round before restart")
        started = time.monotonic()
        self.restart_pg()
        error = driver.wait_error(25)
        elapsed = round(time.monotonic() - started, 3)
        driver.stop()
        self.records["stages"].append(
            {"fault": "server_restart", "error": error, "seconds": elapsed}
        )
        self.checks.ok(
            "PostgreSQL server restart makes the worker fail fast instead of hanging",
            error is not None
            and error.get("code") in ("stream_store_unavailable", "stream_conflict"),
            {"error": error, "seconds": elapsed},
        )
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release after restart")
        self.checks.ok(
            "server restart leaves the last committed stream state intact",
            self.stream_run(STREAM)["next"] == 5 and self.stream_run(STREAM)["sent"] == 5,
            self.stream_run(STREAM)["next"],
        )

        # 3) Restart the server while a state+outbox transaction is in flight.
        armed = [("north", 7)]
        self.send(armed)
        self.pg_exec(
            "stage",
            "CREATE OR REPLACE FUNCTION flowra_fault_hold() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN PERFORM pg_sleep(8); RETURN NEW; END $$; "
            "CREATE TRIGGER flowra_fault_hold BEFORE UPDATE ON flowra_io.stream_runs "
            "FOR EACH ROW EXECUTE FUNCTION flowra_fault_hold()",
        )
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_until(
            lambda: int(
                self.pg_exec(
                    "stage",
                    "SELECT count(*) FROM pg_stat_activity WHERE state='active' AND wait_event='PgSleep'",
                ).strip()
            )
            >= 1,
            20,
            "transaction sleeping in trigger",
        )
        started = time.monotonic()
        self.restart_pg()
        error = driver.wait_error(25)
        elapsed = round(time.monotonic() - started, 3)
        driver.stop()
        self.pg_exec(
            "stage",
            "DROP TRIGGER IF EXISTS flowra_fault_hold ON flowra_io.stream_runs; "
            "DROP FUNCTION IF EXISTS flowra_fault_hold()",
        )
        state = self.stream_run(STREAM)
        batches = self.outbox(STREAM)
        flat_rows = sum(len(batch["rows"]) for batch in batches)
        atomic = (
            (state["next"] == 5 and flat_rows == 5)
            or (state["next"] == 6 and flat_rows == 6)
        )
        self.records["stages"].append(
            {"fault": "restart_during_commit", "error": error, "seconds": elapsed,
             "stateNext": state["next"], "outboxBatches": len(batches),
             "outboxRows": flat_rows}
        )
        self.checks.ok(
            "server restart during a stream_runs/batches transaction is atomic (no half batch)",
            error is not None and atomic,
            {"error": error, "next": state["next"], "outboxRows": flat_rows, "seconds": elapsed},
        )
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release after mid-commit restart")
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_state(STREAM, 6, 6)
        driver.stop()
        self.check_outbox(
            "recovery after mid-commit restart yields six exact outputs with no duplicates",
            baseline + pending + armed,
        )

        # 4) Read-only staging database: writes must fail closed without advance.
        read_only_pending = [("west", 20), ("east", 1)]
        self.records["stages"].append({"fault": "read_only", "pending": read_only_pending})
        self.send(read_only_pending)
        self.pg_exec("postgres", "ALTER DATABASE stage SET default_transaction_read_only = on")
        try:
            self.stop_existing()
            probe = Native(WORKER_BIN, self.env)
            try:
                status = probe.call(
                    "snapshot",
                    self.once_config(action="status"),
                    {"snapshotId": STREAM},
                    timeout=30,
                )
                self.checks.ok(
                    "status remains readable on a read-only staging database",
                    status.get("ok") is True
                    and status["result"]["snapshot"]["next"] == 6,
                    status,
                )
                answer = probe.call(
                    "snapshot", self.once_config(action="run"), {"snapshotId": STREAM}, timeout=30
                )
            finally:
                probe.close()
            code = None if answer.get("ok") else answer.get("error", {}).get("code")
            self.checks.ok(
                "read-only staging database rejects the worker with an explicit error",
                answer.get("ok") is False
                and code in ("stream_store_unavailable", "stream_conflict"),
                answer,
            )
            self.records["stages"][-1]["error"] = answer.get("error")
            self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release in read-only")
            self.checks.ok(
                "read-only refusal leaves stream offset and outbox unchanged",
                self.stream_run(STREAM)["next"] == 6
                and self.stream_run(STREAM)["sent"] == 6
                and sum(len(b["rows"]) for b in self.outbox(STREAM)) == 6,
                (
                    self.stream_run(STREAM)["next"],
                    sum(len(b["rows"]) for b in self.outbox(STREAM)),
                ),
            )
        finally:
            self.pg_exec("postgres", "ALTER DATABASE stage SET default_transaction_read_only = off")
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_state(STREAM, 8, 8)
        driver.stop()
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release after read-only recovery")
        self.check_outbox(
            "recovery after read-only refusal processes pending changes exactly once",
            baseline + pending + armed + read_only_pending,
        )
        self.records["pgs"] = "passed"

    # -------------------------------------------------------------- blackhole
    def blackhole_suite(self):
        print("[faults] black-hole suite", flush=True)
        # Arrive here with a clean state (from pg_suite) or establish one.
        state = self.stream_run(STREAM)
        if state is None:
            baseline = [("east", 100), ("west", 50)]
            probe = Native(WORKER_BIN, self.env)
            try:
                self.send(baseline)
                answer = probe.call(
                    "snapshot", self.once_config(action="run"), {"snapshotId": STREAM}, timeout=30
                )
                self.checks.ok("black-hole baseline page committed", answer.get("ok") is True, answer)
            finally:
                probe.close()
            state = self.stream_run(STREAM)
            baseline_rows = baseline
        else:
            baseline_rows = [
                ("east", 100),
                ("west", 50),
                ("east", 25),
                ("west", 75),
                ("north", 10),
                ("north", 7),
                ("west", 20),
                ("east", 1),
            ]
        before_next, before_sent = state["next"], state["sent"]
        before_batches = [(b["first_seq"], b["next_seq"]) for b in self.outbox(STREAM)]
        pending = [("south", 11)]
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_until(lambda: driver.rounds >= 1, 20, "round before black hole")
        rule = [
            "iptables",
            "-w",
            "-I",
            "OUTPUT",
            "-d",
            self.pg_ip,
            "-p",
            "tcp",
            "--dport",
            "5432",
            "-m",
            "comment",
            "--comment",
            "flowra-fault-blackhole",
            "-j",
            "DROP",
        ]
        delete = [
            "iptables",
            "-w",
            "-D",
            "OUTPUT",
            "-d",
            self.pg_ip,
            "-p",
            "tcp",
            "--dport",
            "5432",
            "-m",
            "comment",
            "--comment",
            "flowra-fault-blackhole",
            "-j",
            "DROP",
        ]
        subprocess.run(delete, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        started = time.monotonic()
        error = None
        timed_out = False
        try:
            run(rule, timeout=10)
            self.send(pending)
            error = driver.wait_error(BLACKHOLE_WAIT)
            if error is None:
                timed_out = True
        finally:
            subprocess.run(delete, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            driver.stop()
        elapsed = round(time.monotonic() - started, 3)
        self.records["blackhole"] = {
            "error": error,
            "seconds": elapsed,
            "timedOut": timed_out,
            "waitSeconds": BLACKHOLE_WAIT,
            "beforeNext": before_next,
        }
        self.checks.ok(
            f"black-holed PostgreSQL connection fails within {BLACKHOLE_WAIT:g}s with an explicit error",
            not timed_out and error is not None and str(error.get("code", "")).startswith("stream_"),
            {"error": error, "seconds": elapsed, "timedOut": timed_out},
        )
        self.wait_until(lambda: self.advisory_locks() == 0, 20, "lock release after black hole")
        state = self.stream_run(STREAM)
        self.checks.ok(
            "black-hole failure leaves offset/outbox unchanged while packets were dropped",
            state["next"] == before_next
            and [(b["first_seq"], b["next_seq"]) for b in self.outbox(STREAM)] == before_batches,
            (state["next"], before_next),
        )
        driver = Continuous(WORKER_BIN, self.env, self.continuous_config(), STREAM).start()
        self.wait_state(STREAM, before_next + 1, before_sent + 1)
        driver.stop()
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "lock release after black-hole recovery")
        self.check_outbox(
            "recovery after black-hole failure resumes exactly once", baseline_rows + pending
        )
        self.records["blackhole"]["passed"] = True

    # ------------------------------------------------------------ large state
    def state_suite(self):
        print("[faults] large-state suite", flush=True)
        bigstream = "bigstate"
        self.pg_exec("postgres", "CREATE DATABASE bigsrc")
        self.pg_exec(
            "bigsrc",
            "CREATE TABLE public.events(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
            "message jsonb NOT NULL)",
        )
        self.pg_exec(
            "bigsrc", file=ROOT / "ops/postgres-cdc.sql", extra=("-v", "source=public.events")
        )
        for statement in [
            "GRANT CONNECT ON DATABASE bigsrc TO processor",
            "GRANT USAGE ON SCHEMA flowra_cdc TO processor",
            "GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO processor",
        ]:
            self.pg_exec("bigsrc", statement)
        # 4500 distinct groups with ~3.9 KiB keys (the engine caps an encoded
        # key at 4096 bytes): state grows ~0.4 MiB per 100-row page; the 16 MiB
        # run-body ceiling is reached after ~40 pages.
        self.pg_exec(
            "bigsrc",
            "INSERT INTO public.events(message) SELECT "
            "jsonb_build_object('input','orders','record',jsonb_build_object("
            "'region', repeat('x', 3900) || i, 'amount', 1)) FROM generate_series(1, 4500) i",
        )
        status = self.pg_exec(
            "bigsrc", "SELECT generation, floor_seq, next_seq FROM flowra_cdc.status"
        ).strip()
        self.checks.ok(
            "big-state source feed contains 4500 large-key changes",
            status == "1|0|4500",
            status,
        )
        worker = Native(WORKER_BIN, self.env)
        pages = 0
        last_size = 0
        last_next = 0
        error = None
        sizes = []
        try:
            while True:
                answer = worker.call(
                    "snapshot",
                    self.once_config(profile="bigstate", stream=bigstream),
                    {"snapshotId": bigstream},
                    timeout=90,
                )
                if not answer.get("ok"):
                    error = answer.get("error")
                    break
                pages += 1
                snapshot = answer["result"]["snapshot"]
                last_next = snapshot["next"]
                size = int(
                    self.pg_exec(
                        "stage",
                        f"SELECT octet_length(body) FROM flowra_io.stream_runs WHERE stream='{bigstream}'",
                    ).strip()
                )
                sizes.append({"page": pages, "next": last_next, "bodyBytes": size})
                last_size = size
                if pages > 60:
                    raise AssertionError("big-state loop did not reach the limit")
        finally:
            worker.close()
        self.records["state"] = {
            "pages": pages,
            "lastNext": last_next,
            "lastBodyBytes": last_size,
            "lastFourPages": sizes[-4:],
            "error": error,
        }
        self.checks.ok(
            "near-limit state commits succeed below 16 MiB and reach >= 15 MiB",
            error is not None
            and last_size >= 15 * 1024 * 1024
            and last_size < 16 * 1024 * 1024
            and last_next == pages * 100,
            {"lastNext": last_next, "lastBodyBytes": last_size, "error": error},
        )
        self.checks.ok(
            "state growth beyond the 16 MiB run limit fails explicitly with stream_state_full",
            error is not None and error.get("code") == "stream_state_full",
            error,
        )
        state = self.stream_run(bigstream)
        batches = self.outbox(bigstream)
        flat = [row for batch in batches for row in batch["rows"]]
        self.checks.ok(
            "failed over-limit page is rolled back: run body and outbox end at last committed page",
            state["next"] == last_next
            and state["sent"] == pages * 100
            and len(flat) == pages * 100
            and state["page"] == []
            and state["parts"] == [None],
            {"next": state["next"], "sent": state["sent"], "rows": len(flat), "batches": len(batches)},
        )
        self.checks.ok(
            "committed over-limit run row is still a valid <16 MiB state and batches tile seq",
            int(
                self.pg_exec(
                    "stage",
                    f"SELECT octet_length(body) FROM flowra_io.stream_runs WHERE stream='{bigstream}'",
                ).strip()
            )
            == last_size
            and all(
                batch["first_seq"] == index * 100 and batch["next_seq"] == (index + 1) * 100
                for index, batch in enumerate(batches)
            )
            and [row["seq"] for row in flat] == list(range(pages * 100)),
            {"batches": len(batches), "rows": len(flat), "bodyBytes": last_size},
        )
        # status must still work; a retry must fail cleanly again.
        probe = Native(WORKER_BIN, self.env)
        try:
            status = probe.call(
                "snapshot",
                self.once_config(profile="bigstate", stream=bigstream, action="status"),
                {"snapshotId": bigstream},
                timeout=30,
            )
            retry = probe.call(
                "snapshot",
                self.once_config(profile="bigstate", stream=bigstream),
                {"snapshotId": bigstream},
                timeout=90,
            )
        finally:
            probe.close()
        self.checks.ok(
            "status remains available after state overflow and reports last good position",
            status.get("ok") is True
            and status["result"]["snapshot"]["next"] == last_next
            and status["result"]["snapshot"]["outputRows"] == pages * 100,
            status,
        )
        self.checks.ok(
            "retrying the over-limit page fails explicitly again without partial writes",
            retry.get("ok") is False
            and retry.get("error", {}).get("code") == "stream_state_full"
            and self.stream_run(bigstream)["next"] == last_next
            and len(self.outbox(bigstream)) == pages,
            retry.get("error"),
        )
        # The operator can still drain the last committed generation cleanly.
        control = Native(WORKER_BIN, self.env)
        try:
            drained = control.call(
                "snapshot",
                self.once_config(
                    profile="bigstate", stream=bigstream, action="drain", session_mode="once"
                ),
                {"snapshotId": bigstream},
                timeout=60,
            )
        finally:
            control.close()
        after = self.stream_run(bigstream)
        self.checks.ok(
            "operator can drain the last committed <16 MiB state; paused epoch advances cleanly",
            drained.get("ok") is True
            and after["epoch"] == 2
            and after["paused"] is True
            and after["next"] == last_next,
            (drained.get("error"), after["epoch"], after["paused"], after["next"]),
        )
        self.records["state"]["passed"] = True

    def close(self):
        self.stop_existing()
        subprocess.run(
            [
                "iptables",
                "-w",
                "-D",
                "OUTPUT",
                "-d",
                str(getattr(self, "pg_ip", "")),
                "-p",
                "tcp",
                "--dport",
                "5432",
                "-m",
                "comment",
                "--comment",
                "flowra-fault-blackhole",
                "-j",
                "DROP",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.services.close()


def coord_suite(coord_work: Path, direct: DirectPgSuite, checks: Checks, summary: dict) -> None:
    """Kill/restart the Coordinator of a development 1C+2W cluster."""
    from test_stream_worker import cluster, scheduled

    coord_work.mkdir(parents=True, exist_ok=True)
    records = summary.setdefault("coordinator", {})
    sched_env = {k: v for k, v in direct.env.items() if k != "FLOWRA_NATIVE_RENEWAL"}
    placeholder = direct.continuous_config(profile="sched", stream="sched")
    baseline = [("east", 100), ("west", 50), ("east", 25), ("north", 10)]
    pending = [("west", 75), ("north", 10)]

    def soak(coordinator, plugin, processes):
        root = Path(coordinator).parent
        new_coordinator = None
        run_a = None
        try:
            direct.send(baseline, "schedsrc")
            job = {
                "jobId": "fault-coord-a",
                "plugin": plugin,
                "operation": "snapshot",
                "input": {"snapshotId": "sched"},
                "placement": {"mode": "required", "workerIds": ["worker-a"]},
                "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
                "config": placeholder,
                "timeoutMs": 30000,
            }
            submitted = cluster.ok_invoke(coordinator, "jobs.submit", job)
            run_a = submitted["run_id"]
            cluster.wait_for(
                lambda: (direct.stream_run("sched") or {}).get("next") == 4,
                40,
                "four changes under worker-a",
            )
            direct.check_outbox(
                "Coordinator baseline: four appends are committed before the kill",
                baseline,
                stream="sched",
            )
            started = time.monotonic()
            processes[0].kill()
            processes[0].wait(timeout=10)
            stopped = False
            try:
                cluster.wait_for(
                    lambda: not direct.stream_plugin_pids(),
                    20,
                    "plugin stops after coordinator kill",
                )
                stopped = True
            except Exception:
                stopped = False
            stop_seconds = round(time.monotonic() - started, 2)
            records["coordinatorStopSeconds"] = stop_seconds
            checks.ok(
                "killing the Coordinator stops the continuous plugin session in bounded time",
                stopped,
                {"stopSeconds": stop_seconds, "pids": direct.stream_plugin_pids()},
            )
            before = direct.stream_run("sched")
            before_rows = sum(len(batch["rows"]) for batch in direct.outbox("sched"))
            direct.send(pending, "schedsrc")
            time.sleep(3.0)
            after = direct.stream_run("sched")
            after_rows = sum(len(batch["rows"]) for batch in direct.outbox("sched"))
            checks.ok(
                "no stream offset or output advances while the Coordinator is dead",
                after["next"] == before["next"] == 4
                and after["sent"] == before["sent"] == 4
                and after_rows == before_rows == 4
                and direct.advisory_locks() == 0,
                {
                    "before": [before["next"], before["sent"], before_rows],
                    "after": [after["next"], after["sent"], after_rows],
                    "locks": direct.advisory_locks(),
                },
            )
            config = json.loads(Path(coordinator).read_text())
            port = int(config["management"]["address"].rsplit(":", 1)[1])
            log = root / "coordinator-restart.log"
            with log.open("ab") as output:
                new_coordinator = subprocess.Popen(
                    [str(BIN / "flowra-coordinator"), "--config", str(coordinator)],
                    cwd=root,
                    env=sched_env,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
            cluster.wait_tcp(port, 15, "restarted coordinator")
            cluster.wait_for(
                lambda: len(cluster.ok_call(coordinator, ["resources", "list", "node"])["items"])
                == 2,
                30,
                "workers reconnect to restarted coordinator",
            )
            records["workersReconnected"] = True
            old = None
            try:
                old = cluster.ok_call(coordinator, ["runs", "status", "--run-id", run_a])
            except Exception as error:
                old = {"error": repr(error)}
            old_after_restart = old
            initial_state = old.get("state") if isinstance(old, dict) else None
            records["oldRunAfterRestart"] = {
                "state": initial_state,
                "error": old.get("error") if isinstance(old, dict) else None,
            }
            # A restarted Coordinator may re-queue the interrupted run (the
            # first observed run was Starting at generation 2 with previous
            # Running on worker-a). Record that existing behaviour, then
            # cancel and explicitly resubmit so operator-driven recovery is
            # what this suite proves.
            if initial_state not in ("Failed", "Cancelled", "Completed"):
                try:
                    cluster.ok_invoke(coordinator, "jobs.cancel", {"runId": run_a})
                except Exception as error:
                    records["cancelOldError"] = repr(error)
                try:
                    cluster.wait_for(
                        lambda: cluster.ok_call(
                            coordinator, ["runs", "status", "--run-id", run_a]
                        ).get("state")
                        in ("Failed", "Cancelled", "Completed"),
                        25,
                        "old run terminal",
                    )
                except Exception as error:
                    records["oldRunWaitError"] = repr(error)
                try:
                    old = cluster.ok_call(coordinator, ["runs", "status", "--run-id", run_a])
                except Exception as error:
                    old = {"error": repr(error)}
            old_state = old.get("state") if isinstance(old, dict) else None
            records["oldRun"] = {
                "state": old_state,
                "error": old.get("error") if isinstance(old, dict) else None,
            }
            checks.ok(
                "after Coordinator restart the interrupted run is not left silently running",
                old_state in ("Failed", "Cancelled", "Completed"),
                {
                    "afterRestart": old_after_restart.get("state")
                    if isinstance(old_after_restart, dict)
                    else None,
                    "afterCancel": old_state,
                },
            )
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline and (
                direct.stream_plugin_pids() or direct.advisory_locks() != 0
            ):
                time.sleep(0.2)
            checks.ok(
                "no plugin process and no advisory lock remain before resubmission",
                not direct.stream_plugin_pids() and direct.advisory_locks() == 0,
                {"pids": direct.stream_plugin_pids(), "locks": direct.advisory_locks()},
            )
            current = direct.stream_run("sched")
            if current["next"] == 6:
                # The re-queued old run may already have consumed the two
                # pending changes before cancellation; add a fresh pair so the
                # explicit resubmission still has real work to recover.
                extra = [("east", 5), ("south", 7)]
                direct.send(extra, "schedsrc")
                expected_rows = baseline + pending + extra
                target_next = 8
                records["autoAdvancedBeforeCancel"] = True
            elif current["next"] == 4:
                expected_rows = baseline + pending
                target_next = 6
                records["autoAdvancedBeforeCancel"] = False
            else:
                raise AssertionError(
                    f"unexpected sched offset before resubmission: {current['next']}"
                )
            job_b = dict(
                job,
                jobId="fault-coord-b",
                placement={"mode": "required", "workerIds": ["worker-b"]},
            )
            submitted_b = cluster.ok_invoke(coordinator, "jobs.submit", job_b)
            run_b = submitted_b["run_id"]
            records["runs"] = {"workerA": run_a, "workerB": run_b}
            cluster.wait_for(
                lambda: (direct.stream_run("sched") or {}).get("next") == target_next,
                45,
                "replacement worker catches up",
            )
            direct.check_outbox(
                "resubmission on worker-b after Coordinator restart resumes exactly once",
                expected_rows,
                stream="sched",
            )
            state = direct.stream_run("sched")
            checks.ok(
                f"replacement run records offset {target_next} with no gap or duplicate",
                state["next"] == target_next and state["sent"] == target_next,
                [state["next"], state["sent"]],
            )
        finally:
            if new_coordinator is not None and new_coordinator.poll() is None:
                new_coordinator.terminate()
                try:
                    new_coordinator.wait(timeout=10)
                except Exception:
                    new_coordinator.kill()
                    new_coordinator.wait(timeout=10)
            records["pluginPidsAfter"] = direct.stream_plugin_pids()

    scheduled(coord_work, sched_env, placeholder, checks, soak=soak)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and (
        direct.stream_plugin_pids() or direct.advisory_locks() != 0
    ):
        time.sleep(0.2)
    checks.ok(
        "after the Coordinator suite no plugin process or staging lock remains",
        not direct.stream_plugin_pids() and direct.advisory_locks() == 0,
        {"pids": direct.stream_plugin_pids(), "locks": direct.advisory_locks()},
    )
    records["passed"] = True


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--delegated", action="store_true")
    parser.add_argument("--suite", choices=["pg", "blackhole", "state", "coord", "all"], default="all")
    args = parser.parse_args()
    if os.name == "nt":
        raise SystemExit("run inside WSL/Linux where Docker and systemd are available")
    for needed in ["flowra", "flowra-stream-worker", "flowra-coordinator", "flowra-worker"]:
        if not (BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {BIN / needed}")
    work = Path(tempfile.mkdtemp(prefix="flowra-stream-faults-"))
    summary = {"ok": False, "checks": [], "environment": {}}
    checks = Checks()
    (work / "direct").mkdir(parents=True, exist_ok=True)
    os.chmod(work / "direct", 0o755)
    direct = DirectPgSuite(work / "direct", checks, summary)
    try:
        summary["environment"] = {
            "host": platform.platform(),
            "python": platform.python_version(),
            "workerBinary": str(WORKER_BIN),
            "workerSha256": sha256_file(WORKER_BIN),
            "suite": args.suite,
        }
        if args.suite in ("pg", "blackhole", "state", "coord", "all"):
            direct.setup()
        if args.suite in ("pg", "all"):
            direct.pg_suite()
        if args.suite in ("blackhole", "all"):
            if direct.env is None:
                direct.setup()
            direct.blackhole_suite()
        if args.suite in ("state", "all"):
            if direct.env is None:
                direct.setup()
            direct.state_suite()
        if args.suite in ("coord", "all"):
            print("[faults] coordinator suite", flush=True)
            if direct.env is None:
                direct.setup()
            coord_suite(work / "coord", direct, checks, summary)
        summary["ok"] = True
        summary["checks"] = checks.passed
        print(
            json.dumps({"ok": True, "checks": len(checks.passed), "suite": args.suite}),
            flush=True,
        )
    finally:
        summary["checks"] = checks.passed
        summary["direct"] = direct.records
        if SUMMARY_PATH:
            Path(SUMMARY_PATH).write_text(json.dumps(summary, indent=1, default=str) + "\n")
        try:
            if direct.env is not None:
                direct.close()
        finally:
            if not KEEP:
                shutil.rmtree(work, ignore_errors=True)
            else:
                print(f"[faults] workspace kept at {work}", flush=True)


if __name__ == "__main__":
    main()
