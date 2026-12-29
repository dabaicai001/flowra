#!/usr/bin/env python3
"""Real-service end-to-end check for Kafka mTLS input, the resident stream
worker, the shared output outbox, Doris delivery through the independent
rust-sink process, and maintenance-plane settlement.

Runs on Linux/WSL2 with Docker. Reuses the disposable TLS-only fixtures from
test_f16_stream_io (PostgreSQL 16, Kafka 3.9.1 with required client
certificates, Doris 4.1.5 all-in-one behind an HTTPS terminator).

The three data-plane roles use separate executables, profiles and vaults:
  * flowra-stream-worker  (rust-source-v1) holds the Kafka source and the
    staging role `processor` (SELECT/INSERT batches+stream_outputs,
    SELECT/INSERT/UPDATE stream_runs). It cannot read Doris credentials and
    cannot execute confirm_output or release_batch.
  * flowra-doris-sink     (rust-sink-v1) is started by flowra-stream-settle as
    a resident child with an empty environment plus only its own profile and
    vault paths. Its staging role `sink` may only SELECT batches.
  * flowra-stream-settle  is an explicit maintenance operator. It holds the
    staging role `settler` (SELECT batches/stream_outputs and EXECUTE
    confirm_output only) and confirms a head output solely after the sink
    reports a verified, fresh Stream Load.

Processes run as the same OS user in this test fixture: profile/vault/role
separation is real, OS-user separation is a production deployment concern.

Build the Linux binaries first (inside WSL, not on /mnt/d):
    CARGO_TARGET_DIR=/root/flowra-f20-target \
      /opt/rust-1.100/bin/cargo build --locked --release \
      -p flowra-stream-io --bins
Collect flowra (from a Linux build), flowra-stream-worker,
flowra-stream-settle and flowra-doris-sink in one directory, then run:
    FLOWRA_F16_BIN_DIR=/root/flowra-f16/bin python3 scripts/test_stream_e2e.py

Environment:
    FLOWRA_F16_BIN_DIR      directory with flowra, flowra-stream-worker,
                            flowra-stream-settle, flowra-doris-sink
    FLOWRA_E2E_SUMMARY      optional JSON summary output path
    FLOWRA_F16_KEEP=1       keep containers/network/certs for inspection
    FLOWRA_F16_DORIS_IMAGE  Doris image override (see test_f16_stream_io.py)
"""
import hashlib
import json
import os
import secrets
import tempfile
import threading
import time
from pathlib import Path

from test_f16_stream_io import (
    BIN,
    ROOT,
    Checks,
    Native,
    Services,
    log,
    run,
    wait_until,
)

STREAM = "orders_stream"
STRICT_STREAM = "orders_strict"
MAIN_TOPIC = "orders"
STRICT_TOPIC = "orders_strict"
SQL = "SELECT region, SUM(amount) FROM orders GROUP BY region"
PAGE_ROWS = 2
SUMMARY = os.environ.get("FLOWRA_E2E_SUMMARY")

# Ten source records in Kafka offset order. Each append input emits exactly one
# retract changelog record from the keyed integer sum, so five two-row batches
# are staged at first_seq 0, 2, 4, 6 and 8.
MESSAGES = [
    ("east", 100),
    ("west", 50),
    ("east", 25),
    ("west", 75),
    ("east", 75),
    ("east", 50),
    ("west", 25),
    ("east", 10),
    ("west", 25),
    ("west", 5),
]


def expected_outputs():
    """Independently computed cumulative sums after each input record."""
    totals = {}
    outputs = []
    for region, amount in MESSAGES:
        before = totals.get(region)
        after = (before or 0) + amount
        totals[region] = after
        outputs.append(
            {
                "before": None if before is None else {"region": region, "sum": before},
                "after": {"region": region, "sum": after},
            }
        )
    return outputs


def expected_doris_rows(outputs):
    lines = []
    for index, item in enumerate(outputs):
        before = item["before"] or {}
        after = item["after"]
        lines.append(
            "\t".join(
                str(value)
                for value in (
                    index,
                    before.get("region", "-"),
                    before.get("sum", "-"),
                    after["region"],
                    after["sum"],
                    "output",
                    index,
                )
            )
        )
    return lines


def kafka_line(index, region, amount):
    payload = {"input": "orders", "record": {"region": region, "amount": amount}}
    return f"m{index}:{json.dumps(payload, separators=(',', ':'))}"


class Worker:
    """One resident stream-worker process driven round by round.

    `continuous-v1` requires a host that renews the session; the test acts as
    that host the same way the Coordinator does (same process, same config).
    """

    def __init__(self, env, profile, stream):
        self.env = env
        self.profile = profile
        self.stream = stream
        self.native = None
        self.thread = None
        self.halting = threading.Event()
        self.rounds = 0
        self.errors = []

    def config(self):
        return {
            "profile": self.profile,
            "sql": SQL,
            "sql_key": "",
            "action": "run",
            "session_mode": "continuous-v1",
            "generation": 1,
            "units": 1,
            "unit": 0,
            "run_ms": 1000,
            "poll_ms": 50,
            "page_rows": PAGE_ROWS,
        }

    def start(self):
        self.native = Native(BIN / "flowra-stream-worker", self.env)
        self.halting.clear()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()

    def _loop(self):
        while not self.halting.is_set():
            try:
                response = self.native.call(
                    "snapshot", self.config(), {"snapshotId": self.stream}, timeout=30
                )
            except Exception as error:  # a killed process surfaces here
                if not self.halting.is_set():
                    self.errors.append(repr(error))
                return
            if not response.get("ok"):
                if not self.halting.is_set():
                    self.errors.append(json.dumps(response, ensure_ascii=False))
                return
            if (response.get("result") or {}).get("renewSession") is not True:
                if not self.halting.is_set():
                    self.errors.append(
                        "continuous session did not renew: "
                        + json.dumps(response, ensure_ascii=False)[:400]
                    )
                return
            self.rounds += 1

    def crash(self):
        """Hard-kill the process, as an ungraceful failure would."""
        self.halting.set()
        if self.native is not None:
            try:
                self.native.proc.kill()
            except Exception:
                pass
            try:
                self.native.proc.wait(timeout=10)
            except Exception:
                pass
        if self.thread is not None:
            self.thread.join(timeout=10)


def make_vault(tool, vault, key, values):
    run([tool, "security", "vault-keygen", key])
    run([tool, "security", "vault-init", vault, "--key-file", key])
    for name, value in values.items():
        run(
            [tool, "security", "vault-set", vault, "--key-file", key, "--name", name],
            input=(value + "\n").encode(),
        )


def verify(work, services, checks, workers, natives, summary):
    services.make_ca()
    ips = services.create_network()
    services.leaf("pg", ip=ips["pg"], dns="pg.internal")
    services.leaf("doris", ip=ips["doris"], dns="doris.internal")
    services.leaf("doris-proxy", ip=services.gateway, dns="doris.internal")
    summary["services"] = {
        "postgres": ips["pg"],
        "kafka": ips["kafka"],
        "doris": ips["doris"],
        "network": services.name,
    }

    # ------------------------------------------------------------ PostgreSQL
    pg_password = "e2e-" + secrets.token_hex(10)
    pg = services.start_postgres(ips["pg"], pg_password)
    log("PostgreSQL ready")
    services.psql(pg, file=ROOT / "ops/stream-batches.sql")
    services.psql(pg, file=ROOT / "ops/stream-runs.sql")

    worker_password = "e2e-" + secrets.token_hex(12)
    sink_password = "e2e-" + secrets.token_hex(12)
    settle_password = "e2e-" + secrets.token_hex(12)
    services.psql(
        pg,
        sql=f"""
        CREATE ROLE processor LOGIN PASSWORD '{worker_password}';
        CREATE ROLE sink LOGIN PASSWORD '{sink_password}';
        CREATE ROLE settler LOGIN PASSWORD '{settle_password}';
        GRANT CONNECT ON DATABASE flowra TO processor, sink, settler;
        GRANT USAGE ON SCHEMA flowra_io TO processor, sink, settler;
        GRANT SELECT, INSERT ON flowra_io.batches, flowra_io.stream_outputs TO processor;
        GRANT SELECT, INSERT, UPDATE ON flowra_io.stream_runs TO processor;
        GRANT SELECT ON flowra_io.batches TO sink;
        GRANT SELECT ON flowra_io.batches, flowra_io.stream_outputs TO settler;
        GRANT EXECUTE ON FUNCTION flowra_io.confirm_output(text,bigint,text,text,bigint) TO settler;
        """,
    )

    def sql(query):
        return services.psql(pg, sql=query).strip()

    def raw_psql(query):
        return run(
            [
                "docker", "exec", "-i", pg, "psql", "-X", "-q", "-U", "flowra",
                "-d", "flowra", "-v", "ON_ERROR_STOP=1", "-Atc", query,
            ],
            check=False,
            timeout=60,
        )

    # Permission isolation is checked against the real catalog and by trying
    # the privileged calls as the source role.
    privileges = sql(
        "SELECT has_function_privilege('processor','flowra_io.confirm_output(text,bigint,text,text,bigint)','EXECUTE'),"
        "has_function_privilege('sink','flowra_io.confirm_output(text,bigint,text,text,bigint)','EXECUTE'),"
        "has_function_privilege('settler','flowra_io.confirm_output(text,bigint,text,text,bigint)','EXECUTE'),"
        "has_function_privilege('processor','flowra_io.release_batch(text,text,text,bigint)','EXECUTE'),"
        "has_function_privilege('sink','flowra_io.release_batch(text,text,text,bigint)','EXECUTE'),"
        "has_function_privilege('settler','flowra_io.release_batch(text,text,text,bigint)','EXECUTE')"
    )
    checks.ok(
        "only settler may execute confirm_output; nobody may call release_batch",
        privileges == "f|f|t|f|f|f",
        privileges,
    )
    table_privileges = sql(
        "SELECT has_table_privilege('processor','flowra_io.batches','DELETE'),"
        "has_table_privilege('processor','flowra_io.stream_outputs','DELETE'),"
        "has_table_privilege('processor','flowra_io.stream_runs','DELETE'),"
        "has_table_privilege('sink','flowra_io.batches','INSERT'),"
        "has_table_privilege('sink','flowra_io.stream_outputs','SELECT'),"
        "has_table_privilege('settler','flowra_io.stream_outputs','INSERT'),"
        "has_table_privilege('settler','flowra_io.stream_outputs','DELETE')"
    )
    checks.ok(
        "source role cannot delete or confirm; sink and settler stay read-only on the outbox",
        table_privileges == "f|f|f|f|f|f|f",
        table_privileges,
    )
    attempt = raw_psql(
        f"SET ROLE processor; SELECT flowra_io.confirm_output('{STREAM}',0,'{'0'*32}','{'0'*64}',1);"
    )
    checks.ok(
        "source role is denied confirm_output at runtime",
        attempt.returncode != 0 and b"permission denied" in attempt.stderr,
        (attempt.returncode, attempt.stderr.decode()[-300:]),
    )
    attempt = raw_psql(
        f"SET ROLE processor; SELECT flowra_io.release_batch('{STREAM}','{'0'*32}','{'0'*64}',1);"
    )
    checks.ok(
        "source role is denied release_batch at runtime",
        attempt.returncode != 0 and b"permission denied" in attempt.stderr,
        (attempt.returncode, attempt.stderr.decode()[-300:]),
    )

    # ---------------------------------------------------------------- Kafka
    kafka = services.start_kafka(ips["kafka"])
    log("Kafka ready")
    services.kafka_topic(MAIN_TOPIC)
    services.kafka_topic(STRICT_TOPIC)
    checks.ok(
        "kafka mTLS rejects a client without a certificate",
        services.kafka_without_client_cert_is_rejected(),
    )

    # ---------------------------------------------------------------- Doris
    doris_password = "e2e-" + secrets.token_hex(10)
    doris, doris_proxy = services.start_doris(ips["doris"], doris_password)
    doris_host, https_port = doris_proxy.ip, doris_proxy.port
    log(f"Doris ready; TLS terminator on {doris_host}:{https_port} -> BE 8040")
    services.doris_exec(
        doris,
        "CREATE TABLE flowra.strict_events(seq BIGINT NOT NULL, event JSON, "
        "region VARCHAR(16) NOT NULL) DISTRIBUTED BY HASH(seq) BUCKETS 1 "
        "PROPERTIES('replication_num'='1')",
    )

    def doris_count(table):
        return int(services.doris_query(doris, f"SELECT COUNT(*) FROM flowra.{table}").strip())

    def doris_view():
        return services.doris_query(
            doris,
            "SELECT seq, "
            "COALESCE(JSON_EXTRACT_STRING(event,'$.record.before.region'),'-'), "
            "COALESCE(JSON_EXTRACT_STRING(event,'$.record.before.sum'),'-'), "
            "COALESCE(JSON_EXTRACT_STRING(event,'$.record.after.region'),'-'), "
            "COALESCE(JSON_EXTRACT_STRING(event,'$.record.after.sum'),'-'), "
            "COALESCE(JSON_EXTRACT_STRING(event,'$.port'),'-'), "
            "COALESCE(JSON_EXTRACT_STRING(event,'$.sourceSeq'),'-') "
            "FROM flowra.events ORDER BY seq",
        ).strip()

    # ------------------------------------------------------ vaults + profiles
    tool = str(BIN / "flowra")
    kafka_key = (services.kafka_secrets / "client.key").read_text()
    ca = str(services.certs / "ca.crt")

    worker_vault, worker_key = work / "worker.vault.json", work / "worker.vault.key"
    sink_vault, sink_key = work / "sink.vault.json", work / "sink.vault.key"
    settle_vault, settle_key = work / "settle.vault.json", work / "settle.vault.key"
    make_vault(
        tool, worker_vault, worker_key,
        {"worker_user": "processor", "worker_pass": worker_password, "kafka_key": kafka_key},
    )
    make_vault(
        tool, sink_vault, sink_key,
        {
            "sink_user": "sink", "sink_pass": sink_password,
            "doris_user": "flowra_plugin", "doris_password": doris_password,
        },
    )
    make_vault(
        tool, settle_vault, settle_key,
        {"settle_user": "settler", "settle_pass": settle_password},
    )
    for path in (worker_vault, sink_vault, settle_vault, worker_key, sink_key, settle_key):
        os.chmod(path, 0o600)

    def batches(role):
        return {
            "host": ips["pg"], "port": 5432, "database": "flowra", "ca": ca,
            "user_secret": role + "_user", "password_secret": role + "_pass",
        }

    worker_profiles = work / "worker-profiles.json"
    worker_profiles.write_text(
        json.dumps(
            {
                "streams": {
                    "worker": {
                        "stream": STREAM,
                        "batches": batches("worker"),
                        "endpoint": {
                            "kind": "kafka",
                            "brokers": [f"{ips['kafka']}:9093"],
                            "ca": ca,
                            "certificate": str(services.certs / "kafka-client.crt"),
                            "key_secret": "kafka_key",
                            "topic": MAIN_TOPIC,
                            "partition": 0,
                        },
                        "worker": {"binding": "orders_v1", "mode": "kafka", "offset": 0},
                    },
                    "worker_strict": {
                        "stream": STRICT_STREAM,
                        "batches": batches("worker"),
                        "endpoint": {
                            "kind": "kafka",
                            "brokers": [f"{ips['kafka']}:9093"],
                            "ca": ca,
                            "certificate": str(services.certs / "kafka-client.crt"),
                            "key_secret": "kafka_key",
                            "topic": STRICT_TOPIC,
                            "partition": 0,
                        },
                        "worker": {"binding": "strict_v1", "mode": "kafka", "offset": 0},
                    },
                }
            },
            indent=1,
        )
    )
    sink_profiles = work / "sink-profiles.json"
    sink_profiles.write_text(
        json.dumps(
            {
                "streams": {
                    "doris_sink": {
                        "stream": STREAM,
                        "batches": batches("sink"),
                        "endpoint": {
                            "kind": "doris", "host": doris_host, "port": https_port,
                            "database": "flowra", "table": "events", "ca": ca,
                            "user_secret": "doris_user", "password_secret": "doris_password",
                        },
                    },
                    "doris_strict": {
                        "stream": STRICT_STREAM,
                        "batches": batches("sink"),
                        "endpoint": {
                            "kind": "doris", "host": doris_host, "port": https_port,
                            "database": "flowra", "table": "strict_events", "ca": ca,
                            "user_secret": "doris_user", "password_secret": "doris_password",
                        },
                    },
                }
            },
            indent=1,
        )
    )
    os.chmod(worker_profiles, 0o600)
    os.chmod(sink_profiles, 0o600)

    # Worker env intentionally contains only its own profile and vault; the
    # sink profile/vault paths never appear in it.
    worker_env = dict(
        os.environ,
        FLOWRA_NATIVE_PROFILES=str(worker_profiles),
        FLOWRA_VAULT=str(worker_vault),
        FLOWRA_VAULT_KEY_FILE=str(worker_key),
        FLOWRA_NATIVE_RENEWAL="1",
    )
    settler_env = dict(os.environ, FLOWRA_VAULT=str(settle_vault), FLOWRA_VAULT_KEY_FILE=str(settle_key))
    sink_env = dict(
        os.environ,
        FLOWRA_NATIVE_PROFILES=str(sink_profiles),
        FLOWRA_VAULT=str(sink_vault),
        FLOWRA_VAULT_KEY_FILE=str(sink_key),
    )
    checks.ok(
        "worker profile/env holds no Doris endpoint or sink vault path",
        "doris" not in worker_profiles.read_text().lower()
        and str(sink_vault) not in worker_env.values()
        and str(sink_key) not in worker_env.values()
        and "doris_user" not in worker_vault.read_text(),
        worker_profiles.read_text(),
    )

    def settle_config(stream, sink_profile):
        path = work / f"settle-{stream}.json"
        path.write_text(
            json.dumps(
                {
                    "stream": stream,
                    "batches": batches("settle"),
                    "sink": {
                        "binary": str(BIN / "flowra-doris-sink"),
                        "profile": sink_profile,
                        "schema_policy": "block",
                        "env": {
                            "FLOWRA_NATIVE_PROFILES": str(sink_profiles),
                            "FLOWRA_VAULT": str(sink_vault),
                            "FLOWRA_VAULT_KEY_FILE": str(sink_key),
                        },
                    },
                    "poll_ms": 100,
                },
                indent=1,
            )
        )
        os.chmod(path, 0o600)
        return path

    settle_main = settle_config(STREAM, "doris_sink")
    settle_strict = settle_config(STRICT_STREAM, "doris_strict")

    def settle(config_path, max_batches=0, timeout=180):
        command = [BIN / "flowra-stream-settle", "--config", str(config_path), "--once"]
        if max_batches:
            command += ["--max", str(max_batches)]
        result = run(command, env=settler_env, check=False, timeout=timeout)
        events = [
            json.loads(line)
            for line in result.stdout.decode().splitlines()
            if line.strip().startswith("{")
        ]
        return result.returncode, events, result

    # ------------------------------------------------------ shared DB helpers
    def progress(stream=STREAM):
        return int(
            sql(
                f"SELECT (body::jsonb->>'next')::bigint FROM flowra_io.stream_runs "
                f"WHERE stream='{stream}'"
            )
        )

    def sent(stream=STREAM):
        return int(
            sql(
                f"SELECT (body::jsonb->>'sent')::bigint FROM flowra_io.stream_runs "
                f"WHERE stream='{stream}'"
            )
        )

    def outbox(stream=STREAM):
        text = sql(
            f"SELECT first_seq::text || '|' || next_seq::text || '|' || handle "
            f"FROM flowra_io.stream_outputs WHERE stream='{stream}' ORDER BY first_seq"
        )
        return [tuple(line.split("|")) for line in text.splitlines() if line]

    def batch_rows(stream=STREAM):
        return int(sql(f"SELECT count(*) FROM flowra_io.batches WHERE stream='{stream}'"))

    def granted_advisory_locks():
        return int(
            sql("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted")
        )

    # ---------------------------------------------------------- phase 1: happy path
    main_worker = Worker(worker_env, "worker", STREAM)
    workers.append(main_worker)
    # Produce the first six records before the worker starts so every page of
    # two inputs is deterministic (never a partially filled page).
    services.kafka_produce(
        MAIN_TOPIC, [kafka_line(i, r, a) for i, (r, a) in enumerate(MESSAGES[:6])], 6
    )
    main_worker.start()
    try:
        wait_until(lambda: progress() == 6 and len(outbox()) == 3, 60, "six records committed")
    except Exception:
        checks.ok(
            "stream-worker continuous-v1 commits six Kafka records as three two-row batches",
            False,
            (progress(), outbox(), main_worker.errors),
        )
        raise
    checks.ok(
        "stream-worker continuous-v1 commits six Kafka records as three two-row batches",
        [item[0] for item in outbox()] == ["0", "2", "4"]
        and all(int(item[1]) - int(item[0]) == 2 for item in outbox())
        and not main_worker.errors,
        (outbox(), main_worker.errors),
    )
    checks.ok("Doris is untouched before delivery", doris_count("events") == 0, doris_count("events"))

    # Phase 1: bounded settlement confirms only verified heads and leaves the
    # remaining outstanding row for the next invocation.
    rc, events, result = settle(settle_main, max_batches=2)
    confirmed = [event for event in events if event.get("event") == "confirmed"]
    stopped = [event for event in events if event.get("event") == "stopped"]
    checks.ok(
        "bounded settlement applies and auto-confirms only the two verified head batches",
        rc == 0
        and [event["first_seq"] for event in confirmed] == [0, 2]
        and len(stopped) == 1
        and stopped[0].get("reason") == "max_batches"
        and [item[0] for item in outbox()] == ["4"]
        and batch_rows() == 1
        and progress() == 6
        and sent() == 6
        and not main_worker.errors,
        (rc, events, result.stderr.decode()[-800:], outbox(), batch_rows(), main_worker.errors),
    )
    expected = expected_outputs()
    checks.ok(
        "Doris holds the four expected output rows after two confirmations",
        doris_count("events") == 4
        and doris_view().splitlines() == expected_doris_rows(expected[:4]),
        doris_view(),
    )

    # -------------------------------------- phase 2: duplicate label stays outstanding
    pending = outbox()
    handle = pending[0][2]
    # Apply that batch out-of-band through the sink: the label now exists in
    # Doris but nothing confirmed the outbox row (as after a lost acknowledgement).
    out_of_band = Native(BIN / "flowra-doris-sink", sink_env)
    natives.append(out_of_band)
    applied = out_of_band.call(
        "apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": handle}
    )
    out_of_band.close()
    natives.remove(out_of_band)
    checks.ok(
        "out-of-band sink apply lands rows without touching the outbox",
        applied.get("ok") is True
        and applied["result"]["sink"]["applied"] is True
        and doris_count("events") == 6
        and outbox() == pending
        and batch_rows() == 1,
        (applied, doris_count("events"), outbox()),
    )

    for attempt in range(2):
        rc, events, result = settle(settle_main, max_batches=1)
        blocked = [event for event in events if event.get("event") == "blocked"]
        checks.ok(
            f"duplicate label attempt {attempt + 1} is blocked without confirming",
            rc == 2
            and len(blocked) == 1
            and blocked[0].get("code") == "commit_unknown"
            and blocked[0].get("first_seq") == 4
            and outbox() == pending
            and batch_rows() == 1
            and doris_count("events") == 6,
            (rc, events, result.stderr.decode()[-500:], outbox(), batch_rows(), doris_count("events")),
        )

    # Manual reconciliation: the operator confirms Doris already holds exactly
    # the rows of this label, then runs the existing maintainer SQL function.
    manual = sql(
        "SELECT flowra_io.confirm_output(stream,first_seq,handle,digest,staging_id) "
        "FROM flowra_io.stream_outputs JOIN flowra_io.batches USING(stream,handle) "
        f"WHERE stream='{STREAM}' AND first_seq=4"
    )
    checks.ok(
        "maintainer manually confirms the reconciled head batch",
        manual == "t" and outbox() == [] and batch_rows() == 0
        and doris_count("events") == 6,
        (manual, outbox(), batch_rows(), doris_count("events")),
    )

    # ------------------- phase 3: kill the worker, feed while down, restart it
    main_worker.crash()
    wait_until(lambda: granted_advisory_locks() == 0, 15, "advisory lock release after kill")
    checks.ok(
        "hard-killed stream worker releases its shard claim at checkpoint 6",
        granted_advisory_locks() == 0 and progress() == 6 and outbox() == [],
        (granted_advisory_locks(), progress(), outbox()),
    )
    # Records arrive while no worker is running; the next worker must resume at
    # the shared checkpoint (offset 6), not at the policy offset or local state.
    services.kafka_produce(
        MAIN_TOPIC,
        [kafka_line(i, r, a) for i, (r, a) in enumerate(MESSAGES[6:10], start=6)],
        10,
    )
    time.sleep(1.5)
    checks.ok(
        "no output is staged while the worker is down",
        progress() == 6 and outbox() == [] and batch_rows() == 0,
        (progress(), outbox(), batch_rows()),
    )
    resumed = Worker(worker_env, "worker", STREAM)
    workers.append(resumed)
    resumed.start()
    try:
        wait_until(
            lambda: progress() == 10 and len(outbox()) == 2, 60, "restarted worker catches up"
        )
    except Exception:
        checks.ok(
            "restarted worker resumes from the shared checkpoint",
            False,
            (progress(), outbox(), resumed.errors),
        )
        raise
    checks.ok(
        "restarted worker resumes from the shared checkpoint without gaps or duplicates",
        progress() == 10
        and [item[0] for item in outbox()] == ["6", "8"]
        and batch_rows() == 2
        and not resumed.errors
        and resumed.rounds > 0,
        (progress(), outbox(), batch_rows(), resumed.errors, resumed.rounds),
    )
    rc, events, result = settle(settle_main, max_batches=1)
    confirmed = [event for event in events if event.get("event") == "confirmed"]
    checks.ok(
        "settlement resumes with the next verified batch after recovery",
        rc == 0
        and [event["first_seq"] for event in confirmed] == [6]
        and [item[0] for item in outbox()] == ["8"]
        and batch_rows() == 1
        and doris_count("events") == 8,
        (rc, events, result.stderr.decode()[-500:], outbox(), batch_rows(), doris_count("events")),
    )
    rc, events, result = settle(settle_main)
    confirmed = [event for event in events if event.get("event") == "confirmed"]
    idle = [event for event in events if event.get("event") == "idle"]
    checks.ok(
        "settlement drains the last recovered batch and retires every row",
        rc == 0
        and [event["first_seq"] for event in confirmed] == [8]
        and len(idle) == 1
        and idle[0].get("confirmed") == 1
        and outbox() == []
        and batch_rows() == 0
        and progress() == 10
        and sent() == 10,
        (rc, events, result.stderr.decode()[-500:], outbox(), batch_rows(), progress(), sent()),
    )
    checks.ok(
        "Doris holds all ten expected output rows in order exactly once",
        doris_count("events") == 10
        and doris_view().splitlines() == expected_doris_rows(expected),
        doris_view(),
    )
    rc, events, _ = settle(settle_main)
    checks.ok(
        "an empty outbox is idle and confirms nothing",
        rc == 0
        and [event.get("event") for event in events] == ["idle"]
        and events[0].get("confirmed") == 0
        and outbox() == [],
        events,
    )
    resumed.crash()

    # ------------------------------------ phase 4: partial load stays outstanding
    strict_worker = Worker(worker_env, "worker_strict", STRICT_STREAM)
    workers.append(strict_worker)
    services.kafka_produce(
        STRICT_TOPIC,
        [
            kafka_line(0, "north", 10),
            kafka_line(1, "north", 5),
        ],
        2,
    )
    strict_worker.start()
    wait_until(
        lambda: progress(STRICT_STREAM) == 2 and len(outbox(STRICT_STREAM)) == 1,
        60,
        "strict stream batch",
    )
    strict_handle = outbox(STRICT_STREAM)[0][2]
    rc, events, result = settle(settle_strict)
    blocked = [event for event in events if event.get("event") == "blocked"]
    checks.ok(
        "Doris-filtered rows (partial load) are blocked and never auto-confirmed",
        rc == 2
        and len(blocked) == 1
        and blocked[0].get("code") in ("partial_load", "commit_unknown")
        and blocked[0].get("first_seq") == 0
        and blocked[0].get("handle") == strict_handle
        and doris_count("strict_events") == 0
        and outbox(STRICT_STREAM) == [("0", "2", strict_handle)]
        and batch_rows(STRICT_STREAM) == 1,
        (rc, events, result.stderr.decode()[-500:], outbox(STRICT_STREAM), doris_count("strict_events")),
    )
    rc2, events2, _ = settle(settle_strict)
    checks.ok(
        "partial-load refusal is repeatable and keeps the batch outstanding",
        rc2 == 2
        and [event.get("event") for event in events2] == ["blocked"]
        and outbox(STRICT_STREAM) == [("0", "2", strict_handle)]
        and batch_rows(STRICT_STREAM) == 1
        and doris_count("strict_events") == 0,
        (rc2, events2, outbox(STRICT_STREAM)),
    )
    strict_worker.crash()

    summary["checks"] = checks.passed
    summary["ok"] = True


def main():
    for needed in ["flowra", "flowra-stream-worker", "flowra-stream-settle", "flowra-doris-sink"]:
        if not (BIN / needed).is_file():
            raise SystemExit(
                f"missing Linux binary {BIN / needed}; build flowra-stream-io bins and set "
                "FLOWRA_F16_BIN_DIR to a directory holding flowra plus all four binaries"
            )
    if os.name == "nt":
        raise SystemExit("run this script inside WSL/Linux where Docker is available")

    work = Path(tempfile.mkdtemp(prefix="flowra-stream-e2e-"))
    services = Services(work)
    checks = Checks()
    started = time.monotonic()
    workers = []
    natives = []
    summary = {
        "checks": [],
        "binaries": {},
        "ok": False,
    }
    try:
        summary["binaries"] = {
            name: hashlib.sha256((BIN / name).read_bytes()).hexdigest()
            for name in ["flowra-stream-worker", "flowra-stream-settle", "flowra-doris-sink"]
        }
        log(f"work dir {work}")
        verify(work, services, checks, workers, natives, summary)
        print(
            json.dumps(
                {
                    "ok": True,
                    "checks": len(checks.passed),
                    "durationSeconds": round(time.monotonic() - started, 1),
                }
            )
        )
    finally:
        for worker in workers:
            worker.crash()
        for native in natives:
            try:
                native.close()
            except Exception:
                pass
        summary["checks"] = checks.passed
        summary["durationSeconds"] = round(time.monotonic() - started, 1)
        if SUMMARY:
            Path(SUMMARY).write_text(json.dumps(summary, indent=1) + "\n")
        services.close()


if __name__ == "__main__":
    main()
