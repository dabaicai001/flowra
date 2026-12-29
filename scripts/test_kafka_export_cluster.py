#!/usr/bin/env python3
"""K01/K02 managed verification on the production topology.

Runs 1 Coordinator + 2 Workers as separately addressed Docker network
namespaces (simulated hosts) under one disposable Docker network, in
production mode with TLS/mTLS control and management endpoints, a signed
flowra.native.v1 policy and real cgroup v2 job isolation. PostgreSQL 16,
RustFS, MySQL 8 (source and mirror target) and Kafka 3.9.1 (KRaft, TLS with
required client certificates) run as isolated services.

The test drives the real management API through the JSON CLI:

* three managed syncs created with ``syncs.save``: MySQL → Kafka as Flowra JSON
  and Canal JSON, PostgreSQL → Kafka as Debezium JSON;
* the wizard gates (mapping confirmation, calibration refusal for an event
  target), ``syncs.test``, ``syncs.start``, ``syncs.pause`` and ``syncs.resume``;
* Kafka → MySQL / PostgreSQL keyed mirror as independent ``jobs.submit`` jobs;
* optionally a real browser walkthrough of the Studio wizard and a real
  ``flowra-studio`` process (FLOWRA_KAFKA_BROWSER=yes).

Run through a delegated systemd unit (see scripts/test-delegated.sh kafka-managed):

    FLOWRA_P05_BIN_DIR=/var/tmp/flowra-kafka-target/release \\
    FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1 \\
    FLOWRA_KAFKA_BROWSER=yes \\
    systemd-run --pipe --wait --collect -p Delegate=yes \\
      --working-directory=/mnt/d/flowra \\
      --setenv=CARGO_TARGET_DIR=/var/tmp/flowra-kafka-target \\
      --setenv=FLOWRA_P05_BIN_DIR=/var/tmp/flowra-kafka-target/release \\
      --setenv=FLOWRA_P05_RELEASE=1 --setenv=FLOWRA_P05_SKIP_BUILD=1 \\
      --setenv=FLOWRA_KAFKA_BROWSER=yes \\
      bash scripts/test-delegated.sh kafka-managed

Environment:
    FLOWRA_KAFKA_SUMMARY   optional JSON summary output path
    FLOWRA_KAFKA_KEEP     1 keeps the workspace and containers on failure
    FLOWRA_KAFKA_BROWSER  yes runs the Studio browser phases
    FLOWRA_KAFKA_EVIDENCE directory for screenshots and the scenario record
"""
from __future__ import annotations

import getpass
import hashlib
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import test_p07_cluster as cluster  # noqa: E402

WORKERS = ["worker-a", "worker-b"]
cluster.WORKERS = WORKERS
from test_p07_cluster import Topology, docker  # noqa: E402
import test_p02b_shared_storage as cli  # noqa: E402
from test_p05_mysql_sink import BIN, p04, with_services  # noqa: E402

TOPIC = "orders"
SYNC_MYSQL, SYNC_CANAL, SYNC_PG = "kafka-mysql", "kafka-canal", "kafka-pg"
STREAM_MYSQL, STREAM_CANAL, STREAM_PG = "orders_mysql", "orders_canal", "orders_pg"
SUMMARY_PATH = os.environ.get("FLOWRA_KAFKA_SUMMARY")
KEEP = os.environ.get("FLOWRA_KAFKA_KEEP") == "1"
BROWSER = os.environ.get("FLOWRA_KAFKA_BROWSER") == "yes"
EVIDENCE = os.environ.get("FLOWRA_KAFKA_EVIDENCE")


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def write_json(path: Path, value) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


class KafkaTopology(Topology):
    def __init__(self):
        super().__init__()
        self.checks: list[dict] = []
        self.windows: list[dict] = []
        self.plugins: dict[str, dict] = {}
        self.grants: list[dict] = []
        self.services: dict[str, str] = {}
        self.kafka_ip = ""
        self.kafka_name = ""
        self.kafka_root: Path | None = None
        self.studio = None
        self.studio_url = ""
        self.window_started = time.monotonic()
        self.browser_results: list[dict] = []

    # -- Topology hooks ----------------------------------------------------
    def connect(self, profiles, source, target, tls):
        self.mysql_services = {"source": source, "target": target}
        self.tls_dir = tls
        super().connect(profiles, source, target, tls)

    def note(self, name: str, detail: str = "") -> None:
        self.checks.append({"name": name, "detail": detail})
        print(f"PASS {name}" + (f": {detail}" if detail else ""), flush=True)

    def check(self, condition, name: str, detail: object = None) -> None:
        if not condition:
            raise AssertionError(f"{name}: {detail!r}"[:3000])
        self.note(name, "" if detail is None else str(detail)[:200])

    # -- plugin installation and signed policy ----------------------------
    def install_plugins(self) -> None:
        specs = [
            ("mysql_source", "mysql-source-rust", "flowra-mysql-source", "rust-source-v1"),
            ("kafka_sink", "kafka-sink-rust", "flowra-kafka-sink", "rust-sink-v1"),
            ("postgres_cdc", "postgres-cdc-rust", "flowra-postgres-cdc", "rust-source-v1"),
            ("kafka_source", "kafka-source-rust", "flowra-kafka-source", "rust-source-v1"),
            ("kafka_mirror", "kafka-mirror-rust", "flowra-kafka-mirror", "rust-sink-v1"),
        ]
        device = os.stat(self.root).st_dev
        if not Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}").exists():
            raise RuntimeError("TMPDIR must be on a block device for production Worker io.max")
        for key, folder, binary, permission in specs:
            package = self.root / ("package-" + key)
            shutil.copytree(ROOT / "connectors" / folder, package)
            exe = BIN / binary
            digest = sha256_file(exe)
            shutil.copy2(exe, package / "plugin.bin")
            manifest = tomllib.loads((package / "plugin.toml").read_text())["plugin"]
            self.plugins[key] = {
                "id": manifest["id"],
                "version": manifest["version"],
                "digest": digest,
            }
            disk = dict(
                major=os.major(device),
                minor=os.minor(device),
                bytesPerSecond=134217728,
            )
            self.grants.append(
                dict(
                    artifact=dict(
                        id=manifest["id"],
                        version=manifest["version"],
                        digest=digest,
                    ),
                    disk=disk,
                    permission=permission,
                    platform="linux-" + platform.machine(),
                )
            )
            cli.ok_invoke(self.config, "plugins.install", {"path": str(package)})
        print("plugins installed: " + ", ".join(
            f"{v['id']}@{v['version']}" for v in self.plugins.values()
        ), flush=True)

    def sign_policy(self) -> None:
        policy = self.root / "policy.json"
        write_json(
            policy,
            dict(
                format="flowra.native.v1",
                grants=self.grants,
                dependencyLockSha256=sha256_file(ROOT / "Cargo.lock"),
            ),
        )
        key = self.root / "publisher.key"
        try:
            p04.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(key)])
            public = subprocess.check_output(
                ["openssl", "pkey", "-in", str(key), "-pubout", "-outform", "DER"]
            )
            p04.run(
                [
                    "openssl",
                    "pkeyutl",
                    "-sign",
                    "-rawin",
                    "-inkey",
                    str(key),
                    "-in",
                    str(policy),
                    "-out",
                    str(self.root / "policy.json.sig"),
                ]
            )
            assert len(public) == 44 and public[:12].hex() == "302a300506032b6570032100"
            (self.root / "policy.json.trust").write_bytes(
                public[12:] + hashlib.sha256(policy.read_bytes()).digest()
            )
        finally:
            key.unlink(missing_ok=True)

    # -- Kafka service -----------------------------------------------------
    def start_kafka(self) -> None:
        kroot = self.kafka_root = self.root / "kafka"
        kroot.mkdir(mode=0o755, exist_ok=True)
        os.chmod(kroot, 0o755)
        ip = self.kafka_ip = self.ip(24)
        password = secrets.token_hex(16)
        p04.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=k01-managed-ca",
                "-keyout",
                str(kroot / "ca.key"),
                "-out",
                str(kroot / "ca.crt"),
            ]
        )
        for name, common in [("kafka", "kafka.internal"), ("client", "client.internal")]:
            d = kroot / name
            d.mkdir(mode=0o755, exist_ok=True)
            os.chmod(d, 0o755)
            p04.run(
                [
                    "openssl",
                    "req",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-subj",
                    f"/CN={common}",
                    "-keyout",
                    str(d / "server.key"),
                    "-out",
                    str(d / "req"),
                ]
            )
            (d / "ext").write_text(
                f"subjectAltName=IP:{ip},DNS:{common}\n"
                "extendedKeyUsage=serverAuth,clientAuth\n"
            )
            p04.run(
                [
                    "openssl",
                    "x509",
                    "-req",
                    "-days",
                    "1",
                    "-in",
                    str(d / "req"),
                    "-CA",
                    str(kroot / "ca.crt"),
                    "-CAkey",
                    str(kroot / "ca.key"),
                    "-CAcreateserial",
                    "-extfile",
                    str(d / "ext"),
                    "-out",
                    str(d / "server.crt"),
                ]
            )
            p04.run(
                [
                    "openssl",
                    "pkcs12",
                    "-export",
                    "-in",
                    str(d / "server.crt"),
                    "-inkey",
                    str(d / "server.key"),
                    "-certfile",
                    str(kroot / "ca.crt"),
                    "-out",
                    str(kroot / f"{name}.p12"),
                    "-passout",
                    f"pass:{password}",
                ]
            )
        docker(
            "run",
            "--rm",
            "--network",
            "none",
            "--user",
            "0:0",
            "--entrypoint",
            "/opt/java/openjdk/bin/keytool",
            "-v",
            f"{kroot}:/secrets",
            "apache/kafka:3.9.1",
            "-importcert",
            "-noprompt",
            "-alias",
            "ca",
            "-file",
            "/secrets/ca.crt",
            "-keystore",
            "/secrets/trust.p12",
            "-storetype",
            "PKCS12",
            "-storepass",
            password,
        )
        (kroot / "pass").write_text(password + "\n")
        (kroot / "client.properties").write_text(
            "security.protocol=SSL\n"
            "ssl.truststore.type=PKCS12\n"
            "ssl.truststore.location=/etc/kafka/secrets/trust.p12\n"
            f"ssl.truststore.password={password}\n"
            "ssl.keystore.type=PKCS12\n"
            "ssl.keystore.location=/etc/kafka/secrets/client.p12\n"
            f"ssl.keystore.password={password}\n"
            f"ssl.key.password={password}\n"
        )
        for path in [kroot / "pass", kroot / "client.properties", *kroot.glob("*.p12")]:
            os.chmod(path, 0o644)
        for path in [kroot / "ca.crt", kroot / "client" / "server.crt", kroot / "client" / "server.key"]:
            os.chmod(path, 0o644)
        cluster_id = (
            __import__("base64").b64encode(secrets.token_bytes(16)).decode().replace("+", "-").replace("/", "_").rstrip("=")
        )
        self.kafka_name = self.container(
            "kafka",
            24,
            "--memory=1250m",
            "--cpus=2",
            "-v",
            f"{kroot}:/etc/kafka/secrets:ro",
            "-e",
            f"CLUSTER_ID={cluster_id}",
            "-e",
            "KAFKA_NODE_ID=1",
            "-e",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "-e",
            "KAFKA_LISTENERS=SSL://0.0.0.0:9093,CONTROLLER://127.0.0.1:9094",
            "-e",
            f"KAFKA_ADVERTISED_LISTENERS=SSL://{ip}:9093",
            "-e",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SSL:SSL",
            "-e",
            "KAFKA_INTER_BROKER_LISTENER_NAME=SSL",
            "-e",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9094",
            "-e",
            "KAFKA_SSL_CLIENT_AUTH=required",
            "-e",
            "KAFKA_SSL_KEYSTORE_FILENAME=kafka.p12",
            "-e",
            "KAFKA_SSL_TRUSTSTORE_FILENAME=trust.p12",
            "-e",
            "KAFKA_SSL_KEYSTORE_CREDENTIALS=pass",
            "-e",
            "KAFKA_SSL_KEY_CREDENTIALS=pass",
            "-e",
            "KAFKA_SSL_TRUSTSTORE_CREDENTIALS=pass",
            "-e",
            "KAFKA_SSL_KEYSTORE_TYPE=PKCS12",
            "-e",
            "KAFKA_SSL_TRUSTSTORE_TYPE=PKCS12",
            "-e",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "-e",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
            "-e",
            "KAFKA_HEAP_OPTS=-Xmx384m -Xms128m",
            "apache/kafka:3.9.1",
        )

        def ready():
            logs = p04.run(
                ["docker", "logs", self.kafka_name],
                check=False,
                timeout=20,
            )
            return b"Kafka Server started" in logs.stdout or b"Kafka Server started" in logs.stderr

        p04.wait_until(ready, 90, "Kafka broker")
        docker(
            "exec",
            self.kafka_name,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            f"{ip}:9093",
            "--command-config",
            "/etc/kafka/secrets/client.properties",
            "--create",
            "--topic",
            TOPIC,
            "--partitions",
            "6",
            "--replication-factor",
            "1",
        )
        self.services["kafka"] = f"{ip}:9093"

    def consume(self, partition: int, count: int, timeout_ms: int = 6000) -> list[dict]:
        """Independently read and parse records with the Kafka console consumer."""
        result = p04.run(
            [
                "docker",
                "exec",
                self.kafka_name,
                "/opt/kafka/bin/kafka-console-consumer.sh",
                "--bootstrap-server",
                self.kafka_ip + ":9093",
                "--consumer.config",
                "/etc/kafka/secrets/client.properties",
                "--topic",
                TOPIC,
                "--partition",
                str(partition),
                "--from-beginning",
                "--max-messages",
                str(count),
                "--timeout-ms",
                str(timeout_ms),
                "--property",
                "print.key=true",
            ],
            check=False,
            timeout=40,
        )
        events = []
        for line in result.stdout.decode(errors="replace").splitlines():
            line = line.strip("\r")
            if "\t" not in line:
                continue
            key, value = line.split("\t", 1)
            try:
                key_json = json.loads(key)
                value_json = json.loads(value)
            except json.JSONDecodeError:
                continue
            events.append({"key": key_json, "value": value_json})
        return events

    def wait_events(self, partition: int, count: int, timeout: float = 60) -> list[dict]:
        deadline = time.monotonic() + timeout
        last: list[dict] = []
        while time.monotonic() < deadline:
            last = self.consume(partition, count)
            if len(last) >= count:
                return last
            time.sleep(0.7)
        raise AssertionError(
            f"partition {partition}: expected {count} events, got {len(last)}; "
            f"tail={json.dumps(last[-2:], ensure_ascii=False)[:800]}"
        )

    # -- SQL and profiles --------------------------------------------------
    def psql(self, database: str, statement: str | None = None, *, file: Path | None = None,
             extra: tuple = ()) -> str:
        args = [
            "docker",
            "exec",
            "-i",
            self.name + "-pg",
            "psql",
            "-X",
            "-q",
            "-U",
            "flowra",
            "-d",
            database,
            "-v",
            "ON_ERROR_STOP=1",
            "-A",
            "-t",
            *extra,
        ]
        data = statement.encode() if statement is not None else file.read_bytes()
        return p04.run(args, input_data=data).stdout.decode()

    def provision(self) -> None:
        # Shared PostgreSQL: export ledger, mirrors, shared batches and the
        # trigger-based PostgreSQL source database.
        self.psql("postgres", file=ROOT / "ops/stream-batches.sql")
        self.psql("postgres", file=ROOT / "ops/kafka-export.sql")
        self.psql(
            "postgres",
            "INSERT INTO flowra_io.export_heads(stream,sync_id) VALUES "
            f"('{STREAM_MYSQL}','{SYNC_MYSQL}'),('{STREAM_CANAL}','{SYNC_CANAL}'),"
            f"('{STREAM_PG}','{SYNC_PG}');",
        )
        self.psql("postgres", file=ROOT / "ops/kafka-mirror-postgres.sql")
        self.psql(
            "postgres",
            f"INSERT INTO flowra_io.mirror_offsets(stream) VALUES ('{STREAM_MYSQL}');",
        )
        self.psql("postgres", "CREATE DATABASE kafka_source;")
        self.psql(
            "kafka_source",
            "CREATE TABLE public.orders(id bigint PRIMARY KEY, price int);"
            "INSERT INTO public.orders VALUES (1,10);",
        )
        self.psql(
            "kafka_source",
            file=ROOT / "ops/postgres-cdc.sql",
            extra=("-v", "source=public.orders"),
        )
        # A separate trigger feed for the browser-created PostgreSQL sync so
        # its snapshot/changes do not overlap the CLI-created feed.
        self.psql("postgres", "CREATE DATABASE kafka_source_ui;")
        self.psql(
            "kafka_source_ui",
            "CREATE TABLE public.orders(id bigint PRIMARY KEY, price int);"
            "INSERT INTO public.orders VALUES (1,10);",
        )
        self.psql(
            "kafka_source_ui",
            file=ROOT / "ops/postgres-cdc.sql",
            extra=("-v", "source=public.orders"),
        )
        # MySQL source table and the MySQL mirror target tables.
        self.sql(
            "source",
            "CREATE TABLE orders(id BIGINT PRIMARY KEY, price INT) ENGINE=InnoDB;"
            "INSERT INTO orders VALUES (1,10);",
        )
        self.sql("target", (ROOT / "ops/kafka-mirror-mysql.sql").read_text())
        self.sql(
            "target",
            f"INSERT INTO flowra_mirror_offsets(stream) VALUES ('{STREAM_MYSQL}');",
        )

    def add_profiles(self) -> None:
        kroot = self.kafka_root
        ip = self.kafka_ip
        profiles_path = Path(self.env["FLOWRA_NATIVE_PROFILES"])
        doc = json.loads(profiles_path.read_text())
        base = doc["profiles"]["source"]
        ca = str(self.tls_dir / "ca.pem")
        pg_db = {
            "host": self.ip(20),
            "port": 5432,
            "database": "postgres",
            "ca": ca,
            "user_secret": "pg-user",
            "password_secret": "pg-password",
        }
        pg_source_db = dict(pg_db, database="kafka_source")
        mysql_db = {
            "host": self.ip(23),
            "port": 3306,
            "database": "flowra_p05",
            "ca": ca,
            "user_secret": "mysql-user",
            "password_secret": "mysql-password",
            "server_name": "mysql.internal",
        }
        state = json.loads(json.dumps(base["state"]))
        state.pop("migrate", None)
        objects = json.loads(json.dumps(base["objects"]))

        def endpoint(partition: int) -> dict:
            return {
                "kind": "kafka",
                "brokers": [f"{ip}:9093"],
                "ca": str(kroot / "ca.crt"),
                "certificate": str(kroot / "client" / "server.crt"),
                "key_secret": "kafka-client-key",
                "topic": TOPIC,
                "partition": partition,
            }

        doc["profiles"]["kafka_mysql_src"] = json.loads(json.dumps(base))
        doc["profiles"]["kafka_ui_src"] = json.loads(json.dumps(base))
        doc.setdefault("exports", {}).update(
            {
                "kafka_ui_out": {
                    "stream": "orders_ui",
                    "batches": pg_db,
                    "endpoint": endpoint(3),
                    "mysql": {"state": state, "objects": objects},
                },
                "kafka_pg_ui_out": {
                    "stream": "orders_pg_ui",
                    "batches": pg_db,
                    "endpoint": endpoint(4),
                },
                "kafka_mysql_out": {
                    "stream": STREAM_MYSQL,
                    "batches": pg_db,
                    "endpoint": endpoint(0),
                    "mysql": {"state": state, "objects": objects},
                },
                "kafka_canal_out": {
                    "stream": STREAM_CANAL,
                    "batches": pg_db,
                    "endpoint": endpoint(2),
                    "mysql": {"state": state, "objects": objects},
                },
                "kafka_pg_out": {
                    "stream": STREAM_PG,
                    "batches": pg_db,
                    "endpoint": endpoint(1),
                },
            }
        )
        doc.setdefault("feeds", {})["pg_feed"] = {
            "stream": STREAM_PG,
            "source": pg_source_db,
            "batches": pg_db,
        }
        doc["feeds"]["pg_ui_feed"] = {
            "stream": "orders_pg_ui",
            "source": dict(pg_source_db, database="kafka_source_ui"),
            "batches": pg_db,
        }
        doc.setdefault("streams", {})["kafka_reader_mysql"] = {
            "stream": STREAM_MYSQL,
            "batches": pg_db,
            "endpoint": endpoint(0),
        }
        doc.setdefault("mirrors", {}).update(
            {
                "mirror_mysql": {
                    "stream": STREAM_MYSQL,
                    "partition": 0,
                    "backend": "mysql",
                    "batches": pg_db,
                    "target": mysql_db,
                },
                "mirror_pg": {
                    "stream": STREAM_MYSQL,
                    "partition": 0,
                    "backend": "postgres",
                    "batches": pg_db,
                    "target": pg_db,
                },
            }
        )
        profiles_path.write_text(json.dumps(doc, indent=2))
        os.chmod(profiles_path, 0o600)
        vault = Path(self.env["FLOWRA_VAULT"])
        key_file = Path(self.env["FLOWRA_VAULT_KEY_FILE"])
        client_key = (kroot / "client" / "server.key").read_text()
        p04.security(
            [
                "vault-set",
                str(vault),
                "--key-file",
                str(key_file),
                "--name",
                "kafka-client-key",
            ],
            stdin=(client_key if client_key.endswith("\n") else client_key + "\n").encode(),
        )

    # -- managed sync helpers ---------------------------------------------
    def sync(self, sync_id: str) -> dict:
        return cli.ok_call(self.config, ["resources", "get", "sync", sync_id])["resource"]

    def sync_invoke(self, operation: str, sync_id: str, **params) -> dict:
        return cli.ok_invoke(
            self.config,
            "syncs." + operation,
            dict(syncId=sync_id, **params),
        )

    def sync_error(self, operation: str, sync_id: str, *, dry: bool = False, **params) -> dict:
        payload = json.dumps(dict(syncId=sync_id, **params)).encode()
        args = [
            str(BIN / "flowra"),
            "--config",
            str(self.config),
            "invoke",
            "syncs." + operation,
        ]
        if dry:
            args.append("--dry-run")
        else:
            args += ["--request-id", "k01-" + operation + "-" + secrets.token_hex(6)]
        args.append("--json")
        result = p04.run(args, input_data=payload, check=False, timeout=40)
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise AssertionError(
                f"non-JSON response for {operation}: exit={result.returncode} "
                f"stdout={result.stdout[-1000:]!r} stderr={result.stderr[-500:]!r}"
            ) from error

    def wait_sync(self, sync_id: str, predicate, label: str, timeout: float = 90) -> dict:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            record = self.sync(sync_id)
            last = record
            if predicate(record):
                return record
            if record.get("status") == "failed":
                raise AssertionError(
                    f"{label}: sync {sync_id} failed: "
                    + json.dumps(
                        {
                            "progress": record.get("progress"),
                            "history": record.get("history", [])[-5:],
                        },
                        ensure_ascii=False,
                    )[:2500]
                )
            time.sleep(0.35)
        raise AssertionError(
            f"timeout waiting for {label}: "
            + json.dumps(
                {
                    "status": last.get("status") if last else None,
                    "checks": last.get("checks") if last else None,
                    "wizard": (last.get("wizard") if last else None),
                    "progress": {
                        k: last["progress"].get(k)
                        for k in ("phase", "activeStep", "activeJobId", "lastError", "applied", "base")
                    } if last else None,
                    "history": (last.get("history", [])[-6:] if last else None),
                },
                ensure_ascii=False,
            )[:4000]
        )

    def dump_diagnostics(self) -> None:
        try:
            records = cli.ok_call(self.config, ["resources", "list", "sync"])["items"]
        except Exception as error:  # noqa: BLE001
            print("sync list unavailable:", error, flush=True)
            records = []
        jobs = set()
        for item in records:
            try:
                detail = self.sync(item["id"])
            except Exception:  # noqa: BLE001
                continue
            for entry in detail.get("history", []):
                if entry.get("jobId"):
                    jobs.add(entry["jobId"])
        for job in sorted(jobs)[-6:]:
            try:
                record = cli.ok_call(self.config, ["resources", "get", "job", job])["resource"]
                print("JOB", job, json.dumps(
                    {k: record.get(k) for k in ("state", "waitReason", "error", "assignments", "result")},
                    ensure_ascii=False)[:1800], flush=True)
            except Exception as error:  # noqa: BLE001
                print("job", job, "unavailable:", error, flush=True)
        for name, log in self.logs.items():
            text = log.read_text(errors="replace")
            print(f"--- {name} log tail ---\n{text[-2200:]}", flush=True)

    def save_sync(self, spec: dict, expected_revision: int | None = None) -> dict:
        payload = dict(spec)
        if expected_revision is not None:
            payload["expectedRevision"] = expected_revision
        return cli.ok_invoke(self.config, "syncs.save", payload)

    def test_sync(self, sync_id: str, timeout: float = 90) -> dict:
        self.sync_invoke("test", sync_id)
        return self.wait_sync(
            sync_id,
            lambda r: r.get("status") == "draft"
            and r["checks"].get("source") is not None
            and r["checks"].get("target") is not None
            and r["checks"]["source"]["state"] != "pending"
            and r["checks"]["target"]["state"] != "pending",
            f"checks for {sync_id}",
            timeout,
        )

    def submit_job(
        self,
        job_id: str,
        worker: str,
        plugin: dict,
        operation: str,
        config: dict,
        input_data: dict,
        timeout_ms: int = 30000,
    ) -> dict:
        job = {
            "jobId": job_id,
            "plugin": {"id": plugin["id"], "version": plugin["version"]},
            "operation": operation,
            "config": config,
            "input": input_data,
            "placement": {"mode": "required", "workerIds": [worker]},
            "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
            "timeoutMs": timeout_ms,
        }
        answer = cli.ok_invoke(self.config, "jobs.submit", job)
        deadline = time.monotonic() + 90
        last = None
        while time.monotonic() < deadline:
            record = cli.ok_call(self.config, ["resources", "get", "job", job_id])["resource"]
            last = record
            if record.get("state") in ("Completed", "Failed", "Cancelled"):
                if record["state"] != "Completed":
                    raise AssertionError(
                        f"job {job_id} ended as {record['state']}: "
                        + json.dumps(record.get("error"), ensure_ascii=False)[:1200]
                    )
                return record["result"]
            time.sleep(0.3)
        raise AssertionError(
            f"timeout waiting for job {job_id}: "
            + json.dumps({"state": last.get("state"), "waitReason": last.get("waitReason"),
                          "error": last.get("error")}, ensure_ascii=False)[:1200]
        )

    # -- scenarios ---------------------------------------------------------
    def cli_scenario(self) -> None:
        # Catalog / AI discoverability: the installed plugin form carries the
        # selectable Kafka formats and the mirror form carries its block policy.
        sink_plugin = cli.ok_call(
            self.config,
            ["resources", "get", "plugin", f"{self.plugins['kafka_sink']['id']}@{self.plugins['kafka_sink']['version']}"],
        )["resource"]
        fields = {field["key"]: field for field in sink_plugin["form"]["fields"]}
        self.check(
            fields["format"]["component"] == "select",
            "plugin form exposes Kafka format selector",
        )
        self.check(
            fields["format"]["options"] == ["flowra", "canal", "debezium"]
            and fields["format"]["default"] == "flowra",
            "Kafka formats are flowra (default), canal and debezium",
            fields["format"],
        )
        mirror_plugin = cli.ok_call(
            self.config,
            ["resources", "get", "plugin", f"{self.plugins['kafka_mirror']['id']}@{self.plugins['kafka_mirror']['version']}"],
        )["resource"]
        mirror_fields = {f["key"]: f for f in mirror_plugin["form"]["fields"]}
        self.check(
            mirror_fields["schema_policy"]["options"] == ["block"]
            and mirror_plugin["outputLevel"] == "at_least_once",
            "mirror form blocks schema changes and declares at-least-once",
        )

        mysql_source = {"id": self.plugins["mysql_source"]["id"], "version": self.plugins["mysql_source"]["version"]}
        pg_source = {"id": self.plugins["postgres_cdc"]["id"], "version": self.plugins["postgres_cdc"]["version"]}
        kafka_sink = {"id": self.plugins["kafka_sink"]["id"], "version": self.plugins["kafka_sink"]["version"]}

        def mysql_spec(sync_id: str, name: str, profile: str, fmt: str) -> dict:
            return {
                "syncId": sync_id,
                "name": name,
                "workerId": "worker-a",
                "source": {"plugin": mysql_source, "config": {"profile": "kafka_mysql_src"}},
                "target": {
                    "plugin": kafka_sink,
                    "config": {
                        "profile": profile,
                        "schema_policy": "block",
                        "format": fmt,
                        "batch_rows": 500,
                        "batch_bytes": 524288,
                    },
                },
                "table": "orders",
                "mode": "full_and_incremental",
                "pollIntervalMs": 300,
            }

        spec_mysql = mysql_spec(SYNC_MYSQL, "MySQL 订单变更 → Kafka（Flowra JSON）", "kafka_mysql_out", "flowra")
        spec_canal = mysql_spec(SYNC_CANAL, "MySQL 订单变更 → Kafka（Canal JSON）", "kafka_canal_out", "canal")
        spec_pg = {
            "syncId": SYNC_PG,
            "name": "PostgreSQL 订单变更 → Kafka（Debezium JSON）",
            "workerId": "worker-b",
            "source": {"plugin": pg_source, "config": {"profile": "pg_feed"}},
            "target": {
                "plugin": kafka_sink,
                "config": {
                    "profile": "kafka_pg_out",
                    "schema_policy": "block",
                    "format": "debezium",
                    "batch_rows": 500,
                    "batch_bytes": 524288,
                },
            },
            "table": "orders",
            "mode": "full_and_incremental",
            "pollIntervalMs": 300,
        }
        for spec in (spec_mysql, spec_canal, spec_pg):
            record = self.save_sync(spec)
            self.check(record["status"] == "draft", f"{spec['syncId']} saved as draft")
            record = self.test_sync(spec["syncId"])
            for side in ("source", "target"):
                self.check(
                    record["checks"][side]["state"] == "ok",
                    f"{spec['syncId']} {side} check ok",
                    json.dumps(record["checks"][side], ensure_ascii=False)[:400],
                )
            sink = record["checks"]["target"]["result"]["sink"]
            self.check(
                sink["mappingMode"] == "event-v1" and sink["output"]["level"] == "at_least_once",
                f"{spec['syncId']} target is an event sink at-least-once",
                sink,
            )
            self.check(
                sink["format"] == spec["target"]["config"]["format"],
                f"{spec['syncId']} sink reports selected format",
                sink["format"],
            )
            self.check(
                sink["ownerSync"] == spec["syncId"] and sink["connected"] is True,
                f"{spec['syncId']} sink bound to this sync",
            )
            if spec["syncId"] == SYNC_PG:
                preflight = record["checks"]["source"]["result"]["preflight"]
                self.check(
                    preflight["kind"] == "ordered-feed-v1"
                    and preflight["valid"] is True
                    and preflight["generation"] == 1
                    and preflight["floor"] == 0
                    and preflight["next"] == 1,
                    "PostgreSQL trigger source preflight reports ordered feed",
                    preflight,
                )
                self.check(
                    sink["sourceContract"] == "ordered-feed-v1"
                    and sink["feedId"] == record["checks"]["source"]["result"]["feedId"]
                    and sink["ownerSync"] == spec["syncId"],
                    "Kafka sink contract matches the PostgreSQL feed",
                )
            else:
                self.check(
                    sink["sourceContract"] == "snapshot-log-v1",
                    f"{spec['syncId']} sink uses the shared snapshot-log contract",
                )
                source_check = record["checks"]["source"]["result"]
                self.check(
                    source_check["stageVersion"] == 1,
                    f"{spec['syncId']} source exposes shared stage version",
                )

        # Wizard gates: start requires mapping confirmation; event targets
        # refuse overwrite calibration and live under the event target rules.
        early = self.sync_error("start", SYNC_MYSQL)
        self.check(
            not early.get("ok") and early["error"]["code"] == "mapping_unconfirmed",
            "syncs.start before mapping confirmation is rejected",
            early.get("error", {}).get("code"),
        )
        no_preview = self.sync_error("calibrate", SYNC_MYSQL)
        self.check(
            not no_preview.get("ok")
            and no_preview["error"]["code"] == "confirmation_required",
            "calibration requires an explicit preview and confirmation for every target",
            no_preview.get("error", {}).get("code"),
        )
        calibrate = self.sync_error("calibrate", SYNC_MYSQL, dry=True)
        self.check(
            not calibrate.get("ok")
            and calibrate["error"]["code"] == "event_rebase_unsupported",
            "event target refuses overwrite calibration even at preview time",
            calibrate.get("error", {}).get("code"),
        )

        for sync_id in (SYNC_MYSQL, SYNC_CANAL, SYNC_PG):
            record = self.sync(sync_id)
            self.check(
                record["wizard"]["readyToStart"] is False
                and any(b["code"] == "mapping_unconfirmed" for b in record["wizard"]["blockers"]),
                f"{sync_id} waits for mapping confirmation",
            )
            confirmed = self.save_sync(
                {"syncId": sync_id, "mapping": {"confirmed": True}},
                expected_revision=record["revision"],
            )
            self.check(
                confirmed["wizard"]["readyToStart"] is True,
                f"{sync_id} becomes ready after mapping confirmation",
            )
        listed = cli.ok_call(self.config, ["resources", "list", "sync"])["items"]
        self.check(
            {SYNC_MYSQL, SYNC_CANAL, SYNC_PG}.issubset({item["id"] for item in listed}),
            "CLI lists the three managed syncs",
        )
        for sync_id in (SYNC_MYSQL, SYNC_CANAL, SYNC_PG):
            started = self.sync_invoke("start", sync_id)
            self.check(
                started["status"] in ("running", "pausing"),
                f"syncs.start accepted {sync_id}",
                started["status"],
            )
        for sync_id in (SYNC_MYSQL, SYNC_CANAL, SYNC_PG):
            record = self.wait_sync(
                sync_id,
                lambda r: r["progress"]["applied"]["seq"] >= 1
                and r["progress"]["base"]["state"] == "done"
                and r["progress"]["phase"] == "idle",
                f"{sync_id} base applied and idle",
                120,
            )
            self.check(
                record["progress"]["applied"]["seq"] >= 1,
                f"{sync_id} applied the base snapshot through the Worker",
                record["progress"]["applied"],
            )

        # Raw Kafka check of the initial snapshot messages, one per format.
        flowra = self.wait_events(0, 1)
        self.check(
            flowra[0]["value"]["op"] == "r"
            and flowra[0]["value"]["input"] == STREAM_MYSQL
            and flowra[0]["value"]["version"] == 1
            and flowra[0]["value"]["record"]["before"] is None
            and flowra[0]["value"]["record"]["after"] == {"id": 1, "price": 10}
            and flowra[0]["key"] == {"id": 1},
            "Kafka partition 0 carries the Flowra JSON snapshot with key",
            flowra[0]["value"],
        )
        canal = self.wait_events(2, 1)
        self.check(
            canal[0]["value"]["type"] == "INSERT"
            and canal[0]["value"]["database"] == "flowra_p05"
            and canal[0]["value"]["table"] == "orders"
            and canal[0]["value"]["data"] == [{"id": "1", "price": "10"}]
            and canal[0]["key"] == {"id": 1},
            "Kafka partition 2 carries the Canal JSON snapshot",
            canal[0]["value"],
        )
        debezium = self.wait_events(1, 1)
        self.check(
            debezium[0]["value"]["op"] == "r"
            and debezium[0]["value"]["source"]["snapshot"] == "true"
            and debezium[0]["value"]["before"] is None
            and debezium[0]["value"]["after"] == {"id": 1, "price": 10}
            and debezium[0]["key"] == {"id": 1},
            "Kafka partition 1 carries the Debezium JSON snapshot",
            debezium[0]["value"],
        )

        # Incremental changes through the managed Workers: insert, update to
        # NULL and delete; both MySQL syncs and the PostgreSQL sync follow.
        self.sql(
            "source",
            "INSERT INTO orders VALUES (2,20); UPDATE orders SET price=NULL WHERE id=1; DELETE FROM orders WHERE id=2;",
        )
        self.psql(
            "kafka_source",
            "INSERT INTO public.orders VALUES (2,20); UPDATE public.orders SET price=NULL WHERE id=1; DELETE FROM public.orders WHERE id=2;",
        )
        flowra = self.wait_events(0, 4)
        canal = self.wait_events(2, 4)
        debezium = self.wait_events(1, 4)
        self.check(
            [e["value"]["op"] for e in flowra] == ["r", "c", "u", "d"]
            and [e["key"] for e in flowra] == [{"id": 1}, {"id": 2}, {"id": 1}, {"id": 2}]
            and flowra[2]["value"]["record"]["before"] == {"id": 1, "price": 10}
            and flowra[2]["value"]["record"]["after"] == {"id": 1, "price": None}
            and flowra[3]["value"]["record"]["before"] == {"id": 2, "price": 20}
            and flowra[3]["value"]["record"]["after"] is None,
            "Flowra JSON managed stream emits r/c/u/d with before/after images and keys",
            [e["value"]["op"] for e in flowra],
        )
        self.check(
            [e["value"]["type"] for e in canal] == ["INSERT", "INSERT", "UPDATE", "DELETE"]
            and canal[1]["value"]["data"] == [{"id": "2", "price": "20"}]
            and canal[2]["value"]["data"] == [{"id": "1", "price": None}]
            and canal[2]["value"]["old"] == [{"price": "10"}]
            and canal[3]["value"]["data"] == [{"id": "2", "price": "20"}],
            "Canal JSON managed stream emits INSERT/UPDATE/DELETE with string values and old image",
            [e["value"]["type"] for e in canal],
        )
        self.check(
            [e["value"]["op"] for e in debezium] == ["r", "c", "u", "d"]
            and debezium[2]["value"]["before"] == {"id": 1, "price": 10}
            and debezium[2]["value"]["after"] == {"id": 1, "price": None}
            and debezium[2]["value"]["source"]["snapshot"] == "false"
            and debezium[3]["value"]["before"] == {"id": 2, "price": 20}
            and debezium[3]["value"]["after"] is None,
            "Debezium JSON managed stream emits r/c/u/d with source metadata",
            [e["value"]["op"] for e in debezium],
        )
        for sync_id, partition, count, has_event_id in (
            (SYNC_MYSQL, 0, 4, True),
            (SYNC_CANAL, 2, 4, False),
            (SYNC_PG, 1, 4, False),
        ):
            record = self.wait_sync(
                sync_id,
                lambda r: r["progress"]["applied"]["seq"] >= 2 and r["progress"]["phase"] == "idle",
                f"{sync_id} applied incremental batch",
                60,
            )
            self.check(
                record["progress"]["applied"]["seq"] >= 2,
                f"{sync_id} applied the incremental batch",
                record["progress"]["applied"]["seq"],
            )
            if has_event_id:
                # Flowra JSON embeds the batch handle in every event ID; the
                # applied handle is the prefix of the last batch's events.
                handle = record["progress"]["applied"]["lastHandle"]
                events = self.consume(partition, count)
                self.check(
                    events and str(events[-1]["value"].get("eventId", "")).startswith(handle + ":"),
                    f"{sync_id} applied handle prefixes the event ID of its last batch",
                    handle,
                )

        # Pause/resume on the PostgreSQL stream: a change written while paused
        # is not published until resume.
        paused = self.sync_invoke("pause", SYNC_PG)
        self.check(paused["status"] in ("pausing", "paused"), "syncs.pause accepted", paused["status"])
        self.wait_sync(SYNC_PG, lambda r: r["status"] == "paused", "PostgreSQL sync paused", 60)
        self.psql("kafka_source", "INSERT INTO public.orders VALUES (3,30);")
        time.sleep(2.0)
        self.check(
            len(self.consume(1, 5, timeout_ms=2500)) == 4,
            "paused PostgreSQL sync does not publish the new change",
        )
        resumed = self.sync_invoke("resume", SYNC_PG)
        self.check(resumed["status"] in ("running", "resuming"), "syncs.resume accepted", resumed["status"])
        self.wait_sync(
            SYNC_PG,
            lambda r: r["progress"]["applied"]["seq"] >= 3 and r["progress"]["phase"] == "idle",
            "PostgreSQL sync resumed",
            60,
        )
        debezium = self.wait_events(1, 5)
        self.check(
            debezium[4]["value"]["op"] == "c"
            and debezium[4]["value"]["after"] == {"id": 3, "price": 30}
            and debezium[4]["key"] == {"id": 3},
            "resumed PostgreSQL sync publishes the change written while paused",
            debezium[4]["value"],
        )
        diagnosis = cli.ok_invoke(
            self.config, "syncs.diagnose", {"syncId": SYNC_MYSQL}
        )
        self.check(
            isinstance(diagnosis, dict) and "issues" in diagnosis,
            "syncs.diagnose is available for the event sync",
            list(diagnosis)[:6],
        )

        # Quiesce all managed streams before independent batch jobs.
        for sync_id in (SYNC_MYSQL, SYNC_CANAL, SYNC_PG):
            record = self.sync(sync_id)
            if record["status"] != "paused":
                self.sync_invoke("pause", sync_id)
                self.wait_sync(sync_id, lambda r: r["status"] == "paused", f"{sync_id} paused", 60)

        # Independent Kafka → keyed mirror as jobs.submit through Workers.
        self.windows.append({"phase": "mirror-start", "at": round(time.monotonic() - self.window_started, 2)})
        snapshot = self.submit_job(
            "k01-kafka-read-1",
            "worker-a",
            self.plugins["kafka_source"],
            "snapshot",
            {"profile": "kafka_reader_mysql", "offset": 0},
            {"snapshotId": "k01-read-1"},
        )["snapshot"]
        self.check(
            snapshot["next"] == 4 and snapshot["offset"] == 0 and snapshot["rows"] == 4,
            "Kafka source native job reads the Flowra JSON partition into shared batches",
            {k: snapshot.get(k) for k in ("offset", "next", "rows", "handle")},
        )
        handle = snapshot["handle"]
        for job_id, worker, profile in (
            ("k01-mirror-mysql-1", "worker-a", "mirror_mysql"),
            ("k01-mirror-pg-1", "worker-b", "mirror_pg"),
        ):
            result = self.submit_job(
                job_id,
                worker,
                self.plugins["kafka_mirror"],
                "apply",
                {"profile": profile, "schema_policy": "block"},
                {"batch": handle},
            )["sink"]
            self.check(
                result["nextOffset"] == 4
                and result["rows"] == 4
                and result["written"] == 1
                and result["deleted"] == 1
                and result["replayed"] == 0
                and result["alreadyApplied"] is False,
                f"{profile} applies the coalesced batch through a Worker",
                {k: result.get(k) for k in ("nextOffset", "rows", "written", "deleted", "replayed", "alreadyApplied")},
            )
        again = self.submit_job(
            "k01-mirror-mysql-2",
            "worker-a",
            self.plugins["kafka_mirror"],
            "apply",
            {"profile": "mirror_mysql", "schema_policy": "block"},
            {"batch": handle},
        )["sink"]
        self.check(
            again["alreadyApplied"] is True and again["nextOffset"] == 4,
            "re-applying the confirmed mirror batch is idempotent",
            {k: again.get(k) for k in ("alreadyApplied", "nextOffset")},
        )
        pg_count = self.psql(
            "postgres",
            f"SELECT count(*) FROM flowra_io.mirror_rows WHERE stream='{STREAM_MYSQL}'",
        ).strip()
        self.check(pg_count == "1", "PostgreSQL mirror holds only the coalesced latest key", pg_count)
        pg_doc = self.psql(
            "postgres",
            f"SELECT document->>'id', document->'price' FROM flowra_io.mirror_rows WHERE stream='{STREAM_MYSQL}'",
        ).strip()
        self.check(pg_doc == "1|null", "PostgreSQL mirror document keeps the NULL price", pg_doc)
        my_mirror = self.sql(
            "target",
            f"SELECT COUNT(*), MAX(JSON_EXTRACT(document,'$.id')), MAX(JSON_TYPE(JSON_EXTRACT(document,'$.price'))) "
            f"FROM flowra_mirror_rows WHERE stream='{STREAM_MYSQL}';",
        ).strip()
        self.check(
            my_mirror == "1\t1\tNULL",
            "MySQL mirror holds only the coalesced latest key with JSON null",
            my_mirror,
        )
        my_offset = self.sql(
            "target",
            f"SELECT next_offset FROM flowra_mirror_offsets WHERE stream='{STREAM_MYSQL}';",
        ).strip()
        pg_offset = self.psql(
            "postgres",
            f"SELECT next_offset FROM flowra_io.mirror_offsets WHERE stream='{STREAM_MYSQL}';",
        ).strip()
        self.check(
            my_offset == "4" and pg_offset == "4",
            "both mirror cursors advanced to the same Kafka offset",
            {"mysql": my_offset, "postgres": pg_offset},
        )

    # -- browser walkthrough ----------------------------------------------
    def studio_materials(self) -> dict:
        if hasattr(self, "_studio_material"):
            return self._studio_material
        ip = subprocess.check_output(["hostname", "-I"], text=True).split()[0]
        pki = self.root / "nodes"
        p04.security([
            "pki-issue", str(pki), "--node", "studio", "--role", "worker",
            "--dns", "studio.internal", "--ip", ip, "--validity-days", "2",
        ])
        p04.security([
            "pki-issue", str(pki), "--node", "browser-admin", "--role", "worker",
            "--dns", "browser-admin.internal", "--validity-days", "2",
        ])
        der = pki / "nodes" / "browser-admin.der"
        cert = self.root / "browser-admin.pem"
        key = self.root / "browser-admin.key.pem"
        p04.run(["openssl", "x509", "-inform", "DER", "-in", str(der), "-out", str(cert)])
        p04.run(["openssl", "pkey", "-inform", "DER", "-in", str(pki / "nodes" / "browser-admin.key"), "-out", str(key)])
        mapping = self.root / "studio-browser.json"
        mapping.write_text(json.dumps([
            {"sha256": hashlib.sha256(der.read_bytes()).hexdigest(), "identity": "admin"},
        ]))
        self._studio_material = {
            "ip": ip,
            "pki": pki,
            "mapping": mapping,
            "browser_cert": cert,
            "browser_key": key,
        }
        return self._studio_material

    def start_studio(self) -> int:
        if self.studio and self.studio.poll() is None:
            return int(self.studio_url.rsplit(":", 1)[1])
        material = self.studio_materials()
        with cli.socket.socket() as sock:
            sock.bind(("0.0.0.0", 0))
            port = int(sock.getsockname()[1])
        log = self.root / "studio.log"
        pki = material["pki"]
        with log.open("wb") as output:
            self.studio = subprocess.Popen(
                [
                    str(BIN / "flowra-studio"),
                    "--config",
                    str(self.config),
                    "--listen",
                    f"{material['ip']}:{port}",
                    "--tls-cert",
                    str(pki / "nodes" / "studio.der"),
                    "--tls-key",
                    str(pki / "nodes" / "studio.key"),
                    "--tls-ca",
                    str(pki / "ca-bundle.pem"),
                    "--browser-identities",
                    str(material["mapping"]),
                ],
                cwd=self.root,
                env=self.env,
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if self.studio.poll() is not None:
                raise AssertionError("studio exited: " + log.read_text(errors="replace")[-1200:])
            try:
                with cli.socket.create_connection((material["ip"], port), timeout=0.2):
                    self.studio_target = f"{material['ip']}:{port}"
                    self.studio_url = f"https://{material['ip']}:{port}"
                    return port
            except OSError:
                time.sleep(0.2)
        raise AssertionError("studio did not start: " + log.read_text(errors="replace")[-1200:])

    def browser_command(self) -> tuple[list[str], dict]:
        script = ROOT / "studio-e2e" / "kafka-wizard.mjs"
        env = dict(os.environ)
        node = shutil.which("node")
        if node is None and Path("/mnt/c/nvm4w/nodejs/node.exe").exists():
            node = "/mnt/c/nvm4w/nodejs/node.exe"
        if node is None:
            raise AssertionError(
                "FLOWRA_KAFKA_BROWSER=yes requires node, Playwright and Chromium "
                "(npm ci --prefix studio-e2e; npx playwright install chromium)"
            )
        env["FLOWRA_KAFKA_WSL_USER"] = getpass.getuser()
        # WSLENV passes the variables through unchanged; the caller supplies
        # platform-native paths (Windows paths for the interop Node wrapper).
        forwarded = [p for p in env.get("WSLENV", "").split(":") if p]
        for key in (
            "FLOWRA_KAFKA_UI_HANDSHAKE",
            "FLOWRA_KAFKA_EVIDENCE",
            "FLOWRA_KAFKA_STUDIO_TARGET",
            "FLOWRA_KAFKA_BROWSER_CERT",
            "FLOWRA_KAFKA_BROWSER_KEY",
            "FLOWRA_KAFKA_WSL_FORWARD",
            "FLOWRA_KAFKA_WSL_USER",
            "FLOWRA_KAFKA_UI_LABEL",
            "WSL_DISTRO_NAME",
        ):
            if not any(part.split("/")[0] == key for part in forwarded):
                forwarded.append(key)
        if forwarded:
            env["WSLENV"] = ":".join(forwarded)
        return [node, str(script)], env

    @staticmethod
    def node_is_windows(node: str) -> bool:
        if node.endswith(".exe"):
            return True
        try:
            return "node.exe" in Path(node).read_text(errors="ignore")
        except OSError:
            return False

    def browser_sync(self, label: str) -> None:
        """Run the real-browser wizard phases and provision the ledger between them."""
        self.start_studio()
        evidence = Path(EVIDENCE or (self.root / "ui-evidence"))
        evidence.mkdir(parents=True, exist_ok=True)
        command, env = self.browser_command()
        windows_node = self.node_is_windows(command[0])
        material = self.studio_materials()
        if windows_node:
            # The interop wrapper runs Windows Node: use Windows-visible host
            # files (drvfs, not \\wsl.localhost) for handshake and browser certs.
            handshake = ROOT / "target" / f"k01-handshake-{label}-{secrets.token_hex(4)}"
            handshake.mkdir(mode=0o700, exist_ok=True)
            copy_dir = ROOT / "target" / f"k01-browser-{label}-{secrets.token_hex(4)}"
            copy_dir.mkdir(mode=0o700, exist_ok=True)
            cert = copy_dir / "browser.pem"
            key = copy_dir / "browser.key"
            shutil.copy2(material["browser_cert"], cert)
            shutil.copy2(material["browser_key"], key)
            os.chmod(key, 0o600)
            def win(path: Path) -> str:
                return subprocess.check_output(["wslpath", "-w", str(path)], text=True).strip()
            evidence_env = win(evidence.resolve())
            handshake_env = win(handshake)
            cert_env, key_env = win(cert), win(key)
        else:
            handshake = self.root / ("ui-" + label)
            handshake.mkdir(mode=0o700, exist_ok=True)
            evidence_env = str(evidence.resolve())
            handshake_env = str(handshake.resolve())
            cert_env, key_env = str(material["browser_cert"]), str(material["browser_key"])
        env = dict(env)
        env.update(
            {
                "FLOWRA_KAFKA_WSL_FORWARD": "yes",
                "FLOWRA_KAFKA_EVIDENCE": evidence_env,
                "FLOWRA_KAFKA_UI_HANDSHAKE": handshake_env,
                "FLOWRA_KAFKA_STUDIO_TARGET": self.studio_target,
                "FLOWRA_KAFKA_BROWSER_CERT": cert_env,
                "FLOWRA_KAFKA_BROWSER_KEY": key_env,
                "FLOWRA_KAFKA_UI_LABEL": label,
            }
        )
        def run_phase(phase: str, sync_id: str) -> tuple[str, list[str]]:
            proc = subprocess.Popen(
                [*command, self.studio_url, phase, sync_id, label],
                cwd=self.root,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            output = []
            found = sync_id
            while True:
                line = proc.stdout.readline()
                if not line:
                    break
                # The Windows interop bridge may interleave NUL padding and
                # stray leading spaces on stdout; normalise before matching.
                text = line.decode(errors="replace").replace("\x00", "").strip()
                if not text or text.startswith("wsl:"):
                    continue
                output.append(text)
                print("[browser] " + text, flush=True)
                if text.startswith("DRAFT_SYNC_ID="):
                    found = text.split("=", 1)[1].strip()
                    self.browser_results.append({"label": label, "phase": phase, "syncId": found})
                if text.startswith("WAIT_PROVISION="):
                    stream = text.split("=", 1)[1].strip()
                    self.provision_ui_stream(stream, found)
                    (handshake / "ready").write_text("1\n")
                if text.startswith("UI_STARTED=") or text.startswith("UI_PAUSED="):
                    recorded = text.split("=", 1)[1].split()[0]
                    self.browser_results.append({"label": label, "phase": phase, "syncId": recorded})
            code = proc.wait(timeout=30)
            if code != 0:
                raise AssertionError(
                    f"browser phase {phase} failed (exit {code}):\n" + "\n".join(output[-25:])
                )
            return found, output

        # Reset the shared MySQL source to the state the UI snapshot should see
        # (the CLI scenarios left id=1 with a NULL price).
        if label == "mysql":
            self.sql("source", "DELETE FROM orders WHERE id<>1; UPDATE orders SET price=10 WHERE id=1;")
        sync_id = ""
        for phase in ("create", "finish"):
            sync_id, _ = run_phase(phase, sync_id)
            assert sync_id, f"{phase} phase did not report a sync id"
        # Publish changes for the browser-created sync and verify them from the
        # raw Kafka consumer before checking the page's own progress.
        if label == "mysql":
            self.sql(
                "source",
                "INSERT INTO orders VALUES (2,20); UPDATE orders SET price=NULL WHERE id=1; DELETE FROM orders WHERE id=2;",
            )
            partition = 3
        else:
            self.psql(
                "kafka_source_ui",
                "INSERT INTO public.orders VALUES (2,20); UPDATE public.orders SET price=NULL WHERE id=1; DELETE FROM public.orders WHERE id=2;",
            )
            partition = 4
        events = self.wait_events(partition, 4, timeout=90)
        values = [e["value"] for e in events]
        self.check(
            [v.get("op") for v in values] == ["r", "c", "u", "d"]
            and [e["key"] for e in events] == [{"id": 1}, {"id": 2}, {"id": 1}, {"id": 2}],
            f"browser-created {label} sync publishes ordered r/c/u/d events through the Worker",
            [v.get("op") for v in values],
        )
        if label == "mysql":
            self.check(
                values[1]["after"] == {"id": 2, "price": 20}
                and values[2]["before"] == {"id": 1, "price": 10}
                and values[2]["after"] == {"id": 1, "price": None}
                and values[2]["source"]["snapshot"] == "false"
                and values[3]["after"] is None,
                "browser-created MySQL sync uses the selected Debezium format",
            )
        else:
            self.check(
                values[1]["input"] == "orders_pg_ui"
                and values[1]["version"] == 1
                and values[1]["record"]["after"] == {"id": 2, "price": 20}
                and values[2]["record"]["before"] == {"id": 1, "price": 10}
                and values[2]["record"]["after"] == {"id": 1, "price": None}
                and values[3]["record"]["after"] is None,
                "browser-created PostgreSQL sync uses the selected Flowra JSON format",
            )
        record = self.wait_sync(
            sync_id,
            lambda r: r["progress"]["applied"]["seq"] >= 2 and r["progress"]["phase"] == "idle",
            f"browser-created {label} sync applied incremental events",
            90,
        )
        self.check(
            record["progress"]["applied"]["seq"] >= 2,
            f"browser-created {label} sync advanced its applied sequence",
            record["progress"]["applied"],
        )
        run_phase("status", sync_id)
        paused = self.sync(sync_id)
        self.check(
            paused["status"] == "paused",
            f"browser-created {label} sync is paused at a batch boundary",
            paused["status"],
        )

    def provision_ui_stream(self, stream: str, sync_id: str) -> None:
        if stream not in ("orders_ui", "orders_pg_ui"):
            raise AssertionError(f"unexpected browser stream {stream!r}")
        if stream == "orders_ui":
            self.psql(
                "postgres",
                f"INSERT INTO flowra_io.export_heads(stream,sync_id) VALUES ('{stream}','{sync_id}')",
            )
        else:
            self.psql(
                "postgres",
                f"INSERT INTO flowra_io.export_heads(stream,sync_id) VALUES ('{stream}','{sync_id}')",
            )
        self.note(f"browser ledger provisioned for {stream}", sync_id)

    def write_summary(self) -> None:
        summary = {
            "task": ["K01", "K02"],
            "scope": "managed sync through Coordinator/Workers; production topology; browser walkthrough",
            "date": "2026-12-29",
            "topology": {
                "hosts": "Docker network namespaces: 1 Coordinator + 2 Workers; services PostgreSQL 16, RustFS, MySQL 8 source, MySQL 8 mirror target, Kafka 3.9.1 KRaft TLS/mTLS",
                "mode": "production",
                "isolation": "signed flowra.native.v1 policy; cgroup v2 CPU/memory/IO; TLS/mTLS control and management",
            },
            "checks": self.checks,
            "browser": self.browser_results,
            "bytesPerSecondDisk": 134217728,
        }
        if SUMMARY_PATH:
            write_json(Path(SUMMARY_PATH), summary)
        if EVIDENCE:
            write_json(Path(EVIDENCE) / "summary.json", summary)

    def exercise(self, env, sql):
        self.env = env
        self.sql = sql
        self.configure()
        self.start("coordinator")
        self.install_plugins()
        self.start_kafka()
        self.provision()
        self.add_profiles()
        self.sign_policy()
        for node in WORKERS:
            self.start(node)
        try:
            cli.wait_for(
                lambda: len(cli.ok_call(self.config, ["resources", "list", "node"])["items"]) >= 2,
                45,
                "two Workers registered",
            )
        except Exception:
            print("nodes:", json.dumps(cli.ok_call(self.config, ["resources", "list", "node"]), ensure_ascii=False)[:2500], flush=True)
            for name, log in self.logs.items():
                print(f"--- {name} log tail ---\n{log.read_text(errors='replace')[-2500:]}", flush=True)
            raise
        self.note("Coordinator and two Workers registered in production mode")
        if os.environ.get("FLOWRA_KAFKA_SKIP_CLI") != "yes":
            try:
                self.cli_scenario()
            except Exception:
                self.dump_diagnostics()
                raise
        if BROWSER:
            for label in ("mysql", "pg"):
                if label == "pg" and os.environ.get("FLOWRA_KAFKA_BROWSER_PG") != "yes":
                    continue
                self.browser_sync(label)
        self.write_summary()
        configs = {
            name: json.loads(self.configs[name].read_text())
            for name in ["coordinator", *WORKERS]
        }
        self.check(
            all(
                config["mode"] == "production"
                and "tls" in config["management"]
                and all(key in config["control"] for key in ("ca", "certificate", "key"))
                for config in configs.values()
            )
            and all(
                "native_policy" in configs[name]["control"] for name in WORKERS
            ),
            "Coordinator and Workers run in production mode with TLS control/management and a signed native policy",
        )
        nodes = cli.ok_call(self.config, ["resources", "list", "node"])["items"]
        self.check(
            sorted(item["id"] for item in nodes) == sorted(WORKERS),
            "both Workers remain registered at the end of the run",
            [item["id"] for item in nodes],
        )
        if self.studio and self.studio.poll() is None:
            self.studio.terminate()
            try:
                self.studio.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.studio.kill()


if __name__ == "__main__":
    topology = KafkaTopology()
    try:
        topology.run()
    except Exception:
        if KEEP:
            print("KEEP=1: workspace", topology.root, flush=True)
        raise
    finally:
        if topology.studio and topology.studio.poll() is None:
            topology.studio.kill()
    print("K01/K02 MANAGED OK", flush=True)
