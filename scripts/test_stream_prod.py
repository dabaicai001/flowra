#!/usr/bin/env python3
"""A3 production-topology baseline for the resident stream worker.

Runs 1 Coordinator and 3 Workers as separately addressed Docker network
namespaces (simulated hosts) under one disposable Docker network, with
production mode, TLS/mTLS control and management endpoints, a signed
flowra.native.v1 policy, real cgroup v2 job isolation (inside a delegated
systemd unit) and real PostgreSQL CDC + shared stream staging. A
continuous-v1 stream-worker job is submitted through jobs.submit on worker-a;
worker-a is then killed while the stream is live, and a replacement job on
worker-b resumes from the shared stream_runs checkpoint. Outputs and offsets
are compared event by event. Stopping a drained generation and submitting a
stale generation must fail with stale_generation.

The script re-executes itself inside `systemd-run -p Delegate=yes` so the
Worker can create real cgroup v2 leaf groups. Run it as root in WSL2/Linux
with Docker:

    FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \\
    FLOWRA_STREAM_PROD_SUMMARY=/root/flowra-e2e/stream-prod-summary.json \\
    python3 -B scripts/test_stream_prod.py

Environment:
    FLOWRA_P05_BIN_DIR          directory with flowra, flowra-coordinator,
                                flowra-worker and flowra-stream-worker
    FLOWRA_STREAM_PROD_SUMMARY  optional JSON summary output
    FLOWRA_STREAM_PROD_SHARED   default 1: use shared PostgreSQL metadata and
                                RustFS shared object storage. Production native
                                plugin jobs require shared storage
                                (shared_storage_required); 0 is an unverified
                                local-store fallback kept only for diagnosis and
                                cannot schedule such jobs.
    FLOWRA_STREAM_PROD_KEEP     1 keeps the workspace and containers on failure
"""
import hashlib
import ipaddress
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKERS = ["worker-a", "worker-b", "worker-c"]
STREAM = "orders_stream"
SUMMARY_PATH = os.environ.get("FLOWRA_STREAM_PROD_SUMMARY")
SHARED = os.environ.get("FLOWRA_STREAM_PROD_SHARED", "1") == "1"
KEEP = os.environ.get("FLOWRA_STREAM_PROD_KEEP") == "1"


def delegate() -> None:
    """Re-exec inside a dedicated delegated cgroup v2 systemd unit."""
    unit = "flowra-stream-prod-" + secrets.token_hex(4)
    os.makedirs("/root/flowra-io-test", exist_ok=True)
    envs = {
        "FLOWRA_P05_BIN_DIR": os.environ.get(
            "FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release"
        ),
        "FLOWRA_STREAM_PROD_SHARED": "1" if SHARED else "0",
    }
    if SUMMARY_PATH:
        envs["FLOWRA_STREAM_PROD_SUMMARY"] = str(Path(SUMMARY_PATH).resolve())
    if KEEP:
        envs["FLOWRA_STREAM_PROD_KEEP"] = "1"
    script = "\n".join(
        [
            "#!/usr/bin/env bash",
            "set -euo pipefail",
            "relative=$(sed -n 's/^0:://p' /proc/self/cgroup)",
            '[[ "$relative" == /* && "$relative" != "/" ]] || { echo "not in a delegated systemd unit" >&2; exit 64; }',
            'export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"',
            'mkdir -p "$FLOWRA_CGROUP_ROOT/harness"',
            'echo $$ > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"',
            'for c in cpu memory io; do echo "+$c" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"; done',
            "exec python3 -Bu scripts/test_stream_prod.py --delegated",
        ]
    ) + "\n"
    helper = Path("/root/flowra-io-test") / f"flowra-stream-prod-{secrets.token_hex(4)}.sh"
    helper.write_text(script, newline="\n")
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
    command += ["bash", str(helper)]
    os.execvp(command[0], command)


if "--delegated" not in sys.argv:
    delegate()

os.environ.setdefault("FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release")
import test_p02b_shared_storage as cli  # noqa: E402
from test_p05_mysql_sink import BIN, p04  # noqa: E402
from test_p07_cluster import Topology, docker  # noqa: E402


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def event(source_seq, before, after):
    return {
        "sourceSeq": source_seq,
        "port": "output",
        "record": {"before": before, "after": after},
    }


# Independently computed expected output for the scripted CDC changes below.
# Each change is one source row; a region-changing UPDATE emits two retract
# events ordered by canonical group key (east before west).
EXPECTED_EVENTS = [
    event(0, None, {"region": "east", "sum": 100}),
    event(1, None, {"region": "west", "sum": 50}),
    event(2, {"region": "east", "sum": 100}, {"region": "east", "sum": 125}),
    event(3, None, {"region": "north", "sum": 10}),
    event(4, {"region": "west", "sum": 50}, {"region": "west", "sum": 125}),
    event(5, {"region": "east", "sum": 125}, {"region": "east", "sum": 155}),
    event(6, {"region": "east", "sum": 155}, {"region": "east", "sum": 255}),
    event(7, {"region": "west", "sum": 125}, {"region": "west", "sum": 50}),
    event(8, {"region": "east", "sum": 255}, {"region": "east", "sum": 305}),
    event(8, {"region": "west", "sum": 50}, {"region": "west", "sum": 0}),
    event(9, None, {"region": "south", "sum": 40}),
]


def contiguous_batches(batches, total):
    """Batches tile output seq 0..total-1 without gaps or overlaps."""
    expected = 0
    for batch in batches:
        if batch["first_seq"] != expected or batch["next_seq"] != expected + len(batch["rows"]):
            return False
        if [row["seq"] for row in batch["rows"]] != list(range(batch["first_seq"], batch["next_seq"])):
            return False
        expected = batch["next_seq"]
    return expected == total


class StreamTopology(Topology):
    coordinators = ["coordinator"]

    def __init__(self, root: Path, shared: bool):
        super().__init__()
        self.root = root
        self.shared = shared
        self.checks: list[str] = []
        self.notes: dict = {}
        self.artifacts: dict = {}
        self.timings: dict = {}
        self.configs: dict[str, Path] = {}
        self.pg_name = None
        self.package = root / "stream-package"
        self.stream_profiles = root / "stream-profiles.json"

    # ------------------------------------------------------------- lifecycle
    def run(self) -> None:
        docker("network", "create", self.name)
        try:
            subnet = docker(
                "network", "inspect", self.name, "-f", "{{(index .IPAM.Config 0).Subnet}}"
            )
            self.network = ipaddress.ip_network(subnet)
            for index, node in enumerate([*self.coordinators, *WORKERS], 10):
                name = self.container(
                    node, index, "--entrypoint", "sleep", "postgres:16-alpine", "infinity"
                )
                self.hosts[node] = (
                    self.ip(index),
                    docker("inspect", name, "-f", "{{.State.Pid}}"),
                )
            self.exercise()
        finally:
            self.close()

    def check(self, name: str, condition, detail=None) -> None:
        if not condition:
            raise AssertionError(
                f"{name}: {json.dumps(detail, ensure_ascii=False, default=str)[:1800]}"
            )
        self.checks.append(name)
        print(f"ok  {name}", flush=True)

    def wait_until(self, predicate, seconds: float, label: str):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            try:
                value = predicate()
                if value:
                    return value
            except Exception as error:  # readiness probes may race startup
                last = error
            time.sleep(0.15)
        raise TimeoutError(f"{label}: {last}")

    # --------------------------------------------------------------- services
    def pg(self, database: str, sql: str | None = None, file=None, extra=()) -> str:
        args = [
            "docker",
            "exec",
            "-i",
            self.pg_name,
            "psql",
            "-X",
            "-q",
            "-U",
            "flowra",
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
        return p04.run(args, input_data=data).stdout.decode()

    def setup_services(self) -> None:
        self.pki = self.root / "nodes"
        p04.security(
            [
                "pki-init",
                str(self.pki),
                "--name",
                "Flowra Stream Prod CA",
                "--validity-days",
                "2",
            ]
        )
        tls = self.root / "tls"
        tls.mkdir(mode=0o755)
        p04.run(
            [
                "openssl",
                "x509",
                "-inform",
                "DER",
                "-in",
                str(self.pki / "ca.der"),
                "-out",
                str(tls / "ca.pem"),
            ]
        )
        services = [("postgres", 20, "server.crt", "server.key", 70)]
        if self.shared:
            services.append(("rustfs", 21, "rustfs_cert.pem", "rustfs_key.pem", 10001))
        for node, index, cert, key, uid in services:
            p04.security(
                [
                    "pki-issue",
                    str(self.pki),
                    "--node",
                    node,
                    "--role",
                    "worker",
                    "--dns",
                    node + ".internal",
                    "--ip",
                    self.ip(index),
                    "--validity-days",
                    "2",
                ]
            )
            directory = self.root / node
            directory.mkdir(mode=0o755)
            for operation, extension, filename in [
                ("x509", "der", cert),
                ("pkey", "key", key),
            ]:
                p04.run(
                    [
                        "openssl",
                        operation,
                        "-inform",
                        "DER",
                        "-in",
                        str(self.pki / "nodes" / f"{node}.{extension}"),
                        "-out",
                        str(directory / filename),
                    ]
                )
                os.chown(directory / filename, uid, uid)
                os.chmod(directory / filename, 0o600)

        self.pg_password = "sp-pg-" + secrets.token_hex(14)
        self.pg_name = self.container(
            "pg",
            20,
            "-v",
            f"{self.root}/postgres:/tls:ro",
            "-e",
            "POSTGRES_USER=flowra",
            "-e",
            "POSTGRES_DB=postgres",
            "-e",
            "POSTGRES_PASSWORD",
            "postgres:16-alpine",
            "-c",
            "ssl=on",
            "-c",
            "ssl_cert_file=/tls/server.crt",
            "-c",
            "ssl_key_file=/tls/server.key",
            env=dict(os.environ, POSTGRES_PASSWORD=self.pg_password),
        )

        def pg_ready():
            result = subprocess.run(
                [
                    "docker",
                    "exec",
                    "-e",
                    "PGPASSWORD",
                    self.pg_name,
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

        self.wait_until(pg_ready, 60, "PostgreSQL ready")
        self.notes["postgresImage"] = "postgres:16-alpine"
        if self.shared:
            self.access = "sp-access-" + secrets.token_hex(8)
            self.secret = "sp-secret-" + secrets.token_hex(12)
            self.bucket = "flowrasp"
            self.s3 = self.container(
                "s3",
                21,
                "-v",
                f"{self.root}/rustfs:/tls:ro",
                "-e",
                "RUSTFS_TLS_PATH=/tls",
                "-e",
                "RUSTFS_CONSOLE_ENABLE=false",
                "-e",
                "RUSTFS_ACCESS_KEY",
                "-e",
                "RUSTFS_SECRET_KEY",
                "rustfs/rustfs:latest",
                env=dict(
                    os.environ, RUSTFS_ACCESS_KEY=self.access, RUSTFS_SECRET_KEY=self.secret
                ),
            )

            def s3_ready():
                for name in (self.pg_name, self.s3):
                    if docker("inspect", name, "-f", "{{.State.Running}}") != "true":
                        raise RuntimeError(f"{name} failed to start")
                result = subprocess.run(
                    [
                        "curl",
                        "--noproxy",
                        "*",
                        "--max-time",
                        "4",
                        "--cacert",
                        str(self.root / "tls/ca.pem"),
                        "-s",
                        "-o",
                        "/dev/null",
                        "-w",
                        "%{http_code}",
                        "--aws-sigv4",
                        "aws:amz:us-east-1:s3",
                        "--config",
                        "-",
                        "-X",
                        "PUT",
                        f"https://{self.ip(21)}:9000/{self.bucket}",
                    ],
                    capture_output=True,
                    input=f'user = "{self.access}:{self.secret}"\n',
                    text=True,
                )
                return result.stdout.startswith("2")

            self.wait_until(s3_ready, 60, "TLS RustFS")
            self.notes["rustfsImage"] = "rustfs/rustfs:latest"
            self.notes["rustfsImageId"] = docker(
                "image", "inspect", "rustfs/rustfs:latest", "-f", "{{.Id}}"
            )
        else:
            self.access = self.secret = self.bucket = None

    def setup_stream_databases(self) -> None:
        self.stream_password = "sp-stream-" + secrets.token_hex(14)
        self.pg("postgres", "CREATE DATABASE stage")
        self.pg("postgres", "CREATE DATABASE sales")
        self.pg(
            "postgres",
            f"CREATE ROLE processor LOGIN PASSWORD '{self.stream_password}'",
        )
        self.pg("stage", file=ROOT / "ops/stream-batches.sql")
        self.pg("stage", file=ROOT / "ops/stream-runs.sql")
        for statement in [
            "GRANT CONNECT ON DATABASE stage TO processor",
            "GRANT USAGE ON SCHEMA flowra_io TO processor",
            "GRANT SELECT, INSERT ON flowra_io.batches, flowra_io.stream_outputs TO processor",
            "GRANT SELECT, INSERT, UPDATE ON flowra_io.stream_runs TO processor",
        ]:
            self.pg("stage", statement)
        self.pg(
            "sales",
            "CREATE TABLE public.orders(id bigint PRIMARY KEY, region text NOT NULL, "
            "amount integer NOT NULL)",
        )
        self.pg(
            "sales",
            file=ROOT / "ops/postgres-cdc.sql",
            extra=("-v", "source=public.orders"),
        )
        for statement in [
            "GRANT CONNECT ON DATABASE sales TO processor",
            "GRANT USAGE ON SCHEMA flowra_cdc TO processor",
            "GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO processor",
        ]:
            self.pg("sales", statement)
        status = self.pg(
            "sales", "SELECT generation, floor_seq, next_seq FROM flowra_cdc.status"
        ).strip()
        generation, floor, head = (int(value) for value in status.split("|"))
        if generation != 1 or floor != 0 or head != 0:
            raise AssertionError(f"unexpected CDC bootstrap status: {status}")
        self.notes["cdcBootstrap"] = status
        self.notes["cdcSchema"] = "ops/postgres-cdc.sql trigger feed on sales.public.orders"

    def write_vaults_and_profiles(self) -> None:
        self.admin_token = secrets.token_hex(32)
        p04.security(["vault-keygen", str(self.root / "vault.key")])
        p04.security(
            ["vault-init", str(self.root / "vault.json"), "--key-file", str(self.root / "vault.key")]
        )
        for name, value in [
            ("admin-token", self.admin_token),
            ("pg-password", self.pg_password),
        ] + (
            [("s3-access", self.access), ("s3-secret", self.secret)] if self.shared else []
        ):
            p04.security(
                [
                    "vault-set",
                    str(self.root / "vault.json"),
                    "--key-file",
                    str(self.root / "vault.key"),
                    "--name",
                    name,
                ],
                stdin=(value + "\n").encode(),
            )
        p04.security(["vault-keygen", str(self.root / "stream.vault.key")])
        p04.security(
            [
                "vault-init",
                str(self.root / "stream.vault.json"),
                "--key-file",
                str(self.root / "stream.vault.key"),
            ]
        )
        for name, value in [
            ("stream_user", "processor"),
            ("stream_pass", self.stream_password),
        ]:
            p04.security(
                [
                    "vault-set",
                    str(self.root / "stream.vault.json"),
                    "--key-file",
                    str(self.root / "stream.vault.key"),
                    "--name",
                    name,
                ],
                stdin=(value + "\n").encode(),
            )
        for path in [
            self.root / "vault.json",
            self.root / "vault.key",
            self.root / "stream.vault.json",
            self.root / "stream.vault.key",
        ]:
            os.chmod(path, 0o600)
        for path in [self.root / "vault.json", self.root / "stream.vault.json"]:
            if self.stream_password.encode() in path.read_bytes():
                raise AssertionError("plaintext stream password leaked into vault")
        ca = str(self.root / "tls/ca.pem")
        batches = {
            "host": self.ip(20),
            "port": 5432,
            "database": "stage",
            "ca": ca,
            "user_secret": "stream_user",
            "password_secret": "stream_pass",
        }
        profile = {
            "stream": STREAM,
            "batches": batches,
            "endpoint": {"kind": "postgres", "source": dict(batches, database="sales")},
            "worker": {
                "binding": "orders_v1",
                "mode": "cdc",
                "source_generation": 1,
                "offset": 0,
            },
        }
        self.stream_profiles.write_text(json.dumps({"streams": {"worker": profile}}, indent=1))
        os.chmod(self.stream_profiles, 0o600)

    def configure_nodes(self) -> None:
        for name, (ip, _) in self.hosts.items():
            role = "coordinator" if name in self.coordinators else "worker"
            p04.security(
                [
                    "pki-issue",
                    str(self.pki),
                    "--node",
                    name,
                    "--role",
                    role,
                    "--dns",
                    name + ".internal",
                    "--ip",
                    ip,
                    "--validity-days",
                    "2",
                ]
            )

        def cert(node: str):
            return {
                "ca": "nodes/ca-bundle.pem",
                "certificate": f"nodes/nodes/{node}.der",
                "key": f"nodes/nodes/{node}.key",
            }

        self.storage_cfg = None
        if self.shared:
            metadata = {
                "backend": "postgres",
                "host": self.ip(20),
                "port": 5432,
                "user": "flowra",
                "database": "postgres",
                "password_secret": "pg-password",
                "ssl_mode": "verify_full",
                "ca_cert": "tls/ca.pem",
                "connect_timeout_ms": 10000,
            }
            objects = {
                "backend": "s3",
                "endpoint": f"https://{self.ip(21)}:9000",
                "region": "us-east-1",
                "bucket": self.bucket,
                "prefix": "streamprod",
                "access_key_secret": "s3-access",
                "secret_key_secret": "s3-secret",
                "allow_insecure_http": False,
                "extra_ca_cert": "tls/ca.pem",
                "max_object_bytes": 64 * 1024 * 1024,
                "multipart_threshold": 64 * 1024 * 1024,
                "part_size": 8 * 1024 * 1024,
                "request_timeout_ms": 30000,
            }
            self.storage_cfg = {
                "metadata": metadata,
                "objects": objects,
                "vault": "vault.json",
                "vault_key_file": "vault.key",
                "migrate": True,
            }
        coordinator_ip = self.hosts["coordinator"][0]
        for name, (ip, _) in self.hosts.items():
            role = "coordinator" if name in self.coordinators else "worker"
            management = {
                "address": f"{ip}:18501",
                "store": name + ".sqlite",
                "discovery": name + ".discovery",
                "checkpointDir": name + "-cp",
                "vault": "vault.json",
                "vaultKeyFile": "vault.key",
                "identities": {"admin": {"role": "admin", "tokenSecret": "admin-token"}},
                "tls": dict(cert(name), serverName=name + ".internal"),
                "syncTickMs": 30,
            }
            control = dict(
                cert(name),
                address=coordinator_ip + ":18502",
                revocations="nodes/pki.json",
                plugins=name + "-plugins",
            )
            if role == "coordinator":
                control.update(
                    production=True,
                    workers={node: f"nodes/nodes/{node}.trust.pem" for node in WORKERS},
                    job_store="jobs.sqlite",
                )
            else:
                control.update(
                    server_id="coordinator",
                    server_name="coordinator.internal",
                    production=True,
                    native_policy="policy.json",
                    resources={
                        "slots": 1,
                        "capabilities": ["plugin"],
                        "pool": "default",
                        "labels": {"zone": name[-1]},
                        "cpuMillis": 2000,
                        "memoryMiB": 1024,
                    },
                )
            config = {
                "role": role,
                "node_id": name,
                "mode": "production",
                "management": management,
                "control": control,
            }
            if self.storage_cfg is not None:
                config["storage"] = dict(self.storage_cfg, cache_dir=name + "-cache")
            path = self.root / (name + ".json")
            path.write_text(json.dumps(config, indent=1))
            self.configs[name] = path
        self.config = self.configs["coordinator"]

        # Native plugin package + signed flowra.native.v1 policy.
        shutil.copytree(ROOT / "connectors/stream-worker-rust", self.package)
        binary = BIN / "flowra-stream-worker"
        shutil.copy2(binary, self.package / "plugin.bin")
        manifest = tomllib.loads((self.package / "plugin.toml").read_text())["plugin"]
        self.plugin = {"id": manifest["id"], "version": manifest["version"]}
        self.plugin_digest = sha256_file(binary)
        device = os.stat(self.root).st_dev
        major, minor = os.major(device), os.minor(device)
        if not Path(f"/sys/dev/block/{major}:{minor}").exists():
            raise RuntimeError("TMPDIR must be on a block device for production Worker io.max")
        self.disk = {"major": major, "minor": minor, "bytesPerSecond": 134217728}
        grant = {
            "artifact": dict(self.plugin, digest=self.plugin_digest),
            "permission": "rust-source-v1",
            "platform": "linux-" + platform.machine(),
            "disk": self.disk,
        }
        policy = {
            "format": "flowra.native.v1",
            "grants": [grant],
            "dependencyLockSha256": sha256_file(ROOT / "Cargo.lock"),
        }
        policy_path = self.root / "policy.json"
        policy_path.write_text(json.dumps(policy, indent=1))
        key = self.root / "publisher.key"
        try:
            subprocess.run(
                ["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(key)], check=True
            )
            public = subprocess.check_output(
                ["openssl", "pkey", "-in", str(key), "-pubout", "-outform", "DER"]
            )
            subprocess.run(
                [
                    "openssl",
                    "pkeyutl",
                    "-sign",
                    "-rawin",
                    "-inkey",
                    str(key),
                    "-in",
                    str(policy_path),
                    "-out",
                    str(self.root / "policy.json.sig"),
                ],
                check=True,
            )
            if len(public) != 44 or public[:12].hex() != "302a300506032b6570032100":
                raise RuntimeError("unexpected Ed25519 public key encoding")
            (self.root / "policy.json.trust").write_bytes(
                public[12:] + hashlib.sha256(policy_path.read_bytes()).digest()
            )
        finally:
            key.unlink(missing_ok=True)
        self.artifacts.update(
            plugin=dict(self.plugin, digest=self.plugin_digest),
            policy=policy,
            policySha256=sha256_file(policy_path),
            policySigBytes=(self.root / "policy.json.sig").stat().st_size,
            policyTrustBytes=(self.root / "policy.json.trust").stat().st_size,
        )

        self.env = dict(
            os.environ,
            FLOWRA_NATIVE_PROFILES=str(self.stream_profiles),
            FLOWRA_VAULT=str(self.root / "stream.vault.json"),
            FLOWRA_VAULT_KEY_FILE=str(self.root / "stream.vault.key"),
        )

    def install_plugin(self, node: str) -> None:
        cli.ok_invoke(self.configs[node], "plugins.install", {"path": str(self.package)})

    def wait_for_workers(self, seconds: float = 60):
        def ready():
            items = cli.ok_call(self.config, ["resources", "list", "node"])["items"]
            if len(items) != len(WORKERS):
                return None
            for item in items:
                plugins = (item.get("resources") or {}).get("plugins") or []
                if not any(
                    plugin.get("id") == self.plugin["id"]
                    and plugin.get("version") == self.plugin["version"]
                    for plugin in plugins
                ):
                    return None
            return items

        return self.wait_until(ready, seconds, "three workers advertising stream-worker")

    def start_nodes(self) -> None:
        self.start("coordinator")
        self.install_plugin("coordinator")
        if not self.shared:
            # Without RustFS/shared storage, Worker plugin stores are local.
            # The Coordinator has no Worker-targeted plugin install API
            # (coordinator_only); copy its committed local plugin catalog and
            # artifacts to each Worker store before the Worker opens it.
            source = self.root / "coordinator-plugins"
            if not (source / "catalog.sqlite").is_file():
                raise RuntimeError("coordinator plugin store was not created")
            for node in WORKERS:
                target = self.root / (node + "-plugins")
                if target.exists():
                    shutil.rmtree(target)
                shutil.copytree(source, target)
        for node in WORKERS:
            self.start(node)
            cli.ok_invoke(self.configs[node], "process.reload", {})
        self.notes["nodesOnline"] = self.wait_for_workers()

    # -------------------------------------------------------------- stream ops
    def stream_config(self, **overrides):
        config = {
            "profile": "worker",
            "sql": "SELECT region, SUM(amount) FROM orders GROUP BY region",
            "sql_key": "id",
            "action": "run",
            "session_mode": "continuous-v1",
            "generation": 1,
            "units": 1,
            "unit": 0,
            "run_ms": 1000,
            "poll_ms": 50,
            "page_rows": 2,
        }
        config.update(overrides)
        return config

    def submit(self, job_id: str, worker: str, config):
        job = {
            "jobId": job_id,
            "plugin": dict(self.plugin),
            "operation": "snapshot",
            "input": {"snapshotId": STREAM},
            "placement": {"mode": "required", "workerIds": [worker]},
            "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
            "config": config,
            "timeoutMs": 30000,
        }
        return cli.ok_invoke(self.config, "jobs.submit", job)

    def run_record(self, run_id: str):
        return cli.ok_call(self.config, ["runs", "status", "--run-id", run_id])

    def wait_run_state(self, run_id: str, desired, seconds: float = 40):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            try:
                record = self.run_record(run_id)
            except Exception as error:
                last = error
                time.sleep(0.5)
                continue
            last = record
            if record.get("state") in desired:
                return record
            # A terminal state that was not expected is reported immediately,
            # with the Coordinator's error payload, instead of waiting out the
            # timeout (runs.status is an audited invocation, so poll slowly).
            if record.get("state") in ("Failed", "Completed", "Cancelled"):
                raise AssertionError(
                    f"run {run_id} ended as {record.get('state')}: "
                    + json.dumps(record, ensure_ascii=False)[:1600]
                )
            time.sleep(0.5)
        raise TimeoutError(f"run {run_id} state {desired}: {str(last)[:1000]}")

    def stream_run(self):
        raw = self.pg("stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{STREAM}'").strip()
        if not raw:
            return None
        return json.loads(raw)

    def outbox(self):
        text = self.pg(
            "stage",
            f"SELECT s.first_seq::text || '|' || s.next_seq::text || '|' || s.handle || '|' || b.body "
            f"FROM flowra_io.stream_outputs s JOIN flowra_io.batches b "
            f"ON b.stream=s.stream AND b.handle=s.handle WHERE s.stream='{STREAM}' ORDER BY s.first_seq",
        )
        rows = []
        for line in text.splitlines():
            if not line.strip():
                continue
            first, nxt, handle, body = line.split("|", 3)
            digest = hashlib.sha256(
                b"flowra.stream.batch@1\0" + STREAM.encode() + b"\0" + body.encode()
            ).hexdigest()
            if handle != digest[:32]:
                raise AssertionError(f"outbox handle does not match batch digest: {handle}")
            rows.append(
                {
                    "first_seq": int(first),
                    "next_seq": int(nxt),
                    "handle": handle,
                    "rows": json.loads(body),
                }
            )
        return rows

    def advisory_locks(self) -> int:
        return int(
            self.pg(
                "stage", "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted"
            ).strip()
        )

    def stream_plugin_pids(self):
        wanted = f"FLOWRA_NATIVE_PROFILES={self.stream_profiles}".encode()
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

    def capture_cgroup(self):
        root = Path(os.environ["FLOWRA_CGROUP_ROOT"])
        pids = self.stream_plugin_pids()
        if len(pids) != 1:
            return None, pids
        pid = pids[0]
        cgroup_line = Path(f"/proc/{pid}/cgroup").read_text().strip()
        relative = cgroup_line.split("::", 1)[1]
        directory = Path("/sys/fs/cgroup") / relative.lstrip("/")
        if not str(directory).startswith(str(root) + "/"):
            raise AssertionError(f"plugin cgroup is outside FLOWRA_CGROUP_ROOT: {directory}")
        files = {}
        for name in [
            "cgroup.procs",
            "cgroup.type",
            "cpu.max",
            "cpu.stat",
            "memory.max",
            "memory.swap.max",
            "memory.oom.group",
            "memory.current",
            "memory.peak",
            "memory.events",
            "io.max",
            "io.stat",
        ]:
            path = directory / name
            if path.exists():
                try:
                    files[name] = path.read_text().strip()
                except OSError as error:
                    files[name] = f"<unreadable: {error}>"
        return (
            {
                "pid": pid,
                "cgroup": relative,
                "root": str(root),
                "files": files,
                "exe": os.readlink(f"/proc/{pid}/exe"),
                "cmdline": Path(f"/proc/{pid}/cmdline")
                .read_bytes()
                .replace(b"\0", b" ")
                .decode(errors="replace")
                .strip(),
            },
            pids,
        )

    # ---------------------------------------------------------------- exercise
    def exercise(self) -> None:
        started = time.monotonic()
        self.notes["sharedRuntimeStorage"] = self.shared
        self.notes["sharedStreamStaging"] = "PostgreSQL database stage on container pg"
        print(f"[stream-prod] workspace {self.root}", flush=True)
        self.setup_services()
        self.setup_stream_databases()
        self.write_vaults_and_profiles()
        self.configure_nodes()
        self.start_nodes()
        self.verify_shared_storage()
        self.verify_stream()
        self.notes["durationSeconds"] = round(time.monotonic() - started, 2)

    def verify_shared_storage(self) -> None:
        if not self.shared:
            return
        tables = self.pg(
            "postgres",
            "SELECT string_agg(tablename, ',' ORDER BY tablename) FROM pg_tables "
            "WHERE schemaname='public'",
        ).strip()
        self.notes["sharedMetadataTables"] = tables
        records = int(
            self.pg("postgres", "SELECT count(*) FROM flowra_runtime_records").strip()
        )
        self.notes["sharedRuntimeRecords"] = records
        self.check(
            "shared PostgreSQL metadata store carries runtime records for the production run",
            "flowra_runtime_records" in tables and records > 0,
            (tables, records),
        )
        user = f'user = "{self.access}:{self.secret}"\n'
        result = subprocess.run(
            [
                "curl",
                "--noproxy",
                "*",
                "--cacert",
                str(self.root / "tls/ca.pem"),
                "-sS",
                "--max-time",
                "20",
                "--aws-sigv4",
                "aws:amz:us-east-1:s3",
                "--config",
                "-",
                f"https://{self.ip(21)}:9000/{self.bucket}?list-type=2&prefix=streamprod",
            ],
            input=user,
            capture_output=True,
            text=True,
            timeout=30,
        )
        listing = result.stdout
        self.notes["s3Listing"] = {
            "status": result.returncode,
            "stderr": result.stderr[-400:],
            "head": listing[:1500],
        }
        expected = f"streamprod/flowra/objects/v1/plugin-package/{self.plugin_digest}"
        self.check(
            "shared RustFS object store holds the stream-worker artifact under its content digest",
            result.returncode == 0 and expected in listing,
            self.notes["s3Listing"],
        )

    def verify_stream(self) -> None:
        # Six initial inserts, then update/delete while live; kill; then the
        # final region-changing update and one insert while no worker exists.
        self.pg(
            "sales",
            "INSERT INTO public.orders VALUES (1,'east',100),(2,'west',50),(3,'east',25),"
            "(4,'north',10),(5,'west',75),(6,'east',30)",
        )
        submitted = self.submit("stream-a", "worker-a", self.stream_config())
        run_a = submitted["run_id"]
        self.notes["runA"] = run_a
        running = self.wait_run_state(run_a, ("Running", "Failed", "Completed", "Cancelled"))
        if running.get("state") != "Running":
            raise AssertionError(f"stream-a did not run: {json.dumps(running)[:1600]}")
        self.check(
            "continuous-v1 job submitted through jobs.submit on worker-a is Running",
            running.get("state") == "Running",
            running,
        )
        self.wait_until(
            lambda: self.stream_run() is not None and self.stream_run()["next"] == 6,
            60,
            "six CDC changes committed",
        )
        self.check(
            "stream-worker processes six CDC changes into shared stream_runs and outbox",
            self.stream_run()["next"] == 6 and self.stream_run()["sent"] == 6,
            self.stream_run(),
        )

        # ---- production-mode, non-loopback, TLS/mTLS and cgroup evidence ----
        security = {}
        for name in ["coordinator", *WORKERS]:
            resource = cli.ok_call(self.configs[name], ["resources", "get", "security", name])[
                "resource"
            ]
            security[name] = resource
        self.check(
            "all four nodes report production mode with mutual TLS and management TLS",
            all(
                item.get("deploymentMode") == "production"
                and item.get("controlMutualTls") is True
                and item.get("managementTls") is True
                and item.get("loopbackAllowed") is False
                for item in security.values()
            ),
            security,
        )
        self.notes["security"] = security
        addresses = {
            "coordinator": f"{self.hosts['coordinator'][0]}:18501",
            "control": f"{self.hosts['coordinator'][0]}:18502",
            **{name: f"{self.hosts[name][0]}:18501" for name in WORKERS},
        }
        self.check(
            "all control and management endpoints use non-loopback Docker network addresses",
            all(
                not ipaddress.ip_address(address.rsplit(":", 1)[0]).is_loopback
                for address in addresses.values()
            )
            and all(
                self.hosts[name][0] != "127.0.0.1" for name in ["coordinator", *WORKERS]
            ),
            addresses,
        )
        self.notes["addresses"] = addresses
        self.notes["network"] = {
            "name": self.name,
            "subnet": str(self.network),
            "hosts": {node: self.hosts[node][0] for node in ["coordinator", *WORKERS]},
            "services": {
                "postgres": self.ip(20),
                **({"rustfs": self.ip(21)} if self.shared else {}),
            },
        }
        with open(self.root / "policy.json") as handle:
            policy_seen = json.load(handle)
        self.check(
            "signed native policy binds the stream-worker artifact, rust-source-v1 and disk quota",
            policy_seen["format"] == "flowra.native.v1"
            and policy_seen["grants"][0]["artifact"] == self.artifacts["plugin"]
            and policy_seen["grants"][0]["permission"] == "rust-source-v1"
            and policy_seen["grants"][0]["disk"] == self.disk
            and self.artifacts["policySigBytes"] == 64
            and self.artifacts["policyTrustBytes"] == 64,
            policy_seen,
        )

        # Capture the cgroup that holds the live stream-worker plugin process.
        live, pids = self.wait_until(
            lambda: (lambda result: result if result[0] and result[1] else None)(
                self.capture_cgroup()
            ),
            30,
            "live stream-worker plugin cgroup",
        )
        files = live["files"]
        expected_cpu = "100000 100000"
        expected_memory = str(512 * 1024 * 1024)
        expected_io = f"{self.disk['major']}:{self.disk['minor']} rbps=134217728 wbps=134217728"
        io_ok = files.get("io.max", "").startswith(expected_io)
        plugin_ok = (
            live["pid"] in [int(value) for value in files.get("cgroup.procs", "").split()]
            and files.get("cpu.max") == expected_cpu
            and files.get("memory.max") == expected_memory
            and files.get("memory.swap.max") == "0"
            and files.get("memory.oom.group") == "1"
            and io_ok
        )
        self.notes["cgroup"] = live
        self.check(
            "Worker job runs in a real cgroup v2 leaf with cpu/memory/swap/io hard limits from the signed policy",
            plugin_ok,
            live,
        )
        log_a = self.logs["worker-a"].read_text(errors="replace")
        self.check(
            "worker-a log records native_authorized for the signed stream-worker artifact",
            '"event":"native_authorized"' in log_a and self.plugin_digest in log_a,
            log_a[-800:],
        )
        self.notes["nativeAuthorizedA"] = [
            line[:400] for line in log_a.splitlines() if '"event":"native_authorized"' in line
        ][:2]
        self.notes["workerALogDigest"] = hashlib.sha256(log_a.encode()).hexdigest()

        # ---- live changes, then kill the worker holding the shard ----
        self.pg("sales", "UPDATE public.orders SET amount=200 WHERE id=1")
        self.pg("sales", "DELETE FROM public.orders WHERE id=5")
        self.wait_until(
            lambda: self.stream_run()["next"] == 8, 30, "update and delete committed"
        )
        before_kill = self.outbox()
        before_flat = [row["event"] for batch in before_kill for row in batch["rows"]]
        before_boundaries = [(b["first_seq"], b["next_seq"]) for b in before_kill]
        self.check(
            "live update and delete advance the stream to source offset 8 with eight exact outputs",
            self.stream_run()["next"] == 8
            and self.stream_run()["sent"] == 8
            and before_flat == EXPECTED_EVENTS[:8]
            and contiguous_batches(before_kill, 8)
            and before_boundaries[:3] == [(0, 2), (2, 4), (4, 6)],
            (self.stream_run(), before_boundaries),
        )

        proc = self.nodes["worker-a"]
        kill_started = time.monotonic()
        proc.kill()
        code = proc.wait(timeout=10)
        self.wait_until(lambda: not self.stream_plugin_pids(), 15, "plugin process gone")
        self.wait_until(lambda: self.advisory_locks() == 0, 15, "advisory lock released")
        self.check(
            "killing worker-a terminates its stream-worker plugin and releases the shared shard lock",
            code != 0 and not self.stream_plugin_pids() and self.advisory_locks() == 0,
            {"exit": code, "pids": self.stream_plugin_pids(), "locks": self.advisory_locks()},
        )

        # Cancel/observe the old run, then prove nothing advances while down.
        try:
            cancel = cli.invoke(self.config, "jobs.cancel", {"runId": run_a})
        except Exception:
            cancel = None
        old_state = self.wait_run_state(run_a, ("Cancelled", "Failed", "Completed"), 40)
        self.notes["oldRun"] = old_state
        self.notes["oldRunError"] = old_state.get("error")
        self.notes["oldRunCancelResponse"] = cancel
        self.check(
            "the interrupted run on worker-a is no longer Running",
            old_state.get("state") in ("Cancelled", "Failed", "Completed"),
            old_state,
        )
        self.pg("sales", "UPDATE public.orders SET region='east' WHERE id=2")
        self.pg("sales", "INSERT INTO public.orders VALUES (7,'south',40)")
        time.sleep(1.5)
        after_changes = self.outbox()
        self.check(
            "no output or source offset advances while the shard owner is dead",
            self.stream_run()["next"] == 8
            and self.stream_run()["sent"] == 8
            and [(b["first_seq"], b["next_seq"]) for b in after_changes]
            == [(b["first_seq"], b["next_seq"]) for b in before_kill],
            (self.stream_run(), [(b["first_seq"], b["next_seq"]) for b in after_changes]),
        )

        # Replacement job on worker-b must resume from the shared stream_runs row.
        replacement = self.submit("stream-b", "worker-b", self.stream_config())
        run_b = replacement["run_id"]
        self.notes["runB"] = run_b
        self.wait_run_state(run_b, ("Running",), 30)
        self.wait_until(
            lambda: self.stream_run()["next"] == 10 and self.stream_run()["sent"] == 11,
            60,
            "replacement worker catches up",
        )
        state = self.stream_run()
        self.check(
            "worker-b resumes from the shared checkpoint: offset 10, 11 outputs, single unit/epoch",
            state["next"] == 10
            and state["sent"] == 11
            and state["units"] == 1
            and state["epoch"] == 1
            and state["paused"] is False,
            state,
        )
        batches = self.outbox()
        flat = [row for batch in batches for row in batch["rows"]]
        actual_events = [row["event"] for row in flat]
        boundaries = [(batch["first_seq"], batch["next_seq"]) for batch in batches]
        self.notes["outboxBoundaries"] = boundaries
        self.check(
            "outbox batches are contiguous and self-describing: seq 0..10 with matching next_seq",
            contiguous_batches(batches, 11)
            and boundaries[:3] == [(0, 2), (2, 4), (4, 6)]
            and [row["seq"] for row in flat] == list(range(11)),
            boundaries,
        )
        self.check(
            "all eleven output events equal the independently computed retract sums",
            actual_events == EXPECTED_EVENTS,
            actual_events,
        )
        self.check(
            "recovery produced no duplicates and no gaps across the kill",
            len(flat) == 11
            and len({row["seq"] for row in flat}) == 11
            and self.stream_run()["sent"] == 11,
            {"rows": len(flat), "sent": state["sent"]},
        )
        log_b = self.logs["worker-b"].read_text(errors="replace")
        self.notes["nativeAuthorizedB"] = [
            line[:400] for line in log_b.splitlines() if '"event":"native_authorized"' in line
        ][:2]
        self.check(
            "worker-b log records native_authorized for the resume",
            '"event":"native_authorized"' in log_b,
            log_b[-600:],
        )

        # ---- drain bumps the generation; a stale generation must be refused ----
        submit_drain = self.submit(
            "stream-drain",
            "worker-c",
            self.stream_config(action="drain", session_mode="once", run_ms=0),
        )
        drain_run = submit_drain["run_id"]
        self.notes["runDrain"] = drain_run
        self.wait_run_state(drain_run, ("Completed",), 40)
        self.wait_until(
            lambda: self.stream_run()["epoch"] == 2 and self.stream_run()["paused"] is True,
            20,
            "generation 2 paused",
        )
        self.wait_run_state(run_b, ("Completed",), 40)
        drained = self.stream_run()
        self.check(
            "drain advances the stream to paused generation 2 without touching outputs",
            drained["epoch"] == 2
            and drained["paused"] is True
            and drained["next"] == 10
            and drained["sent"] == 11
            and contiguous_batches(self.outbox(), 11),
            drained,
        )
        stale = self.submit("stream-stale", "worker-c", self.stream_config())
        stale_run = stale["run_id"]
        stale_state = self.wait_run_state(stale_run, ("Failed", "Completed"), 40)
        self.notes["staleRun"] = stale_state
        self.notes["staleRunError"] = stale_state.get("error")
        self.check(
            "a stale-generation job is rejected with stale_generation",
            stale_state.get("state") == "Failed"
            and "stale_generation" in json.dumps(stale_state, ensure_ascii=False),
            stale_state,
        )
        final = self.stream_run()
        self.check(
            "rejected stale job leaves generation 2, offsets and outputs unchanged",
            final["epoch"] == 2
            and final["paused"] is True
            and final["next"] == 10
            and final["sent"] == 11
            and contiguous_batches(self.outbox(), 11),
            final,
        )
        self.notes["cdcChanges"] = 10
        self.notes["outputRows"] = 11
        self.notes["generationAfterDrain"] = 2

    # --------------------------------------------------------------- evidence
    def summary(self) -> dict:
        binaries = {}
        for name in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
            path = BIN / name
            if path.is_file():
                binaries[name] = sha256_file(path)
        configs = {}
        for name, path in self.configs.items():
            config = json.loads(path.read_text())
            configs[name] = {
                "role": config["role"],
                "node_id": config["node_id"],
                "mode": config["mode"],
                "control_production": config["control"].get("production"),
                "control_address": config["control"].get("address"),
                "management_address": config["management"].get("address"),
                "native_policy": config["control"].get("native_policy"),
                "has_shared_storage": "storage" in config,
                "revocations": config["control"].get("revocations"),
                "tls_server_name": config["management"]["tls"].get("serverName"),
            }
        return {
            "ok": True,
            "checks": self.checks,
            "topology": {
                "coordinators": 1,
                "workers": len(WORKERS),
                "workerNames": WORKERS,
                "simulation": "Docker bridge network namespaces on one WSL2 host",
                "network": self.notes.get("network"),
                "sharedRuntimeStorage": self.notes.get("sharedRuntimeStorage"),
                "sharedStreamStaging": self.notes.get("sharedStreamStaging"),
                "rustfsImage": self.notes.get("rustfsImage"),
                "rustfsImageId": self.notes.get("rustfsImageId"),
            },
            "configs": configs,
            "security": self.notes.get("security"),
            "sharedStorage": {
                "enabled": self.shared,
                "metadata": "PostgreSQL 16-alpine TLS at 172.x network service postgres (database postgres)",
                "objects": (
                    "RustFS rustfs/rustfs:latest TLS at network service rustfs (path-style S3)"
                    if self.shared
                    else None
                ),
                "rustfsImageId": self.notes.get("rustfsImageId"),
                "metadataTables": self.notes.get("sharedMetadataTables"),
                "runtimeRecords": self.notes.get("sharedRuntimeRecords"),
                "s3Listing": self.notes.get("s3Listing"),
            },
            "artifacts": {
                "binaries": binaries,
                "plugin": self.artifacts.get("plugin"),
                "policy": self.artifacts.get("policy"),
                "policySha256": self.artifacts.get("policySha256"),
                "policySigBytes": self.artifacts.get("policySigBytes"),
                "policyTrustBytes": self.artifacts.get("policyTrustBytes"),
            },
            "cgroup": self.notes.get("cgroup"),
            "stream": {
                "stream": STREAM,
                "config": self.stream_config(),
                "profileMode": "cdc",
                "sql": "SELECT region, SUM(amount) FROM orders GROUP BY region",
                "sqlKey": "id",
                "source": "PostgreSQL trigger CDC (ops/postgres-cdc.sql)",
                "cdcBootstrap": self.notes.get("cdcBootstrap"),
                "cdcChanges": self.notes.get("cdcChanges"),
                "outputRows": self.notes.get("outputRows"),
                "outboxBoundaries": self.notes.get("outboxBoundaries"),
                "oldRunState": self.notes.get("oldRun", {}).get("state"),
                "staleRunState": self.notes.get("staleRun", {}).get("state"),
                "oldRunError": self.notes.get("oldRunError"),
                "staleRunError": self.notes.get("staleRunError"),
                "nativeAuthorized": {
                    "worker-a": self.notes.get("nativeAuthorizedA"),
                    "worker-b": self.notes.get("nativeAuthorizedB"),
                },
                "runs": {
                    "workerA": self.notes.get("runA"),
                    "workerB": self.notes.get("runB"),
                    "drain": self.notes.get("runDrain"),
                },
            },
            "durationSeconds": self.notes.get("durationSeconds"),
            "degraded": None
            if self.shared
            else [
                "RustFS image rustfs/rustfs:latest and GitHub release download were unavailable in this environment; "
                "shared metadata/object runtime storage was not exercised. The Coordinator job store and Worker plugin "
                "stores are local to the single simulated host, while stream_runs/stream_outputs/batches and the CDC feed "
                "live in the real shared PostgreSQL service. A3 shared-storage evidence remains incomplete."
            ],
        }


def main() -> None:
    if os.name == "nt":
        raise SystemExit("run inside WSL/Linux where Docker and systemd are available")
    if "FLOWRA_CGROUP_ROOT" not in os.environ:
        raise SystemExit("missing delegated cgroup root; run through this script's systemd-run wrapper")
    for needed in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
        if not (BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {BIN / needed}")
    root = Path(tempfile.mkdtemp(prefix="flowra-stream-prod-"))
    topology = StreamTopology(root, SHARED)
    summary = {"ok": False, "checks": []}
    code = 0
    try:
        print(
            f"[stream-prod] sharedRuntimeStorage={SHARED} bin={BIN} cgroupRoot={os.environ['FLOWRA_CGROUP_ROOT']}",
            flush=True,
        )
        topology.run()
        summary = topology.summary()
        print(
            json.dumps(
                {
                    "ok": True,
                    "checks": len(topology.checks),
                    "durationSeconds": summary.get("durationSeconds"),
                    "sharedRuntimeStorage": SHARED,
                }
            ),
            flush=True,
        )
    except Exception as error:
        code = 1
        summary = {"ok": False, "error": repr(error), "checks": topology.checks}
        raise
    finally:
        if SUMMARY_PATH:
            Path(SUMMARY_PATH).write_text(json.dumps(summary, indent=1, default=str) + "\n")
        if KEEP:
            print(f"[stream-prod] keeping workspace {root}", flush=True)
        else:
            shutil.rmtree(root, ignore_errors=True)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
