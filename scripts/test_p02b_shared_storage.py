#!/usr/bin/env python3
"""Live P02b verification: shared runtime state and object storage.

Starts disposable PostgreSQL 16 and RustFS (Docker) services, then runs one
Coordinator and three Workers using the real binaries. The scenario:
  * installs a plugin, runs a plugin job, saves a draft/plan and completes a
    checkpoint decision/output acknowledgement;
  * kills all nodes, clears every local SQLite/cache/checkpoint directory,
    dumps the metadata primary and restores it into a second PostgreSQL
    instance, and starts a fresh Coordinator directory/process;
  * verifies idempotent request replay, operation/event records, job results,
    plugin catalog/artifact execution and checkpoint manifest/snapshot reads;
  * verifies a newer metadata schema is rejected rather than guessed.
Loopback development mode is used only as an isolated test fixture. This is
not a multi-host/P12 production-readiness claim.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = Path(os.environ.get("FLOWRA_P02B_BIN_DIR", str(ROOT / "target/debug"))).resolve()


def binary(name: str) -> Path:
    path = BIN / (name + ".exe") if os.name == "nt" else BIN / name
    if not path.is_file():
        raise SystemExit(f"missing binary {path}; build the workspace first")
    return path


def require(condition: bool, message: object = "") -> None:
    if not condition:
        raise AssertionError(message)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def run(args: list[str], *, input_data: bytes | None = None, env: dict | None = None,
        expected: int = 0, timeout: float = 90) -> subprocess.CompletedProcess:
    completed = subprocess.run(args, input=input_data, env=env, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=timeout)
    if expected is not None and expected >= 0 and completed.returncode != expected:
        raise AssertionError(
            f"command failed ({completed.returncode}): {args[:4]}\n"
            f"stdout={completed.stdout.decode(errors='replace')[-2000:]}\n"
            f"stderr={completed.stderr.decode(errors='replace')[-2000:]}"
        )
    return completed


def wait_tcp(port: int, timeout: float, label: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"{label} did not listen on port {port}")


def wait_for(predicate, timeout: float, label: str):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as error:  # noqa: BLE001 - diagnostic polling helper
            last = error
        time.sleep(0.25)
    raise AssertionError(f"timeout waiting for {label}; last={last}")


class DockerService:
    def __init__(self, docker: str, name: str, port: int):
        self.docker = docker
        self.name = name
        self.port = port

    def remove(self) -> None:
        subprocess.run([self.docker, "rm", "-f", self.name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)


def start_postgres(docker: str, password: str) -> DockerService:
    service = DockerService(docker, "flowra-p02b-pg-" + secrets.token_hex(4), free_port())
    env = dict(os.environ)
    env["POSTGRES_PASSWORD"] = password
    try:
        run([docker, "run", "-d", "--rm", "--name", service.name,
             "-e", "POSTGRES_USER=flowra", "-e", "POSTGRES_DB=postgres",
             "-e", "POSTGRES_PASSWORD", "-p", f"127.0.0.1:{service.port}:5432",
             "postgres:16-alpine"], env=env)
        wait_for(lambda: subprocess.run(
            [docker, "exec", service.name, "pg_isready", "-h", "127.0.0.1",
             "-U", "flowra", "-d", "postgres"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0,
            60, "PostgreSQL readiness")
    except Exception:
        service.remove()
        raise
    return service


def start_rustfs(docker: str, access: str, secret: str, bucket: str) -> DockerService:
    service = DockerService(docker, "flowra-p02b-s3-" + secrets.token_hex(4), free_port())
    env = dict(os.environ)
    env.update({"RUSTFS_ACCESS_KEY": access, "RUSTFS_SECRET_KEY": secret,
                "RUSTFS_ADDRESS": "0.0.0.0:9000", "RUSTFS_CONSOLE_ENABLE": "false"})
    try:
        run([docker, "run", "-d", "--rm", "--name", service.name,
             "-e", "RUSTFS_ACCESS_KEY", "-e", "RUSTFS_SECRET_KEY",
             "-e", "RUSTFS_ADDRESS", "-e", "RUSTFS_CONSOLE_ENABLE",
             "-p", f"127.0.0.1:{service.port}:9000", "rustfs/rustfs:latest"], env=env)
        wait_tcp(service.port, 30, "RustFS")
        deadline = time.monotonic() + 40
        last = ""
        while time.monotonic() < deadline:
            probe = subprocess.run(
                ["curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}",
                 "--aws-sigv4", "aws:amz:us-east-1:s3",
                 "--user", f"{access}:{secret}", "-X", "PUT",
                 f"http://127.0.0.1:{service.port}/{bucket}"],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
            last = probe.stdout.strip()
            if probe.returncode == 0 and last.startswith("2"):
                return service
            time.sleep(0.5)
        raise RuntimeError(f"RustFS bucket creation failed: {last!r}")
    except Exception:
        service.remove()
        raise


class ManagedProcess:
    def __init__(self, name: str, args: list[str], cwd: Path, log_path: Path):
        self.name = name
        self.log_path = log_path
        self.log = open(log_path, "wb")
        self.process = subprocess.Popen(args, cwd=cwd, stdout=self.log, stderr=subprocess.STDOUT)

    def stop(self, kill: bool = False) -> None:
        if self.process.poll() is None:
            if kill:
                self.process.kill()
            else:
                self.process.terminate()
            try:
                self.process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=8)
        self.log.close()


def cli(config: Path, args: list[str], data: object | None = None, *, expected: int = 0):
    proc = subprocess.run(
        [str(binary("flowra")), "--config", str(config), *args, "--json"],
        input=json.dumps(data).encode() if data is not None else b"",
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30)
    require(proc.returncode == expected,
            f"cli {args} exit {proc.returncode}: {proc.stdout[-2000:]!r} {proc.stderr[-1000:]!r}")
    return json.loads(proc.stdout)


def invoke(config: Path, operation: str, payload: object, request_id: str | None = None,
           expected: int = 0):
    args = ["invoke", operation]
    if request_id is not None:
        args += ["--request-id", request_id]
    else:
        args += ["--request-id", "auto-" + secrets.token_hex(10)]
    return cli(config, args, payload, expected=expected)


def ok_call(config: Path, args: list[str], data: object | None = None):
    response = cli(config, args, data)
    require(response.get("ok") is True, response)
    return response["result"]


def ok_invoke(config: Path, operation: str, payload: object, request_id: str | None = None):
    response = invoke(config, operation, payload, request_id)
    require(response.get("ok") is True, (operation, response))
    return response["result"]


def main(*, transfer_test=None) -> int:
    if os.name == "nt":
        raise SystemExit("run this script in WSL/Linux where Docker and Unix sockets are available")
    docker = shutil.which("docker")
    if docker is None:
        raise SystemExit("docker is required")
    workspace = Path(tempfile.mkdtemp(prefix="flowra-p02b-"))
    services: list[DockerService] = []
    processes: list[ManagedProcess] = []
    checks = 0
    secrets_to_hide: list[str] = []
    try:
        pg_password = "p02b-pg-" + secrets.token_hex(16)
        s3_access = "p02b-access-" + secrets.token_hex(8)
        s3_secret = "p02b-secret-" + secrets.token_hex(16)
        admin_token = "p02b-admin-" + secrets.token_hex(12)
        secrets_to_hide += [pg_password, s3_access, s3_secret, admin_token]
        bucket = "flowra-p02b"
        pg_a = start_postgres(docker, pg_password)
        services.append(pg_a)
        rustfs = start_rustfs(docker, s3_access, s3_secret, bucket)
        services.append(rustfs)

        pki = workspace / "pki"
        run([str(binary("flowra")), "security", "pki-init", str(pki),
             "--name", "Flowra P02b CA", "--validity-days", "2"])
        for node, role, dns in [("coordinator", "coordinator", "coordinator.internal")] + [
            (f"worker-{x}", "worker", f"worker-{x}.internal") for x in ["a", "b", "c"]
        ]:
            run([str(binary("flowra")), "security", "pki-issue", str(pki),
                 "--node", node, "--role", role, "--dns", dns, "--ip", "127.0.0.1",
                 "--validity-days", "2"])

        dirs = {name: workspace / name for name in ["coordinator", "worker-a", "worker-b", "worker-c"]}
        for directory in dirs.values():
            (directory / "tls").mkdir(parents=True)
            (directory / "nodes").mkdir(parents=True)
            (directory / "admin.token").write_text(admin_token)

        master_key = dirs["coordinator"] / "master.key"
        vault = dirs["coordinator"] / "vault.json"
        sec = [str(binary("flowra")), "security"]
        run(sec + ["vault-keygen", str(master_key)])
        run(sec + ["vault-init", str(vault), "--key-file", str(master_key)])
        for name, value in [("metadata-password", pg_password),
                            ("objects-access", s3_access), ("objects-secret", s3_secret)]:
            run(sec + ["vault-set", str(vault), "--key-file", str(master_key), "--name", name],
                input_data=(value + "\n").encode())
        vault_text = vault.read_text()
        for secret in secrets_to_hide[:3]:
            require(secret not in vault_text, "plaintext secret leaked into vault file")

        for name, directory in dirs.items():
            shutil.copy2(pki / "ca-bundle.pem", directory / "tls/ca-bundle.pem")
            shutil.copy2(pki / "pki.json", directory / "pki.json")
            for ext in ["der", "key"]:
                shutil.copy2(pki / "nodes" / f"{name}.{ext}", directory / "nodes" / f"{name}.{ext}")
            for trust in (pki / "nodes").glob("*.trust.pem"):
                shutil.copy2(trust, directory / "nodes" / trust.name)
            if name != "coordinator":
                shutil.copy2(vault, directory / "vault.json")
                shutil.copy2(master_key, directory / "master.key")

        control_port = free_port()
        management_ports = {name: free_port() for name in dirs}

        def storage(port: int) -> dict:
            return {
                "metadata": {
                    "backend": "postgres", "host": "127.0.0.1", "port": port,
                    "user": "flowra", "database": "postgres",
                    "password_secret": "metadata-password", "ssl_mode": "disable",
                    "connect_timeout_ms": 10000,
                },
                "objects": {
                    "backend": "s3", "endpoint": f"http://127.0.0.1:{rustfs.port}",
                    "region": "us-east-1", "bucket": bucket,
                    "access_key_secret": "objects-access", "secret_key_secret": "objects-secret",
                    "allow_insecure_http": True, "max_object_bytes": 64 * 1024 * 1024,
                    "multipart_threshold": 8 * 1024 * 1024, "part_size": 8 * 1024 * 1024,
                    "request_timeout_ms": 30000,
                },
                "vault": "vault.json", "vault_key_file": "master.key",
                "cache_dir": "storage-cache", "cache_max_bytes": 64 * 1024 * 1024,
                "sync_checkpoint_history": 2,
                "lifecycle": {"grace_seconds": 2, "max_items": 8},
                "migrate": True,
            }

        def management(name: str) -> dict:
            return {
                "address": f"127.0.0.1:{management_ports[name]}",
                "store": "management.sqlite", "checkpointDir": "checkpoints",
                "discovery": f"{name}.management.json", "confirmationTtlMs": 60000,
                "identities": {"admin": {"role": "admin", "tokenFile": "admin.token"}},
            }

        coordinator_config = {
            "role": "coordinator", "node_id": "coordinator", "mode": "development",
            "max_pending": 32,
            "control": {
                "address": f"127.0.0.1:{control_port}",
                "ca": "tls/ca-bundle.pem", "certificate": "nodes/coordinator.der",
                "key": "nodes/coordinator.key", "revocations": "pki.json",
                "workers": {f"worker-{x}": f"nodes/worker-{x}.trust.pem" for x in "abc"},
                "job_store": "jobs.sqlite", "plugins": "plugins",
            },
            "management": management("coordinator"),
            "storage": storage(pg_a.port),
        }
        coordinator_path = dirs["coordinator"] / "coordinator.json"
        coordinator_path.write_text(json.dumps(coordinator_config, indent=2))
        worker_paths = {}
        for index, x in enumerate("abc"):
            name = f"worker-{x}"
            config = {
                "role": "worker", "node_id": name, "mode": "development",
                "control": {
                    "address": f"127.0.0.1:{control_port}",
                    "ca": "tls/ca-bundle.pem", "certificate": f"nodes/{name}.der",
                    "key": f"nodes/{name}.key", "revocations": "pki.json",
                    "server_name": "coordinator.internal", "server_id": "coordinator",
                    "plugins": "plugins",
                    "resources": {
                        "slots": 2, "capabilities": ["plugin", "probe"], "pool": "default",
                        "labels": {"zone": ["east", "west", "north"][index]},
                        "cpuMillis": 4000, "memoryMiB": 2048,
                    },
                },
                "management": management(name),
                "storage": storage(pg_a.port),
            }
            path = dirs[name] / f"{name}.json"
            path.write_text(json.dumps(config, indent=2))
            worker_paths[name] = path

        if transfer_test:
            transfer_test.configure(pki, worker_paths)
        logs = workspace / "logs"
        logs.mkdir()
        for directory in dirs.values():
            try:
                os.chmod(directory / "nodes" / f"{directory.name}.key", 0o600)
            except FileNotFoundError:
                pass

        def start_node(name: str, component: str, request: Path | None = None) -> ManagedProcess:
            process = ManagedProcess(name, [str(binary(f"flowra-{component}")), "--config",
                                            str(request or (dirs[name] / f"{name}.json"))],
                                     dirs[name], logs / f"{name}.log")
            processes.append(process)
            return process

        start_node("coordinator", "coordinator")
        wait_tcp(management_ports["coordinator"], 30, "coordinator management")
        for name, path in worker_paths.items():
            start_node(name, "worker", path)

        def nodes():
            result = ok_call(coordinator_path, ["resources", "list", "node", "--limit", "10"])
            online = {item.get("id") for item in result["items"]}
            expected = {"worker-a", "worker-b", "worker-c"}
            return online if online == expected else None

        wait_for(nodes, 45, "coordinator and three workers to register")
        checks += 1

        if transfer_test:
            transfer_test.verify(coordinator_path)
            return 0

        # P09: a second process with the wrong node identity must fail before
        # it can report standby readiness, even with a valid leader online.
        original_epoch = ok_invoke(coordinator_path, "process.health", {})["leadership"]["epoch"]
        invalid = dict(coordinator_config, node_id="another-coordinator")
        invalid_path = coordinator_path.with_name("invalid-candidate.json")
        invalid_path.write_text(json.dumps(invalid))
        rejected = run([str(binary("flowra-coordinator")), "--config", str(invalid_path)],
                       expected=None, timeout=10)
        output = rejected.stderr + rejected.stdout
        require(rejected.returncode != 0 and b"identity_mismatch" in output
                and b"coordinator_standby" not in output and b"coordinator_elected" not in output,
                "candidate with mismatched certificate contested leadership")
        require(ok_invoke(coordinator_path, "process.health", {})["leadership"]["epoch"] == original_epoch,
                "invalid candidate interrupted active term")
        checks += 1

        normalize = ROOT / "examples/plugins/normalize"
        installed = ok_invoke(coordinator_path, "plugins.install", {"path": str(normalize)},
                              "p02b-install")
        require(installed["created"] is True, installed)
        synthetic = ROOT / "examples/plugins/synthetic-source"
        installed_source = ok_invoke(coordinator_path, "plugins.install", {"path": str(synthetic)},
                                     "p02b-install-source")
        require(installed_source["created"] is True, installed_source)
        checks += 1
        worker_list = ok_call(worker_paths["worker-c"], ["plugins", "list"])
        require(any(p["id"] == "org.flowra.example.normalize" and p["version"] == "0.1.0"
                    for p in worker_list["items"]), worker_list)
        checks += 1

        for name in ["worker-a", "worker-b", "worker-c"]:
            ok_invoke(worker_paths[name], "process.reload", {})

        def all_workers_advertise():
            result = ok_call(coordinator_path, ["resources", "list", "node", "--limit", "10"])
            registered = []
            for item in result["items"]:
                plugins = item.get("resources", {}).get("plugins", [])
                if any(p.get("id") == "org.flowra.example.normalize" for p in plugins):
                    registered.append(item["id"])
            return registered if len(set(registered)) >= 3 else None

        wait_for(all_workers_advertise, 30, "three Workers to advertise shared plugin artifact")
        checks += 1

        job_spec = {
            "jobId": "p02b-job-1",
            "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
            "config": {"column": "name"},
            "input": {"records": [{"id": 1, "name": "  Ada  "}]},
        }
        submitted = ok_call(coordinator_path, ["jobs", "submit", "--request-id", "p02b-job-1"], job_spec)
        first_run = submitted["run_id"]
        require(isinstance(first_run, str) and first_run, submitted)

        def job_completed(run_id: str):
            response = cli(coordinator_path, ["runs", "status", "--run-id", run_id])
            if not response.get("ok"):
                return None
            resource = response["result"]
            return resource if resource.get("state") == "Completed" else None

        completed = wait_for(lambda: job_completed(first_run), 30, "plugin job completion")
        require(completed["result"]["records"][0]["clean_name"] == "Ada", completed)
        require(completed["plugin"]["digest"], completed)
        checks += 2

        draft_payload = {"id": "p02b-draft", "name": "Shared draft", "nodes": [], "edges": []}
        saved = ok_invoke(coordinator_path, "drafts.save", draft_payload, "p02b-draft-1")
        draft = saved
        require(draft["id"] == "p02b-draft" and draft["revision"] == 1, draft)
        checks += 1

        plan_payload = {
            "taskId": "p02b-plan", "name": "Shared checkpoint plan",
            "nodes": [
                {"id": "src", "plugin": {"id": "org.flowra.example.synthetic", "version": "0.1.0"}, "config": {}},
                {"id": "norm", "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"}, "config": {"column": "name"}},
                {"id": "sum", "operator": {"id": "flowra.keyed-sum", "version": 1}, "config": {"groupBy": ["region"], "value": "amount"}},
                {"id": "encode", "operator": {"id": "flowra.changelog-encode", "version": 1}, "config": {}},
                {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}},
            ],
            "edges": [
                {"from": "src", "to": "norm"}, {"from": "norm", "to": "sum"},
                {"from": "sum", "to": "encode"}, {"from": "encode", "to": "out"},
            ],
        }
        published = ok_invoke(coordinator_path, "plans.publish", plan_payload, "p02b-plan-1")
        plan_id = published["planId"]
        plan_digest = published["digest"]
        require(published["created"] is True, published)
        checks += 1

        run_id = "p02b-run"
        ok_invoke(coordinator_path, "checkpoints.open", {
            "runId": run_id, "planId": plan_id,
            "participants": [
                {"id": "src", "kind": "source"},
                {"id": "agg", "kind": "operator"},
                {"id": "out", "kind": "sink"},
            ],
        }, "p02b-cp-open")
        ok_invoke(coordinator_path, "checkpoints.start",
                  {"runId": run_id, "generation": 1}, "p02b-cp-start")
        snapshot_state = {
            "encoding": "flowra-state@1", "scope": None, "watermark": None, "nextTimerSeq": 0,
            "keyedValues": [], "keyedLists": [], "keyedMaps": [], "operatorLists": [], "timers": [],
        }
        upload = ok_invoke(coordinator_path, "checkpoints.snapshot", {
            "runId": run_id, "generation": 1, "checkpointId": 1,
            "participantId": "agg", "state": snapshot_state,
        }, "p02b-cp-snapshot")
        snapshot_digest = upload["digest"]
        require(len(snapshot_digest) == 64, upload)
        ok_invoke(coordinator_path, "checkpoints.prepare", {
            "runId": run_id, "generation": 1, "checkpointId": 1,
            "participantId": "src", "position": {"binlog": "mysql-bin.000001", "pos": 120},
        }, "p02b-cp-src")
        ok_invoke(coordinator_path, "checkpoints.prepare", {
            "runId": run_id, "generation": 1, "checkpointId": 1,
            "participantId": "agg", "snapshotDigest": snapshot_digest,
        }, "p02b-cp-agg")
        ok_invoke(coordinator_path, "checkpoints.prepare", {
            "runId": run_id, "generation": 1, "checkpointId": 1,
            "participantId": "out", "outputHandle": {"transaction": "sink-tx-1"},
        }, "p02b-cp-out")
        resolved = ok_invoke(coordinator_path, "checkpoints.resolve", {
            "runId": run_id, "generation": 1, "checkpointId": 1,
        }, "p02b-cp-resolve")
        require(resolved["state"] == "committed" and resolved["decision"] == "commit", resolved)
        manifest_digest = resolved["manifestDigest"]
        acknowledged = ok_invoke(coordinator_path, "checkpoints.ackOutput", {
            "runId": run_id, "generation": 1,
            "handleId": f"{run_id}:1:out", "outcome": "committed",
        }, "p02b-cp-ack")
        require(acknowledged["state"] == "committed", acknowledged)
        checks += 3

        # Collect the evidence that durable shared records (not local files)
        # were actually used, then kill every runtime process abruptly.
        env_pg = dict(os.environ)
        env_pg["PGPASSWORD"] = pg_password
        # P10: share the committed blob, then age it out of a different
        # run. One unique aborted snapshot must be physically collected.
        gc_run = "p10-state"
        ok_invoke(coordinator_path, "checkpoints.open", {
            "runId": gc_run, "planId": plan_id,
            "participants": [{"id": "src", "kind": "source"}, {"id": "agg", "kind": "operator"},
                             {"id": "out", "kind": "sink"}],
        }, "p10-open")

        def query_gc(sql):
            return run([docker, "exec", "-e", "PGPASSWORD", pg_a.name, "psql", "-U", "flowra",
                        "-h", "127.0.0.1", "-d", "postgres", "-tAc", sql],
                       env=env_pg).stdout.decode().strip()

        def snapshot_status(token, digest):
            return run(["curl", "--silent", "--head", "--output", "/dev/null", "--write-out", "%{http_code}",
                        "--aws-sigv4", "aws:amz:us-east-1:s3", "--config", "-",
                        f"http://127.0.0.1:{rustfs.port}/{bucket}/p10/{token}/flowra/objects/v1/snapshot/{digest}"],
                       input_data=f'user = "{s3_access}:{s3_secret}"\n'.encode()).stdout

        for n in range(1, 5):
            base = {"runId": gc_run, "generation": n}
            ok_invoke(coordinator_path, "checkpoints.start", base, f"p10-start-{n}")
            item = ok_invoke(coordinator_path, "checkpoints.snapshot", dict(
                base, checkpointId=n, participantId="agg",
                state=dict(snapshot_state, watermark=None if n == 1 else n)), f"p10-upload-{n}")
            if n == 1:
                require(item["digest"] == snapshot_digest)
            elif n == 2:
                expired = item["digest"]
                token = query_gc("SELECT value->>'token' FROM flowra_runtime_records "
                                 f"WHERE scope='checkpoint.blob' AND key='{expired}'")
                require(len(token) == 64)
                require(snapshot_status(token, expired) == b"200")
            recovery = ok_invoke(coordinator_path, "checkpoints.recover", {"runId": gc_run}, f"p10-recover-{n}")
            require(recovery["abortedCheckpointId"] == n, recovery)
        wait_for(lambda: query_gc("SELECT value->>'items' FROM flowra_runtime_records "
                                  "WHERE scope='checkpoint.capacity'") == "3", 15, "snapshot collection")
        require(query_gc("SELECT value->>'references' FROM flowra_runtime_records "
                         f"WHERE scope='checkpoint.blob' AND key='{snapshot_digest}'") == "1")
        require(query_gc("SELECT count(*) FROM flowra_runtime_records WHERE scope='checkpoint.retired'") == "0")
        require(query_gc("SELECT count(*) FROM flowra_runtime_records WHERE scope='checkpoint.blob' "
                         f"AND key='{expired}'") == "0")
        status = snapshot_status(token, expired)
        require(status == b"404", status)
        checks += 5
        scope_counts = run([docker, "exec", "-e", "PGPASSWORD", pg_a.name, "psql", "-U", "flowra",
                            "-h", "127.0.0.1", "-d", "postgres", "-tAc",
                            "SELECT scope || '=' || count(*) FROM flowra_runtime_records "
                            "GROUP BY scope ORDER BY scope"], env=env_pg).stdout.decode().strip()
        for scope in ["checkpoint.run", "checkpoint.blob", "dispatch.job", "management.draft",
                      "management.event", "management.operation", "management.plan",
                      "plugin.catalog", "plugin.meta"]:
            require(scope + "=" in scope_counts, f"missing shared scope {scope}: {scope_counts}")
        checks += 1

        for process in processes:
            process.stop(kill=True)
        processes.clear()

        # Dump the primary at this recovery point and restore it into a second
        # PostgreSQL instance. This simulates switching the metadata primary.
        dump = run([docker, "exec", "-e", "PGPASSWORD", pg_a.name, "pg_dump", "-U", "flowra",
                    "-h", "127.0.0.1", "-d", "postgres", "--no-owner", "--no-privileges"],
                   env=env_pg).stdout
        pg_b = start_postgres(docker, pg_password)
        services.append(pg_b)
        run([docker, "exec", "-i", "-e", "PGPASSWORD", pg_b.name, "psql", "-v",
             "ON_ERROR_STOP=1", "-U", "flowra", "-h", "127.0.0.1", "-d", "postgres"],
            input_data=dump, env=env_pg)
        pg_a.remove()
        services.remove(pg_a)

        # Clear every local state/cache path while keeping config and keys.
        for directory in dirs.values():
            for name in ["plugin-cache", "storage-cache", "checkpoint-cache", "checkpoints",
                         "plugins", "management.sqlite", "management.sqlite-wal",
                         "management.sqlite-shm", "jobs.sqlite", "jobs.sqlite-wal",
                         "jobs.sqlite-shm"]:
                path = directory / name
                if path.is_dir():
                    shutil.rmtree(path)
                elif path.exists():
                    path.unlink()
            for cached in directory.glob("*.management.json"):
                cached.unlink()
        for path in [coordinator_path, *worker_paths.values()]:
            config = json.loads(path.read_text())
            config["storage"]["metadata"]["port"] = pg_b.port
            path.write_text(json.dumps(config, indent=2))

        # Fresh Coordinator directory and process using the restored primary.
        standby = workspace / "coordinator-standby"
        shutil.copytree(dirs["coordinator"], standby)
        # Any process-local files from the first run would have been removed
        # above; the standby only holds config, discovery-free tokens/keys.
        standby_config = standby / "coordinator.json"
        start_node("coordinator", "coordinator", standby_config)
        wait_tcp(management_ports["coordinator"], 30, "standby coordinator management")
        for name, path in worker_paths.items():
            # Worker directories are reused (cleared caches) with the new
            # metadata primary endpoint, so each Worker process is recreated.
            process = ManagedProcess(name, [str(binary("flowra-worker")), "--config", str(path)],
                                     dirs[name], logs / f"after-{name}.log")
            processes.append(process)

        def ready_after_switch():
            try:
                result = ok_call(standby_config, ["resources", "list", "node", "--limit", "10"])
            except AssertionError:
                return None
            with_plugin = []
            for item in result["items"]:
                plugins = item.get("resources", {}).get("plugins", [])
                if any(p.get("id") == "org.flowra.example.normalize" for p in plugins):
                    with_plugin.append(item["id"])
            return sorted(set(with_plugin)) if len(set(with_plugin)) >= 3 else None

        wait_for(ready_after_switch, 45, "standby coordinator and three workers after cache clear")
        checks += 1

        # Idempotent replay of the original job request must return the same run.
        replay = ok_call(standby_config, ["jobs", "submit", "--request-id", "p02b-job-1"], job_spec)
        require(replay["run_id"] == first_run, (replay, first_run))
        operations = ok_call(standby_config, ["resources", "list", "operation", "--limit", "100"])
        require(len(operations["items"]) >= 8, operations)
        events = ok_call(standby_config, ["events", "list", "--limit", "100"])
        require(len(events["items"]) >= 5, events)
        checks += 2

        worker_after = ok_call(worker_paths["worker-c"], ["plugins", "list"])
        require(any(p["id"] == "org.flowra.example.normalize" for p in worker_after["items"]),
                worker_after)
        # Execute the plugin again after all local caches were cleared.
        spec2 = {
            "jobId": "p02b-job-2",
            "plugin": {"id": "org.flowra.example.normalize", "version": "0.1.0"},
            "config": {"column": "name"},
            "input": {"records": [{"id": 2, "name": "  Grace   Hopper  "}]},
        }
        submitted2 = ok_call(standby_config, ["jobs", "submit", "--request-id", "p02b-job-2"], spec2)
        second_run = submitted2["run_id"]
        def job2_done():
            response = cli(standby_config, ["runs", "status", "--run-id", second_run])
            if not response.get("ok"):
                return None
            resource = response["result"]
            return resource if resource.get("state") == "Completed" else None
        completed2 = wait_for(job2_done, 30, "plugin execution after cache clear")
        require(completed2["result"]["records"][0]["clean_name"] == "Grace   Hopper", completed2)
        checks += 2

        draft_read = ok_call(standby_config, ["resources", "get", "draft", "p02b-draft"])
        require(draft_read["resource"]["id"] == "p02b-draft", draft_read)
        plan_read = ok_call(standby_config, ["resources", "get", "plan", plan_id])
        require(plan_read["resource"]["digest"] == plan_digest, plan_read)

        run_read = ok_call(standby_config, ["resources", "get", "checkpointRun", run_id])
        require(run_read["resource"]["lastCommittedCheckpoint"] == 1, run_read)
        cp_read = ok_call(standby_config, ["resources", "get", "checkpoint", f"{run_id}@1"])
        require(cp_read["resource"]["state"] == "committed", cp_read)
        require(cp_read["resource"]["manifestDigest"] == manifest_digest, cp_read)
        snap_read = ok_call(standby_config, ["resources", "get", "snapshot", snapshot_digest])
        require(snap_read["resource"]["digest"] == snapshot_digest, snap_read)
        require(snap_read["resource"]["referenceCount"] == 1, snap_read)
        require(snap_read["resource"]["capacity"]["items"] == 3, snap_read)
        require(snap_read["resource"]["capacity"]["warning"] is False, snap_read)
        require(snap_read["resource"]["state"]["encoding"] == "flowra-state@1", snap_read)
        checks += 4

        # Unsupported newer schema must be rejected by startup, not guessed.
        run([docker, "exec", "-e", "PGPASSWORD", pg_b.name, "psql", "-U", "flowra",
             "-h", "127.0.0.1", "-d", "postgres", "-c",
             "UPDATE flowra_store_meta SET schema_version=99 WHERE id=1"],
            env=env_pg)
        broken_dir = workspace / "broken-schema"
        shutil.copytree(standby, broken_dir)
        broken_config = json.loads(standby_config.read_text())
        broken_config["management"]["address"] = f"127.0.0.1:{free_port()}"
        broken_config["management"]["discovery"] = "broken.management.json"
        broken_path = broken_dir / "coordinator.json"
        broken_path.write_text(json.dumps(broken_config))
        rejected = run([str(binary("flowra-coordinator")), "--config", str(broken_path)],
                       expected=None, timeout=15)
        require(rejected.returncode != 0, "runtime accepted a newer metadata schema")
        combined = (rejected.stdout + rejected.stderr).decode(errors="replace")
        require("newer" in combined or "unsupported" in combined.lower(), combined[-1000:])
        checks += 1

        # Secrets must not appear in configs, logs or CLI output.
        for path in workspace.rglob("*"):
            if path.is_file() and path.name not in {"vault.json", "master.key"} and "pki" not in path.parts:
                if path.suffix in {".json", ".log", ".txt"} and path.name != "admin.token":
                    text = path.read_text(errors="ignore")
                    for secret in secrets_to_hide:
                        require(secret not in text, f"secret leaked into {path}")
        checks += 1

        print(json.dumps({"ok": True, "checks": checks, "workspace": str(workspace)}))
        return 0
    finally:
        for process in processes:
            process.stop(kill=True)
        for service in services:
            service.remove()
        if os.environ.get("FLOWRA_P02B_KEEP") != "1":
            shutil.rmtree(workspace, ignore_errors=True)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:  # noqa: BLE001
        sys.stderr.write(f"P02b FAILED: {error}\n")
        raise
