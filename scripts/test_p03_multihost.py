#!/usr/bin/env python3
"""P03 isolated multi-host security verification.

Creates three Linux network namespaces connected by a bridge (coordinator,
worker-a, worker-b), each with its own non-loopback IPv4 address. All Flowra
processes run as real binaries inside those hosts; no database or external
service is required. Linux network namespaces require root (or CAP_NET_ADMIN).

The script covers production address/mode validation, control-plane mTLS,
management API TLS + encrypted-vault identity rotation, Studio HTTPS, bounded
worker-to-worker data transfer, certificate rotation/revocation and
credential non-disclosure. It is a local/CI integration fixture, not the
cross-machine production acceptance of P12.
"""

from __future__ import annotations

import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
import os
import secrets
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN_DIR = Path(os.environ.get("FLOWRA_BIN_DIR", ROOT / "target/debug")).resolve()
FLOWRA = BIN_DIR / "flowra"
COORDINATOR = BIN_DIR / "flowra-coordinator"
WORKER = BIN_DIR / "flowra-worker"
STUDIO = BIN_DIR / "flowra-studio"

COORD_IP = "10.203.0.10"
WORKER_A_IP = "10.203.0.11"
WORKER_B_IP = "10.203.0.12"
BRIDGE_IP = "10.203.0.1"
CONTROL_PORT = 9751
MANAGEMENT_PORT = 9761
WORKER_A_MANAGEMENT_PORT = 9762
WORKER_B_MANAGEMENT_PORT = 9763
STUDIO_PORT = 9752
NS = {"coordinator": "p03co", "worker-a": "p03wa", "worker-b": "p03wb"}
IPS = {"coordinator": COORD_IP, "worker-a": WORKER_A_IP, "worker-b": WORKER_B_IP}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def run(
    command: list[str],
    *,
    input_data: bytes | None = None,
    timeout: float = 30,
    check: bool = True,
) -> subprocess.CompletedProcess[bytes]:
    result = subprocess.run(
        command,
        input=input_data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        check=False,
    )
    if check and result.returncode != 0:
        raise AssertionError(
            f"command failed ({result.returncode}): {command}\n"
            f"stdout={result.stdout.decode(errors='replace')}\n"
            f"stderr={result.stderr.decode(errors='replace')}"
        )
    return result


def cleanup_network() -> None:
    for name in NS.values():
        run(["ip", "netns", "del", name], check=False)
    if shutil.which("iptables"):
        run(
            ["iptables", "-D", "FORWARD", "-i", "p03br", "-o", "p03br", "-j", "ACCEPT"],
            check=False,
        )
    run(["ip", "link", "del", "p03br"], check=False)


def setup_network() -> None:
    cleanup_network()
    require(shutil.which("iptables") is not None, "iptables is required to isolate the test bridge")
    # Host firewalls (Docker on the local WSL host, ufw/iptables on CI) often
    # have a default FORWARD DROP policy. Bridge-netfiltered same-subnet
    # traffic traverses FORWARD with the bridge as in/out interface, so allow
    # only this fixture's own bridge.
    run(["iptables", "-I", "FORWARD", "1", "-i", "p03br", "-o", "p03br", "-j", "ACCEPT"])
    run(["ip", "link", "add", "p03br", "type", "bridge"])
    run(["ip", "addr", "add", f"{BRIDGE_IP}/24", "dev", "p03br"])
    run(["ip", "link", "set", "p03br", "up"])
    for index, (host, name) in enumerate(NS.items()):
        ip = IPS[host]
        host_if = f"p03p{index}"
        bridge_if = f"p03v{index}"
        run(["ip", "netns", "add", name])
        run(["ip", "link", "add", bridge_if, "type", "veth", "peer", "name", host_if])
        run(["ip", "link", "set", host_if, "netns", name])
        run(["ip", "link", "set", bridge_if, "master", "p03br"])
        run(["ip", "link", "set", bridge_if, "up"])
        run(["ip", "-n", name, "addr", "add", f"{ip}/24", "dev", host_if])
        run(["ip", "-n", name, "link", "set", host_if, "up"])
        run(["ip", "-n", name, "link", "set", "lo", "up"])
    time.sleep(0.3)
    for host, name in NS.items():
        run(["ip", "netns", "exec", name, "ping", "-c", "1", "-W", "2", BRIDGE_IP])
    run(["ip", "netns", "exec", NS["worker-a"], "ping", "-c", "1", "-W", "2", COORD_IP])
    run(["ip", "netns", "exec", NS["worker-a"], "ping", "-c", "1", "-W", "2", WORKER_B_IP])


class ManagedProcess:
    def __init__(self, label: str, command: list[str], *, console: bool = True):
        self.label = label
        self.console = console
        self.lines: list[str] = []
        self.lock = threading.Lock()
        self.proc = subprocess.Popen(
            command,
            stdin=subprocess.PIPE if console else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        self.readers = [
            threading.Thread(target=self._drain, args=(self.proc.stdout,), daemon=True),
            threading.Thread(target=self._drain, args=(self.proc.stderr,), daemon=True),
        ]
        for reader in self.readers:
            reader.start()

    def _drain(self, stream) -> None:
        if stream is None:
            return
        for line in stream:
            with self.lock:
                self.lines.append(line.rstrip("\n"))

    def events(self) -> list[dict]:
        with self.lock:
            lines = list(self.lines)
        output = []
        for line in lines:
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict) and "event" in value:
                output.append(value)
        return output

    def wait_event(self, event: str, timeout: float = 12) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for value in self.events():
                if value.get("event") == event:
                    return value
            if self.proc.poll() is not None:
                break
            time.sleep(0.03)
        raise AssertionError(
            f"{self.label}: event {event!r} not observed; "
            f"rc={self.proc.poll()} lines={self.lines}"
        )

    def stop(self) -> None:
        if self.proc.poll() is None:
            if self.console and self.proc.stdin:
                try:
                    self.proc.stdin.write("shutdown\n")
                    self.proc.stdin.flush()
                except (BrokenPipeError, OSError):
                    pass
            else:
                self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


def start_in(host: str, label: str, binary: Path, args: list[str]) -> ManagedProcess:
    command = ["ip", "netns", "exec", NS[host], str(binary), *args]
    process = ManagedProcess(label, command)
    process.wait_event("started" if binary != STUDIO else "studio_started")
    return process


def run_cli(
    args: list[str],
    *,
    config: Path | None = None,
    identity: str | None = None,
    stdin: dict | None = None,
    expected_code: int | None = 0,
) -> tuple[int, dict, str]:
    command = [str(FLOWRA)]
    if config is not None:
        command += ["--config", str(config)]
    if identity is not None:
        command += ["--identity", identity]
    command += args
    result = run(
        command,
        input_data=json.dumps(stdin).encode() if stdin is not None else None,
        check=False,
    )
    stdout = result.stdout.decode().strip()
    stderr = result.stderr.decode()
    try:
        value = json.loads(stdout)
    except json.JSONDecodeError as error:
        raise AssertionError(
            f"CLI output is not JSON: {command}\nstdout={stdout!r}\nstderr={stderr!r}"
        ) from error
    if expected_code is not None and result.returncode != expected_code:
        raise AssertionError(
            f"CLI exit {result.returncode}, expected {expected_code}: {command}\n"
            f"stdout={stdout}\nstderr={stderr}"
        )
    return result.returncode, value, stdout + stderr


def security_cli(
    args: list[str],
    *,
    stdin: bytes | None = None,
) -> dict:
    result = run([str(FLOWRA), "security", *args], input_data=stdin)
    return json.loads(result.stdout.decode())


def cli_json(
    config: Path,
    args: list[str],
    *,
    identity: str | None = None,
    stdin: dict | None = None,
) -> dict:
    return run_cli(args, config=config, identity=identity, stdin=stdin)[1]


def wait_until(predicate, timeout: float = 12, label: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {label}; last={last}")


def workers_online(coord_config: Path, expected: set[str]) -> bool:
    value = cli_json(coord_config, ["resources", "list", "node", "--json"])
    if not value.get("ok"):
        return False
    names = {item.get("id") for item in value["result"]["items"]}
    return names == expected


def copy_atomic(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.tmp-{os.getpid()}-{secrets.token_hex(4)}")
    shutil.copyfile(source, temporary)
    os.chmod(temporary, 0o600 if target.suffix == ".key" else 0o644)
    os.replace(temporary, target)


def expect_worker_control_error(config: Path, expected: str, timeout: float = 8) -> dict:
    process = ManagedProcess(
        f"probe-{config.stem}",
        [str(WORKER), "--config", str(config), "--console"],
    )
    try:
        process.wait_event("started")
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if process.proc.stdin:
                process.proc.stdin.write("health\n")
                process.proc.stdin.flush()
            time.sleep(0.1)
            health = [event for event in process.events() if event.get("event") == "health"]
            if health:
                last = health[-1]
                if last.get("last_control_error") == expected and last.get("registered") is False:
                    return last
        raise AssertionError(
            f"{config.stem}: expected {expected}, last health={last}, lines={process.lines}"
        )
    finally:
        process.stop()


def raw_management_call(
    coordinator_config: Path,
    token: str,
    request_id: str,
    *,
    ca: Path | None = None,
    server_name: str = "coordinator.internal",
    invoke: dict | None = None,
    before_send=None,
) -> dict:
    config = json.loads(coordinator_config.read_text())
    if ca is None:
        ca = coordinator_config.parent / config["management"]["tls"]["ca"]
    address = config["management"]["address"]
    host, port = address.rsplit(":", 1)
    context = ssl.create_default_context(cafile=str(ca))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    envelope = {
        "apiVersion": "v1",
        "requestId": request_id,
        "token": token,
        "kind": "capabilities" if invoke is None else "invoke",
        "params": invoke or {},
    }
    with socket.create_connection((host, int(port)), timeout=5) as tcp:
        with context.wrap_socket(tcp, server_hostname=server_name) as tls:
            if before_send:
                before_send()
            tls.sendall((json.dumps(envelope) + "\n").encode())
            chunks = []
            while True:
                chunk = tls.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
    return json.loads(b"".join(chunks))


def https_get(url: str, ca: Path, client=None) -> tuple[int, bytes]:
    import urllib.error
    import urllib.request

    context = ssl.create_default_context(cafile=str(ca))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    if client:
        context.load_cert_chain(*client)
    try:
        with urllib.request.urlopen(url, context=context, timeout=10) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def main() -> None:
    if os.geteuid() != 0:
        raise SystemExit("run as root (network namespaces require CAP_NET_ADMIN)")
    for binary in [FLOWRA, COORDINATOR, WORKER, STUDIO]:
        require(binary.is_file(), f"missing binary {binary}; build the workspace first")
    if shutil.which("ip") is None:
        raise SystemExit("iproute2 is required")

    key_path = None
    processes: list[ManagedProcess] = []
    workspace = Path(tempfile.mkdtemp(prefix="flowra-p03-"))
    checks = 0
    try:
        setup_network()
        pki = workspace / "pki"
        security_cli(["pki-init", str(pki), "--name", "Flowra P03 CA", "--validity-days", "2"])
        security_cli(
            [
                "pki-issue",
                str(pki),
                "--node",
                "coordinator",
                "--role",
                "coordinator",
                "--dns",
                "coordinator.internal",
                "--ip",
                COORD_IP,
                "--validity-days",
                "2",
            ]
        )
        for worker, ip, zone in [("worker-a", WORKER_A_IP, "east"), ("worker-b", WORKER_B_IP, "west")]:
            security_cli(
                [
                    "pki-issue",
                    str(pki),
                    "--node",
                    worker,
                    "--role",
                    "worker",
                    "--dns",
                    f"{worker}.internal",
                    "--dns",
                    "exchange.flowra.invalid",
                    "--ip",
                    ip,
                    "--validity-days",
                    "2",
                ]
            )
        checks += 3

        dirs = {name: workspace / name for name in ["coordinator", "worker-a", "worker-b"]}
        for directory in dirs.values():
            (directory / "tls").mkdir(parents=True)
            (directory / "nodes").mkdir(parents=True)

        master_key = dirs["coordinator"] / "master.key"
        security_cli(["vault-keygen", str(master_key)])
        key_path = master_key
        require(oct(master_key.stat().st_mode)[-3:] == "600", "vault key permissions are not 0600")
        vault = dirs["coordinator"] / "vault.json"
        security_cli(["vault-init", str(vault), "--key-file", str(master_key)])
        admin_token = "p03-admin-" + secrets.token_hex(16)
        viewer_token = "p03-viewer-" + secrets.token_hex(16)
        service_token = secrets.token_hex(32)
        for name, value in [
            ("automation-token", service_token),
            ("management-admin-token", admin_token),
            ("management-viewer-token", viewer_token),
        ]:
            result = security_cli(
                [
                    "vault-set",
                    str(vault),
                    "--key-file",
                    str(master_key),
                    "--name",
                    name,
                ],
                stdin=(value + "\n").encode(),
            )
            require(result["ok"] is True, "vault-set failed")
            require(value not in json.dumps(result), "secret value leaked in CLI output")
        for private in [pki / "ca.key", pki / "nodes/coordinator.key", pki / "nodes/worker-a.key"]:
            require(
                oct(private.stat().st_mode)[-3:] == "600",
                f"private key permissions are not 0600: {private}",
            )
        # Private keys can also be sealed in the encrypted vault and exported
        # only to a new 0600 output file during controlled node provisioning.
        pem_key = workspace / "coordinator-key.pem"
        run(
            [
                "openssl",
                "pkey",
                "-inform",
                "DER",
                "-in",
                str(pki / "nodes/coordinator.key"),
                "-out",
                str(pem_key),
            ]
        )
        key_bytes = pem_key.read_bytes()
        sealed = security_cli(
            [
                "vault-set",
                str(vault),
                "--key-file",
                str(master_key),
                "--name",
                "coordinator-tls-key",
                "--raw",
            ],
            stdin=key_bytes,
        )
        require("PRIVATE KEY" not in json.dumps(sealed), "private key leaked in vault output")
        require("PRIVATE KEY" not in vault.read_text(), "private key leaked in vault ciphertext")
        exported = workspace / "coordinator-key-exported.pem"
        security_cli(
            [
                "vault-export",
                str(vault),
                "--key-file",
                str(master_key),
                "--name",
                "coordinator-tls-key",
                "--output",
                str(exported),
            ]
        )
        require(exported.read_bytes() == key_bytes, "vault export changed private key bytes")
        require(oct(exported.stat().st_mode)[-3:] == "600", "exported key permissions are not 0600")
        overwrite = run(
            [
                str(FLOWRA),
                "security",
                "vault-export",
                str(vault),
                "--key-file",
                str(master_key),
                "--name",
                "coordinator-tls-key",
                "--output",
                str(exported),
            ],
            check=False,
        )
        require(overwrite.returncode != 0, "vault-export overwrote an existing secret file")
        checks += 4

        def distribute() -> None:
            ca_bundle = pki / "ca-bundle.pem"
            revocations = pki / "pki.json"
            for host, directory in dirs.items():
                copy_atomic(ca_bundle, directory / "tls/ca-bundle.pem")
                copy_atomic(revocations, directory / "pki.json")
            # Coordinator holds its own key and trust bundles for peers only.
            for name in ["coordinator.der", "coordinator.key"]:
                copy_atomic(pki / "nodes" / name, dirs["coordinator"] / "nodes" / name)
            for peer in ["worker-a", "worker-b"]:
                copy_atomic(
                    pki / "nodes" / f"{peer}.trust.pem",
                    dirs["coordinator"] / "nodes" / f"{peer}.trust.pem",
                )
            for worker in ["worker-a", "worker-b"]:
                for name in [f"{worker}.der", f"{worker}.key"]:
                    copy_atomic(pki / "nodes" / name, dirs[worker] / "nodes" / name)
                peer = "worker-b" if worker == "worker-a" else "worker-a"
                copy_atomic(
                    pki / "nodes" / f"{peer}.trust.pem",
                    dirs[worker] / "nodes" / f"{peer}.trust.pem",
                )
                copy_atomic(vault, dirs[worker] / "vault.json")
                copy_atomic(master_key, dirs[worker] / "master.key")

        distribute()

        def management_settings(host: str, port: int, name: str) -> dict:
            return {
                "address": f"{IPS[host]}:{port}",
                "store": "management.sqlite",
                "checkpointDir": "checkpoints",
                "confirmationTtlMs": 60000,
                "tls": {
                    "ca": "tls/ca-bundle.pem",
                    "certificate": f"nodes/{name}.der",
                    "key": f"nodes/{name}.key",
                    "serverName": f"{name}.internal",
                },
                "vault": "vault.json",
                "vaultKeyFile": "master.key",
                "identities": {
                    "monitor": {"role": "viewer", "tokenSecret": "automation-token"},
                    "admin": {"role": "admin", "tokenSecret": "management-admin-token"},
                    "viewer": {"role": "viewer", "tokenSecret": "management-viewer-token"},
                },
            }

        coordinator_config = {
            "role": "coordinator",
            "node_id": "coordinator",
            "mode": "production",
            "max_pending": 16,
            "control": {
                "address": f"{COORD_IP}:{CONTROL_PORT}",
                "ca": "tls/ca-bundle.pem",
                "certificate": "nodes/coordinator.der",
                "key": "nodes/coordinator.key",
                "revocations": "pki.json",
                "workers": {
                    "worker-a": "nodes/worker-a.trust.pem",
                    "worker-b": "nodes/worker-b.trust.pem",
                },
                "job_store": "jobs.sqlite",
            },
            "management": management_settings("coordinator", MANAGEMENT_PORT, "coordinator"),
        }
        worker_configs = {}
        for worker, ip, port, peer, peer_ip, zone in [
            ("worker-a", WORKER_A_IP, WORKER_A_MANAGEMENT_PORT, "worker-b", WORKER_B_IP, "east"),
            ("worker-b", WORKER_B_IP, WORKER_B_MANAGEMENT_PORT, "worker-a", WORKER_A_IP, "west"),
        ]:
            worker_configs[worker] = {
                "role": "worker",
                "node_id": worker,
                "mode": "production",
                "control": {
                    "address": f"{COORD_IP}:{CONTROL_PORT}",
                    "ca": "tls/ca-bundle.pem",
                    "certificate": f"nodes/{worker}.der",
                    "key": f"nodes/{worker}.key",
                    "revocations": "pki.json",
                    "server_name": "coordinator.internal",
                    "server_id": "coordinator",
                    "resources": {
                        "slots": 2,
                        "capabilities": ["probe", "exchange"],
                        "pool": "default",
                        "labels": {"zone": zone},
                        "cpuMillis": 2000,
                        "memoryMiB": 1024,
                    },
                    "exchange": {
                        "peers": {peer: f"nodes/{peer}.trust.pem"},
                        "listen": f"{ip}:0",
                        "peer_addresses": {peer: f"{peer_ip}:1"},
                        "batch_records": 128,
                        "consume_delay_ms": 0,
                    },
                },
                "management": management_settings(worker, port, worker),
            }

        coord_dir = dirs["coordinator"]
        coord_config = coord_dir / "coordinator.json"
        coord_config.write_text(json.dumps(coordinator_config, indent=2))
        worker_paths = {}
        for worker, config in worker_configs.items():
            path = dirs[worker] / f"{worker}.json"
            path.write_text(json.dumps(config, indent=2))
            worker_paths[worker] = path

        # Disclosed policy checks before starting listeners.
        bad_mode = json.loads(json.dumps(coordinator_config))
        bad_mode["mode"] = "development"
        (coord_dir / "bad-mode.json").write_text(json.dumps(bad_mode))
        code, value, text = run_cli(
            ["config", "validate", "--json"],
            config=coord_dir / "bad-mode.json",
            expected_code=2,
        )
        require(not value["ok"] and "invalid_config" in value["error"]["code"], f"bad mode: {value}")
        bad_tls = json.loads(json.dumps(coordinator_config))
        del bad_tls["management"]["tls"]
        (coord_dir / "bad-tls.json").write_text(json.dumps(bad_tls))
        _, value, _ = run_cli(
            ["config", "validate", "--json"],
            config=coord_dir / "bad-tls.json",
            expected_code=2,
        )
        require(not value["ok"], f"missing management TLS accepted: {value}")
        bad_address = json.loads(json.dumps(coordinator_config))
        bad_address["control"]["address"] = f"127.0.0.1:{CONTROL_PORT}"
        (coord_dir / "bad-address.json").write_text(json.dumps(bad_address))
        bad_start = run(
            [str(COORDINATOR), "--config", str(coord_dir / "bad-address.json")],
            check=False,
            timeout=8,
        )
        require(bad_start.returncode != 0, "production coordinator accepted loopback control")
        rejected_studio = run(
            [
                str(STUDIO),
                "--config",
                str(coord_config),
                "--listen",
                f"{COORD_IP}:{STUDIO_PORT}",
            ],
            check=False,
        )
        require(rejected_studio.returncode != 0, "Studio accepted non-loopback plaintext")
        rejected_dev = run(
            [
                str(STUDIO),
                "--development",
                "--config",
                str(coord_config),
                "--listen",
                f"{COORD_IP}:{STUDIO_PORT}",
            ],
            check=False,
        )
        require(rejected_dev.returncode != 0, "Studio dev mode accepted non-loopback bind")
        checks += 3

        bad_worker = json.loads(json.dumps(worker_configs["worker-a"]))
        del bad_worker["control"]["revocations"]
        (dirs["worker-a"] / "bad-no-revocations.json").write_text(json.dumps(bad_worker))
        missing_revocation = run(
            [str(WORKER), "--config", str(dirs["worker-a"] / "bad-no-revocations.json"), "--console"],
            input_data=b"shutdown\n",
            check=False,
        )
        require(missing_revocation.returncode != 0, "production worker accepted missing revocation state")
        checks += 1

        coordinator = start_in(
            "coordinator",
            "coordinator",
            COORDINATOR,
            ["--config", str(coord_config), "--console"],
        )
        processes.append(coordinator)
        require(coordinator.wait_event("started")["control_address"] == f"{COORD_IP}:{CONTROL_PORT}",
                "coordinator did not bind its non-loopback address")
        worker_a = start_in(
            "worker-a",
            "worker-a",
            WORKER,
            ["--config", str(worker_paths["worker-a"]), "--console"],
        )
        worker_b = start_in(
            "worker-b",
            "worker-b",
            WORKER,
            ["--config", str(worker_paths["worker-b"]), "--console"],
        )
        processes += [worker_a, worker_b]
        if os.environ.get("FLOWRA_P03_DEBUG") == "1":
            time.sleep(1)
            print(
                "DEBUG coordinator nodes:",
                cli_json(coord_config, ["resources", "list", "node", "--json"]),
                file=sys.stderr,
            )
            for worker in ["worker-a", "worker-b"]:
                print(
                    f"DEBUG {worker} health:",
                    cli_json(worker_paths[worker], ["invoke", "process.health", "--json"]),
                    file=sys.stderr,
                )
        wait_until(lambda: workers_online(coord_config, {"worker-a", "worker-b"}), label="both workers online")
        checks += 1

        status = cli_json(coord_config, ["resources", "get", "security", "coordinator", "--json"])
        security = status["result"]["resource"]
        require(security["deploymentMode"] == "production", f"security status: {security}")
        require(security["controlMutualTls"] is True and security["managementTls"] is True, "TLS flags")
        require(security["vaultConfigured"] is True and security["secretBackedIdentities"] == 3, "vault flags")
        viewer_status = cli_json(
            coord_config,
            ["invoke", "security.status", "--json"],
            identity="viewer",
        )
        require(viewer_status["ok"] is True, f"viewer security.status failed: {viewer_status}")
        denied = run_cli(
            ["invoke", "process.shutdown", "--json"],
            config=coord_config,
            identity="viewer",
            expected_code=3,
        )[1]
        require(not denied["ok"], "viewer shutdown allowed")
        checks += 2

        # Management TLS identity/trust/CDN mistakes fail closed.
        ca_path = coord_dir / "tls/ca-bundle.pem"
        response = raw_management_call(coord_config, admin_token, "p03-cap")
        require(response["ok"] is True, f"HTTPS management call failed: {response}")
        wrong_name_failed = False
        try:
            raw_management_call(coord_config, admin_token, "p03-wrong-name", ca=ca_path, server_name="wrong.internal")
        except ssl.SSLError:
            wrong_name_failed = True
        require(wrong_name_failed, "wrong TLS server name was accepted")
        plain = socket.create_connection((COORD_IP, CONTROL_PORT), timeout=5)
        try:
            plain.sendall(b'{"apiVersion":"v1","token":"nope","kind":"capabilities"}\n')
            plain.settimeout(2)
            data = plain.recv(1024)
            require(b'"ok":true' not in data and b'"ok": false' not in data, "control port spoke plaintext")
        except (OSError, socket.timeout):
            pass
        finally:
            plain.close()
        checks += 2

        # Wrong CA / server name / server identity / worker identity.
        rogue = workspace / "rogue"
        security_cli(["pki-init", str(rogue), "--name", "Rogue CA", "--validity-days", "2"])
        for label, mutate, expected_error in [
            ("wrong-ca", lambda c: c["control"].__setitem__("ca", str(rogue / "ca.der")), "tls_rejected"),
            (
                "wrong-name",
                lambda c: c["control"].__setitem__("server_name", "wrong.internal"),
                "tls_rejected",
            ),
            (
                "wrong-server-id",
                lambda c: c["control"].__setitem__("server_id", "other-coordinator"),
                "identity_mismatch",
            ),
            ("wrong-worker-id", lambda c: c.__setitem__("node_id", "worker-b"), "identity_mismatch"),
        ]:
            mutated = json.loads(json.dumps(worker_configs["worker-a"]))
            mutated.pop("management", None)
            mutated["control"].pop("exchange", None)
            mutated["control"]["resources"]["capabilities"] = ["probe"]
            mutate(mutated)
            path = dirs["worker-a"] / f"{label}.json"
            path.write_text(json.dumps(mutated))
            expect_worker_control_error(path, expected_error)
        require(
            workers_online(coord_config, {"worker-a", "worker-b"}),
            "invalid peers displaced online workers",
        )
        checks += 4

        # Encrypted vault rotation without restart: previous token is accepted
        # only during the explicit grace window, then rejected.
        new_admin_token = "p03-new-admin-" + secrets.token_hex(16)
        preview = raw_management_call(coord_config, admin_token, "p03-preview",
                                      invoke=dict(operation="process.shutdown", dryRun=True, input={}))
        confirmation = preview["result"]["confirmation"]["token"]
        rotated = security_cli(
            ["vault-rotate", str(vault), "--key-file", str(master_key), "--name", "management-admin-token"],
            stdin=(new_admin_token + "\n").encode(),
        )
        require(rotated["secret"]["previousAvailable"] is True, f"rotation metadata: {rotated}")
        require(
            raw_management_call(coord_config, admin_token, "p03-old-grace")["ok"] is True,
            "previous token not accepted during grace window",
        )
        require(
            raw_management_call(coord_config, new_admin_token, "p03-new-current")["ok"] is True,
            "new token not accepted",
        )
        delayed = raw_management_call(coord_config, admin_token, "p03-delayed", before_send=lambda:
            security_cli(["vault-finalize", str(vault), "--key-file", str(master_key), "--name", "management-admin-token"]))
        require(delayed["error"]["code"] == "unauthorized", "stale open connection remained authorized")
        prior = raw_management_call(coord_config, new_admin_token, "p03-reuse",
            invoke=dict(operation="process.shutdown", requestId="p03-reuse", confirm=confirmation, input={}))
        require(prior["error"]["code"] == "confirmation_invalid", "old confirmation accepted")
        checks += 2
        closed = raw_management_call(coord_config, admin_token, "p03-old-closed")
        require(closed["ok"] is False and closed["error"]["code"] == "unauthorized", f"old token: {closed}")
        require(
            raw_management_call(coord_config, new_admin_token, "p03-new-still")["ok"] is True,
            "new token rejected after finalize",
        )
        checks += 4

        # Plaintext of tokens and vault contents must not appear in configs,
        # vault ciphertext or CLI output.
        for token in [admin_token, viewer_token, new_admin_token, service_token]:
            require(token not in coord_config.read_text(), "token in coordinator config")
            require(token not in vault.read_text(), "token in vault ciphertext file")
        require(
            admin_token not in cli_json(coord_config, ["invoke", "security.status", "--json"]).__str__(),
            "token in security status output",
        )
        checks += 1

        # Separate browser certificates. Never reuse a node's private key.
        browsers, bindings = {}, []
        for identity in ("admin", "viewer"):
            name = "browser-" + identity
            security_cli(["pki-issue", str(pki), "--node", name, "--role", "worker",
                          "--dns", name + ".internal", "--validity-days", "2"])
            der = pki / f"nodes/{name}.der"
            cert, key = workspace / (name + ".pem"), workspace / (name + ".key")
            for command, src, dest in [("x509", der, cert), ("pkey", pki / f"nodes/{name}.key", key)]:
                run(["openssl", command, "-inform", "DER", "-in", str(src), "-out", str(dest)])
            browsers[identity] = (cert, key)
            bindings.append(dict(sha256=hashlib.sha256(der.read_bytes()).hexdigest(), identity=identity))
        mapping = coord_dir / "browser.json"
        mapping.write_text(json.dumps(bindings))
        studio = start_in(
            "coordinator",
            "studio",
            STUDIO,
            [
                "--config",
                str(coord_config),
                "--listen",
                f"{COORD_IP}:{STUDIO_PORT}",
                "--tls-cert",
                str(coord_dir / "nodes/coordinator.der"),
                "--tls-key",
                str(coord_dir / "nodes/coordinator.key"),
                "--tls-ca", str(ca_path), "--browser-identities", str(mapping),
            ],
        )
        processes.append(studio)
        studio_started = studio.wait_event("studio_started")
        require(studio_started["address"] == f"https://{COORD_IP}:{STUDIO_PORT}", f"studio: {studio_started}")
        url = f"https://{COORD_IP}:{STUDIO_PORT}"
        try:
            https_get(url + "/", ca_path)
        except OSError:
            pass
        else:
            raise AssertionError("Studio accepted an anonymous browser")
        code, body = https_get(url + "/", ca_path, browsers["admin"])
        require(code == 200 and b"<!doctype html>" in body.lower(), "Studio HTTPS index failed")
        code, body = https_get(url + "/api/v1/nodes", ca_path, browsers["admin"])
        nodes = json.loads(body)
        require(nodes["ok"] is True and len(nodes["result"]["items"]) == 2, f"Studio nodes: {nodes}")
        def identify(name):
            if name == "monitor":
                return cli_json(coord_config, ["capabilities", "--json"], identity=name)["result"]["caller"]
            response = https_get(url + "/api/v1/capabilities", ca_path, browsers[name])
            return json.loads(response[1])["result"]["caller"]
        with ThreadPoolExecutor(max_workers=3) as pool:
            names = ["admin", "viewer", "monitor"] * 3
            for expected, actual in zip(names, pool.map(identify, names)):
                require(actual == dict(identity=expected, role="admin" if expected == "admin" else "viewer"),
                        "Studio/CLI caller mismatch")
        _, denied = https_get(url + "/api/v1/jobs/p03-private", ca_path, browsers["viewer"])
        require(json.loads(denied)["error"]["code"] == "permission_denied", "viewer saw jobs")
        mapping.write_text(json.dumps(bindings[1:]))
        require(https_get(url + "/api/v1/nodes", ca_path, browsers["admin"])[0] == 403,
                "revoked browser retained access")
        require(identify("viewer")["identity"] == "viewer", "viewer affected by admin revocation")
        security_cli(["vault-rotate", str(vault), "--key-file", str(master_key), "--name", "automation-token"],
                     stdin=(secrets.token_hex(32) + "\n").encode())
        security_cli(["vault-finalize", str(vault), "--key-file", str(master_key), "--name", "automation-token"])
        require(raw_management_call(coord_config, service_token, "p03-service")["error"]["code"] == "unauthorized",
                "retired automation credential remained valid")
        checks += 6
        studio.stop()
        processes.remove(studio)
        checks += 3

        # Worker A -> Worker B encrypted direct exchange across namespaces.
        submitted = cli_json(
            coord_config,
            ["jobs", "submit", "--request-id", "p03-exchange-1", "--json"],
            stdin={
                "jobId": "p03-exchange",
                "units": 2,
                "capability": "exchange",
                "algorithm": {"id": "pack", "version": "1"},
            },
        )
        require(submitted["ok"] is True, f"exchange submit: {submitted}")
        run_id = submitted["result"]["run_id"]

        def run_state(desired: str) -> bool:
            value = cli_json(coord_config, ["runs", "status", "--run-id", run_id, "--json"])
            return value.get("ok") and value["result"]["state"] == desired

        wait_until(lambda: run_state("Running"), label="exchange job running")

        def exchange_metrics(worker: str) -> dict | None:
            value = cli_json(worker_paths[worker], ["resources", "list", "node", "--json"])
            items = value.get("result", {}).get("items", [])
            if not items:
                return None
            tasks = items[0].get("execution", {}).get("tasks", [])
            for task in tasks:
                if task.get("capability") == "exchange" and task.get("exchange"):
                    return task["exchange"]
            return None

        sender = wait_until(
            lambda: (m := exchange_metrics("worker-a")) and m["records"] > 0 and m,
            label="sender exchange metrics",
        )
        receiver = wait_until(
            lambda: (m := exchange_metrics("worker-b")) and m["records"] > 0 and m,
            label="receiver exchange metrics",
        )
        require(sender["direction"] == "send" and receiver["direction"] == "receive", "exchange direction")
        require(sender["peer"] == "worker-b" and receiver["peer"] == "worker-a", "exchange peer identity")
        require(sender["port"] == receiver["port"], "exchange port mismatch")
        require(sender["peakInFlightBytes"] <= 32768, "exchange window exceeded bound")
        cancelled = cli_json(
            coord_config,
            ["runs", "cancel", "--run-id", run_id, "--request-id", "p03-cancel-1", "--json"],
        )
        require(cancelled["ok"] is True, f"cancel exchange: {cancelled}")
        wait_until(lambda: run_state("Cancelled"), label="exchange cancelled")
        checks += 5

        # Certificate rotation and revocation across hosts. Revoked serials are
        # distributed via each node's explicit pki.json revocation state.
        show = security_cli(["pki-show", str(pki)])
        old_serial = show["status"]["nodes"]["worker-a"]["active"]["serial"]
        rotated_cert = security_cli(
            [
                "pki-rotate-node",
                str(pki),
                "--node",
                "worker-a",
                "--dns",
                "worker-a.internal",
                "--dns",
                "exchange.flowra.invalid",
                "--ip",
                WORKER_A_IP,
                "--validity-days",
                "2",
            ]
        )
        new_serial = rotated_cert["issued"]["serial"]
        require(new_serial != old_serial, "certificate rotation reused serial")
        worker_a.stop()
        processes.remove(worker_a)
        distribute()
        worker_a = start_in("worker-a", "worker-a", WORKER, ["--config", str(worker_paths["worker-a"]), "--console"])
        processes.append(worker_a)
        wait_until(lambda: workers_online(coord_config, {"worker-a", "worker-b"}), label="rotated worker online")

        security_cli(["pki-revoke", str(pki), "--node", "worker-a", "--serial", old_serial])
        worker_a.stop()
        processes.remove(worker_a)
        distribute()
        worker_a = start_in("worker-a", "worker-a", WORKER, ["--config", str(worker_paths["worker-a"]), "--console"])
        processes.append(worker_a)
        wait_until(lambda: workers_online(coord_config, {"worker-a", "worker-b"}), label="old revoked serial not used")

        security_cli(["pki-revoke", str(pki), "--node", "worker-a"])
        worker_a.stop()
        processes.remove(worker_a)
        distribute()
        worker_a = start_in("worker-a", "worker-a", WORKER, ["--config", str(worker_paths["worker-a"]), "--console"])
        processes.append(worker_a)

        def worker_status_update() -> dict | None:
            value = cli_json(worker_paths["worker-a"], ["invoke", "process.health", "--json"])
            if not value.get("ok"):
                return None
            return value.get("result")

        rejected = wait_until(
            lambda: (
                item := worker_status_update()
            )
            and item.get("registered") is False
            and item.get("last_control_error") in {"identity_mismatch", "tls_rejected", "certificate_revoked"}
            and item,
            label="revoked worker rejected",
        )
        require(rejected.get("registered") is False, "revoked worker registered")
        wait_until(lambda: workers_online(coord_config, {"worker-b"}), label="only worker-b online")
        for token in [admin_token, viewer_token, new_admin_token, service_token, "PRIVATE KEY"]:
            for config_file in [coord_config, *worker_paths.values()]:
                require(token not in config_file.read_text(), f"secret leaked in {config_file}")
            for process in processes:
                require(
                    all(token not in line for line in process.lines),
                    f"secret leaked in {process.label} logs",
                )
        checks += 3

        print(
            json.dumps(
                {
                    "ok": True,
                    "checks": checks,
                    "topology": "3 Linux network namespaces on a private bridge (non-loopback IPv4)",
                    "scenarios": [
                        "production mode rejects loopback/plaintext/missing TLS or revocations",
                        "control mTLS + management TLS with custom CA and server name",
                        "wrong CA, wrong server name, wrong node identity rejected",
                        "encrypted vault token rotation with grace window and revocation",
                        "Studio HTTPS proxy and viewer permission separation",
                        "encrypted vault stores and exports private keys only as 0600 files",
                        "tokens and private key material absent from configs and logs",
                        "worker-to-worker exchange across hosts",
                        "leaf certificate rotation overlap and revocation",
                    ],
                },
                ensure_ascii=False,
            )
        )
    finally:
        if os.environ.get("FLOWRA_P03_DEBUG") == "1":
            print(f"P03 workspace: {workspace}", file=sys.stderr)
            for process in processes:
                print(f"--- {process.label} ---", file=sys.stderr)
                for line in process.lines:
                    print(line, file=sys.stderr)
        for process in reversed(processes):
            try:
                process.stop()
            except Exception:
                pass
        cleanup_network()
        if key_path is not None:
            try:
                key_path.chmod(0o600)
            except OSError:
                pass
        if os.environ.get("FLOWRA_P03_KEEP") != "1":
            shutil.rmtree(workspace, ignore_errors=True)


if __name__ == "__main__":
    try:
        main()
    except AssertionError as error:
        print(f"P03 FAILED: {error}", file=sys.stderr)
        if os.environ.get("FLOWRA_P03_KEEP") != "1":
            pass
        sys.exit(1)
    except Exception as error:
        print(f"P03 ERROR: {error!r}", file=sys.stderr)
        sys.exit(1)
