#!/usr/bin/env python3
"""P07 disposable Docker network hosts, production Rust binaries and TLS services.

Run inside systemd-run -p Delegate=yes via scripts/test-delegated.sh p07.
Only the harness enters Docker network namespaces. Each Flowra node retains
its own identity, ports and cache. No shared local staging or test data path.
"""
import hashlib
import ipaddress
import json
import os
import platform
import secrets
import shutil
import subprocess
import time
import tomllib
from pathlib import Path

import test_p02b_shared_storage as cli
from test_p05_mysql_sink import BIN, ROOT, p04, with_services
from p07_scenarios import Scenarios

WORKERS = ["worker-" + c for c in "abcd"]
cli.BIN = BIN


def docker(*args, **kwargs):
    return subprocess.check_output(["docker", *args], text=True, timeout=60, **kwargs).strip()


class Topology(Scenarios):
    coordinators = ["coordinator"]

    def __init__(self):
        self.name = "flowra-p07-" + secrets.token_hex(5)
        self.containers = []
        self.hosts = {}
        self.nodes = {}
        self.configs = {}
        self.logs = {}
        self.plugins = {}

    def container(self, suffix, index, *args, **kwargs):
        name = self.name + "-" + suffix
        docker("run", "-d", "--name", name, "--network", self.name, "--ip", self.ip(index),
               *args, **kwargs)
        self.containers.append(name)
        return name

    def ip(self, index):
        return str(self.network[index])

    def close(self):
        for proc in self.nodes.values():
            if proc.poll() is None:
                proc.kill()
        for proc in self.nodes.values():
            proc.wait(timeout=15)
        if self.containers:
            docker("rm", "-f", *self.containers)
        docker("network", "rm", self.name)

    def run(self):
        docker("network", "create", self.name)
        try:
            subnet = docker("network", "inspect", self.name, "-f", "{{(index .IPAM.Config 0).Subnet}}")
            self.network = ipaddress.ip_network(subnet)
            # Distinct network stacks, even for the coordinator. A fifth host
            # keeps the same slot count per Worker for the 1 vs 4 comparison.
            for i, node in enumerate([*self.coordinators, *WORKERS], 10):
                name = self.container(node, i, "--entrypoint", "sleep", "postgres:16-alpine", "infinity")
                self.hosts[node] = (self.ip(i), docker("inspect", name, "-f", "{{.State.Pid}}"))
            with_services(self.exercise, expose_test_sql=True, topology=self)
        finally:
            self.close()

    def storage(self, root, pki, password, access, secret, bucket):
        self.root = root
        for node, index, cert, key, uid in [
            ("postgres", 20, "server.crt", "server.key", 70),
            ("rustfs", 21, "rustfs_cert.pem", "rustfs_key.pem", 10001),
        ]:
            p04.security(["pki-issue", str(pki), "--node", node, "--role", "worker",
                          "--dns", node + ".internal", "--ip", self.ip(index), "--validity-days", "2"])
            tls = root / node
            tls.mkdir()
            for op, ext, file in [("x509", "der", cert), ("pkey", "key", key)]:
                p04.run(["openssl", op, "-inform", "DER", "-in", str(pki / f"nodes/{node}.{ext}"),
                         "-out", str(tls / file)])
                os.chown(tls / file, uid, uid)
                os.chmod(tls / file, 0o600)
        pg = self.container("pg", 20, "-v", f"{root}/postgres:/tls:ro", "-e", "POSTGRES_USER=flowra",
                            "-e", "POSTGRES_DB=postgres", "-e", "POSTGRES_PASSWORD",
                            "postgres:16-alpine", "-c", "ssl=on", "-c", "ssl_cert_file=/tls/server.crt",
                            "-c", "ssl_key_file=/tls/server.key", env=dict(os.environ, POSTGRES_PASSWORD=password))
        s3 = self.container("s3", 21, "-v", f"{root}/rustfs:/tls:ro", "-e", "RUSTFS_TLS_PATH=/tls",
                            "-e", "RUSTFS_CONSOLE_ENABLE=false", "-e", "RUSTFS_ACCESS_KEY",
                            "-e", "RUSTFS_SECRET_KEY", "rustfs/rustfs:latest",
                            env=dict(os.environ, RUSTFS_ACCESS_KEY=access, RUSTFS_SECRET_KEY=secret))

        def ready():
            for name in (pg, s3):
                if docker("inspect", name, "-f", "{{.State.Running}}") != "true":
                    raise RuntimeError(f"{name} failed to start")
            result = subprocess.run(["curl", "--noproxy", "*", "--max-time", "4", "--cacert",
                                     str(root / "tls/ca.pem"), "-s", "-o", "/dev/null", "-w", "%{http_code}",
                                     "--aws-sigv4", "aws:amz:us-east-1:s3", "--config", "-", "-X", "PUT",
                                     f"https://{self.ip(21)}:9000/{bucket}"], capture_output=True,
                                    input=f'user = "{access}:{secret}"\n', text=True)
            return result.stdout.startswith("2")

        p04.wait_until(ready, 40, "TLS RustFS")
        print("TLS object store ready")
        return p04.Docker(pg), 5432, 9000

    def connect(self, profiles, source, target, tls):
        for index, service in [(22, source), (23, target)]:
            docker("network", "connect", "--ip", self.ip(index), self.name, service.name)
        for name, profile in profiles.items():
            profile["mode"] = "production"
            profile["mysql"].update(host=self.ip(22 if name == "source" else 23), port=3306)
            profile["state"].update(host=self.ip(20), ssl_mode="verify_full", ca_cert=str(tls / "ca.pem"))
            profile["objects"].update(endpoint=f"https://{self.ip(21)}:9000", allow_insecure_http=False,
                                      extra_ca_cert=str(tls / "ca.pem"))

    def configure(self):
        root = self.root
        profile = json.loads((root / "profiles.json").read_text())["profiles"]["source"]
        state = dict(profile["state"], user="flowra", ca_cert="tls/ca.pem")
        del state["user_secret"], state["migrate"]
        objects = dict(profile["objects"], backend="s3", extra_ca_cert="tls/ca.pem")
        storage = dict(metadata=state, objects=objects, vault="vault.json",
                       vault_key_file="vault.key", migrate=True)
        p04.security(["vault-set", str(root / "vault.json"), "--key-file", str(root / "vault.key"),
                      "--name", "admin-token"], stdin=(secrets.token_hex(32) + "\n").encode())
        pki = root / "nodes"
        p04.security(["pki-init", str(pki), "--name", "P07 temporary CA", "--validity-days", "2"])
        peers = {}
        for name, (ip, _) in self.hosts.items():
            role = "coordinator" if name in self.coordinators else "worker"
            for node in ([name] if role == "coordinator" else [name, name.replace("worker", "data")]):
                p04.security(["pki-issue", str(pki), "--node", node, "--role", role, "--dns",
                              node + ".internal", "--ip", ip, "--validity-days", "2"])
                if node != name:
                    peers[node] = dict(address=f"{ip}:18500", serverName=node + ".internal",
                                       trust=f"nodes/nodes/{node}.trust.pem")

        def cert(node):
            return dict(ca="nodes/ca-bundle.pem", certificate=f"nodes/nodes/{node}.der",
                        key=f"nodes/nodes/{node}.key")

        for name, (ip, _) in self.hosts.items():
            role = "coordinator" if name in self.coordinators else "worker"
            management = dict(address=f"{ip}:18501", store=name + ".sqlite", discovery=name + ".discovery",
                              checkpointDir=name + "-cp", vault="vault.json", vaultKeyFile="vault.key",
                              identities={"admin": {"role": "admin", "tokenSecret": "admin-token"}},
                              tls=dict(cert(name), serverName=name + ".internal"), syncTickMs=30)
            control = dict(cert(name), address=self.hosts["coordinator"][0] + ":18502",
                           revocations="nodes/pki.json", plugins=name + "-plugins")
            if role == "coordinator":
                control["address"] = f"{ip}:18502"
                control.update(production=True, workers={n: f"nodes/nodes/{n}.trust.pem" for n in WORKERS},
                               job_store="jobs.sqlite")
            else:
                data = name.replace("worker", "data")
                transfer = dict(cert(data), node=data, revocations="nodes/pki.json", peers=peers,
                                cacheBytes=67108864, inFlightBytes=16777216, timeoutMs=2000)
                (root / (data + ".json")).write_text(json.dumps(transfer))
                control.update(server_id="coordinator", server_name="coordinator.internal", production=True,
                               native_policy="policy.json", transfer=data + ".json",
                               resources=dict(slots=1, capabilities=["plugin"], pool="default",
                                              labels={"zone": name[-1]}, cpuMillis=2000, memoryMiB=1024))
            config = dict(role=role, node_id=name, mode="production", management=management, control=control,
                          storage=dict(storage, cache_dir=name + "-cache"))
            self.configs[name] = root / (name + ".json")
            self.configs[name].write_text(json.dumps(config))
        self.config = self.configs["coordinator"]

    def start(self, node, *, wait=True, binaries=BIN):
        binary = "flowra-coordinator" if node in self.coordinators else "flowra-worker"
        ip, pid = self.hosts[node]
        log = self.root / (node + ".log")
        self.logs[node] = log
        with log.open("ab") as output:
            proc = subprocess.Popen(["nsenter", "-t", pid, "-n", str(binaries / binary), "--config",
                                     str(self.configs[node])], env=self.env, cwd=self.root,
                                    stdout=output, stderr=subprocess.STDOUT)
        self.nodes[node] = proc
        if not wait:
            return
        for _ in range(300):
            if proc.poll() is not None:
                raise RuntimeError(node + ": " + log.read_text()[-1000:])
            try:
                with cli.socket.create_connection((ip, 18501), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.1)
        raise TimeoutError(node)

    def exercise(self, env, sql):
        self.env = env
        self.sql = sql
        self.configure()
        self.start("coordinator")
        grants = []
        device = os.stat(self.root).st_dev
        if not Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}").exists():
            raise RuntimeError("TMPDIR must be on a block device for production Worker io.max")
        disk = dict(major=os.major(device), minor=os.minor(device), bytesPerSecond=134217728)
        for side in ("source", "sink"):
            package = self.root / side
            shutil.copytree(ROOT / f"connectors/mysql-{side}-rust", package)
            binary = BIN / ("flowra-mysql-" + side)
            digest = hashlib.sha256(binary.read_bytes()).hexdigest()
            shutil.copy2(binary, package / "plugin.bin")
            manifest = tomllib.loads((package / "plugin.toml").read_text())["plugin"]
            self.plugins[side] = {k: manifest[k] for k in ("id", "version")}
            grants.append(dict(artifact=dict(self.plugins[side], digest=digest), disk=disk,
                               permission=f"rust-{side}-v1", platform="linux-" + platform.machine()))
            cli.ok_invoke(self.config, "plugins.install", {"path": str(package)})
        # Ephemeral publisher, separate from the Worker trust decision.
        policy = self.root / "policy.json"
        policy.write_text(json.dumps(dict(format="flowra.native.v1", grants=grants,
            dependencyLockSha256=hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest())))
        key = self.root / "publisher.key"
        try:
            subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", key], check=True)
            public = subprocess.check_output(["openssl", "pkey", "-in", key, "-pubout", "-outform", "DER"])
            subprocess.run(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", key, "-in", policy,
                            "-out", self.root / "policy.json.sig"], check=True)
            assert len(public) == 44 and public[:12].hex() == "302a300506032b6570032100"
            (self.root / "policy.json.trust").write_bytes(public[12:] + hashlib.sha256(policy.read_bytes()).digest())
        finally:
            key.unlink(missing_ok=True)
        for node in WORKERS:
            self.start(node)
        cli.wait_for(lambda: len(cli.ok_call(self.config, ["resources", "list", "node"])["items"]) >= 4,
                     30, "four Workers")
        print(len(self.hosts), "Docker network hosts ready")
        self.verify()


if __name__ == "__main__":
    Topology().run()
