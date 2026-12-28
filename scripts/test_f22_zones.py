"""F22 cross-zone Coordinator failover on disposable Docker hosts.

Three Docker bridges model two availability zones and a shared service
network.  This is host-local network isolation, not physical AZ or rack
failure.  Freeze before injection: takeover <= 30 s, reconciliation <= 120 s,
confirmed commits are not lost and pending output is completed exactly once.
"""
import ipaddress
import json
import os
import secrets
import signal
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from test_p07_cluster import BIN, ROOT, WORKERS, cli, docker, p04, with_services
from test_p09_cluster import Failover

ROWS = int(os.environ.get("FLOWRA_F22_ROWS", "12000"))
SLOW_SECONDS = int(os.environ.get("FLOWRA_F22_SLOW_SECONDS", "25"))
TAKEOVER_LIMIT = 30.0
RECONCILE_LIMIT = 120.0
TASK_WORKERS = ["worker-c", "worker-d"]
PENDING = "f22-pending"
PARTITION_COMMIT = "f22-partition-commit"
AFTER_KILL = "f22-after-kill"


class Zones(Failover):
    """1 Coordinator in AZ-A, 2 Coordinators in AZ-B, 2 Workers per zone."""

    placements = {
        "az-a": ["coordinator", "worker-a", "worker-b"],
        "az-b": ["coord-b", "coord-c", "worker-c", "worker-d"],
    }

    def __init__(self):
        super().__init__()
        self.name = "flowra-f22-" + secrets.token_hex(4)
        self.subnets = {}
        self.comment = self.name + "-az-cut"
        self.network = self.name
        self.epoch = 1
        self.leader = "coordinator"

    def ip(self, index):
        return str(self.shared_net[index])

    def service_container(self, suffix, zone, index, *args, **kwargs):
        name = self.name + "-" + suffix
        address = str(self.subnets[zone][index])
        docker("run", "-d", "--name", name, "--network", self.network,
               "--ip", address, *args, **kwargs)
        self.containers.append(name)
        return name

    def create_host(self, node, zone, index):
        name = self.name + "-" + node
        address = str(self.subnets[zone][index])
        docker("run", "-d", "--name", name, "--network", self.network,
               "--ip", address, "--entrypoint", "sleep", "postgres:16-alpine", "infinity")
        self.containers.append(name)
        pid = docker("inspect", name, "-f", "{{.State.Pid}}")
        self.hosts[node] = (address, pid)

    def close(self):
        for proc in self.nodes.values():
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:
                    pass
        for proc in self.nodes.values():
            try:
                proc.wait(timeout=15)
            except (OSError, subprocess.TimeoutExpired):
                pass
        self.partition(False)
        if self.containers:
            subprocess.run(["docker", "rm", "-f", *self.containers], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, timeout=90)
        subprocess.run(["docker", "network", "rm", self.network], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=30)

    def run(self):
        try:
            docker("network", "create", self.network)
            subnet = docker("network", "inspect", self.network, "-f",
                            "{{(index .IPAM.Config 0).Subnet}}")
            self.docker_subnet = str(ipaddress.ip_network(subnet))
            prefix = ".".join(self.docker_subnet.split(".")[:2])
            # Three logical /24 blocks on one L2 bridge. Per-netns OUTPUT
            # iptables rules cut only AZ-A <-> AZ-B; shared services stay
            # reachable from both zones.
            self.subnets = {
                "az-a": ipaddress.ip_network(prefix + ".10.0/24"),
                "az-b": ipaddress.ip_network(prefix + ".11.0/24"),
                "shared": ipaddress.ip_network(prefix + ".12.0/24"),
            }
            self.shared_net = self.subnets["shared"]
            for zone, nodes in self.placements.items():
                for index, node in enumerate(nodes, 10):
                    self.create_host(node, zone, index)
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
                          "--dns", node + ".internal", "--ip", self.ip(index),
                          "--validity-days", "2"])
            tls = root / node
            tls.mkdir()
            for op, ext, file in [("x509", "der", cert), ("pkey", "key", key)]:
                p04.run(["openssl", op, "-inform", "DER", "-in", str(pki / f"nodes/{node}.{ext}"),
                         "-out", str(tls / file)])
                os.chown(tls / file, uid, uid)
                os.chmod(tls / file, 0o600)
        pg = self.service_container(
            "pg", "shared", 20, "-v", f"{root}/postgres:/tls:ro", "-e", "POSTGRES_USER=flowra",
            "-e", "POSTGRES_DB=postgres", "-e", "POSTGRES_PASSWORD", "postgres:16-alpine",
            "-c", "ssl=on", "-c", "ssl_cert_file=/tls/server.crt",
            "-c", "ssl_key_file=/tls/server.key", env=dict(os.environ, POSTGRES_PASSWORD=password))
        s3 = self.service_container(
            "s3", "shared", 21, "-v", f"{root}/rustfs:/tls:ro", "-e", "RUSTFS_TLS_PATH=/tls",
            "-e", "RUSTFS_CONSOLE_ENABLE=false", "-e", "RUSTFS_ACCESS_KEY",
            "-e", "RUSTFS_SECRET_KEY", "rustfs/rustfs:latest",
            env=dict(os.environ, RUSTFS_ACCESS_KEY=access, RUSTFS_SECRET_KEY=secret))

        def ready():
            for name in (pg, s3):
                if docker("inspect", name, "-f", "{{.State.Running}}") != "true":
                    raise RuntimeError(f"{name} failed to start")
            result = subprocess.run(
                ["curl", "--noproxy", "*", "--max-time", "4", "--cacert",
                 str(root / "tls/ca.pem"), "-s", "-o", "/dev/null", "-w", "%{http_code}",
                 "--aws-sigv4", "aws:amz:us-east-1:s3", "--config", "-", "-X", "PUT",
                 f"https://{self.ip(21)}:9000/{bucket}"],
                capture_output=True, input=f'user = "{access}:{secret}"\n', text=True)
            return result.stdout.startswith("2")

        p04.wait_until(ready, 40, "TLS RustFS")
        print("TLS object store ready on shared network")
        return p04.Docker(pg), 5432, 9000

    def connect(self, profiles, source, target, tls):
        for index, service in [(22, source), (23, target)]:
            docker("network", "connect", "--ip", self.ip(index), self.network,
                   service.name)
            # Keep the database only on the shared network, not on the host's
            # default bridge. Flowra reaches it over the shared zone subnet.
            subprocess.run(["docker", "network", "disconnect", "bridge", service.name],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
        for name, profile in profiles.items():
            profile["mode"] = "production"
            profile["mysql"].update(host=self.ip(22 if name == "source" else 23), port=3306)
            profile["state"].update(host=self.ip(20), ssl_mode="verify_full",
                                    ca_cert=str(tls / "ca.pem"))
            profile["objects"].update(endpoint=f"https://{self.ip(21)}:9000",
                                      allow_insecure_http=False,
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
        p04.security(["pki-init", str(pki), "--name", "F22 temporary CA", "--validity-days", "2"])
        nodes = [*self.coordinators, *WORKERS]
        peers = {}
        for name in nodes:
            ip, _ = self.hosts[name]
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

        for name in nodes:
            ip, _ = self.hosts[name]
            role = "coordinator" if name in self.coordinators else "worker"
            management = dict(address=f"{ip}:18501", store=name + ".sqlite",
                              discovery=name + ".discovery", checkpointDir=name + "-cp",
                              vault="vault.json", vaultKeyFile="vault.key",
                              identities={"admin": {"role": "admin", "tokenSecret": "admin-token"}},
                              tls=dict(cert(name), serverName=name + ".internal"), syncTickMs=30)
            control = dict(cert(name), address=self.hosts["coordinator"][0] + ":18502",
                           revocations="nodes/pki.json", plugins=name + "-plugins")
            if role == "coordinator":
                control["address"] = f"{ip}:18502"
                control.update(production=True, workers={n: f"nodes/nodes/{n}.trust.pem"
                                                         for n in WORKERS},
                               job_store="jobs.sqlite")
            else:
                data = name.replace("worker", "data")
                transfer = dict(cert(data), node=data, revocations="nodes/pki.json", peers=peers,
                                cacheBytes=67108864, inFlightBytes=16777216, timeoutMs=2000)
                (root / (data + ".json")).write_text(json.dumps(transfer))
                control.update(server_id="coordinator", server_name="coordinator.internal",
                               production=True, native_policy="policy.json",
                               transfer=data + ".json",
                               resources=dict(slots=1, capabilities=["plugin"], pool="default",
                                              labels={"zone": name[-1]}, cpuMillis=2000,
                                              memoryMiB=1024))
                # AZ-B workers are the deterministic placement for the sync,
                # so a pending decision stays on the majority side.
                # Primary stays "coordinator"; alternates cover the other two.
            config = dict(role=role, node_id=name, mode="production", management=management,
                          control=control, storage=dict(storage, cache_dir=name + "-cache"))
            self.configs[name] = root / (name + ".json")
            self.configs[name].write_text(json.dumps(config))
        for worker in WORKERS:
            path = self.configs[worker]
            config = json.loads(path.read_text())
            config["control"]["alternates"] = [
                dict(address=self.hosts[node][0] + ":18502", server_name=node + ".internal",
                     server_id=node) for node in self.coordinators[1:]]
            path.write_text(json.dumps(config))
        self.config = self.configs["coordinator"]

    def listening(self, node):
        with socket.socket() as sock:
            sock.settimeout(0.15)
            return sock.connect_ex((self.hosts[node][0], 18501)) == 0

    def ready(self, workers=WORKERS):
        result = cli.ok_invoke(self.config, "process.health", {})
        health = result.get("health", result)
        assert health["leadership"]["epoch"] == self.epoch, health.get("leadership")
        return set(workers) <= set(health["workers"])

    def lease_row(self):
        raw = self.pg("SELECT revision::text || '|' || (value #>> '{}') "
                      "FROM flowra_runtime_records WHERE scope=chr(1)||'flowra.coordinator.v1' "
                      "AND key='leader'")
        revision, owner = raw.split("|", 1)
        return dict(epoch=int(revision), owner=owner)

    def assert_lease(self):
        row = self.lease_row()
        assert row == dict(epoch=self.epoch, owner=self.leader), row
        return row

    def only_leader_listening(self):
        active = [n for n in self.coordinators
                  if self.nodes.get(n) is not None and self.nodes[n].poll() is None
                  and self.listening(n)]
        assert active == [self.leader], (active, self.leader)

    def probe(self, node, target_ip, port, timeout=1.5):
        pid = self.hosts[node][1]
        code = ("import socket,sys; s=socket.socket(); s.settimeout(%s); "
                "sys.exit(0 if s.connect_ex((sys.argv[1],int(sys.argv[2])))==0 else 1)"
                % timeout)
        result = subprocess.run(
            ["nsenter", "-t", pid, "-n", "python3", "-c", code, target_ip, str(port)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=6)
        return result.returncode == 0

    def partition(self, on):
        if not self.subnets:
            return
        # Single-bridge topology: each node's own network namespace carries
        # the OUTPUT rule that drops packets toward the other AZ /24.
        for zone, nodes in self.placements.items():
            target = str(self.subnets["az-b" if zone == "az-a" else "az-a"])
            for node in nodes:
                pid = self.hosts[node][1]
                rule = ["-d", target, "-m", "comment", "--comment", self.comment,
                        "-j", "DROP"]
                if on:
                    command = ["-I", "OUTPUT", "1", *rule]
                else:
                    command = ["-D", "OUTPUT", *rule]
                result = subprocess.run(
                    ["nsenter", "-t", pid, "-n", "iptables", "-w", *command],
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=15)
                if on and result.returncode != 0:
                    # A missing node namespace during failure cleanup is fine.
                    if not self._container_exists(node):
                        continue
                    raise RuntimeError("cannot install AZ partition on " + node + ": "
                                       + result.stderr.decode(errors="replace"))

    def _container_exists(self, node):
        result = subprocess.run(["docker", "inspect", self.name + "-" + node],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
        return result.returncode == 0

    def network_probes(self):
        """Boolean reachability for cross-zone data and shared metadata paths."""
        a_worker, b_worker = "worker-a", "worker-c"
        cross_forward = self.probe(a_worker, self.hosts[b_worker][0], 18500)
        cross_reverse = self.probe(b_worker, self.hosts[a_worker][0], 18500)
        shared_from_a = self.probe(a_worker, self.ip(20), 5432)
        shared_from_b = self.probe(b_worker, self.ip(20), 5432)
        return dict(crossZoneAtoB=cross_forward, crossZoneBtoA=cross_reverse,
                    sharedFromA=shared_from_a, sharedFromB=shared_from_b)

    def runtime_state(self):
        raw = self.pg("SELECT value->'runtime' FROM flowra_runtime_records "
                      "WHERE scope='management.sync' AND key='ha.t0'")
        return json.loads(raw)

    def epoch_guard(self, epoch, owner):
        """Replay the exact lease-row predicate used before each guarded write."""
        return int(self.pg(
            "SELECT count(*) FROM flowra_runtime_records "
            "WHERE scope=chr(1)||'flowra.coordinator.v1' AND key='leader' "
            f"AND revision={int(epoch)} AND value=to_jsonb('{owner}'::text) "
            "AND sort_key > floor(extract(epoch FROM clock_timestamp())*1000)::bigint"))

    def lease_lost_event(self, node):
        events = []
        for line in self.logs[node].read_text().splitlines():
            if line.startswith("{") and "coordinator_lease_lost" in line:
                try:
                    events.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
        for event in reversed(events):
            if event.get("node") == node:
                return event
        return None

    def coordinator_events(self):
        """Sanitized election/lease events only; no raw log bodies."""
        result = {}
        for node in self.coordinators:
            events = []
            for line in self.logs[node].read_text().splitlines():
                if not line.startswith("{"):
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get("event") in ("coordinator_standby", "coordinator_elected",
                                          "coordinator_lease_lost"):
                    events.append({key: event[key] for key in
                                   ("event", "node", "epoch", "reason", "renewalMs")
                                   if key in event})
            result[node] = events
        return result

    def _stale_pause(self, node, index):
        # A write queued at the suspended former leader. It must not commit
        # under the old epoch after the process resumes.
        command = [str(BIN / "flowra"), "--config", str(self.configs[node]), "invoke",
                   "syncs.pause", "--request-id", f"f22-stale-{index}", "--json"]
        try:
            result = subprocess.run(command, input=json.dumps({"syncId": "ha"}).encode(),
                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=25)
        except subprocess.TimeoutExpired:
            return dict(index=index, exitCode=None, timeout=True)
        payload = None
        try:
            payload = json.loads(result.stdout.decode(errors="replace")) if result.stdout.strip() else None
        except json.JSONDecodeError:
            pass
        error = payload.get("error") if isinstance(payload, dict) else None
        if isinstance(error, dict):
            error = error.get("code") or error
        return dict(index=index, exitCode=result.returncode,
                    ok=payload.get("ok") if isinstance(payload, dict) else None,
                    error=error,
                    response=(json.dumps(payload)[:300] if payload is not None
                              else result.stdout.decode(errors="replace")[-200:]))

    def verify(self):
        self.samples = []
        for node in self.coordinators[1:]:
            self.standby(node)
        assert self.ready()
        self.setup_tables(["orders"], ROWS)
        self.sql("target", "CREATE TABLE effects(seq BIGINT AUTO_INCREMENT PRIMARY KEY, "
                 "label VARCHAR(128)) ENGINE=InnoDB;"
                 "CREATE TRIGGER audit_f22 AFTER UPDATE ON orders FOR EACH ROW "
                 "INSERT INTO effects(label) VALUES (NEW.label)")
        # Pin the workload to the two AZ-B Workers: the majority side keeps a
        # complete data path while AZ-A is partitioned and its old leader frozen.
        self.prepare("ha", ["orders"], TASK_WORKERS, width=4, continuous=True)
        self.invoke("ha", "start")
        self.wait("ha.t0", lambda r: r["progress"]["applied"]["seq"] > 0, 120)
        self.wait("ha.t0", lambda r: not r["progress"]["checkpoint"]["pendingOutput"], 60)
        cli.wait_for(lambda: self.sql("target", "SELECT COUNT(*) FROM orders") == str(ROWS),
                     120, "snapshot rows")
        self.compare(["orders"])
        baseline = self.get("ha.t0")
        baseline_seq = baseline["progress"]["applied"]["seq"]
        assert self.sql("target", "SELECT COUNT(*) FROM effects") == "0"
        assert self.lease_row() == dict(epoch=1, owner="coordinator")
        print("baseline", dict(rows=ROWS, seq=baseline_seq, epoch=1, leader="coordinator"))

        # Normal cross-zone path before injection.
        pre_partition = self.network_probes()
        assert pre_partition == dict(crossZoneAtoB=True, crossZoneBtoA=True,
                                     sharedFromA=True, sharedFromB=True), pre_partition

        # Pending target output: in-flight target transaction and durable
        # pending checkpoint. It is not yet confirmed when the leader freezes.
        self.sql("target", f"CREATE TRIGGER slow_f22 BEFORE UPDATE ON orders FOR EACH ROW "
                 f"SET @hold=SLEEP({SLOW_SECONDS})")
        self.sql("source", f"UPDATE orders SET label='{PENDING}' WHERE id=17")
        self.wait("ha.t0", lambda r: r["progress"]["checkpoint"]["pendingOutput"] and
                  self.sql("target", "SELECT COUNT(*) FROM information_schema.processlist "
                           "WHERE STATE='User sleep'") == "1", 30)
        before_runtime = self.runtime_state()
        pending_checkpoint = before_runtime["checkpoint"]
        assert pending_checkpoint["pendingOutput"] is True
        durable_pending = self.pg(
            "SELECT value #>> '{runtime,checkpoint,pendingOutput}' FROM flowra_runtime_records "
            "WHERE scope='management.sync' AND key='ha.t0'")
        assert durable_pending == "true", durable_pending
        print("pending output", dict(checkpointId=pending_checkpoint["checkpointId"],
                                     seq=before_runtime["applied"]["seq"]))

        # Freeze AZ-A's Coordinator and cut AZ-A <-> AZ-B. Shared metadata,
        # object and target networks remain reachable from both zones.
        old = self.leader
        old_epoch = self.epoch
        old_proc = self.nodes[old]
        exit_code = None
        frozen = time.monotonic()
        old_proc.send_signal(signal.SIGSTOP)
        try:
            self.partition(True)
            after_partition = self.network_probes()
            assert after_partition == dict(crossZoneAtoB=False, crossZoneBtoA=False,
                                           sharedFromA=True, sharedFromB=True), after_partition
            new = cli.wait_for(
                lambda: next((n for n in self.coordinators
                              if n != old and self.nodes.get(n) is not None
                              and self.nodes[n].poll() is None and self.listening(n)), None),
                TAKEOVER_LIMIT, "cross-zone election")
            self.leader, self.epoch = new, old_epoch + 1
            self.config = self.configs[new]
            epoch_after_partition = self.epoch
            cli.wait_for(lambda: self.ready(workers=set(TASK_WORKERS)),
                         TAKEOVER_LIMIT, "majority-zone Workers")
            takeover = time.monotonic() - frozen
            assert takeover <= TAKEOVER_LIMIT, takeover
            assert self.assert_lease() == dict(epoch=self.epoch, owner=new)
            epoch_guard = dict(oldEpochRows=self.epoch_guard(old_epoch, old),
                               currentEpochRows=self.epoch_guard(self.epoch, new))
            assert epoch_guard == dict(oldEpochRows=0, currentEpochRows=1), epoch_guard

            # The pending checkpoint must be the same durable decision at the
            # new leader; it must not be rolled back or advanced blindly.
            mid_runtime = self.runtime_state()
            mid_checkpoint = mid_runtime["checkpoint"]
            pending_retained = (mid_checkpoint["checkpointId"]
                                == pending_checkpoint["checkpointId"])
            assert pending_retained, (pending_checkpoint, mid_checkpoint)
            assert self.sql("target", "SELECT COUNT(*) FROM effects") in ("0", "1")
            print("takeover", dict(old=old, new=new, epoch=self.epoch,
                                   takeoverSeconds=round(takeover, 3),
                                   pendingAtNewLeader=mid_checkpoint["pendingOutput"]))

            # Drop the fixture delay only after the new leader is observing
            # the same decision. The in-flight target attempt must not become
            # a second external effect; Worker retry resumes the same decision.
            self.sql("target", "DROP TRIGGER slow_f22")
            cli.wait_for(lambda: not self.get("ha.t0")["progress"]["checkpoint"]["pendingOutput"]
                         and self.sql("target", "SELECT label FROM orders WHERE id=17") == PENDING,
                         120, "pending output resolution")
            reconciled = time.monotonic() - frozen
            assert reconciled <= RECONCILE_LIMIT, reconciled
            after_pending = self.get("ha.t0")["progress"]
            assert after_pending["checkpoint"]["checkpointId"] == pending_checkpoint["checkpointId"]
            assert self.sql("target", "SELECT COUNT(*) FROM effects") == "1"
            assert self.sql("target", f"SELECT COUNT(*) FROM effects WHERE label='{PENDING}'") == "1"
            # Confirmed state at the first failover: all rows and the ledger
            # already acknowledged by the old leader are still present.
            self.compare(["orders"])

            # New leader keeps committing while AZ-A is cut off and the old
            # leader is still suspended. The old process holds no target write.
            old_alive = old_proc.poll() is None
            assert old_alive
            commit_start = time.monotonic()
            self.sql("source", f"UPDATE orders SET label='{PARTITION_COMMIT}' WHERE id=17")
            cli.wait_for(lambda: self.sql("target", "SELECT label FROM orders WHERE id=17")
                         == PARTITION_COMMIT, 60, "partition commit")
            partition_commit_seconds = time.monotonic() - commit_start
            assert self.sql("target", "SELECT COUNT(*) FROM effects") == "2"
            print("partition commit", dict(seconds=round(partition_commit_seconds, 3),
                                           oldAlive=old_alive))

            # Heal the cross-zone link while the old leader is still frozen,
            # wait for all four Workers, then queue stale writes at the old
            # leader and resume it. It must lose its epoch and exit.
            healed = time.monotonic()
            self.partition(False)
            cli.wait_for(lambda: self.network_probes() == dict(
                crossZoneAtoB=True, crossZoneBtoA=True, sharedFromA=True, sharedFromB=True),
                20, "cross-zone heal")
            healed_probes = self.network_probes()
            cli.wait_for(lambda: self.ready(workers=set(WORKERS)),
                         30, "all Workers after heal")
            healed_seconds = time.monotonic() - healed

            pool = ThreadPoolExecutor(max_workers=3)
            futures = [pool.submit(self._stale_pause, old, i) for i in range(3)]
            time.sleep(1.0)
            resume_at = time.monotonic()
            old_proc.send_signal(signal.SIGCONT)
            try:
                exit_code = old_proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                raise AssertionError("former leader did not stop after lease loss")
            stale_results = []
            for future in futures:
                try:
                    stale_results.append(future.result(timeout=20))
                except Exception as error:  # noqa: BLE001 - retain probe outcome
                    stale_results.append(dict(error=repr(error)))
            pool.shutdown(wait=True)
            assert exit_code != 0, exit_code
            event = self.lease_lost_event(old)
            assert event is not None, self.logs[old].read_text()[-2000:]
            assert event.get("epoch") == old_epoch, event
            assert not any(item.get("exitCode") == 0 for item in stale_results), stale_results
            sync_after = self.get("ha")
            assert sync_after["status"] == "running", sync_after["status"]
            assert self.assert_lease() == dict(epoch=self.epoch, owner=new)
            self.only_leader_listening()
            stale_summary = dict(
                old=old, oldEpoch=old_epoch, new=new, newEpoch=self.epoch,
                exitCode=exit_code, leaseLost=event,
                resumeToExitSeconds=round(time.monotonic() - resume_at, 3),
                staleApiAttempts=stale_results,
                staleApiCommitted=any(item.get("exitCode") == 0 for item in stale_results),
                syncStatusAfter=sync_after["status"],
                leaseRow=self.lease_row(),
                epochGuardAtTakeover=epoch_guard)
            print("former leader regression", stale_summary)

            # A fresh process may rejoin only as a standby at the current epoch.
            self.standby(old)
            cli.wait_for(lambda: self.ready(workers=set(WORKERS)), 30, "standby after regression")
            self.only_leader_listening()
            self.assert_lease()
            self.compare(["orders"])

            # Terminate the current leader and restart it as a standby. Record
            # confirmed state just before the kill for the RPO check.
            pre_kill_seq = self.get("ha.t0")["progress"]["applied"]["seq"]
            pre_kill_effects = int(self.sql("target", "SELECT COUNT(*) FROM effects"))
            pre_kill_label = self.sql("target", "SELECT label FROM orders WHERE id=17")
            assert pre_kill_label == PARTITION_COMMIT
            victim = self.leader
            victim_epoch = self.epoch
            killed = time.monotonic()
            victim_proc = self.nodes[victim]
            victim_proc.kill()
            victim_proc.wait(timeout=10)
            new2 = cli.wait_for(
                lambda: next((n for n in self.coordinators
                              if n != victim and self.nodes.get(n) is not None
                              and self.nodes[n].poll() is None and self.listening(n)), None),
                TAKEOVER_LIMIT, "election after leader kill")
            self.leader, self.epoch = new2, victim_epoch + 1
            self.config = self.configs[new2]
            cli.wait_for(lambda: self.ready(workers=set(WORKERS)),
                         TAKEOVER_LIMIT, "Workers after leader kill")
            kill_takeover = time.monotonic() - killed
            assert kill_takeover <= TAKEOVER_LIMIT, kill_takeover
            assert self.assert_lease() == dict(epoch=self.epoch, owner=new2)
            # Confirmed state before the kill must still be present.
            assert self.sql("target", "SELECT label FROM orders WHERE id=17") == pre_kill_label
            assert int(self.sql("target", "SELECT COUNT(*) FROM effects")) >= pre_kill_effects
            assert self.get("ha.t0")["progress"]["applied"]["seq"] >= pre_kill_seq

            self.sql("source", f"UPDATE orders SET label='{AFTER_KILL}' WHERE id=17")
            cli.wait_for(lambda: self.sql("target", "SELECT label FROM orders WHERE id=17")
                         == AFTER_KILL, RECONCILE_LIMIT, "commit after leader kill")
            kill_reconciled = time.monotonic() - killed
            assert kill_reconciled <= RECONCILE_LIMIT, kill_reconciled
            assert self.sql("target", "SELECT COUNT(*) FROM effects") == str(pre_kill_effects + 1)
            print("leader kill", dict(old=victim, new=new2, epoch=self.epoch,
                                      takeoverSeconds=round(kill_takeover, 3),
                                      reconcileSeconds=round(kill_reconciled, 3)))

            # Restart the killed leader as a standby and finish normally.
            self.standby(victim)
            cli.wait_for(lambda: self.ready(workers=set(WORKERS)), 30, "restarted standby")
            self.only_leader_listening()
            self.assert_lease()

            self.invoke("ha", "pause")
            final = self.wait("ha", lambda r: r["status"] == "paused", 60)["members"][0]
            assert not final["pendingOutput"]
            final_seq = final["appliedSeq"]
            self.compare(["orders"])
            labels = self.sql("target", "SELECT label FROM effects ORDER BY seq").splitlines()
            expected = [PENDING, PARTITION_COMMIT, AFTER_KILL]
            assert labels == expected, labels
            assert self.sql("target", "SELECT COUNT(*) FROM effects") == "3"
            ledger = self.sql("target", "SELECT COUNT(*), COUNT(DISTINCT handle), MAX(seq) "
                              "FROM _flowra_sink_batches WHERE sink_id='flowra_p05.orders'")
            count, distinct, maximum = map(int, ledger.split())
            assert count == distinct and maximum == final_seq and count <= 32, (ledger, final_seq)
            assert self.sql("target", "SELECT COUNT(*) FROM orders") == str(ROWS)

            summary = dict(
                task="F22",
                topology=dict(
                    model="one Docker bridge carrying three logical /24 blocks (AZ-A, AZ-B, shared TLS services); each node's network namespace drops the other AZ block with OUTPUT iptables",
                    dockerSubnet=self.docker_subnet,
                    zones=dict(**{zone: dict(subnet=str(self.subnets[zone]),
                                             nodes=list(nodes))
                                  for zone, nodes in self.placements.items()},
                               shared=dict(subnet=str(self.subnets["shared"]),
                                           nodes=["PostgreSQL 16", "RustFS", "MySQL 8 source", "MySQL 8 target"])),
                    coordinators=dict(**{"coordinator": "az-a", "coord-b": "az-b", "coord-c": "az-b"}),
                    workerZones=dict(**{"worker-a": "az-a", "worker-b": "az-a",
                                        "worker-c": "az-b", "worker-d": "az-b"}),
                    taskWorkers=TASK_WORKERS,
                    coordinatorLeaseMs=9000, workers=4, rows=ROWS, taskShards=4,
                    services="TLS PostgreSQL/RustFS/MySQL x2 on shared network; production mode and mTLS",
                    note="host-local Docker netns/L2 isolation with logical address blocks; not separate Docker bridges or physical AZs; does not infer physical host, rack or AZ failure"),
                network=dict(
                    commands=["docker network create flowra-f22-<id>",
                              "addresses: coordinator/worker-a/worker-b in <prefix>.10.x; coord-b/coord-c/worker-c/worker-d in <prefix>.11.x; PG/RustFS/MySQL in <prefix>.12.x",
                              f"for each AZ-A node: nsenter -t <pid> -n iptables -w -I OUTPUT 1 -d <prefix>.11.0/24 -m comment --comment {self.name}-az-cut -j DROP",
                              f"for each AZ-B node: nsenter -t <pid> -n iptables -w -I OUTPUT 1 -d <prefix>.10.0/24 -m comment --comment {self.name}-az-cut -j DROP"],
                    beforePartition=pre_partition, duringPartition=after_partition,
                    afterHeal=healed_probes,
                    healedSeconds=round(healed_seconds, 3)),
                pending=dict(
                    checkpointId=pending_checkpoint["checkpointId"],
                    pendingOutputObserved=True,
                    retainedAtNewLeader=pending_retained,
                    pendingOutputAtNewLeader=mid_checkpoint["pendingOutput"],
                    resolvedOnce=True,
                    effectsForPending=int(self.sql("target", f"SELECT COUNT(*) FROM effects "
                                                   f"WHERE label='{PENDING}'")),
                    targetLabel=PENDING),
                faults=[
                    dict(stage="az_partition_and_old_leader_freeze",
                         old=old, oldEpoch=old_epoch, new=new, epoch=epoch_after_partition,
                         takeoverSeconds=round(takeover, 3),
                         reconcileSeconds=round(reconciled, 3),
                         partitionCommitSeconds=round(partition_commit_seconds, 3),
                         oldLeaderExitCode=exit_code, allWorkersAfterHeal=True),
                    dict(stage="leader_sigkill_and_restart",
                         old=victim, oldEpoch=victim_epoch, new=new2, epoch=self.epoch,
                         takeoverSeconds=round(kill_takeover, 3),
                         reconcileSeconds=round(kill_reconciled, 3),
                         oldLeaderRestartedAsStandby=True),
                ],
                staleLeader=stale_summary,
                rto=dict(takeoverLimitSeconds=TAKEOVER_LIMIT,
                         reconcileLimitSeconds=RECONCILE_LIMIT,
                         takeoverSeconds=sorted([round(takeover, 3), round(kill_takeover, 3)]),
                         reconcileSeconds=sorted([round(reconciled, 3), round(kill_reconciled, 3)]),
                         thresholds="P09/P11/P12c: takeover <=30 s, reconcile/restore <=120 s",
                         metadataPrimarySwitch="not re-run in F22; accepted P09 R19, P11 restore and P12c storage evidence is referenced"),
                rpo=dict(
                    confirmedBatchesLost=0,
                    confirmedUpdatesLost=0,
                    duplicateExternalEffects=0,
                    duplicateTargetWrites=int(self.sql("target", "SELECT COUNT(*) FROM effects")
                                              ) - len(expected),
                    differences=0,
                    finalAppliedSeq=final_seq,
                    ledger=dict(batches=count, distinctHandles=distinct, maxSeq=maximum),
                    externalUpdates=len(labels),
                    confirmedSeqBeforeKill=pre_kill_seq,
                    confirmedEffectsBeforeKill=pre_kill_effects,
                    note="RPO=0 applies to confirmed durable batches before each injected failure; the pending output was unconfirmed and completed exactly once after recovery"),
                standbyRestarted=True,
                leaseRowAfterRecovery=self.lease_row(),
                coordinatorEvents=self.coordinator_events(),
                plugins=self.plugins,
                differences=0,
                externalUpdates=len(labels),
                rows=ROWS,
                ledgerSeq=final_seq,
            )
            Path(os.environ["FLOWRA_FIXTURE_SUMMARY"]).write_text(json.dumps(summary, indent=2) + "\n")
            print(summary["rto"])
            print("F22 cross-zone verification passed", final_seq, len(labels))
        finally:
            # Always remove the partition even if an assertion above failed;
            # the outer cleanup removes containers and networks.
            if self.subnets:
                self.partition(False)
                if old_proc is not None and old_proc.poll() is None:
                    try:
                        old_proc.send_signal(signal.SIGCONT)
                    except OSError:
                        pass


if __name__ == "__main__":
    Zones().run()
