#!/usr/bin/env python3
"""F16 real-service verification for the Rust Kafka/PostgreSQL/Doris adapters.

Runs on Linux/WSL2 with Docker. It provisions disposable, TLS-only services
(PostgreSQL 16, Kafka 3.9 KRaft with required client certificates, Doris
all-in-one with an HTTPS FE) on a private Docker network, then drives the
native plugin executables over the native-v1 stdin/stdout protocol with
production-mode profiles and a sealed vault for every credential. The harness
is a test fixture; plugins never depend on it.

Build the Linux binaries first:
    cargo build --release --locked -p flowra -p flowra-stream-io --bins
Run:
    FLOWRA_F16_BIN_DIR=$PWD/target/release python3 scripts/test_f16_stream_io.py

Environment:
    FLOWRA_F16_BIN_DIR     directory holding flowra, flowra-kafka-source,
                           flowra-postgres-source, flowra-doris-sink
    FLOWRA_F16_SUMMARY     optional JSON summary output path
    FLOWRA_F16_KEEP=1      keep containers/network/certs for inspection
    FLOWRA_F16_DORIS_IMAGE Doris image (default apache/doris:all-in-one-4.1.5;
                           a local mirror-tagged image is accepted when present)
"""
import base64
import hashlib
import ipaddress
import json
import os
import platform
import secrets
import selectors
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = Path(os.environ.get("FLOWRA_F16_BIN_DIR") or (ROOT / "target/release")).resolve()
KAFKA_IMAGE = os.environ.get("FLOWRA_F16_KAFKA_IMAGE", "apache/kafka:3.9.1")
PG_IMAGE = os.environ.get("FLOWRA_F16_PG_IMAGE", "postgres:16-alpine")
DORIS_IMAGE = os.environ.get("FLOWRA_F16_DORIS_IMAGE", "apache/doris:all-in-one-4.1.5")
KEEP = os.environ.get("FLOWRA_F16_KEEP") == "1"
SUMMARY = os.environ.get("FLOWRA_F16_SUMMARY")


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def run(cmd, *, input=None, timeout=180, check=True, env=None, cwd=None):
    result = subprocess.run(
        [str(c) for c in cmd], input=input, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, timeout=timeout, check=False, env=env, cwd=cwd)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"command failed ({result.returncode}): {' '.join(map(str, cmd))}\n"
            f"stdout: {result.stdout[-2000:]!r}\nstderr: {result.stderr[-2000:]!r}")
    return result


def docker(*args, **kw):
    return run(["docker", *args], **kw).stdout.decode().strip()


def wait_until(predicate, seconds, what):
    end = time.monotonic() + seconds
    last = None
    while time.monotonic() < end:
        try:
            value = predicate()
            if value:
                return value
        except Exception as error:  # readiness probes may race with startup
            last = error
        time.sleep(0.5)
    raise TimeoutError(f"timed out waiting for {what}: {last}")


def openssl(*args):
    return run(["openssl", *args])


class TlsProxy:
    """TLS termination in front of a Doris BE webserver.

    The 4.1.5 open-source Doris build ships without BE TLS (`-TLS` feature), and
    an FE answers Stream Load with a 307 redirect to a plain-HTTP BE address.
    Production deployments front such a BE with a TLS terminator; this class is
    the test fixture's terminator, using the same test CA as every other peer.
    """

    def __init__(self, listen_ip, certificate, key, target):
        import ssl
        self.target = target
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.load_cert_chain(str(certificate), str(key))
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind((listen_ip, 0))
        self.listener.listen(16)
        self.port = self.listener.getsockname()[1]
        self.ip = listen_ip
        self.running = True
        self.thread = threading.Thread(target=self._accept, daemon=True)
        self.thread.start()

    def _accept(self):
        while self.running:
            try:
                connection, _ = self.listener.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(connection,), daemon=True).start()

    def _handle(self, raw):
        try:
            client = self.context.wrap_socket(raw, server_side=True)
        except Exception:
            raw.close()
            return
        try:
            upstream = socket.create_connection(self.target, timeout=30)
        except Exception:
            client.close()
            return

        def pipe(source, sink):
            try:
                while True:
                    data = source.recv(65536)
                    if not data:
                        break
                    sink.sendall(data)
            except OSError:
                pass
            try:
                sink.shutdown(socket.SHUT_WR)
            except OSError:
                pass

        up = threading.Thread(target=pipe, args=(client, upstream), daemon=True)
        down = threading.Thread(target=pipe, args=(upstream, client), daemon=True)
        up.start()
        down.start()
        up.join(60)
        down.join(60)
        client.close()
        upstream.close()

    def stop(self):
        self.running = False
        try:
            self.listener.close()
        except OSError:
            pass


class Services:
    def __init__(self, work):
        self.work = work
        os.chmod(self.work, 0o755)
        self.certs = work / "certs"
        self.certs.mkdir(mode=0o755)
        os.chmod(self.certs, 0o755)
        self.name = "flowra-f16-" + secrets.token_hex(4)
        self.containers = []
        self.volumes = []
        self.proxies = []
        self.network_created = False

    # ---------------------------------------------------------------- certs
    def make_ca(self):
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout",
                self.certs / "ca.key", "-out", self.certs / "ca.crt", "-days", "2",
                "-sha256", "-subj", "/CN=Flowra F16 Test CA",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout",
                self.certs / "rogue.key", "-out", self.certs / "rogue.crt", "-days", "2",
                "-sha256", "-subj", "/CN=Flowra F16 Rogue CA",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign")

    def leaf(self, name, ip=None, dns=None, usage="serverAuth"):
        base = self.certs / name
        san = []
        if ip:
            san.append(f"IP:{ip}")
        if dns:
            san.append(f"DNS:{dns}")
        ext = self.certs / f"{name}.ext"
        lines = []
        if san:
            lines.append(f"subjectAltName={','.join(san)}")
        lines += [f"extendedKeyUsage={usage}", "keyUsage=digitalSignature,keyEncipherment",
                  "basicConstraints=CA:FALSE"]
        ext.write_text("\n".join(lines) + "\n")
        openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{base}.key",
                "-out", f"{base}.csr", "-subj", f"/CN={name}")
        openssl("x509", "-req", "-in", f"{base}.csr", "-CA", self.certs / "ca.crt",
                "-CAkey", self.certs / "ca.key", "-CAcreateserial", "-out", f"{base}.crt",
                "-days", "2", "-sha256", "-extfile", ext)

    # ------------------------------------------------------------- lifecycle
    def close(self):
        for proxy in self.proxies:
            proxy.stop()
        if KEEP:
            log(f"keeping containers for inspection; remove with: docker rm -f {' '.join(self.containers)}; docker network rm {self.name}")
            return
        for container in reversed(self.containers):
            subprocess.run(["docker", "rm", "-f", container], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        if self.network_created:
            subprocess.run(["docker", "network", "rm", self.name], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        for volume in self.volumes:
            subprocess.run(["docker", "volume", "rm", "-f", volume], stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        if not KEEP:
            shutil.rmtree(self.work, ignore_errors=True)

    def container(self, name, *args, env=None):
        docker("run", "-d", "--name", name, "--network", self.name, "--label",
               "flowra.test=f16", *args, env=env)
        self.containers.append(name)
        return name

    def create_network(self):
        # Let this daemon select a free pool. Some Docker releases reject
        # --ip on an implicitly allocated network even after inspection.
        probe = docker("network", "create", self.name + "-probe")
        try:
            subnet = docker("network", "inspect", probe, "-f",
                            "{{(index .IPAM.Config 0).Subnet}}")
        finally:
            docker("network", "rm", probe)
        net = ipaddress.IPv4Network(subnet)
        if net.num_addresses < 16:
            raise RuntimeError("a Docker IPv4 subnet of at least 16 addresses is required")
        docker("network", "create", "--subnet", str(net), self.name)
        self.network_created = True
        self.gateway = docker("network", "inspect", self.name, "-f",
                              "{{(index .IPAM.Config 0).Gateway}}")
        return {"pg": str(net[10]), "kafka": str(net[11]), "doris": str(net[12])}

    def port_ready(self, host, port):
        with socket.create_connection((host, int(port)), timeout=1):
            return True

    # ------------------------------------------------------------------- PG
    def start_postgres(self, ip, password):
        for name, owner, mode in [("pg.key", 70, 0o600), ("pg.crt", 70, 0o644),
                                  ("ca.crt", 70, 0o644)]:
            os.chown(self.certs / name, owner, owner)
            os.chmod(self.certs / name, mode)
        name = self.name + "-pg"
        self.container(name, "--ip", ip, "--hostname", "flowra-f16-pg",
                       "-e", "POSTGRES_USER=flowra", "-e", "POSTGRES_DB=flowra",
                       "-e", "POSTGRES_PASSWORD",
                       "-v", f"{self.certs}:/tls:ro", PG_IMAGE,
                       "-c", "ssl=on", "-c", "ssl_cert_file=/tls/pg.crt",
                       "-c", "ssl_key_file=/tls/pg.key", "-c", "ssl_ca_file=/tls/ca.crt",
                       "-c", "log_statement=none", env=dict(os.environ, POSTGRES_PASSWORD=password))
        # The image's temporary init server can answer pg_isready before
        # POSTGRES_DB exists. Require the final TCP server, trusted certificate
        # and a successful query against the actual test database.
        def ready():
            result = run(["docker", "exec", "-e", "PGPASSWORD", "-e", "PGSSLMODE=verify-full",
                          "-e", "PGSSLROOTCERT=/tls/ca.crt", name, "psql", "-X", "-w", "-h", ip,
                          "-U", "flowra", "-d", "flowra", "-Atqc", "SELECT 1"],
                         check=False, timeout=5, env=dict(os.environ, PGPASSWORD=password))
            return result.returncode == 0 and result.stdout.strip() == b"1"

        wait_until(ready, 60, "TLS query in the initialized PostgreSQL database")
        return name

    def psql(self, name, sql=None, file=None, extra=(), user="flowra", database="flowra"):
        args = ["docker", "exec", "-i", name, "psql", "-X", "-q", "-U", user,
                "-d", database, "-v", "ON_ERROR_STOP=1", *extra]
        data = None
        if file is not None:
            args += ["-f", "-"]
            data = Path(file).read_bytes()
        elif sql is not None:
            args += ["-Atc", sql]
        return run(args, input=data, timeout=120).stdout.decode()

    # ---------------------------------------------------------------- Kafka
    def start_kafka(self, ip):
        # The broker also connects to its own SSL listener as a client (KRaft
        # controller and inter-broker traffic), so its certificate must allow both.
        self.leaf("kafka-server", ip=ip, dns="kafka.internal", usage="serverAuth,clientAuth")
        self.leaf("kafka-client", usage="clientAuth")
        secrets_dir = self.work / "kafka-secrets"
        secrets_dir.mkdir(mode=0o755)
        os.chmod(secrets_dir, 0o755)
        for src, dst in [("ca.crt", "ca.crt"), ("kafka-server.crt", "server.crt"),
                         ("kafka-server.key", "server.key"), ("kafka-client.crt", "client.crt"),
                         ("kafka-client.key", "client.key")]:
            shutil.copyfile(self.certs / src, secrets_dir / dst)
        p12 = "f16-" + secrets.token_hex(6)
        openssl("pkcs12", "-export", "-in", secrets_dir / "server.crt", "-inkey",
                secrets_dir / "server.key", "-certfile", secrets_dir / "ca.crt",
                "-name", "broker", "-out", secrets_dir / "server.p12",
                "-passout", f"pass:{p12}")
        openssl("pkcs12", "-export", "-in", secrets_dir / "client.crt", "-inkey",
                secrets_dir / "client.key", "-certfile", secrets_dir / "ca.crt",
                "-name", "client", "-out", secrets_dir / "client.p12",
                "-passout", f"pass:{p12}")
        keytool = ("if [ -x /opt/java/openjdk/bin/keytool ]; then K=/opt/java/openjdk/bin/keytool; "
                   "else K=keytool; fi; \"$K\" \"$@\"")
        run(["docker", "run", "--rm", "--user", "0:0", "--entrypoint", "sh", "-v", f"{secrets_dir}:/secrets",
             KAFKA_IMAGE, "-c", keytool, "sh", "-importcert", "-noprompt", "-alias", "ca",
             "-file", "/secrets/ca.crt", "-keystore", "/secrets/truststore.p12",
             "-storetype", "PKCS12", "-storepass", p12])
        (secrets_dir / "keystore_credentials").write_text(p12)
        (secrets_dir / "key_credentials").write_text(p12)
        (secrets_dir / "truststore_credentials").write_text(p12)
        (secrets_dir / "client.properties").write_text(
            "security.protocol=SSL\n"
            "ssl.truststore.type=PKCS12\n"
            "ssl.truststore.location=/etc/kafka/secrets/truststore.p12\n"
            f"ssl.truststore.password={p12}\n"
            "ssl.keystore.type=PKCS12\n"
            "ssl.keystore.location=/etc/kafka/secrets/client.p12\n"
            f"ssl.keystore.password={p12}\n"
            f"ssl.key.password={p12}\n"
            "ssl.endpoint.identification.algorithm=https\n")
        os.chmod(secrets_dir / "client.properties", 0o644)
        for item in secrets_dir.iterdir():
            os.chmod(item, 0o644)
        cluster_id = base64.urlsafe_b64encode(secrets.token_bytes(16)).decode().rstrip("=")
        volume = self.name + "-kafka-data"
        docker("volume", "create", volume)
        self.volumes.append(volume)
        name = "flowra-f16-kafka"
        env = [
            f"CLUSTER_ID={cluster_id}", "KAFKA_NODE_ID=1",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "KAFKA_LISTENERS=SSL://0.0.0.0:9093,CONTROLLER://0.0.0.0:9094",
            f"KAFKA_ADVERTISED_LISTENERS=SSL://{ip}:9093",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,SSL:SSL",
            "KAFKA_INTER_BROKER_LISTENER_NAME=SSL",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9094",
            "KAFKA_SSL_CLIENT_AUTH=required",
            "KAFKA_SSL_KEYSTORE_FILENAME=server.p12",
            "KAFKA_SSL_KEYSTORE_CREDENTIALS=keystore_credentials",
            "KAFKA_SSL_KEY_CREDENTIALS=key_credentials",
            "KAFKA_SSL_TRUSTSTORE_FILENAME=truststore.p12",
            "KAFKA_SSL_TRUSTSTORE_CREDENTIALS=truststore_credentials",
            "KAFKA_SSL_KEYSTORE_TYPE=PKCS12", "KAFKA_SSL_TRUSTSTORE_TYPE=PKCS12",
            "KAFKA_LOG_DIRS=/var/lib/kafka/data",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
            "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
            "KAFKA_HEAP_OPTS=-Xmx384m -Xms128m",
        ]
        args = ["--ip", ip, "--hostname", "flowra-f16-kafka",
                "-v", f"{secrets_dir}:/etc/kafka/secrets:ro",
                "-v", f"{volume}:/var/lib/kafka/data"]
        for item in env:
            args += ["-e", item]
        self.container(name, *args, KAFKA_IMAGE)
        def kafka_started():
            logs = run(["docker", "logs", name], check=False, timeout=20)
            return b"Kafka Server started" in logs.stdout + logs.stderr

        wait_until(kafka_started, 120, "Kafka readiness")
        self.kafka_name = name
        self.kafka_ip = ip
        self.kafka_secrets = secrets_dir
        return name

    def kafka_exec(self, *args, input=None, timeout=120):
        return run(["docker", "exec", "-i", self.kafka_name, *args], input=input,
                   timeout=timeout)

    def kafka_topic(self, topic):
        kctl = "/opt/kafka/bin"
        self.kafka_exec(f"{kctl}/kafka-topics.sh", "--bootstrap-server", f"{self.kafka_ip}:9093",
                        "--command-config", "/etc/kafka/secrets/client.properties",
                        "--create", "--if-not-exists", "--topic", topic, "--partitions", "1",
                        "--replication-factor", "1")
        return wait_until(lambda: topic in self.kafka_exec(
            f"{kctl}/kafka-topics.sh", "--bootstrap-server", f"{self.kafka_ip}:9093",
            "--command-config", "/etc/kafka/secrets/client.properties", "--list").stdout.decode(),
            60, f"Kafka topic {topic}")

    def kafka_produce(self, topic, lines, count):
        kctl = "/opt/kafka/bin"
        self.kafka_exec(f"{kctl}/kafka-console-producer.sh", "--bootstrap-server",
                        f"{self.kafka_ip}:9093", "--producer.config",
                        "/etc/kafka/secrets/client.properties", "--topic", topic,
                        "--producer-property", "acks=all", "--property", "parse.key=true",
                        "--property", "key.separator=:", input=("\n".join(lines) + "\n").encode())
        # wait until all records are visible at the end offset
        def check():
            out = self.kafka_exec(f"{kctl}/kafka-get-offsets.sh", "--bootstrap-server",
                                  f"{self.kafka_ip}:9093", "--command-config",
                                  "/etc/kafka/secrets/client.properties", "--topic", topic,
                                  "--time", "-1").stdout.decode()
            return out.strip().endswith(f":{count}")
        wait_until(check, 60, f"{count} Kafka records")

    def kafka_without_client_cert_is_rejected(self):
        prop = self.work / "kafka-secrets/client-nocert.properties"
        prop.write_text(
            "security.protocol=SSL\nssl.truststore.type=PKCS12\n"
            "ssl.truststore.location=/etc/kafka/secrets/truststore.p12\n"
            f"ssl.truststore.password=" + (self.kafka_secrets / "truststore_credentials").read_text() + "\n")
        os.chmod(prop, 0o644)
        result = run(
            ["docker", "exec", self.kafka_name, "/opt/kafka/bin/kafka-topics.sh",
             "--bootstrap-server", f"{self.kafka_ip}:9093", "--command-config",
             "/etc/kafka/secrets/client-nocert.properties", "--list"],
            check=False, timeout=40)
        return result.returncode != 0 and b"SSLHandshake" in result.stderr + result.stdout

    # --------------------------------------------------------------- Doris
    def start_doris(self, ip, password):
        """Launch the all-in-one image with FE HTTPS enabled. Returns (name, https_port)."""
        env_image = os.environ.get("FLOWRA_F16_DORIS_IMAGE")
        candidates = [env_image] if env_image else [
            "flowra/doris-all-in-one:4.1.5-repacked",
            DORIS_IMAGE,
            "docker.m.daocloud.io/apache/doris:all-in-one-4.1.5",
        ]
        for candidate in candidates:
            if run(["docker", "image", "inspect", candidate], check=False).returncode == 0:
                image = candidate
                break
        else:
            raise RuntimeError(
                "Doris image is not available locally. Pull or load "
                f"{DORIS_IMAGE} into Docker first (see docs/f14-f20.md).")
        certs = self.work / "doris-certs"
        certs.mkdir(mode=0o755)
        os.chmod(certs, 0o755)
        for src, dst in [("ca.crt", "ca.pem"), ("doris.crt", "server.crt"),
                         ("doris.key", "server.key")]:
            shutil.copyfile(self.certs / src, certs / dst)
        keystore_password = secrets.token_hex(12)
        openssl("pkcs12", "-export", "-in", certs / "server.crt", "-inkey",
                certs / "server.key", "-certfile", certs / "ca.pem", "-name",
                "doris_ssl_certificate", "-out", certs / "keystore.p12",
                "-passout", f"pass:{keystore_password}")
        os.chmod(certs / "keystore.p12", 0o644)
        for item in certs.iterdir():
            os.chmod(item, 0o644)
        extra = (
            "enable_https = true\n"
            # 8050 is the BE Arrow Flight port inside the all-in-one container.
            "https_port = 8443\n"
            "key_store_path = /opt/flowra-certs/keystore.p12\n"
            f"key_store_password = {keystore_password}\n"
            "key_store_type = PKCS12\n"
            "key_store_alias = doris_ssl_certificate\n"
            "http_port = 8030"
        )
        name = "flowra-f16-doris"
        self.container(name, "--ip", ip, "--hostname", "doris-fe.flowra.test",
                       "-v", f"{certs}:/opt/flowra-certs:ro",
                       "-e", f"FE_CONFIG_EXTRA={extra}", image)
        self.doris_name = name

        def running():
            state = run(["docker", "inspect", "-f", "{{.State.Running}}", name],
                        check=False).stdout.decode().strip()
            if state != "true":
                logs = run(["docker", "logs", "--tail", "40", name], check=False)
                raise RuntimeError("Doris container exited: " +
                                   (logs.stdout + logs.stderr).decode(errors="replace"))
            return True

        wait_until(running, 30, "Doris container")
        https_port = 8443
        wait_until(lambda: self.port_ready(ip, https_port), 240, "Doris HTTPS port")
        wait_until(lambda: self.https_bootstrap(ip, https_port), 60, "Doris HTTPS bootstrap")
        wait_until(lambda: self.port_ready(ip, 9030), 120, "Doris MySQL port")
        wait_until(lambda: run(["docker", "exec", name, "mysql", "-h127.0.0.1", "-P9030",
                                "-uroot", "-N", "-B", "-e", "SELECT 1"],
                               check=False, timeout=15).returncode == 0,
                   120, "Doris SQL")
        # Database objects and the least-privilege plugin account.
        self.doris_exec(name, "CREATE DATABASE IF NOT EXISTS flowra")
        self.doris_exec(
            name, "CREATE TABLE flowra.events(seq BIGINT NOT NULL, event JSON) "
                  "DISTRIBUTED BY HASH(seq) BUCKETS 1 PROPERTIES('replication_num'='1')")
        self.doris_exec(name, f"CREATE USER 'flowra_plugin'@'%' IDENTIFIED BY '{password}'")
        # Stream Load needs LOAD_PRIV; Doris 4.1 has no INSERT_PRIV.
        self.doris_exec(name, "GRANT SELECT_PRIV, LOAD_PRIV ON flowra.* TO 'flowra_plugin'@'%'")
        # The FE redirects Stream Load (307) to the BE's plain-HTTP webserver.
        # Serve a terminate-TLS front for the BE on the Docker gateway address.
        proxy = TlsProxy(self.gateway, self.certs / "doris-proxy.crt",
                         self.certs / "doris-proxy.key", (ip, 8040))
        self.proxies.append(proxy)
        return name, proxy

    def doris_exec(self, name, sql, user="root", password=None):
        env = []
        if password:
            env = ["-e", f"MYSQL_PWD={password}"]
        result = run(["docker", "exec", *env, name, "mysql", "-h127.0.0.1", "-P9030",
                      f"-u{user}", "-N", "-B", "-e", sql], timeout=120)
        return result.stdout.decode()

    def doris_query(self, name, sql):
        return self.doris_exec(name, sql)

    def https_bootstrap(self, ip, port):
        """Verify the FE HTTPS endpoint with the test CA and IP SAN."""
        import ssl
        context = ssl.create_default_context(cafile=str(self.certs / "ca.crt"))
        with socket.create_connection((ip, port), timeout=3) as raw:
            with context.wrap_socket(raw, server_hostname=ip) as tls:
                tls.sendall(b"GET /api/bootstrap HTTP/1.1\r\nHost: doris.internal\r\n"
                            b"Connection: close\r\n\r\n")
                head = tls.recv(64)
                return head.startswith(b"HTTP/1.1 200")

    def tls_handshake(self, ip, port):
        import ssl
        context = ssl.create_default_context(cafile=str(self.certs / "ca.crt"))
        with socket.create_connection((ip, port), timeout=3) as raw:
            with context.wrap_socket(raw, server_hostname=ip):
                return True


class Native:
    """One resident native plugin process speaking native-v1 frames."""

    def __init__(self, binary, env):
        self.proc = subprocess.Popen([str(binary)], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
        self.next_id = 0
        self.err = bytearray()
        threading.Thread(target=self._drain, daemon=True).start()
        self.sel = selectors.DefaultSelector()
        self.sel.register(self.proc.stdout, selectors.EVENT_READ)

    def _drain(self):
        for chunk in iter(lambda: self.proc.stderr.read(4096), b""):
            self.err.extend(chunk)

    def _read(self, n, timeout):
        buf = b""
        end = time.monotonic() + timeout
        while len(buf) < n:
            left = end - time.monotonic()
            if left <= 0:
                raise TimeoutError(f"native frame timeout; stderr={bytes(self.err)[-600:]!r}")
            if not self.sel.select(left):
                raise TimeoutError(f"native frame timeout; stderr={bytes(self.err)[-600:]!r}")
            chunk = os.read(self.proc.stdout.fileno(), n - len(buf))
            if not chunk:
                raise EOFError(f"native plugin exited rc={self.proc.poll()} "
                               f"stderr={bytes(self.err)[-800:]!r}")
            buf += chunk
        return buf

    def call(self, operation, config=None, input=None, timeout=45):
        self.next_id += 1
        request = {"apiVersion": "native-v1", "id": self.next_id, "operation": operation,
                   "config": config or {}, "input": input or {}}
        payload = json.dumps(request).encode()
        self.proc.stdin.write(struct.pack(">I", len(payload)) + payload)
        self.proc.stdin.flush()
        length = struct.unpack(">I", self._read(4, timeout))[0]
        response = json.loads(self._read(length, timeout))
        assert response["id"] == self.next_id and response["apiVersion"] == "native-v1", response
        return response

    def close(self):
        try:
            self.proc.stdin.close()
        except Exception:
            pass
        try:
            self.proc.wait(timeout=15)
        except Exception:
            self.proc.kill()
            self.proc.wait(timeout=10)


class Checks:
    def __init__(self):
        self.passed = []

    def ok(self, name, condition, detail=None):
        if not condition:
            raise AssertionError(f"{name}: {json.dumps(detail, ensure_ascii=False)[:1500]}")
        self.passed.append(name)
        log(f"ok  {name}")

    def error(self, name, response, code):
        self.ok(name, response.get("ok") is False and response.get("error", {}).get("code") == code,
                response)


def batch_digest(stream, body):
    return hashlib.sha256(b"flowra.stream.batch@1\0" + stream.encode() + b"\0" +
                          body.encode()).hexdigest()


def main():
    for needed in ["flowra", "flowra-kafka-source", "flowra-postgres-source", "flowra-doris-sink"]:
        if not (BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {BIN / needed}; build the release bins first")
    if os.name == "nt":
        raise SystemExit("run this script inside WSL/Linux where Docker is available")

    work = Path(tempfile.mkdtemp(prefix="flowra-f16-"))
    services = Services(work)
    checks = Checks()
    started = time.monotonic()
    native = []
    summary = {"checks": checks.passed, "binaries": {}}
    try:
        summary["binaries"] = {name: hashlib.sha256((BIN / name).read_bytes()).hexdigest()
                               for name in ["flowra-kafka-source", "flowra-postgres-source",
                                            "flowra-doris-sink"]}
        log(f"work dir {work}")
        services.make_ca()
        ips = services.create_network()
        pg_password = "f16-" + secrets.token_hex(10)
        pg_plugin_password = "f16-" + secrets.token_hex(10)
        doris_password = "f16-" + secrets.token_hex(10)
        services.leaf("pg", ip=ips["pg"], dns="pg.internal")
        services.leaf("doris", ip=ips["doris"], dns="doris.internal")
        services.leaf("doris-proxy", ip=services.gateway, dns="doris.internal")

        # ---------------- PostgreSQL ------------------------------------
        pg = services.start_postgres(ips["pg"], pg_password)
        log("PostgreSQL ready")
        services.psql(pg, file=ROOT / "ops/stream-batches.sql")
        services.psql(pg, sql="CREATE TABLE public.orders(id bigint primary key, "
                                   "region text, amount int)")
        services.psql(pg, sql="INSERT INTO public.orders VALUES "
                                   "(1,'east',100),(2,'west',250),(3,'north',75)")
        services.psql(pg, file=ROOT / "ops/postgres-cdc.sql",
                      extra=("--set", "source=public.orders"))
        services.psql(pg, sql=f"""
            CREATE ROLE flowra_plugin LOGIN PASSWORD '{pg_plugin_password}';
            GRANT CONNECT ON DATABASE flowra TO flowra_plugin;
            GRANT USAGE ON SCHEMA flowra_cdc, flowra_io TO flowra_plugin;
            GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO flowra_plugin;
            GRANT SELECT, INSERT ON flowra_io.batches TO flowra_plugin;
            GRANT EXECUTE ON FUNCTION flowra_io.limit_batches() TO flowra_plugin;
        """)
        services.psql(pg, sql="INSERT INTO public.orders VALUES (4,'south',400); "
                                   "UPDATE public.orders SET amount = amount + 5 WHERE id = 2; "
                                   "DELETE FROM public.orders WHERE id = 3;")
        status = services.psql(pg, sql="SELECT valid, floor_seq, next_seq FROM flowra_cdc.status").strip()
        checks.ok("pg fixture CDC feed valid with six changes", status.startswith("t|0|6"), status)

        # ---------------- Kafka -----------------------------------------
        kafka = services.start_kafka(ips["kafka"])
        log("Kafka ready")
        topic = "orders"
        services.kafka_topic(topic)
        services.kafka_produce(topic, [
            'k1:{"id":1,"region":"east","amount":100}',
            'k2:{"id":2,"region":"west","amount":250}',
            'k3:{"id":3,"region":"north","amount":75}',
            'k4:{"id":4,"region":"south","amount":400}',
        ], 4)
        checks.ok("kafka mTLS rejects a client without certificate",
                  services.kafka_without_client_cert_is_rejected())

        # ---------------- Doris -----------------------------------------
        doris, doris_proxy = services.start_doris(ips["doris"], doris_password)
        doris_host, https_port = doris_proxy.ip, doris_proxy.port
        log(f"Doris ready; TLS terminator on {doris_host}:{https_port} -> BE 8040")

        # ---------------- profiles + vault ------------------------------
        flowra = str(BIN / "flowra")
        vault_key = work / "vault.key"
        vault = work / "vault.json"
        run([flowra, "security", "vault-keygen", vault_key])
        run([flowra, "security", "vault-init", vault, "--key-file", vault_key])
        for name, value in {
            "pg_user": "flowra_plugin", "pg_password": pg_plugin_password,
            "kafka_key": (services.kafka_secrets / "client.key").read_text(),
            "doris_user": "flowra_plugin", "doris_password": doris_password,
        }.items():
            run([flowra, "security", "vault-set", vault, "--key-file", vault_key,
                 "--name", name], input=(value + "\n").encode())
        ca = str(services.certs / "ca.crt")
        batches = {"host": ips["pg"], "port": 5432, "database": "flowra", "ca": ca,
                   "user_secret": "pg_user", "password_secret": "pg_password"}
        profiles_doc = {"streams": {
            "kafka_src": {"stream": "orders_stream", "batches": batches,
                          "endpoint": {"kind": "kafka", "brokers": [f"{ips['kafka']}:9093"],
                                       "ca": ca, "certificate": str(services.certs / "kafka-client.crt"),
                                       "key_secret": "kafka_key", "topic": topic, "partition": 0}},
            "pg_src": {"stream": "orders_stream", "batches": batches,
                       "endpoint": {"kind": "postgres", "source": dict(batches)}},
            "doris_sink": {"stream": "orders_stream", "batches": batches,
                           "endpoint": {"kind": "doris", "host": doris_host, "port": https_port,
                                        "database": "flowra", "table": "events", "ca": ca,
                                        "user_secret": "doris_user",
                                        "password_secret": "doris_password"}},
            "kafka_wrong_ca": {"stream": "orders_stream", "batches": batches,
                               "endpoint": {"kind": "kafka", "brokers": [f"{ips['kafka']}:9093"],
                                            "ca": str(services.certs / "rogue.crt"),
                                            "certificate": str(services.certs / "kafka-client.crt"),
                                            "key_secret": "kafka_key", "topic": topic, "partition": 0}},
            "pg_wrong_ca": {"stream": "orders_stream", "batches": batches,
                            "endpoint": {"kind": "postgres", "source": dict(batches, ca=str(services.certs / "rogue.crt"))}},
            "pg_loopback": {"stream": "orders_stream", "batches": batches,
                            "endpoint": {"kind": "postgres", "source": dict(batches, host="127.0.0.1")}},
            "doris_wrong_ca": {"stream": "orders_stream", "batches": batches,
                               "endpoint": {"kind": "doris", "host": doris_host, "port": https_port,
                                            "database": "flowra", "table": "events",
                                            "ca": str(services.certs / "rogue.crt"),
                                            "user_secret": "doris_user",
                                            "password_secret": "doris_password"}},
        }}
        profiles = work / "profiles.json"
        profiles.write_text(json.dumps(profiles_doc, indent=1))
        env = dict(os.environ, FLOWRA_NATIVE_PROFILES=str(profiles),
                   FLOWRA_VAULT=str(vault), FLOWRA_VAULT_KEY_FILE=str(vault_key))

        k = Native(BIN / "flowra-kafka-source", env)
        p = Native(BIN / "flowra-postgres-source", env)
        d = Native(BIN / "flowra-doris-sink", env)
        native += [k, p, d]

        # ================= PostgreSQL source ============================
        r = p.call("discover", {"profile": "pg_src"})
        checks.ok("pg discover", r.get("ok") and [f["name"] for f in r["result"]["schema"]] == ["seq", "event"], r)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 10})
        checks.ok("pg read snapshot and changes", r.get("ok"), r)
        recs = r["result"]["records"]
        checks.ok("pg change ops and ordering",
                  [x["seq"] for x in recs] == [0, 1, 2, 3, 4, 5] and
                  [x["event"]["op"] for x in recs] == ["SNAPSHOT", "SNAPSHOT", "SNAPSHOT", "INSERT", "UPDATE", "DELETE"] and
                  recs[4]["event"]["before"]["amount"] == 250 and recs[4]["event"]["after"]["amount"] == 255 and
                  recs[5]["event"]["before"]["id"] == 3 and recs[5]["event"]["after"] is None,
                  [(x["seq"], x["event"]) for x in recs])
        checks.ok("pg read next offset", r["result"]["next"] == 6 and r["result"]["done"] is False, r)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 2})
        checks.ok("pg limit paginates", r.get("ok") and [x["seq"] for x in r["result"]["records"]] == [0, 1] and r["result"]["next"] == 2, r)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 2, "limit": 2})
        checks.ok("pg continues from explicit offset", r.get("ok") and [x["seq"] for x in r["result"]["records"]] == [2, 3] and r["result"]["next"] == 4, r)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 1000, "limit": 2})
        checks.error("pg offset beyond head is a gap", r, "offset_gap")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 0})
        checks.error("pg limit bounds", r, "invalid_limit")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 101})
        checks.error("pg limit upper bound", r, "invalid_limit")
        r = p.call("read", {"profile": "pg_src"}, {})
        checks.error("pg offset required", r, "offset_required")
        r = p.call("read", {"profile": "pg_src"}, {"offset": "0"})
        checks.error("pg offset type", r, "invalid_offset")
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 2, "rangePlan": {}})
        checks.error("pg rangePlan rejected", r, "unsupported_range")
        r = p.call("snapshot", {"profile": "pg_src"}, {"offset": 2, "limit": 3})
        checks.ok("pg snapshot stages shared batch", r.get("ok") and r["result"]["snapshot"]["rows"] == 3
                  and r["result"]["snapshot"]["offset"] == 2 and r["result"]["snapshot"]["next"] == 5, r)
        pg_handle = r["result"]["snapshot"]["handle"]
        pg_digest = r["result"]["snapshot"]["digest"]
        row = services.psql(pg, sql=f"SELECT digest || '|' || body FROM flowra_io.batches "
                                    f"WHERE stream='orders_stream' AND handle='{pg_handle}'").strip()
        stored_digest, _, stored_body = row.partition("|")
        checks.ok("pg staged digest matches body", stored_digest == pg_digest and
                  batch_digest("orders_stream", stored_body) == pg_digest and
                  [x["seq"] for x in json.loads(stored_body)] == [2, 3, 4], row[:300])
        r2 = p.call("snapshot", {"profile": "pg_src"}, {"offset": 2, "limit": 3})
        checks.ok("pg snapshot replay is idempotent", r2.get("ok") and
                  r2["result"]["snapshot"]["handle"] == pg_handle, r2)
        r = p.call("snapshot", {"profile": "pg_src"}, {"offset": 6})
        checks.ok("pg snapshot idle at head", r.get("ok") and r["result"]["snapshot"].get("idle") is True
                  and r["result"]["snapshot"]["next"] == 6, r)
        # TLS verification: a wrong CA must fail, and recovery after an error reconnects.
        r = p.call("read", {"profile": "pg_wrong_ca"}, {"offset": 0, "limit": 1})
        checks.error("pg wrong CA is rejected", r, "database_connection")
        r = p.call("read", {"profile": "pg_loopback"}, {"offset": 0, "limit": 1})
        checks.error("pg loopback host is rejected in production mode", r, "invalid_endpoint")

        # ================= Kafka source =================================
        r = k.call("discover", {"profile": "kafka_src"})
        checks.ok("kafka discover", r.get("ok") and [f["name"] for f in r["result"]["schema"]] == ["seq", "event"], r)
        r = k.call("read", {"profile": "kafka_src"}, {"offset": 0, "limit": 2})
        checks.ok("kafka reads from explicit offset", r.get("ok"), r)
        recs = r["result"]["records"]
        checks.ok("kafka offsets, keys and values",
                  [x["seq"] for x in recs] == [0, 1] and r["result"]["next"] == 2 and
                  [base64.b64decode(x["event"]["keyBase64"]).decode() for x in recs] == ["k1", "k2"] and
                  [json.loads(base64.b64decode(x["event"]["valueBase64"]))["id"] for x in recs] == [1, 2] and
                  all(x["event"]["partition"] == 0 and x["event"]["tombstone"] is False and
                      isinstance(x["event"]["timestamp"], int) for x in recs),
                  [(x["seq"], x["event"]) for x in recs])
        r = k.call("read", {"profile": "kafka_src"}, {"offset": 2, "limit": 10})
        checks.ok("kafka continues to tail", r.get("ok") and [x["seq"] for x in r["result"]["records"]] == [2, 3]
                  and r["result"]["next"] == 4, r)
        r = k.call("read", {"profile": "kafka_src"}, {"offset": 4, "limit": 10})
        checks.ok("kafka at log end returns empty page without advancing",
                  r.get("ok") and r["result"]["records"] == [] and r["result"]["next"] == 4, r)
        r = k.call("read", {"profile": "kafka_src"}, {"offset": 0, "limit": 0})
        checks.error("kafka limit bounds", r, "invalid_limit")
        r = k.call("read", {"profile": "kafka_src"}, {})
        checks.error("kafka offset required", r, "offset_required")
        r = k.call("read", {"profile": "kafka_src"}, {"offset": 0, "limit": 2, "rangePlan": {}})
        checks.error("kafka rangePlan rejected", r, "unsupported_range")
        r = k.call("read", {"profile": "kafka_src"}, {"offset": 2, "limit": 1})
        checks.ok("kafka reconnects after rejected requests", r.get("ok") and
                  r["result"]["records"][0]["seq"] == 2, r)
        r = k.call("snapshot", {"profile": "kafka_src"}, {"offset": 0})
        checks.ok("kafka snapshot stages four records", r.get("ok") and
                  r["result"]["snapshot"]["rows"] == 4 and r["result"]["snapshot"]["next"] == 4, r)
        kafka_handle = r["result"]["snapshot"]["handle"]
        kafka_digest = r["result"]["snapshot"]["digest"]
        row = services.psql(pg, sql=f"SELECT digest || '|' || body FROM flowra_io.batches "
                                    f"WHERE stream='orders_stream' AND handle='{kafka_handle}'").strip()
        stored_digest, _, stored_body = row.partition("|")
        checks.ok("kafka staged digest matches body", stored_digest == kafka_digest and
                  batch_digest("orders_stream", stored_body) == kafka_digest and
                  [x["seq"] for x in json.loads(stored_body)] == [0, 1, 2, 3], row[:300])
        r2 = k.call("snapshot", {"profile": "kafka_src"}, {"offset": 0})
        checks.ok("kafka snapshot replay is idempotent", r2.get("ok") and
                  r2["result"]["snapshot"]["handle"] == kafka_handle, r2)
        r = k.call("snapshot", {"profile": "kafka_src"}, {"offset": 4})
        checks.ok("kafka snapshot idle at log end", r.get("ok") and r["result"]["snapshot"].get("idle") is True, r)
        r = k.call("read", {"profile": "pg_src"})
        checks.error("kafka rejects a postgres profile", r, "profile_kind_mismatch")
        r = k.call("read", {"profile": "kafka_wrong_ca"}, {"offset": 0, "limit": 1})
        checks.ok("kafka wrong CA is rejected", r.get("ok") is False and
                  r["error"]["code"] in ("broker_unavailable", "partition_unavailable", "connector_timeout"), r)

        # ================= Postgres schema guard ========================
        p.close()
        native.remove(p)
        services.psql(pg, sql="ALTER TABLE public.orders ADD COLUMN note text")
        p = Native(BIN / "flowra-postgres-source", env)
        native.append(p)
        r = p.call("read", {"profile": "pg_src"}, {"offset": 0, "limit": 2})
        checks.error("pg schema change blocks reads", r, "schema_changed")

        # ================= Doris sink ===================================
        r = d.call("inspect", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": kafka_handle})
        checks.ok("doris inspect shared batch", r.get("ok") and r["result"]["sink"]["handle"] == kafka_handle
                  and r["result"]["sink"]["rows"] == 4 and r["result"]["sink"]["output"]["level"] == "at_least_once"
                  and r["result"]["sink"]["schemaStatus"] == "unverified", r)
        r = d.call("apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": kafka_handle})
        checks.ok("doris applies kafka batch over HTTPS", r.get("ok") and r["result"]["sink"]["applied"] is True
                  and r["result"]["sink"]["alreadyApplied"] is False and r["result"]["sink"]["rows"] == 4, r)
        rows = services.doris_query(doris, "SELECT COUNT(*) FROM flowra.events").strip()
        checks.ok("doris table has four rows after Stream Load", rows == "4", rows)
        seqs = services.doris_query(doris, "SELECT seq FROM flowra.events ORDER BY seq").strip()
        checks.ok("doris rows keep kafka seq and envelope JSON", seqs.splitlines() == ["0", "1", "2", "3"], seqs)
        envelope = services.doris_query(
            doris, "SELECT JSON_EXTRACT_STRING(event, '$.valueBase64') FROM flowra.events "
                   "WHERE seq = 0").strip()
        checks.ok("doris stored the base64 payload inside the JSON column",
                  envelope == base64.b64encode(b'{"id":1,"region":"east","amount":100}').decode(), envelope)
        # Replaying the same label is not confirmed as success even though Doris deduplicates.
        r = d.call("apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": kafka_handle})
        checks.error("doris duplicate label is not confirmed", r, "commit_unknown")
        rows = services.doris_query(doris, "SELECT COUNT(*) FROM flowra.events").strip()
        checks.ok("doris label replay does not duplicate rows", rows == "4", rows)
        r = d.call("apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": pg_handle})
        checks.ok("doris applies postgres batch", r.get("ok") and r["result"]["sink"]["rows"] == 3, r)
        rows = services.doris_query(doris, "SELECT COUNT(*) FROM flowra.events").strip()
        checks.ok("doris table now has seven rows", rows == "7", rows)
        events = services.doris_query(
            doris, "SELECT seq, JSON_EXTRACT_STRING(event, '$.op') FROM flowra.events "
                   "WHERE JSON_EXTRACT_STRING(event, '$.op') IS NOT NULL ORDER BY seq").strip()
        checks.ok("doris rows keep postgres change ops", events.splitlines() ==
                  ["2\tSNAPSHOT", "3\tINSERT", "4\tUPDATE"], events)
        # A strict target rejects rows without the required column; nothing may be confirmed.
        services.doris_exec(doris, "CREATE TABLE flowra.strict_events(seq BIGINT NOT NULL, "
                                   "event JSON, region VARCHAR(16) NOT NULL) DISTRIBUTED BY HASH(seq) "
                                   "BUCKETS 1 PROPERTIES('replication_num'='1')")
        strict_profile = "doris_strict"
        profiles_doc["streams"][strict_profile] = {
            "stream": "orders_stream", "batches": batches,
                         "endpoint": {"kind": "doris", "host": doris_host, "port": https_port,
                                      "database": "flowra", "table": "strict_events", "ca": ca,
                         "user_secret": "doris_user", "password_secret": "doris_password"}}
        profiles.write_text(json.dumps(profiles_doc, indent=1))
        d.close()
        native.remove(d)
        d = Native(BIN / "flowra-doris-sink", env)
        native.append(d)
        r = d.call("apply", {"profile": "doris_strict", "schema_policy": "block"}, {"batch": kafka_handle})
        checks.ok("doris filtered rows never confirm", r.get("ok") is False and
                  r["error"]["code"] in ("partial_load", "commit_unknown"), r)
        rows = services.doris_query(doris, "SELECT COUNT(*) FROM flowra.strict_events").strip()
        checks.ok("doris strict table stayed empty", rows == "0", rows)
        # Corrupt / unknown shared batches are rejected before contacting Doris.
        corrupt_handle = "b" * 32
        corrupt_body = '[{"seq":1,"event":{"op":"INSERT"}}]'
        services.psql(pg, sql=f"INSERT INTO flowra_io.batches(stream,handle,digest,body) VALUES "
                              f"('orders_stream','{corrupt_handle}','{corrupt_handle + '0' * 32}','{corrupt_body}')")
        r = d.call("apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": corrupt_handle})
        checks.error("doris rejects a batch whose digest does not match", r, "corrupt_batch")
        r = d.call("apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": "c" * 32})
        checks.error("doris rejects an unknown batch", r, "unknown_batch")
        r = d.call("apply", {"profile": "doris_sink", "schema_policy": "block"}, {"batch": "not-hex"})
        checks.error("doris rejects malformed handles", r, "invalid_handle")
        r = d.call("apply", {"profile": "doris_sink"}, {"batch": kafka_handle})
        checks.error("doris requires the blocking schema policy", r, "unsupported_operation")
        r = d.call("apply", {"profile": "doris_wrong_ca", "schema_policy": "block"}, {"batch": pg_handle})
        checks.error("doris wrong CA never confirms", r, "commit_unknown")
        rows = services.doris_query(doris, "SELECT COUNT(*) FROM flowra.events").strip()
        checks.ok("failed applies left the target unchanged", rows == "7", rows)

        summary["checks"] = checks.passed
        summary["durationSeconds"] = round(time.monotonic() - started, 1)
        summary["services"] = {"postgres": ips["pg"], "kafka": ips["kafka"], "doris": ips["doris"],
                               "dorisHttpsPort": https_port, "kafkaTopic": topic,
                               "network": services.name}
        summary["ok"] = True
        print(json.dumps({"ok": True, "checks": len(checks.passed),
                          "durationSeconds": summary["durationSeconds"]}))
    finally:
        for plugin in native:
            plugin.close()
        if not summary.get("ok"):
            summary["checks"] = checks.passed
            summary["ok"] = False
        if SUMMARY:
            Path(SUMMARY).write_text(json.dumps(summary, indent=1) + "\n")
        services.close()


if __name__ == "__main__":
    main()
