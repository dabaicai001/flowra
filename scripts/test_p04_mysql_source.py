#!/usr/bin/env python3
"""P04 real-service verification for the Rust MySQL source connector.

Starts disposable MySQL 8.0 (TLS with a Flowra-issued server certificate,
ROW/FULL binlog, FULL metadata, GTID) and RustFS containers, stores all
credentials in the P03 encrypted vault, writes a non-secret Worker profile
file, and runs the ignored Rust live suite:

  * custom-CA TLS verification (wrong CA explicitly rejected);
  * consistent parallel sharded snapshot while transactions keep modifying
    rows, streaming into content-addressed shared objects;
  * native binlog replay, transaction reassembly, position/GTID tracking,
    bounded batches, large single transaction and idempotent parent/child
    handles verified key-by-key against MySQL;
  * schema DDL tracking, explicit quota failure with the parent retained,
    and purged-log gap detection;
  * a 128 MiB snapshot interrupted after its first object and restarted;
  * retry across 65 binlog ranges with 104,000 ordered changes;
  * native-v1 plugin frames over stdin/stdout with vault-backed credentials.

Run from WSL/Linux with Docker and a Linux Cargo build. Pass
FLOWRA_P04_HEAVY=1 to also run the 1,000,001-row / >=256 MiB transaction
stress case.

Use FLOWRA_P04_PRESSURE=smoke or ten-minutes to run only the fresh-write
and interrupted-upload scenario in a new isolated database.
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

ROOT = Path(__file__).resolve().parents[1]
RELEASE = os.environ.get("FLOWRA_P04_RELEASE") == "1"
PROFILE = "release" if RELEASE else "debug"
TARGET = Path(os.getenv("CARGO_TARGET_DIR", ROOT / "target"))
BIN = Path(os.environ.get("FLOWRA_P04_BIN_DIR", TARGET / PROFILE)).resolve()


def io_limits(mib_per_second):
    """Only the P12 noisy neighbor has an explicit backing device budget."""
    device = os.getenv("FLOWRA_P04_HEAVY_DEVICE")
    if not device:
        return []
    if os.getenv("FLOWRA_P04_HEAVY") != "1" or not Path(device).is_block_device():
        raise ValueError("expected a block device for P12 heavy services")
    return ["--device-write-bps", f"{device}:{mib_per_second}mb"]


def verify_io(service, mib_per_second):
    device = os.getenv("FLOWRA_P04_HEAVY_DEVICE")
    if not device:
        return
    dev = Path(device).stat().st_rdev
    key = f"{os.major(dev)}:{os.minor(dev)}"
    pid = int(run(["docker", "inspect", "-f", "{{.State.Pid}}", service.name]).stdout)
    group = Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::/")
    root = Path("/sys/fs/cgroup") / group
    entries = [line.split() for line in (root / "io.max").read_text().splitlines()]
    if not any(row[0] == key and f"wbps={mib_per_second << 20}" in row for row in entries):
        raise RuntimeError("P12 neighbor write cap missing")
    if not any(line.startswith(key + " ") and "wbytes=0 " not in line
               for line in (root / "io.stat").read_text().splitlines()):
        raise RuntimeError("P12 neighbor writes not attributed to capped device")


def run(command, *, input_data=None, check=True, timeout=120, env=None, cwd=None):
    result = subprocess.run(
        command,
        input=input_data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        check=False,
        env=env,
        cwd=cwd,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"command failed ({result.returncode}): {command}\n"
            f"stdout={result.stdout.decode(errors='replace')[-4000:]}\n"
            f"stderr={result.stderr.decode(errors='replace')[-4000:]}"
        )
    return result


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_until(probe, seconds: float, label: str) -> None:
    deadline = time.monotonic() + seconds
    last: object = None
    while time.monotonic() < deadline:
        try:
            last = probe()
            if last:
                return
        except Exception as error:  # noqa: BLE001
            last = error
        time.sleep(0.4)
    raise RuntimeError(f"{label} did not become ready: {last!r}")


def wait_tcp(port: int, seconds: float, label: str) -> None:
    def probe():
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True

    wait_until(probe, seconds, label)


def security(args, *, stdin=None):
    result = run([str(BIN / "flowra"), "security", *args], input_data=stdin)
    return json.loads(result.stdout.decode())


class Docker:
    def __init__(self, name: str):
        self.name = name

    def remove(self) -> None:
        subprocess.run(
            ["docker", "rm", "-f", self.name],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )


def start_rustfs(access: str, secret: str, bucket: str) -> tuple[Docker, int]:
    service = Docker("flowra-p04-s3-" + secrets.token_hex(4))
    port = free_port()
    env = dict(os.environ)
    env.update(
        {
            "RUSTFS_ACCESS_KEY": access,
            "RUSTFS_SECRET_KEY": secret,
            "RUSTFS_ADDRESS": "0.0.0.0:9000",
            "RUSTFS_CONSOLE_ENABLE": "false",
        }
    )
    try:
        run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                *io_limits(4),
                "--name",
                service.name,
                "-e",
                "RUSTFS_ACCESS_KEY",
                "-e",
                "RUSTFS_SECRET_KEY",
                "-e",
                "RUSTFS_ADDRESS",
                "-e",
                "RUSTFS_CONSOLE_ENABLE",
                "-p",
                f"127.0.0.1:{port}:9000",
                "rustfs/rustfs:latest",
            ],
            env=env,
        )
        wait_tcp(port, 40, "RustFS")

        def create_bucket():
            probe = run(
                [
                    "curl",
                    "-sS",
                    "-o",
                    "/dev/null",
                    "-w",
                    "%{http_code}",
                    "--aws-sigv4",
                    "aws:amz:us-east-1:s3",
                    "--user",
                    f"{access}:{secret}",
                    "-X",
                    "PUT",
                    f"http://127.0.0.1:{port}/{bucket}",
                ],
                check=False,
            )
            return probe.stdout.decode().strip().startswith("2")

        wait_until(create_bucket, 40, "RustFS bucket")
        verify_io(service, 4)
    except Exception:
        service.remove()
        raise
    return service, port


def start_mysql(
    name: str,
    tls: Path,
    root_password: str,
    *,
    server_id: int = 1,
    extra_args: list[str] | None = None,
) -> tuple[Docker, int]:
    service = Docker(name)
    port = free_port()
    try:
        run(
            [
                "docker",
                "run",
                "-d",
                *io_limits(8),
                "--name",
                name,
                "-e",
                "MYSQL_ROOT_PASSWORD",
                "-e",
                "MYSQL_ROOT_HOST=%",
                "-p",
                f"127.0.0.1:{port}:3306",
                "-v",
                f"{tls}:/etc/mysql/tls:ro",
                "mysql:8.0",
                f"--server-id={server_id}",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                "--binlog-row-metadata=FULL",
                "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON",
                "--binlog-transaction-compression=OFF",
                "--binlog-expire-logs-seconds=3600",
                "--max-allowed-packet=268435456",
                "--require-secure-transport=ON",
                "--ssl-ca=/etc/mysql/tls/ca.pem",
                "--ssl-cert=/etc/mysql/tls/server-cert.pem",
                "--ssl-key=/etc/mysql/tls/server-key.pem",
                *(extra_args or []),
            ],
            env=dict(os.environ, MYSQL_ROOT_PASSWORD=root_password),
            timeout=120,
        )

        def ready():
            ping = run(
                [
                    "docker",
                    "exec",
                    "-e",
                    "MYSQL_PWD",
                    name,
                    "mysql",
                    "--protocol=tcp",
                    "-uroot",
                    "-e",
                    "SELECT 1",
                ],
                check=False,
                env=dict(os.environ, MYSQL_PWD=root_password),
                timeout=10,
            )
            return ping.returncode == 0

        wait_until(ready, 120, "MySQL readiness")
        verify_io(service, 8)
    except Exception:
        logs = run(["docker", "logs", name], check=False, timeout=20)
        print(logs.stderr.decode(errors="replace")[-3000:], file=sys.stderr)
        service.remove()
        raise
    return service, port


def start_postgres(password: str) -> tuple[Docker, int]:
    service = Docker("flowra-p04-pg-" + secrets.token_hex(4))
    port = free_port()
    env = dict(os.environ)
    env["POSTGRES_PASSWORD"] = password
    try:
        run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                service.name,
                "-e",
                "POSTGRES_USER=flowra",
                "-e",
                "POSTGRES_DB=postgres",
                "-e",
                "POSTGRES_PASSWORD",
                "-p",
                f"127.0.0.1:{port}:5432",
                "postgres:16-alpine",
            ],
            env=env,
        )

        def ready():
            return (
                run(
                    [
                        "docker",
                        "exec",
                        service.name,
                        "pg_isready",
                        "-h",
                        "127.0.0.1",
                        "-U",
                        "flowra",
                        "-d",
                        "postgres",
                    ],
                    check=False,
                    timeout=10,
                ).returncode
                == 0
            )

        wait_until(ready, 90, "PostgreSQL readiness")
    except Exception:
        service.remove()
        raise
    return service, port


def with_services(scenario) -> None:
    if os.name == "nt":
        raise SystemExit("run this script in WSL/Linux where Docker is available")
    for tool in ["docker", "openssl", "cargo", "curl"]:
        if shutil.which(tool) is None:
            raise RuntimeError(f"{tool} is required")
    if os.environ.get("FLOWRA_P04_SKIP_BUILD") != "1":
        run(
            [
                "cargo",
                "build",
                *(["--release"] if RELEASE else []),
                "--locked",
                "-p",
                "flowra",
                "-p",
                "flowra-mysql-source",
                "--bins",
            ],
            cwd=ROOT,
            timeout=1800,
        )
    flowra = BIN / "flowra"
    plugin_bin = BIN / "flowra-mysql-source"
    cli_bin = BIN / "flowra-mysql-source-cli"
    for binary in [flowra, plugin_bin, cli_bin]:
        if not binary.is_file():
            raise RuntimeError(f"missing Linux binary {binary}; build bins first")

    workspace = Path(tempfile.mkdtemp(prefix="flowra-p04-"))
    services: list[Docker] = []
    try:
        pki = workspace / "pki"
        rogue = workspace / "rogue"
        tls = workspace / "tls"
        tls.mkdir()
        security(["pki-init", str(pki), "--name", "Flowra P04 MySQL CA", "--validity-days", "2"])
        security(
            [
                "pki-issue",
                str(pki),
                "--node",
                "mysql",
                "--role",
                "worker",
                "--dns",
                "mysql.internal",
                "--ip",
                "127.0.0.1",
                "--validity-days",
                "2",
            ]
        )
        security(["pki-init", str(rogue), "--name", "Wrong P04 CA", "--validity-days", "2"])
        for args in [
            ["x509", "-inform", "DER", "-in", str(pki / "nodes/mysql.der"), "-out", str(tls / "server-cert.pem")],
            ["pkey", "-inform", "DER", "-in", str(pki / "nodes/mysql.key"), "-out", str(tls / "server-key.pem")],
            ["x509", "-inform", "DER", "-in", str(pki / "ca.der"), "-out", str(tls / "ca.pem")],
            ["x509", "-inform", "DER", "-in", str(rogue / "ca.der"), "-out", str(tls / "wrong-ca.pem")],
        ]:
            run(["openssl", *args])
        os.chmod(tls / "server-key.pem", 0o644)

        root_password = "p04-root-" + secrets.token_hex(16)
        pg_password = "p04-pg-" + secrets.token_hex(16)
        app_user = "flowra_p04"
        app_password = "p04-app-" + secrets.token_hex(16)
        s3_access = "p04-access-" + secrets.token_hex(8)
        s3_secret = "p04-secret-" + secrets.token_hex(16)
        bucket = "flowrap04"

        rustfs, s3_port = start_rustfs(s3_access, s3_secret, bucket)
        services.append(rustfs)
        postgres, pg_port = start_postgres(pg_password)
        services.append(postgres)
        mysql, mysql_port = start_mysql("flowra-p04-mysql-" + secrets.token_hex(4), tls, root_password)
        services.append(mysql)
        encrypted_mysql, encrypted_port = start_mysql(
            "flowra-p04-mysql-enc-" + secrets.token_hex(4),
            tls,
            root_password,
            server_id=2,
            extra_args=[
                "--binlog-encryption=ON",
                "--early-plugin-load=keyring_file.so",
                "--keyring_file_data=/var/lib/mysql-keyring/keyring",
            ],
        )
        services.append(encrypted_mysql)

        sql = (
            "CREATE DATABASE flowra_p04 CHARACTER SET utf8mb4;\n"
            f"CREATE USER '{app_user}'@'%' IDENTIFIED BY '{app_password}' REQUIRE SSL;\n"
            f"GRANT ALL PRIVILEGES ON flowra_p04.* TO '{app_user}'@'%';\n"
            f"GRANT REPLICATION CLIENT, REPLICATION SLAVE, RELOAD, BINLOG_ADMIN, SYSTEM_VARIABLES_ADMIN ON *.* TO '{app_user}'@'%';\n"
            "FLUSH PRIVILEGES;\n"
        ).encode()
        for server in [mysql, encrypted_mysql]:
            run(
                [
                    "docker",
                    "exec",
                    "-i",
                    "-e",
                    "MYSQL_PWD",
                    server.name,
                    "mysql",
                    "-uroot",
                ],
                input_data=sql,
                env=dict(os.environ, MYSQL_PWD=root_password),
            )

        vault_key = workspace / "vault.key"
        vault = workspace / "vault.json"
        security(["vault-keygen", str(vault_key)])
        security(["vault-init", str(vault), "--key-file", str(vault_key)])
        for name, value in [
            ("mysql-user", app_user),
            ("mysql-password", app_password),
            ("pg-user", "flowra"),
            ("pg-password", pg_password),
            ("s3-access", s3_access),
            ("s3-secret", s3_secret),
        ]:
            security(
                ["vault-set", str(vault), "--key-file", str(vault_key), "--name", name],
                stdin=(value + "\n").encode(),
            )
        for secret in [app_password, pg_password, s3_access, s3_secret]:
            if secret.encode() in vault.read_bytes():
                raise AssertionError("plaintext secret leaked into vault file")

        def profile(
            ssl_mode: str = "verify_full",
            ca: str = "ca.pem",
            mode: str = "development",
            migrate: bool = True,
            host: str = "127.0.0.1",
            port: int = mysql_port,
        ):
            return {
                "mode": mode,
                "mysql": {
                    "host": host,
                    "port": port,
                    "user_secret": "mysql-user",
                    "password_secret": "mysql-password",
                    "database": "flowra_p04",
                    "ssl_mode": ssl_mode,
                    "ca_cert": str(tls / ca),
                    "server_name": "mysql.internal",
                    "connect_timeout_ms": 10000,
                },
                "state": {
                    "backend": "postgres",
                    "host": host,
                    "port": pg_port,
                    "user_secret": "pg-user",
                    "password_secret": "pg-password",
                    "database": "postgres",
                    "ssl_mode": "disable",
                    "connect_timeout_ms": 10000,
                    "migrate": migrate,
                },
                "objects": {
                    "endpoint": f"http://127.0.0.1:{s3_port}",
                    "region": "us-east-1",
                    "bucket": bucket,
                    "prefix": "p04",
                    "access_key_secret": "s3-access",
                    "secret_key_secret": "s3-secret",
                    "allow_insecure_http": True,
                    "max_object_bytes": 4294967296,
                    "multipart_threshold": 8388608,
                    "part_size": 8388608,
                    "request_timeout_ms": 30000,
                },
            }

        profiles = {
            "profiles": {
                "flowra": profile(),
                "flowra-encrypted": profile(port=encrypted_port),
                "wrongca": profile(ca="wrong-ca.pem"),
                "insecure-production": profile(
                    ssl_mode="disable",
                    mode="production",
                    migrate=False,
                    host="mysql.internal",
                ),
            }
        }
        profiles_path = workspace / "profiles.json"
        profiles_path.write_text(json.dumps(profiles, indent=2))
        os.chmod(profiles_path, 0o600)
        if any(secret in profiles_path.read_text() for secret in [app_password, pg_password, s3_access, s3_secret]):
            raise AssertionError("plaintext secret leaked into profile file")

        env = os.environ.copy()
        env.update(
            {
                "FLOWRA_NATIVE_PROFILES": str(profiles_path),
                "FLOWRA_VAULT": str(vault),
                "FLOWRA_VAULT_KEY_FILE": str(vault_key),
                "FLOWRA_P04_PLUGIN_BIN": str(plugin_bin),
                "FLOWRA_P04_CLI_BIN": str(cli_bin),
                "FLOWRA_P04_MYSQL_PORT": str(mysql_port),
                "FLOWRA_P04_MYSQL_CONTAINER": mysql.name,
                "FLOWRA_P04_ROOT_PASSWORD": root_password,
            }
        )
        scenario(env)
    finally:
        for service in reversed(services):
            service.remove()
        shutil.rmtree(workspace, ignore_errors=True)


def live(env):
    env.pop("FLOWRA_P04_ROOT_PASSWORD")
    pressure = env.get("FLOWRA_P04_PRESSURE")
    if pressure:
        if pressure not in {"smoke", "ten-minutes"}:
            raise ValueError("expected smoke or ten-minutes")
        result = run(
            [
                "cargo", "test", *(["--release"] if RELEASE else []),
                "--locked", "-p", "flowra-mysql-source", "--test", "pressure",
                "--", "--ignored", "--nocapture",
            ],
            check=False, timeout=1800, env=env, cwd=ROOT,
        )
        sys.stdout.buffer.write(result.stdout)
        sys.stderr.buffer.write(result.stderr)
        if result.returncode or b"P04_PRESSURE {" not in result.stdout:
            raise RuntimeError("P04 pressure test failed or missing report")
        return
    heavy = env.get("FLOWRA_P04_HEAVY") == "1"
    result = run(
        [
            "cargo", "test", *(["--release"] if RELEASE else []),
            "--locked", "-p", "flowra-mysql-source", "--test", "live", "--",
            "--ignored", "--nocapture", "--test-threads=1",
            *([] if heavy else ["--skip", "live_05_heavy"]),
        ],
        check=False, timeout=3600, env=env, cwd=ROOT,
    )
    sys.stdout.buffer.write(result.stdout)
    sys.stderr.buffer.write(result.stderr)
    if result.returncode != 0 or b"live_06_rotated_binlog_quota_retry_and_exact_resume" not in result.stdout:
        raise RuntimeError("P04 live suite failed")
    if heavy and b"live_05_heavy_million_rows_and_256mib_transaction" not in result.stdout:
        raise RuntimeError("missing heavy P04 test")
    print(json.dumps({"ok": True, "scenario": "P04 live", "heavy": heavy, "profile": PROFILE}))


if __name__ == "__main__":
    try:
        with_services(live)
    except Exception as error:
        print(f"P04 MYSQL SOURCE FAILED: {error}", file=sys.stderr)
        sys.exit(1)
