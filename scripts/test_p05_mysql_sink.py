#!/usr/bin/env python3
"""Disposable real-service fixture for the P05 Rust MySQL target connector.

Starts source and target MySQL 8.0 containers with a shared PostgreSQL 16
metadata store, RustFS objects and encrypted vault profile references. Source
batches are produced by the Rust source connector and consumed by the Rust
target connector; no local source stage or Python plugin is involved.
"""

from __future__ import annotations

import importlib.util
import json
import os
import secrets
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RELEASE = os.environ.get("FLOWRA_P05_RELEASE") == "1"
PROFILE = "release" if RELEASE else "debug"
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
BIN = Path(os.environ.get("FLOWRA_P05_BIN_DIR", TARGET / PROFILE)).resolve()


def load_fixture():
    spec = importlib.util.spec_from_file_location(
        "flowra_p04_fixture", ROOT / "scripts/test_p04_mysql_source.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.BIN = BIN
    return module


p04 = load_fixture()


def with_services(scenario, *, expose_test_sql=False, topology=None) -> None:
    if os.name == "nt":
        raise SystemExit("run this script in WSL/Linux where Docker is available")
    if p04.BIN != BIN:
        p04.BIN = BIN
    if os.environ.get("FLOWRA_P05_SKIP_BUILD") != "1":
        p04.run(
            [
                "cargo",
                "build",
                *(["--release"] if RELEASE else []),
                "--locked",
                "-p",
                "flowra",
                "-p",
                "flowra-mysql-source",
                "-p",
                "flowra-mysql-sink",
                "--bins",
            ],
            cwd=ROOT,
            timeout=1800,
        )
    flowra = BIN / "flowra"
    source_plugin = BIN / "flowra-mysql-source"
    sink_plugin = BIN / "flowra-mysql-sink"
    for binary in [flowra, source_plugin, sink_plugin]:
        if not binary.is_file():
            raise RuntimeError(f"missing Linux binary {binary}; build bins first")

    workspace = Path(tempfile.mkdtemp(prefix="flowra-p05-"))
    services = []
    try:
        pki = workspace / "pki"
        rogue = workspace / "rogue"
        tls = workspace / "tls"
        tls.mkdir()
        security = p04.security
        security(["pki-init", str(pki), "--name", "Flowra P05 MySQL CA", "--validity-days", "2"])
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
        security(["pki-init", str(rogue), "--name", "Wrong P05 CA", "--validity-days", "2"])
        for args in [
            ["x509", "-inform", "DER", "-in", str(pki / "nodes/mysql.der"), "-out", str(tls / "server-cert.pem")],
            ["pkey", "-inform", "DER", "-in", str(pki / "nodes/mysql.key"), "-out", str(tls / "server-key.pem")],
            ["x509", "-inform", "DER", "-in", str(pki / "ca.der"), "-out", str(tls / "ca.pem")],
            ["x509", "-inform", "DER", "-in", str(rogue / "ca.der"), "-out", str(tls / "wrong-ca.pem")],
        ]:
            p04.run(["openssl", *args])
        os.chmod(tls / "server-key.pem", 0o644)

        root_password = "p05-root-" + secrets.token_hex(16)
        pg_password = "p05-pg-" + secrets.token_hex(16)
        app_user = "flowra_p05"
        app_password = "p05-app-" + secrets.token_hex(16)
        s3_access = "p05-access-" + secrets.token_hex(8)
        s3_secret = "p05-secret-" + secrets.token_hex(16)
        bucket = "flowrap05"

        if topology:
            postgres, pg_port, s3_port = topology.storage(
                workspace, pki, pg_password, s3_access, s3_secret, bucket)
        else:
            rustfs, s3_port = p04.start_rustfs(s3_access, s3_secret, bucket)
            services.append(rustfs)
            postgres, pg_port = p04.start_postgres(pg_password)
            services.append(postgres)
        source_mysql, source_port = p04.start_mysql(
            "flowra-p05-source-" + secrets.token_hex(4), tls, root_password
        )
        services.append(source_mysql)
        target_mysql, target_port = p04.start_mysql(
            "flowra-p05-target-" + secrets.token_hex(4), tls, root_password
        )
        services.append(target_mysql)

        sql = (
            "CREATE DATABASE flowra_p05 CHARACTER SET utf8mb4;\n"
            f"CREATE USER '{app_user}'@'%' IDENTIFIED BY '{app_password}' REQUIRE SSL;\n"
            f"GRANT ALL PRIVILEGES ON flowra_p05.* TO '{app_user}'@'%';\n"
            f"GRANT REPLICATION CLIENT, REPLICATION SLAVE, RELOAD, BINLOG_ADMIN ON *.* TO '{app_user}'@'%';\n"
            "FLUSH PRIVILEGES;\n"
        ).encode()
        for server in [source_mysql, target_mysql]:
            p04.run(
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

        def profile(mysql_port: int, ca: str = "ca.pem"):
            return {
                "mode": "development",
                "mysql": {
                    "host": "127.0.0.1",
                    "port": mysql_port,
                    "user_secret": "mysql-user",
                    "password_secret": "mysql-password",
                    "database": "flowra_p05",
                    "ssl_mode": "verify_full",
                    "ca_cert": str(tls / ca),
                    "server_name": "mysql.internal",
                    "connect_timeout_ms": 10000,
                },
                "state": {
                    "backend": "postgres",
                    "host": "127.0.0.1",
                    "port": pg_port,
                    "user_secret": "pg-user",
                    "password_secret": "pg-password",
                    "database": "postgres",
                    "ssl_mode": "disable",
                    "connect_timeout_ms": 10000,
                    "migrate": True,
                },
                "objects": {
                    "endpoint": f"http://127.0.0.1:{s3_port}",
                    "region": "us-east-1",
                    "bucket": bucket,
                    "prefix": "p05",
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
                "source": profile(source_port),
                "target": profile(target_port),
                "target_wrong_ca": profile(target_port, ca="wrong-ca.pem"),
            }
        }
        if topology:
            topology.connect(profiles["profiles"], source_mysql, target_mysql, tls)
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
                "FLOWRA_P05_PLUGIN_BIN": str(sink_plugin),
                "FLOWRA_P05_SOURCE_PLUGIN_BIN": str(source_plugin),
                "FLOWRA_P05_SOURCE_PROFILE": "source",
                "FLOWRA_P05_TARGET_PROFILE": "target",
                "FLOWRA_P05_WRONG_CA_PROFILE": "target_wrong_ca",
            }
        )
        if os.environ.get("FLOWRA_P05_BENCH") == "1":
            env.update(
                {
                    "FLOWRA_P05_BENCH_MYSQL_PORT": str(target_port),
                    "FLOWRA_P05_BENCH_MYSQL_USER": app_user,
                    "FLOWRA_P05_BENCH_MYSQL_PASSWORD": app_password,
                    "FLOWRA_P05_BENCH_DATABASE": "flowra_p05",
                    "FLOWRA_P05_BENCH_MYSQL_CA": str(tls / "ca.pem"),
                    "FLOWRA_P05_BENCH_PROFILE_FILE": str(workspace / "bench_profiles.json"),
                }
            )
        if expose_test_sql:
            def sql(side, statement):
                if side == "metadata":
                    result = p04.run(
                        ["docker", "exec", "-i", postgres.name, "psql", "-XAt",
                         "-v", "ON_ERROR_STOP=1", "-U", "flowra", "-d", "postgres"],
                        input_data=statement.encode(),
                    )
                    return result.stdout.decode().strip()
                server = {"source": source_mysql, "target": target_mysql}[side]
                result = p04.run(
                    ["docker", "exec", "-i", "-e", "MYSQL_PWD", server.name,
                     "mysql", "-uroot", "-NB", "flowra_p05"],
                    input_data=statement.encode(),
                    env=dict(os.environ, MYSQL_PWD=root_password),
                )
                return result.stdout.decode().strip()

            scenario(env, sql)
        else:
            scenario(env)
    finally:
        for service in reversed(services):
            service.remove()
        shutil.rmtree(workspace, ignore_errors=True)


def live(env):
    env.pop("FLOWRA_P05_ROOT_PASSWORD", None)
    args = [
        "cargo",
        "test",
        *(["--release"] if RELEASE else []),
        "--locked",
        "-p",
        "flowra-mysql-sink",
        "--test",
        "live",
        "--",
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]
    result = p04.run(args, check=False, timeout=3600, env=env, cwd=ROOT)
    sys.stdout.buffer.write(result.stdout)
    sys.stderr.buffer.write(result.stderr)
    if result.returncode != 0 or b"test result: ok." not in result.stdout:
        raise RuntimeError("P05 sink live suite failed")
    if b"live_01" not in result.stdout:
        raise RuntimeError("missing P05 live sink scenarios")
    if env.get("FLOWRA_P05_HEAVY") == "1":
        heavy = p04.run(
            [
                "cargo",
                "test",
                *(["--release"] if RELEASE else []),
                "--locked",
                "-p",
                "flowra-mysql-sink",
                "--test",
                "heavy",
                "--",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ],
            check=False,
            timeout=3600,
            env=env,
            cwd=ROOT,
        )
        sys.stdout.buffer.write(heavy.stdout)
        sys.stderr.buffer.write(heavy.stderr)
        if heavy.returncode != 0 or b"P05_HEAVY {" not in heavy.stdout:
            raise RuntimeError("P05 sink heavy suite failed or missing report")
    if env.get("FLOWRA_P05_BENCH") == "1":
        rust = p04.run(
            [
                "cargo",
                "test",
                *(["--release"] if RELEASE else []),
                "--locked",
                "-p",
                "flowra-mysql-sink",
                "--test",
                "bench",
                "--",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ],
            check=False,
            timeout=3600,
            env=env,
            cwd=ROOT,
        )
        sys.stdout.buffer.write(rust.stdout)
        sys.stderr.buffer.write(rust.stderr)
        marker = b"P05_BENCH_RUST "
        if rust.returncode != 0 or marker not in rust.stdout:
            raise RuntimeError("P05 Rust benchmark failed or missing report")
        rust_metrics = json.loads(rust.stdout.split(marker, 1)[1].splitlines()[0])

        python = p04.run(
            [sys.executable, "-B", str(ROOT / "scripts/bench_p05_python.py")],
            check=False,
            timeout=3600,
            env=env,
            cwd=ROOT,
        )
        sys.stdout.buffer.write(python.stdout)
        sys.stderr.buffer.write(python.stderr)
        py_marker = b"P05_BENCH_PYTHON "
        if python.returncode != 0 or py_marker not in python.stdout:
            raise RuntimeError("P05 Python baseline benchmark failed or missing report")
        py_metrics = json.loads(python.stdout.split(py_marker, 1)[1].splitlines()[0])
        report = {
            "rust": rust_metrics,
            "python_f13_baseline": py_metrics,
            "ratios": {
                "base_rows_throughput": rust_metrics["base_rows_per_second"]
                / py_metrics["base_rows_per_second"],
                "incremental_changes_throughput": rust_metrics[
                    "incremental_changes_per_second"
                ]
                / py_metrics["incremental_changes_per_second"],
                "combined_items_throughput": (
                    (rust_metrics["base_rows"] + rust_metrics["incremental_changes_total"])
                    / (
                        rust_metrics["base_seconds"]
                        + sum(rust_metrics["incremental_seconds"])
                    )
                )
                / (
                    (py_metrics["base_rows"] + py_metrics["incremental_changes_total"])
                    / (
                        py_metrics["base_seconds"]
                        + sum(py_metrics["incremental_seconds"])
                    )
                ),
            },
        }
        print("P05_BENCH " + json.dumps(report))
        out = env.get("FLOWRA_P05_BENCH_OUT")
        if out:
            Path(out).write_text(json.dumps(report, indent=2) + "\n")
        if report["ratios"]["combined_items_throughput"] < 5.0:
            raise RuntimeError("P05 sink throughput is below 5x the F13 baseline")
    print(json.dumps({"ok": True, "scenario": "P05 sink live", "profile": PROFILE}))


if __name__ == "__main__":
    try:
        with_services(live)
    except Exception as error:
        print(f"P05 MYSQL SINK FAILED: {error}", file=sys.stderr)
        sys.exit(1)
