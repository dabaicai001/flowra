#!/usr/bin/env python3
"""P03 real MySQL 8 TLS, custom CA/server-name and credential rotation test.

Starts a disposable mysql:8.0 container with a Flowra-issued server
certificate mounted from an isolated temporary directory, stores database
credentials in the AES-256-GCM vault, and runs the ignored Rust live test
`mysql_tls_custom_ca_and_credential_rotation_rebuild_pool`.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN_DIR = Path(os.environ.get("FLOWRA_BIN_DIR", ROOT / "target/debug")).resolve()
FLOWRA = BIN_DIR / "flowra"
NAME = f"flowra-p03-mysql-{os.getpid()}"


def run(command, *, input_data=None, check=True, timeout=120, env=None, redact=()):
    result = subprocess.run(
        command,
        input=input_data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        check=False,
        env=env,
    )
    for value in redact:
        result.stdout = result.stdout.replace(value.encode(), b"[redacted]")
        result.stderr = result.stderr.replace(value.encode(), b"[redacted]")
    if check and result.returncode != 0:
        raise RuntimeError(
            f"command failed ({result.returncode}): {command}\n"
            f"stdout={result.stdout.decode(errors='replace')}\n"
            f"stderr={result.stderr.decode(errors='replace')}"
        )
    return result


def security(args, *, stdin=None):
    result = run([str(FLOWRA), "security", *args], input_data=stdin)
    return json.loads(result.stdout.decode())


def main() -> None:
    for tool in ["docker", "openssl", "cargo"]:
        if shutil.which(tool) is None:
            raise RuntimeError(f"{tool} is required")
    if not FLOWRA.is_file():
        raise RuntimeError(f"missing flowra CLI at {FLOWRA}; build with --bins")
    workspace = Path(tempfile.mkdtemp(prefix="flowra-p03-mysql-"))
    try:
        pki = workspace / "pki"
        rogue = workspace / "rogue"
        tls = workspace / "tls"
        tls.mkdir()
        security(["pki-init", str(pki), "--name", "Flowra P03 MySQL CA", "--validity-days", "2"])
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
        security(["pki-init", str(rogue), "--name", "Wrong MySQL CA", "--validity-days", "2"])
        run(
            [
                "openssl",
                "x509",
                "-inform",
                "DER",
                "-in",
                str(pki / "nodes/mysql.der"),
                "-out",
                str(tls / "server-cert.pem"),
            ]
        )
        run(
            [
                "openssl",
                "pkey",
                "-inform",
                "DER",
                "-in",
                str(pki / "nodes/mysql.key"),
                "-out",
                str(tls / "server-key.pem"),
            ]
        )
        run(
            [
                "openssl",
                "x509",
                "-inform",
                "DER",
                "-in",
                str(pki / "ca.der"),
                "-out",
                str(tls / "ca.pem"),
            ]
        )
        run(
            [
                "openssl",
                "x509",
                "-inform",
                "DER",
                "-in",
                str(rogue / "ca.der"),
                "-out",
                str(tls / "wrong-ca.pem"),
            ]
        )
        os.chmod(tls / "server-key.pem", 0o644)  # container runs as mysql user

        user = "flowra_p03"
        old_password = "p03-old-" + secrets.token_hex(16)
        new_password = "p03-new-" + secrets.token_hex(16)
        root_password = "p03-root-" + secrets.token_hex(16)
        vault_key = workspace / "vault.key"
        vault = workspace / "vault.json"
        security(["vault-keygen", str(vault_key)])
        security(["vault-init", str(vault), "--key-file", str(vault_key)])
        for name, value in [("mysql-user", user), ("mysql-password", old_password)]:
            security(
                [
                    "vault-set",
                    str(vault),
                    "--key-file",
                    str(vault_key),
                    "--name",
                    name,
                ],
                stdin=(value + "\n").encode(),
            )
        # Ensure the password really lives only encrypted in the vault file.
        if old_password in vault.read_text():
            raise AssertionError("plaintext password leaked into vault file")

        container = run(
            [
                "docker",
                "run",
                "-d",
                "--rm",
                "--name",
                NAME,
                "-e",
                "MYSQL_ROOT_PASSWORD",
                "-e",
                "MYSQL_ROOT_HOST=%",
                "-p",
                "127.0.0.1::3306",
                "-v",
                f"{tls}:/etc/mysql/tls:ro",
                "mysql:8.0",
                "--require_secure_transport=ON",
                "--ssl-ca=/etc/mysql/tls/ca.pem",
                "--ssl-cert=/etc/mysql/tls/server-cert.pem",
                "--ssl-key=/etc/mysql/tls/server-key.pem",
                "--binlog-row-metadata=FULL",
            ],
            env={**os.environ, "MYSQL_ROOT_PASSWORD": root_password},
            redact=(root_password,),
        ).stdout.decode().strip()
        # The image bootstraps with a socket-only temporary mysqld, which
        # accepts SQL before shutting down. Probe and provision through the
        # final TLS listener, passing only the variable name on the CLI.
        mysql = [
            "docker", "exec", "-i", "-e", "MYSQL_PWD", NAME,
            "mysql", "-uroot", "--protocol=TCP", "--host=127.0.0.1",
            "--ssl-mode=VERIFY_IDENTITY", "--ssl-ca=/etc/mysql/tls/ca.pem",
            "--connect-timeout=5",
        ]
        mysql_env = {**os.environ, "MYSQL_PWD": root_password}
        deadline = time.monotonic() + 90
        while True:
            ping = run(
                [*mysql, "-e", "SELECT 1"],
                env=mysql_env,
                redact=(root_password,),
                check=False,
                timeout=10,
            )
            if ping.returncode == 0:
                break
            if time.monotonic() > deadline:
                logs = run(["docker", "logs", "--tail", "30", NAME], check=False,
                           timeout=10, redact=(root_password,))
                raise RuntimeError(
                    "MySQL TLS container did not become ready:\n"
                    + ping.stderr.decode(errors="replace")
                    + logs.stderr.decode(errors="replace")
                )
            time.sleep(1)
        port_text = run(["docker", "port", NAME, "3306/tcp"]).stdout.decode().strip()
        port = int(port_text.rsplit(":", 1)[1])
        sql = (
            "CREATE DATABASE flowra_p03;\n"
            f"CREATE USER '{user}'@'%' IDENTIFIED BY '{old_password}';\n"
            f"GRANT ALL PRIVILEGES ON flowra_p03.* TO '{user}'@'%';\n"
            "FLUSH PRIVILEGES;\n"
        ).encode()
        run(mysql, input_data=sql, env=mysql_env, redact=(root_password, old_password))

        env = os.environ.copy()
        env.update(
            {
                "FLOWRA_P03_MYSQL_PORT": str(port),
                "FLOWRA_P03_MYSQL_CA": str(tls / "ca.pem"),
                "FLOWRA_P03_MYSQL_WRONG_CA": str(tls / "wrong-ca.pem"),
                "FLOWRA_P03_MYSQL_SERVER_NAME": "mysql.internal",
                "FLOWRA_P03_MYSQL_NEW_PASSWORD": new_password,
                "FLOWRA_P03_MYSQL_ROOT_PASSWORD": root_password,
                "FLOWRA_P03_MYSQL_VAULT": str(vault),
                "FLOWRA_P03_MYSQL_VAULT_KEY": str(vault_key),
                # Existing ignored MySQL tests use these when all are run.
                "FLOWRA_P02A_MYSQL_HOST": "127.0.0.1",
                "FLOWRA_P02A_MYSQL_PORT": str(port),
                "FLOWRA_P02A_MYSQL_USER": user,
                "FLOWRA_P02A_MYSQL_PASSWORD": old_password,
            }
        )
        result = run(
            [
                "cargo",
                "test",
                "--locked",
                "-p",
                "flowra-store",
                "--test",
                "mysql_live",
                "mysql_tls_custom_ca_and_credential_rotation_rebuild_pool",
                "--",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ],
            check=False,
            timeout=600,
            env=env,
            redact=(root_password, old_password, new_password),
        )
        sys.stdout.buffer.write(result.stdout)
        sys.stderr.buffer.write(result.stderr)
        if result.returncode != 0:
            raise RuntimeError("MySQL TLS live test failed")
        print(
            json.dumps(
                {
                    "ok": True,
                    "scenario": "MySQL 8 TLS custom CA/server name and vault-backed credential rotation",
                    "container": container[:12],
                    "port": port,
                }
            )
        )
    finally:
        run(["docker", "rm", "-f", NAME], check=False, timeout=20)
        shutil.rmtree(workspace, ignore_errors=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"P03 MYSQL FAILED: {error}", file=sys.stderr)
        sys.exit(1)
