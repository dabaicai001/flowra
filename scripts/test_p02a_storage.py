#!/usr/bin/env python3
"""Live P02a verification against real storage services.

Provisioning mode (default) starts:
  * a disposable PostgreSQL 16 container (Docker, isolated loopback port), and
  * a real S3-compatible server: either a RustFS container (`--s3-backend
    rustfs`) or an rclone `serve s3` process (`--s3-backend rclone`) on an
    isolated loopback port with a disposable data directory,

then runs the ignored `flowra-store` integration suite with one test thread.
The test process creates and drops its own disposable databases. No
production data or credentials are used. Everything is torn down afterwards.

Use `--external` to run the same suite against already provisioned
FLOWRA_P02A_PG_* / FLOWRA_P02A_S3_* services (the PostgreSQL user needs
CREATEDB and the S3 credentials need read/write on the configured bucket).

This script proves the P02a adapters against external services on one host.
It does not claim multi-host production readiness (P02b/P12).
"""

from __future__ import annotations

import argparse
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
EXPECTED_TESTS = 9
PG_IMAGE_DEFAULT = "postgres:16-alpine"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_tcp(host: str, port: int, timeout: float, label: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"{label} did not become reachable on {host}:{port}")


def redact(text: str, secrets_to_hide: list[str]) -> str:
    for secret in secrets_to_hide:
        if secret:
            text = text.replace(secret, "<redacted>")
    return text


def run_checked(args: list[str], *, label: str, env: dict[str, str] | None = None) -> str:
    completed = subprocess.run(
        args,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    if completed.returncode != 0:
        sys.stderr.write(f"[{label}] failed (exit {completed.returncode}):\n")
        sys.stderr.write(completed.stdout)
        raise RuntimeError(f"{label} failed")
    return completed.stdout


def provision_pg(docker: str, password: str, image: str) -> tuple[str, int, str]:
    container = f"flowra-p02a-pg-{secrets.token_hex(4)}"
    port = free_port()
    env = dict(os.environ)
    # `docker run -e POSTGRES_PASSWORD` reads the value from the docker CLI
    # environment, so the disposable fixture password never appears in argv.
    env["POSTGRES_PASSWORD"] = password
    run_checked(
        [
            docker,
            "run",
            "-d",
            "--rm",
            "--name",
            container,
            "-e",
            "POSTGRES_USER=flowra",
            "-e",
            "POSTGRES_DB=postgres",
            "-e",
            "POSTGRES_PASSWORD",
            "-p",
            f"127.0.0.1:{port}:5432",
            image,
        ],
        label="start PostgreSQL",
        env=env,
    )
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        probe = subprocess.run(
            [docker, "exec", container, "pg_isready", "-U", "flowra", "-d", "postgres"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if probe.returncode == 0:
            return container, port, image
        time.sleep(0.5)
    subprocess.run(
        [docker, "rm", "-f", container],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    raise RuntimeError("PostgreSQL did not become ready within 90s")


def start_rclone(rclone: str, data_dir: Path, access_key: str, secret_key: str, port: int) -> subprocess.Popen[str]:
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "flowra-p02a-live").mkdir(parents=True, exist_ok=True)
    log_path = data_dir.parent / "s3-server.log"
    log = open(log_path, "w", encoding="utf-8")
    process = subprocess.Popen(
        [
            rclone,
            "serve",
            "s3",
            "--addr",
            f"127.0.0.1:{port}",
            "--auth-key",
            f"{access_key},{secret_key}",
            "--vfs-cache-mode",
            "off",
            str(data_dir),
        ],
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        text=True,
    )
    process._flowra_log = log  # type: ignore[attr-defined]
    try:
        wait_tcp("127.0.0.1", port, 30, "S3-compatible server")
    except Exception:
        process.terminate()
        raise RuntimeError(f"S3-compatible server failed to start; see {log_path}")
    return process


def provision_rustfs(
    docker: str, image: str, access_key: str, secret_key: str, bucket: str
) -> tuple[str, int]:
    container = f"flowra-p02a-rustfs-{secrets.token_hex(4)}"
    port = free_port()
    env = dict(os.environ)
    env.update(
        {
            "RUSTFS_ACCESS_KEY": access_key,
            "RUSTFS_SECRET_KEY": secret_key,
            "RUSTFS_ADDRESS": "0.0.0.0:9000",
            "RUSTFS_CONSOLE_ENABLE": "false",
        }
    )
    run_checked(
        [
            docker,
            "run",
            "-d",
            "--rm",
            "--name",
            container,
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
            image,
        ],
        label="start RustFS",
        env=env,
    )
    try:
        wait_tcp("127.0.0.1", port, 45, "RustFS")
        deadline = time.monotonic() + 45
        last_output = ""
        while time.monotonic() < deadline:
            completed = subprocess.run(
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
                    f"{access_key}:{secret_key}",
                    "-X",
                    "PUT",
                    f"http://127.0.0.1:{port}/{bucket}",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            last_output = completed.stdout.strip()
            if completed.returncode == 0 and last_output[:1] == "2":
                return container, port
            time.sleep(0.5)
        raise RuntimeError(f"RustFS bucket creation failed (last response {last_output!r})")
    except Exception:
        subprocess.run(
            [docker, "rm", "-f", container],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        raise


def run_suite(env: dict[str, str], secrets_to_hide: list[str], *, election=False) -> int:
    expected = 1 if election else EXPECTED_TESTS
    command = [
        "cargo",
        "test",
        "--locked",
        "-p",
        "flowra-store",
        "--test",
        "runtime_records_live" if election else "p02a_live",
        *(["postgres_coordinator_takeover_fences_old_writes_and_release"] if election else []),
        "--",
        "--ignored",
        "--test-threads=1",
        "--nocapture",
    ]
    print("$ " + " ".join(command), flush=True)
    process = subprocess.Popen(
        command,
        cwd=str(ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert process.stdout is not None
    lines: list[str] = []
    for line in process.stdout:
        sanitized = redact(line, secrets_to_hide)
        sys.stdout.write(sanitized)
        sys.stdout.flush()
        lines.append(sanitized)
    code = process.wait()
    output = "".join(lines)
    if code == 0:
        marker = f"test result: ok. {expected} passed; 0 failed; 0 ignored;"
        if marker not in output:
            sys.stderr.write(
                f"\nERROR: expected exactly {expected} live tests to pass; "
                "refusing to report success when scenarios were skipped or added.\n"
            )
            return 1
    return code


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--external",
        action="store_true",
        help="use pre-provisioned FLOWRA_P02A_PG_* and FLOWRA_P02A_S3_* services instead of provisioning",
    )
    parser.add_argument(
        "--rclone",
        default=os.environ.get("FLOWRA_P02A_RCLONE_BIN") or shutil.which("rclone"),
        help="path to the rclone binary used as the disposable S3-compatible server",
    )
    parser.add_argument("--pg-image", default=os.environ.get("FLOWRA_P02A_PG_IMAGE", PG_IMAGE_DEFAULT))
    parser.add_argument(
        "--s3-backend",
        choices=["rclone", "rustfs"],
        default="rclone",
        help="disposable S3-compatible server implementation",
    )
    parser.add_argument(
        "--rustfs-image",
        default=os.environ.get("FLOWRA_P02A_RUSTFS_IMAGE", "rustfs/rustfs:latest"),
        help="RustFS container image used with --s3-backend rustfs",
    )
    args = parser.parse_args()

    if args.external:
        required = [
            "FLOWRA_P02A_PG_HOST",
            "FLOWRA_P02A_PG_PORT",
            "FLOWRA_P02A_PG_USER",
            "FLOWRA_P02A_PG_PASSWORD",
            "FLOWRA_P02A_S3_ENDPOINT",
            "FLOWRA_P02A_S3_BUCKET",
            "FLOWRA_P02A_S3_ACCESS_KEY",
            "FLOWRA_P02A_S3_SECRET_KEY",
        ]
        missing = [name for name in required if not os.environ.get(name)]
        if missing:
            sys.stderr.write("missing external service variables: " + ", ".join(missing) + "\n")
            return 2
        env = dict(os.environ)
        env.setdefault("FLOWRA_P02A_S3_REGION", "us-east-1")
        env.setdefault("FLOWRA_P02A_S3_PREFIX", "p02a-live")
        secrets_to_hide = [
            env.get("FLOWRA_P02A_PG_PASSWORD", ""),
            env.get("FLOWRA_P02A_S3_SECRET_KEY", ""),
        ]
        return run_suite(env, secrets_to_hide)

    docker = shutil.which("docker")
    if not docker:
        sys.stderr.write(
            "docker is required for the provisioning mode; use --external with real services "
            "or run inside an environment with Docker (for example WSL on Windows)\n"
        )
        return 2
    if args.s3_backend == "rclone" and not args.rclone:
        sys.stderr.write(
            "rclone is required as the disposable S3-compatible server: pass --rclone PATH "
            "or set FLOWRA_P02A_RCLONE_BIN\n"
        )
        return 2
    if args.s3_backend == "rclone" and not Path(args.rclone).is_file():
        sys.stderr.write(f"rclone binary not found: {args.rclone}\n")
        return 2

    workdir = Path(tempfile.mkdtemp(prefix="flowra-p02a-live-"))
    os.chmod(workdir, 0o700)
    pg_container = None
    s3_process: subprocess.Popen[str] | None = None
    s3_container: str | None = None
    pg_password = secrets.token_hex(24)
    access_key = "flowrap02a" + secrets.token_hex(4)
    secret_key = secrets.token_hex(24)
    s3_port = free_port()
    secrets_to_hide = [pg_password, secret_key]
    try:
        print("[p02a] provisioning disposable PostgreSQL container ...", flush=True)
        pg_container, pg_port, _ = provision_pg(docker, pg_password, args.pg_image)
        if args.s3_backend == "rustfs":
            print("[p02a] starting disposable RustFS S3-compatible server container ...", flush=True)
            s3_container, s3_port = provision_rustfs(
                docker, args.rustfs_image, access_key, secret_key, "flowra-p02a-live"
            )
        else:
            print("[p02a] starting disposable rclone S3-compatible server ...", flush=True)
            s3_process = start_rclone(args.rclone, workdir / "s3data", access_key, secret_key, s3_port)
        env = dict(os.environ)
        env.update(
            {
                "FLOWRA_P02A_PG_HOST": "127.0.0.1",
                "FLOWRA_P02A_PG_PORT": str(pg_port),
                "FLOWRA_P02A_PG_USER": "flowra",
                "FLOWRA_P02A_PG_PASSWORD": pg_password,
                "FLOWRA_P02A_PG_DB": "postgres",
                "FLOWRA_P02A_PG_SSLMODE": "disable",
                "FLOWRA_P02A_S3_ENDPOINT": f"http://127.0.0.1:{s3_port}",
                "FLOWRA_P02A_S3_REGION": "us-east-1",
                "FLOWRA_P02A_S3_BUCKET": "flowra-p02a-live",
                "FLOWRA_P02A_S3_ACCESS_KEY": access_key,
                "FLOWRA_P02A_S3_SECRET_KEY": secret_key,
                "FLOWRA_P02A_S3_PREFIX": "p02a-live",
            }
        )
        print(
            f"[p02a] services ready: PostgreSQL 16 container and {args.s3_backend} S3-compatible server "
            "on loopback disposable ports; credentials are fixture-only and redacted from output",
            flush=True,
        )
        return run_suite(env, secrets_to_hide) or run_suite(env, secrets_to_hide, election=True)
    finally:
        if s3_process is not None:
            s3_process.terminate()
            try:
                s3_process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                s3_process.kill()
            log = getattr(s3_process, "_flowra_log", None)
            if log is not None:
                log.close()
        if pg_container is not None:
            subprocess.run(
                [docker, "rm", "-f", pg_container],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        if s3_container is not None:
            subprocess.run(
                [docker, "rm", "-f", s3_container],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
