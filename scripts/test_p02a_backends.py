#!/usr/bin/env python3
"""Live verification for the additional P02a storage backends.

Provisioning mode (default, requires Docker + Linux/WSL) starts:
  * a disposable MySQL 8.0 container,
  * a disposable Apache Hadoop 3.3.6 container running NameNode + DataNode,
and runs:
  * flowra-store mysql_live (real MySQL 8 metadata contract, 6 scenarios),
  * flowra-store hdfs_live (real HDFS via WebHDFS, 2 scenarios),
  * flowra-blob blob_live (self-starts three real flowra-blob-node
    processes with isolated data directories, 4 scenarios).

The script verifies each suite reports exactly the expected number of passed
tests and never counts an ignored/skipped test as success. `--external` uses
already provisioned FLOWRA_P02A_MYSQL_* / FLOWRA_P02A_HDFS_* services while
still running the self-contained blob suite.

This proves the adapters/self-built blob store against real services on one
host; it does not replace P02b multi-host cutover or P12 production
validation. No production data or credentials are used.
"""

from __future__ import annotations

import argparse
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
IMAGE_DEFAULTS = {
    "mysql": "mysql:8.0",
    "hdfs": "apache/hadoop:3.3.6",
}


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_port(host: str, port: int, timeout: float, label: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f"{label} port {host}:{port} did not open within {timeout}s")


def docker_output(args: list[str], *, env: dict[str, str] | None = None) -> tuple[int, str]:
    completed = subprocess.run(
        args,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return completed.returncode, completed.stdout


def provision_mysql(docker: str, image: str) -> tuple[str, dict[str, str]]:
    container = f"flowra-p02a-mysql-{secrets.token_hex(4)}"
    port = free_port()
    password = secrets.token_hex(24)
    env = dict(os.environ)
    env["FLOWRA_P02A_FIXTURE_MYSQL_PASSWORD"] = password
    # The password reaches the container through the docker CLI environment
    # (`-e MYSQL_ROOT_PASSWORD`), not through argv or any file in the repo.
    code, output = docker_output(
        [
            docker,
            "run",
            "-d",
            "--rm",
            "--name",
            container,
            "-e",
            "MYSQL_ROOT_PASSWORD",
            "-e",
            "MYSQL_ROOT_HOST=%",
            "-p",
            f"127.0.0.1:{port}:3306",
            image,
            "--default-authentication-plugin=mysql_native_password",
        ],
        env={**env, "MYSQL_ROOT_PASSWORD": password},
    )
    if code != 0:
        raise RuntimeError(f"cannot start MySQL fixture:\n{output}")
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        probe_env = dict(os.environ)
        probe_env["MYSQL_PWD"] = password
        code, _ = docker_output(
            [docker, "exec", "-e", "MYSQL_PWD", container, "mysqladmin", "--protocol=tcp", "ping", "-uroot", "--silent"],
            env=probe_env,
        )
        if code == 0:
            config = {
                "FLOWRA_P02A_MYSQL_HOST": "127.0.0.1",
                "FLOWRA_P02A_MYSQL_PORT": str(port),
                "FLOWRA_P02A_MYSQL_USER": "root",
                "FLOWRA_P02A_MYSQL_PASSWORD": password,
            }
            return container, config
        time.sleep(0.5)
    docker_output([docker, "rm", "-f", container])
    raise RuntimeError("MySQL fixture did not become ready within 120s")


def hdfs_env(ports: dict[str, int]) -> dict[str, str]:
    return {
        "CORE-SITE.XML_fs.defaultFS": f"hdfs://127.0.0.1:{ports['rpc']}",
        "HDFS-SITE.XML_dfs.namenode.rpc-address": f"0.0.0.0:{ports['rpc']}",
        "HDFS-SITE.XML_dfs.namenode.http-address": f"0.0.0.0:{ports['nn_http']}",
        "HDFS-SITE.XML_dfs.namenode.name.dir": "/data/nn",
        "HDFS-SITE.XML_dfs.datanode.data.dir": "/data/dn",
        "HDFS-SITE.XML_dfs.datanode.address": f"0.0.0.0:{ports['dn_rpc']}",
        "HDFS-SITE.XML_dfs.datanode.http.address": f"0.0.0.0:{ports['dn_http']}",
        "HDFS-SITE.XML_dfs.datanode.ipc.address": f"0.0.0.0:{ports['dn_ipc']}",
        "HDFS-SITE.XML_dfs.datanode.hostname": "127.0.0.1",
        "HDFS-SITE.XML_dfs.client.use.datanode.hostname": "true",
        "HDFS-SITE.XML_dfs.replication": "1",
        "HDFS-SITE.XML_dfs.permissions.enabled": "false",
        "HDFS-SITE.XML_dfs.webhdfs.enabled": "true",
        "ENSURE_NAMENODE_DIR": "/data/nn",
    }


def provision_hdfs(docker: str, image: str) -> tuple[str, str]:
    container = f"flowra-p02a-hdfs-{secrets.token_hex(4)}"
    ports = {
        name: free_port()
        for name in ("rpc", "nn_http", "dn_rpc", "dn_http", "dn_ipc")
    }
    env = dict(os.environ)
    env.update(hdfs_env(ports))
    args = [docker, "run", "-d", "--rm", "--name", container]
    for key in hdfs_env(ports):
        args += ["-e", key]
    for name in ("nn_http", "rpc", "dn_http", "dn_rpc"):
        args += ["-p", f"127.0.0.1:{ports[name]}:{ports[name]}"]
    args += [image, "bash", "-c", "hdfs datanode & exec hdfs namenode"]
    code, output = docker_output(args, env=env)
    if code != 0:
        raise RuntimeError(f"cannot start HDFS fixture:\n{output}")
    nn_url = f"http://127.0.0.1:{ports['nn_http']}"
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        probe = subprocess.run(
            ["curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", f"{nn_url}/webhdfs/v1?op=LISTSTATUS&user.name=flowra"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        if probe.returncode == 0 and probe.stdout.strip() == "200":
            # A NameNode with no registered DataNode answers HTTP, so probe a
            # real CREATE through the DataNode pipeline as readiness.
            probe_file = f"/p02a-ready-{secrets.token_hex(4)}.txt"
            create = subprocess.run(
                [
                    "curl", "-fsS", "-L", "-X", "PUT", "--data-binary", "ok",
                    f"{nn_url}/webhdfs/v1{probe_file}?op=CREATE&overwrite=false&user.name=flowra",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
            )
            if create.returncode == 0:
                subprocess.run(
                    [
                        "curl", "-sS", "-X", "DELETE",
                        f"{nn_url}/webhdfs/v1{probe_file}?op=DELETE&user.name=flowra",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                return container, nn_url
        time.sleep(0.5)
    logs = docker_output([docker, "logs", container])[1][-2000:]
    docker_output([docker, "rm", "-f", container])
    raise RuntimeError(f"HDFS fixture did not become ready within 150s:\n{logs}")


def run_suite_with_count(command: list[str], expected_passed: int, env: dict[str, str]) -> bool:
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
        lines.append(line)
    code = process.wait()
    details = "".join(lines)
    passed_pattern = re.compile(rf"test result: ok\. {expected_passed} passed; 0 failed; (\d+) ignored;")
    match = passed_pattern.search(details)
    if code != 0 or not match:
        sys.stderr.write(details[-4000:])
        if code == 0:
            sys.stderr.write(
                f"\nERROR: expected exactly {expected_passed} passed tests, refusing to count skipped tests as success\n"
            )
        return False
    print(f"[p02a] passed {expected_passed} scenario(s)", flush=True)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--suite", choices=["all", "mysql", "hdfs", "blob"], default="all")
    parser.add_argument("--external", action="store_true", help="use already provisioned MySQL/HDFS services")
    parser.add_argument("--mysql-image", default=os.environ.get("FLOWRA_P02A_MYSQL_IMAGE", IMAGE_DEFAULTS["mysql"]))
    parser.add_argument("--hdfs-image", default=os.environ.get("FLOWRA_P02A_HDFS_IMAGE", IMAGE_DEFAULTS["hdfs"]))
    args = parser.parse_args()

    docker = shutil.which("docker")
    if not args.external and not docker:
        sys.stderr.write("docker is required to provision disposable MySQL/HDFS fixtures (or use --external)\n")
        return 2
    if not shutil.which("curl"):
        sys.stderr.write("curl is required for HDFS readiness probing\n")
        return 2

    env = dict(os.environ)
    containers: list[str] = []
    try:
        if args.suite in ("all", "mysql"):
            if args.external:
                if not all(
                    env.get(name)
                    for name in (
                        "FLOWRA_P02A_MYSQL_HOST",
                        "FLOWRA_P02A_MYSQL_PORT",
                        "FLOWRA_P02A_MYSQL_USER",
                        "FLOWRA_P02A_MYSQL_PASSWORD",
                    )
                ):
                    sys.stderr.write("missing external FLOWRA_P02A_MYSQL_* variables\n")
                    return 2
            else:
                print("[p02a] provisioning disposable MySQL 8.0 container ...", flush=True)
                container, mysql_env = provision_mysql(docker or "docker", args.mysql_image)
                containers.append(container)
                env.update(mysql_env)
        if args.suite in ("all", "hdfs"):
            if args.external:
                if not env.get("FLOWRA_P02A_HDFS_NAMENODE"):
                    sys.stderr.write("missing external FLOWRA_P02A_HDFS_NAMENODE\n")
                    return 2
                env.setdefault("FLOWRA_P02A_HDFS_USER", "flowra")
            else:
                print("[p02a] provisioning disposable Apache Hadoop NameNode + DataNode ...", flush=True)
                container, namenode = provision_hdfs(docker or "docker", args.hdfs_image)
                containers.append(container)
                env["FLOWRA_P02A_HDFS_NAMENODE"] = namenode
                env["FLOWRA_P02A_HDFS_USER"] = "flowra"

        ok = True
        if args.suite in ("all", "mysql"):
            ok = run_suite_with_count(
                [
                    "cargo", "test", "--locked", "-p", "flowra-store", "--test", "mysql_live", "--",
                    "--ignored", "--skip", "mysql_tls_custom_ca_and_credential_rotation_rebuild_pool",
                    "--test-threads=1",
                ],
                6,
                env,
            ) and ok
        if args.suite in ("all", "hdfs"):
            ok = run_suite_with_count(
                [
                    "cargo", "test", "--locked", "-p", "flowra-store", "--test", "hdfs_live", "--",
                    "--ignored", "--test-threads=1",
                ],
                2,
                env,
            ) and ok
        if args.suite in ("all", "blob"):
            ok = run_suite_with_count(
                [
                    "cargo", "test", "--locked", "-p", "flowra-blob", "--test", "blob_live", "--",
                    "--ignored", "--test-threads=1",
                ],
                4,
                env,
            ) and ok
        if not ok:
            print("[p02a] additional backend verification FAILED", flush=True)
            return 1
        print("[p02a] additional backend verification PASSED", flush=True)
        return 0
    finally:
        for container in containers:
            if docker:
                subprocess.run(
                    [docker, "rm", "-f", container],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )


if __name__ == "__main__":
    sys.exit(main())
