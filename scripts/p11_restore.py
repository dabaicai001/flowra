"""Offline, same-image restore for the disposable P11 topology only.

Capture the full RustFS volume (including internal metadata), PostgreSQL and
target MySQL. The source stays online, isolated from target and metadata.
Never select containers by prefix or accept a user-supplied archive.
"""
import hashlib
import json
import os
import subprocess
import time

from test_p07_cluster import WORKERS, cli, docker


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check(archives, manifest):
    if {name: checksum(path) for name, path in archives.items()} != manifest:
        raise ValueError("backup digest mismatch")


def restore(cluster):
    cluster.invoke("ha", "pause")
    cluster.wait("ha", lambda r: r["status"] == "paused")
    progress = cluster.get("ha.t0")["progress"]
    assert not progress["checkpoint"]["pendingOutput"]
    cluster.compare(["orders"])
    head = cluster.sql("target", "SELECT COUNT(*), MAX(seq), COUNT(DISTINCT handle) "
                       "FROM _flowra_sink_batches")
    assert int(head.split()[1]) == progress["applied"]["seq"]
    start = time.monotonic()
    for node in [*(n for n in cluster.coordinators if n != cluster.leader), *WORKERS, cluster.leader]:
        proc = cluster.nodes[node]
        proc.terminate()
        proc.wait(timeout=12)
    # Only these three service containers created by this fixture may be cloned.
    volumes = {cluster.name+"-pg": (20, "/var/lib/postgresql/data"),
               cluster.name+"-s3": (21, "/data"),
               cluster.target: (23, "/var/lib/mysql")}
    root = cluster.root / "offline"
    root.mkdir(mode=0o700)
    docker("stop", "-t", "30", *volumes)
    archives = {}
    for name, (index, mount) in volumes.items():
        assert docker("inspect", name, "-f", "{{.State.ExitCode}}") == "0", name
        path = root / f"{index}.tar"
        with path.open("xb") as out:
            subprocess.run(["docker", "run", "--rm", "--network", "none", "--volumes-from",
                            name+":ro", "postgres:16-alpine", "tar", "-C", mount, "-cf", "-", "."],
                           check=True, stdout=out, timeout=60)
        archives[name] = path
    manifest = {name: checksum(path) for name, path in archives.items()}
    corrupt = root / "truncated"
    corrupt.write_bytes(b"truncated")
    try:
        check(dict(archives, **{cluster.target: corrupt}), manifest)
    except ValueError:
        pass
    else:
        raise AssertionError("corrupt set accepted")
    check(archives, manifest)
    cluster.sql("source", "UPDATE orders SET label='offline' WHERE id=17")
    for name, (index, mount) in volumes.items():
        # Keep the source volume offline. Restore into a previously empty directory.
        data = root / str(index)
        data.mkdir()
        with archives[name].open("rb") as stream:
            subprocess.run(["docker", "run", "-i", "--rm", "--network", "none", "-v",
                            f"{data}:/restore", "postgres:16-alpine", "tar", "-C", "/restore",
                            "-xpf", "-"], stdin=stream, check=True, timeout=60)
        offline = name + "-offline"
        docker("rename", name, offline)
        cluster.containers.append(offline)
        # Only copy fixture runtime options, never pass secrets on the command line.
        image = docker("inspect", offline, "-f", "{{.Image}}")
        args = json.loads(docker("inspect", offline, "-f", "{{json .Config.Cmd}}"))
        tls = {20: "postgres:/tls", 21: "rustfs:/tls", 23: "tls:/etc/mysql/tls"}[index]
        flags, env = [], dict(os.environ)
        if index == 21:
            for key, value in cluster.s3_env.items():
                flags.extend(["-e", key])
                env[key] = value
        docker("run", "-d", "--name", name, "--network", cluster.name, "--ip", cluster.ip(index),
               "-v", f"{data}:{mount}", "-v", f"{cluster.root}/{tls}:ro", *flags, image, *args, env=env)
    cli.wait_for(lambda: cluster.pg("SELECT 1") == "1", 30, "restored PostgreSQL")
    cli.wait_for(lambda: cluster.sql("target", "SELECT 1") == "1", 30, "restored MySQL")
    assert head == cluster.sql("target", "SELECT COUNT(*), MAX(seq), COUNT(DISTINCT handle) "
                               "FROM _flowra_sink_batches")
    for node, path in cluster.configs.items():
        config = json.loads(path.read_text())
        config["storage"]["cache_dir"] = "restored-" + node
        path.write_text(json.dumps(config))
    cluster.epoch += 1
    cluster.start(cluster.leader)
    for node in cluster.coordinators:
        if node != cluster.leader:
            cluster.standby(node)
    for node in WORKERS:
        cluster.start(node)
    cli.wait_for(cluster.ready, 30, "restored leader and workers")
    restored = cluster.get("ha.t0")["progress"]
    assert all(progress[k] == restored[k] for k in ("checkpoint", "source", "applied"))
    cluster.invoke("ha", "resume")
    cluster.caught_up("offline")
    elapsed = time.monotonic() - start
    assert elapsed <= 120
    return dict(rtoSeconds=round(elapsed, 3), rpoConfirmedBatches=0, differences=0,
                archiveBytes=[p.stat().st_size for p in archives.values()],
                rejectedCorruption=True, ledgerSeq=progress["applied"]["seq"], recoveredWrites=1)
