#!/usr/bin/env python3
"""Measure the legacy F13 Python MySQL sink on the P05 benchmark workload.

The legacy plugin is imported directly and fed a disposable synthetic source
stage database. It is a baseline only; it is never a production path.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import resource
import secrets
import sqlite3
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE_ROWS = 20_000
ROUNDS = 10
CHANGES_PER_ROUND = 1_000


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False, default=str).encode()


def sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def initial_row(row_id: int) -> dict:
    amount = None if row_id % 7 == 0 else f"{row_id // 100}.{row_id % 100:02d}"
    return {"id": row_id, "amount": amount, "note": f"note-{row_id}"}


def loaded_plugin(password: str, port: int, database: str, stage: Path):
    profiles = Path(os.environ["FLOWRA_P05_BENCH_PROFILE_FILE"])
    profiles.write_text(
        json.dumps(
            {
                "writer": {
                    "user": os.environ["FLOWRA_P05_BENCH_MYSQL_USER"],
                    "password": password,
                    "port": port,
                    "database": database,
                    "sourceStage": str(stage),
                }
            }
        )
    )
    os.chmod(profiles, 0o600)
    os.environ["FLOWRA_SINK_PROFILES"] = str(profiles)
    spec = importlib.util.spec_from_file_location(
        "flowra_legacy_mysql_sink", ROOT / "connectors/mysql-sink/plugin.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def build_stage(stage: Path) -> list[tuple[str, str]]:
    stage.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(stage / "snapshots.sqlite")
    db.executescript(
        """
        CREATE TABLE plans(id TEXT PRIMARY KEY, body BLOB, digest TEXT);
        CREATE TABLE schemas(id TEXT PRIMARY KEY, body BLOB, digest TEXT);
        CREATE TABLE cdc_batches(handle TEXT PRIMARY KEY, body BLOB, digest TEXT);
        CREATE TABLE cdc_rows(handle TEXT, pk TEXT, shard INTEGER, data BLOB,
            PRIMARY KEY(handle,pk)) WITHOUT ROWID;
        CREATE TABLE cdc_changes(handle TEXT, covered INTEGER, tx INTEGER,
            seq INTEGER, data BLOB, PRIMARY KEY(handle,covered,tx,seq)) WITHOUT ROWID;
        """
    )
    columns = [
        {"name": "id", "type": "integer", "native": "bigint", "nullable": False, "primary": True},
        {"name": "amount", "type": "string", "native": "decimal(12,2)", "nullable": True, "primary": False},
        {"name": "note", "type": "string", "native": "varchar(32)", "nullable": False, "primary": False},
    ]
    schema_body = encode(columns)
    schema_digest = sha(schema_body)
    db.execute("INSERT INTO schemas VALUES(?,?,?)", ("p05-bench", schema_body, sha(schema_body)))
    plan_body = encode(
        {
            "identity": {
                "table": "bench_py",
                "key": "id",
                "schema": schema_digest,
                "shardRows": 1000,
            },
            "cuts": [],
        }
    )
    plan_digest = sha(plan_body)
    db.execute("INSERT INTO plans VALUES(?,?,?)", ("p05-bench", plan_body, plan_digest))
    base_handle = "a" * 32
    base = {"handle": base_handle, "rowCount": BASE_ROWS, "shardCount": 1}
    batches = []
    for row_id in range(BASE_ROWS):
        row = initial_row(row_id)
        db.execute(
            "INSERT INTO cdc_rows VALUES(?,?,?,?)",
            (base_handle, str(row_id), 0, encode(row)),
        )
    meta = {
        "snapshotId": "p05-bench",
        "handle": base_handle,
        "parent": None,
        "planDigest": plan_digest,
        "schemaDigest": schema_digest,
        "table": "bench_py",
        "shardCount": 1,
        "base": base,
        "start": {"file": "x", "offset": 0},
        "position": {"file": "x", "offset": 0},
        "rowCount": BASE_ROWS,
        "transactions": 0,
        "changes": 0,
    }
    body = encode(meta)
    db.execute("INSERT INTO cdc_batches VALUES(?,?,?)", (base_handle, body, sha(body)))
    batches.append((base_handle, "base"))
    parent = base_handle
    for round_index in range(ROUNDS):
        handle = secrets.token_hex(16)
        start = round_index * 1000
        changes = []
        for key in range(start, start + 400):
            before = initial_row(key)
            after = {"id": key, "amount": "42.42", "note": "updated"}
            changes.append({"before": [0, before], "after": [0, after]})
        for key in range(start + 400, start + 700):
            changes.append({"before": [0, initial_row(key)], "after": None})
        for offset in range(300):
            key = 1_000_000 + start + offset
            amount = None if key % 7 == 0 else "42.42"
            after = {"id": key, "amount": amount, "note": f"new-{key}"}
            changes.append({"before": None, "after": [0, after]})
        assert len(changes) == CHANGES_PER_ROUND
        for seq, change in enumerate(changes):
            db.execute(
                "INSERT INTO cdc_changes VALUES(?,0,0,?,?)",
                (handle, seq, encode(change)),
            )
        meta = {
            "snapshotId": "p05-bench",
            "handle": handle,
            "parent": parent,
            "planDigest": plan_digest,
            "schemaDigest": schema_digest,
            "table": "bench_py",
            "shardCount": 1,
            "base": base,
            "start": {"file": "x", "offset": round_index},
            "position": {"file": "x", "offset": round_index + 1},
            "rowCount": 0,
            "transactions": 1,
            "changes": CHANGES_PER_ROUND,
        }
        body = encode(meta)
        db.execute("INSERT INTO cdc_batches VALUES(?,?,?)", (handle, body, sha(body)))
        batches.append((handle, "incremental"))
        parent = handle
    db.commit()
    db.close()
    return batches


def main() -> None:
    import pymysql

    ca = os.environ.get("FLOWRA_P05_BENCH_MYSQL_CA")
    if ca:
        # The frozen F13 connector only speaks plaintext to MySQL. P05 now
        # enforces TLS on the target, so the measurement harness adds the CA
        # to PyMySQL connections without editing the connector under test.
        original = pymysql.connect

        def tls_connect(*args, **kwargs):
            kwargs.setdefault("ssl_ca", ca)
            kwargs.setdefault("ssl_verify_cert", True)
            kwargs.setdefault("ssl_verify_identity", False)
            return original(*args, **kwargs)

        pymysql.connect = tls_connect

    port = int(os.environ["FLOWRA_P05_BENCH_MYSQL_PORT"])
    password = os.environ["FLOWRA_P05_BENCH_MYSQL_PASSWORD"]
    database = os.environ["FLOWRA_P05_BENCH_DATABASE"]
    user = os.environ["FLOWRA_P05_BENCH_MYSQL_USER"]
    stage_dir = tempfile.TemporaryDirectory(prefix="p05-python-stage-")
    stage = Path(stage_dir.name)
    batches = build_stage(stage)
    plugin = loaded_plugin(password, port, database, stage)
    with pymysql.connect(
        host="127.0.0.1", port=port, user=user, password=password, database=database,
        charset="utf8mb4", autocommit=True,
    ) as db:
        with db.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS bench_py")
            cur.execute(
                "CREATE TABLE bench_py(id BIGINT NOT NULL PRIMARY KEY, "
                "amount DECIMAL(12,2) NULL, note VARCHAR(32) NOT NULL) ENGINE=InnoDB"
            )
    config = {"profile": "writer", "schema_policy": "block"}

    def apply(handle: str) -> float:
        request = {
            "apiVersion": "v1",
            "operation": "apply",
            "config": config,
            "input": {"batch": handle},
        }
        started = time.perf_counter()
        result = plugin.run(request)
        elapsed = time.perf_counter() - started
        assert result["sink"]["applied"] is True
        return elapsed

    cpu_start = time.process_time()
    base_handle, _ = batches[0]
    base_seconds = apply(base_handle)
    incremental = [apply(handle) for handle, kind in batches[1:] if kind == "incremental"]
    cpu_seconds = time.process_time() - cpu_start
    with pymysql.connect(
        host="127.0.0.1", port=port, user=user, password=password, database=database,
        charset="utf8mb4", autocommit=True,
    ) as db:
        with db.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM bench_py")
            assert cur.fetchone()[0] == BASE_ROWS, cur.fetchone()
    ordered = sorted(incremental)
    quantiles = [
        ordered[((percent * len(ordered) + 99) // 100) - 1] * 1000.0
        for percent in (50, 95, 99)
    ]
    total_incremental = sum(incremental)
    resource_value = resource.getrusage(resource.RUSAGE_SELF)
    print(
        "P05_BENCH_PYTHON "
        + json.dumps(
            {
                "base_seconds": base_seconds,
                "incremental_seconds": incremental,
                "base_rows": BASE_ROWS,
                "incremental_changes_total": ROUNDS * CHANGES_PER_ROUND,
                "base_rows_per_second": BASE_ROWS / base_seconds,
                "incremental_changes_per_second": (ROUNDS * CHANGES_PER_ROUND) / total_incremental,
                "incremental_p50_ms": quantiles[0],
                "incremental_p95_ms": quantiles[1],
                "incremental_p99_ms": quantiles[2],
                "cpu_seconds": cpu_seconds,
                "peak_rss_kib": resource_value.ru_maxrss,
            }
        )
    )


if __name__ == "__main__":
    main()
