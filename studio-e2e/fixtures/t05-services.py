#!/usr/bin/env python3
"""Optional disposable PostgreSQL + S3 services for the T05 browser fixture.

This exists only so the isolated local test can exercise the real shared
checkpoint path without Docker. Dependencies: pgserver and moto[server]
(plus boto3 transitively). The script prints one JSON line with the selected
ports, keeps running until stdin closes, then stops both services.
"""
import json
import os
import sys
import tempfile
from pathlib import Path


def main() -> int:
    # The repository runner installs the optional test dependencies into
    # target/tmp/t05py; also honour an explicit override.
    extra = os.environ.get("T05_PYTHON_DEPS") or str(Path.cwd() / "target" / "tmp" / "t05py")
    if Path(extra).is_dir() and extra not in sys.path:
        sys.path.insert(0, extra)
    try:
        import pgserver
        from moto.server import ThreadedMotoServer
        import boto3
    except Exception as error:  # noqa: BLE001 - test dependency probe
        print(json.dumps({"ok": False, "error": f"missing T05 service dependencies: {error}"}), flush=True)
        return 2

    base = Path(tempfile.mkdtemp(prefix="flowra-t05-services-"))
    pgdata = base / "pgdata"
    pg = None
    moto = None
    try:
        pg = pgserver.get_server(pgdata, cleanup_mode="stop")
        uri = pg.get_uri()
        port = int(uri.rsplit(":", 1)[1].split("/", 1)[0])
        moto = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
        moto.start()
        _, s3_port = moto.get_host_and_port()
        bucket = "flowra-t05"
        client = boto3.client(
            "s3",
            endpoint_url=f"http://127.0.0.1:{s3_port}",
            aws_access_key_id="t05-access",
            aws_secret_access_key="t05-secret",
            region_name="us-east-1",
        )
        client.create_bucket(Bucket=bucket)
        print(
            json.dumps(
                {
                    "ok": True,
                    "pgData": str(pgdata),
                    "pgPort": port,
                    "s3Port": s3_port,
                    "bucket": bucket,
                    "accessKey": "t05-access",
                    "secretKey": "t05-secret",
                    "dbUser": "postgres",
                    "database": "postgres",
                }
            ),
            flush=True,
        )
        # Keep the process alive while Node runs the browser scenario.
        for _line in sys.stdin:
            if _line.strip().lower() in ("stop", "quit", "exit"):
                break
        return 0
    finally:
        if moto is not None:
            try:
                moto.stop()
            except Exception:  # noqa: BLE001
                pass
        if pg is not None:
            try:
                pg.cleanup()
            except Exception:  # noqa: BLE001
                pass


if __name__ == "__main__":
    raise SystemExit(main())
