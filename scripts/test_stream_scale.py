#!/usr/bin/env python3
"""A7 production-topology scale/standby/state-migration baseline.

Reuses the production topology, TLS/PKI, signed native policy, cgroup v2 and
shared PostgreSQL/RustFS fixture from test_stream_prod.py (imported with
--delegated present so its own runner is not entered), but drives a scaling
scenario across 1 Coordinator + 3 Workers:

  lookup  A lookup-join stream (dedicated dimension table) runs 1 shard ->
          2 shards with a pre-provisioned standby -> 1 shard, proving that
          keyed lookup entries migrate while outputs use the cached values
          after the dimension rows were deleted. A stale-generation job is
          rejected. A pre-provisioned standby is used for the scale-out.
  window  A tumbling-window stream (keyed window sums + event-time timers +
          watermarks) runs 1 -> 2 -> 4 shards with standbys, drains, resumes
          and fires timers across the migrations. A Worker holding two shards
          (one empty) is killed while a page is frozen; the page must not
          commit until replacement shard jobs are submitted. Outputs are
          compared event by event with an independently computed expected
          list using the documented key-group hash and timer ordering.

Run inside WSL2 (root, Docker, systemd), self-delegating to a systemd unit:

    FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \
    FLOWRA_STREAM_SCALE_SUMMARY=/root/flowra-e2e/stream-scale-summary.json \
    python3 -B scripts/test_stream_scale.py
"""
import argparse
import hashlib
import json
import os
import platform
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUMMARY_PATH = os.environ.get("FLOWRA_STREAM_SCALE_SUMMARY")
KEEP = os.environ.get("FLOWRA_STREAM_SCALE_KEEP") == "1"


def delegate() -> None:
    args = [arg for arg in sys.argv[1:] if arg != "--delegated"]
    os.makedirs("/root/flowra-io-test", exist_ok=True)
    envs = {
        "FLOWRA_P05_BIN_DIR": os.environ.get(
            "FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release"
        ),
        "FLOWRA_F16_BIN_DIR": os.environ.get(
            "FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release"
        ),
        "FLOWRA_STREAM_PROD_SHARED": "1",
    }
    if SUMMARY_PATH:
        envs["FLOWRA_STREAM_SCALE_SUMMARY"] = str(Path(SUMMARY_PATH).resolve())
    if KEEP:
        envs["FLOWRA_STREAM_SCALE_KEEP"] = "1"
    unit = "flowra-stream-scale-" + secrets.token_hex(4)
    helper = Path("/root/flowra-io-test") / f"flowra-stream-scale-{secrets.token_hex(4)}.sh"
    helper.write_text(
        "\n".join(
            [
                "#!/usr/bin/env bash",
                "set -euo pipefail",
                "relative=$(sed -n 's/^0:://p' /proc/self/cgroup)",
                '[[ "$relative" == /* && "$relative" != "/" ]] || { echo "not in a delegated systemd unit" >&2; exit 64; }',
                'export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"',
                'mkdir -p "$FLOWRA_CGROUP_ROOT/harness"',
                'echo $$ > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"',
                'for c in cpu memory io; do echo "+$c" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"; done',
                'exec python3 -Bu scripts/test_stream_scale.py --delegated "$@"',
            ]
        )
        + "\n",
        newline="\n",
    )
    os.chmod(helper, 0o700)
    command = [
        "systemd-run",
        "--pipe",
        "--wait",
        "--collect",
        "-p",
        "Delegate=yes",
        f"--working-directory={ROOT}",
        f"--unit={unit}",
        "--setenv=TMPDIR=/root/flowra-io-test",
    ]
    for key, value in envs.items():
        command += ["-E", f"{key}={value}"]
    command += ["bash", str(helper), *args]
    os.execvp(command[0], command)


if "--delegated" not in sys.argv:
    delegate()

os.environ.setdefault("FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release")
os.environ.setdefault("FLOWRA_F16_BIN_DIR", os.environ["FLOWRA_P05_BIN_DIR"])
os.environ.setdefault("FLOWRA_STREAM_PROD_SHARED", "1")
if "--delegated" not in sys.argv:
    sys.argv.append("--delegated")

import test_p02b_shared_storage as cli  # noqa: E402
import test_stream_prod as prod  # noqa: E402
from test_f16_stream_io import BIN  # noqa: E402

SQL_WINDOW = "SELECT region, SUM(amount) FROM orders GROUP BY region, TUMBLE(ts,60000)"
SQL_LOOKUP = "SELECT o.*, r.name FROM orders o LEFT JOIN LOOKUP regions r ON o.region = r.id FETCH PROFILE catalog"
BASE = {
    "sql_key": "",
    "action": "run",
    "session_mode": "continuous-v1",
    "generation": 1,
    "units": 1,
    "unit": 0,
    "run_ms": 1000,
    "poll_ms": 50,
    "page_rows": 10,
}
WINDOW_KEY_GROUPS = 128


def canonical_key(value) -> bytes:
    if isinstance(value, str):
        raw = value.encode()
        return b"s:" + str(len(raw)).encode() + b":" + raw + b";"
    if isinstance(value, bool):
        return b"b:1;" if value else b"b:0;"
    if isinstance(value, int):
        return b"i:" + str(value).encode() + b";"
    if isinstance(value, list):
        return b"a:" + str(len(value)).encode() + b":[" + b"".join(canonical_key(v) for v in value) + b"]"
    raise TypeError(type(value))


def key_unit(key, units: int) -> int:
    encoded = canonical_key(key)
    digest = hashlib.sha256(b"flowra-keygroup@1\n" + encoded).digest()
    group = int.from_bytes(digest[:8], "big") % WINDOW_KEY_GROUPS
    return group * units // WINDOW_KEY_GROUPS


def window_expected(events, watermark_seq: int, watermark: int, units: int):
    """Independent expectation for one watermark.

    events: (region, ts, amount, source_seq) inserted before the watermark.
    A window timer fires at windowEnd (size 60000, no allowed lateness). Output
    order is (owning unit, timer timestamp, first registration sequence), as
    documented for timer draining and multi-unit output assembly.
    """
    windows = {}
    for region, ts, amount, source in events:
        start = (ts // 60000) * 60000
        end = start + 60000
        if end > watermark:
            continue
        key = (region, start)
        if key not in windows:
            windows[key] = {"first": source, "sum": 0}
        windows[key]["sum"] += amount
    rows = []
    for (region, start), item in windows.items():
        end = start + 60000
        rows.append(
            {
                "unit": key_unit([region], units),
                "end": end,
                "first": item["first"],
                "region": region,
                "sum": item["sum"],
                "record": {
                    "region": region,
                    "windowStart": start,
                    "windowEnd": end,
                    "sum": item["sum"],
                },
            }
        )
    rows.sort(key=lambda row: (row["unit"], row["end"], row["first"]))
    return [
        {"sourceSeq": watermark_seq, "port": "output", "record": row["record"]}
        for row in rows
    ]


def lookup_expected(orders, names):
    out = []
    for index, order in enumerate(orders):
        out.append(
            {
                "sourceSeq": index,
                "port": "output",
                "record": {
                    "main": order,
                    "lookup": {"name": names[order["region"]]},
                },
            }
        )
    return out


class ScaleTopology(prod.StreamTopology):
    def __init__(self, root, shared=True):
        super().__init__(root, shared)
        self.scale = {}
        self.details = {}

    # ------------------------------------------------------------ setup hooks
    def extra_databases(self):
        for statement in ["CREATE DATABASE winsrc", "CREATE DATABASE lookupsrc", "CREATE DATABASE dims"]:
            self.pg("postgres", statement)
        for database in ["winsrc", "lookupsrc"]:
            self.pg(
                database,
                "CREATE TABLE public.events(id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "
                "message jsonb NOT NULL)",
            )
            self.pg(
                database,
                file=ROOT / "ops/postgres-cdc.sql",
                extra=("-v", "source=public.events"),
            )
            for statement in [
                f"GRANT CONNECT ON DATABASE {database} TO processor",
                "GRANT USAGE ON SCHEMA flowra_cdc TO processor",
                "GRANT SELECT ON flowra_cdc.status, flowra_cdc.changes TO processor",
            ]:
                self.pg(database, statement)
        self.pg(
            "dims",
            "CREATE TABLE public.regions(id integer PRIMARY KEY, name text NOT NULL, ts bigint NOT NULL)",
        )
        self.pg("dims", "GRANT CONNECT ON DATABASE dims TO processor")
        self.pg("dims", "GRANT USAGE ON SCHEMA public TO processor")
        self.pg("dims", "GRANT SELECT ON public.regions TO processor")

    def add_scale_profiles(self):
        document = json.loads(self.stream_profiles.read_text())
        base = document["streams"]["worker"]
        batches = base["batches"]
        source_builder = lambda database: dict(batches, database=database)
        document["streams"]["worker_win"] = {
            "stream": "win",
            "batches": batches,
            "endpoint": {"kind": "postgres", "source": source_builder("winsrc")},
            "worker": {
                "binding": "win_v1",
                "mode": "envelope",
                "source_generation": 1,
                "offset": 0,
            },
        }
        document["streams"]["worker_lookup"] = {
            "stream": "lookup",
            "batches": batches,
            "endpoint": {"kind": "postgres", "source": source_builder("lookupsrc")},
            "worker": {
                "binding": "lookup_v1",
                "mode": "envelope",
                "source_generation": 1,
                "offset": 0,
                "dimensions": {
                    "catalog": {
                        "source": source_builder("dims"),
                        "schema": "public",
                        "table": "regions",
                        "keys": ["id"],
                        "columns": ["id", "name", "ts"],
                        "timeout_ms": 1500,
                        "queries_per_second": 100,
                    }
                },
            },
        }
        self.stream_profiles.write_text(json.dumps(document, indent=1))
        os.chmod(self.stream_profiles, 0o600)
        self.profile_stream = {
            "worker_win": "win",
            "worker_lookup": "lookup",
            "worker": prod.STREAM,
        }

    def configure_nodes(self):
        super().configure_nodes()
        # Production topology has 3 Workers; give each 2 slots so standbys and
        # control jobs can coexist with shard jobs at 1000m CPU / 512 MiB each.
        for node in prod.WORKERS:
            path = self.configs[node]
            config = json.loads(path.read_text())
            config["control"]["resources"]["slots"] = 2
            path.write_text(json.dumps(config, indent=1))
        self.notes["slotsPerWorker"] = 2
        self.notes["cpuMillisPerWorker"] = 2000
        self.notes["memoryMiBPerWorker"] = 1024

    def exercise(self):
        started = time.monotonic()
        self.notes["sharedRuntimeStorage"] = self.shared
        self.notes["sharedStreamStaging"] = "PostgreSQL database stage on container pg"
        self.notes["network"] = {
            "name": self.name,
            "subnet": str(self.network),
            "hosts": {node: self.hosts[node][0] for node in ["coordinator", *prod.WORKERS]},
            "services": {
                "postgres": self.ip(20),
                **({"rustfs": self.ip(21)} if self.shared else {}),
            },
        }
        self.setup_services()
        self.setup_stream_databases()
        self.extra_databases()
        self.write_vaults_and_profiles()
        self.add_scale_profiles()
        self.configure_nodes()
        self.start_nodes()
        self.verify_shared_storage()
        if SUITE in ("lookup", "all"):
            self.lookup_scenario()
        if SUITE in ("window", "all"):
            self.window_scenario()
        self.notes["durationSeconds"] = round(time.monotonic() - started, 2)
        if SUITE == "window":
            self.notes["lookupSkipped"] = True
        if SUITE == "lookup":
            self.notes["windowSkipped"] = True

    # ---------------------------------------------------------------- helpers
    def send(self, database, messages):
        values = [
            "('%s'::jsonb)" % json.dumps(message, separators=(",", ":")).replace("'", "''")
            for message in messages
        ]
        self.pg(database, "INSERT INTO public.events(message) VALUES " + ",".join(values))

    def stream_info(self, stream):
        raw = self.pg("stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{stream}'").strip()
        return json.loads(raw) if raw else None

    def outbox(self, stream):
        text = self.pg(
            "stage",
            "SELECT s.first_seq::text || '|' || s.next_seq::text || '|' || s.handle || '|' || b.body "
            "FROM flowra_io.stream_outputs s JOIN flowra_io.batches b "
            f"ON b.stream=s.stream AND b.handle=s.handle WHERE s.stream='{stream}' ORDER BY s.first_seq",
        )
        batches = []
        for line in text.splitlines():
            if not line.strip():
                continue
            first, nxt, handle, body = line.split("|", 3)
            digest = hashlib.sha256(
                b"flowra.stream.batch@1\0" + stream.encode() + b"\0" + body.encode()
            ).hexdigest()
            if handle != digest[:32]:
                raise AssertionError(f"outbox handle mismatch for {stream}: {handle}")
            batches.append(
                {
                    "first_seq": int(first),
                    "next_seq": int(nxt),
                    "handle": handle,
                    "rows": json.loads(body),
                }
            )
        return batches

    def flat_events(self, stream):
        return [row["event"] for batch in self.outbox(stream) for row in batch["rows"]]

    def wait_stream(self, stream, predicate, label, seconds=40):
        self.wait_until(
            lambda: (lambda state: state is not None and predicate(state))(self.stream_info(stream)),
            seconds,
            f"{stream}: {label}",
        )

    def advisory_locks(self):
        return int(
            self.pg(
                "stage", "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted"
            ).strip()
        )

    def submit_job(self, job_id, worker, stream, profile, timeout_ms=60000, placement=None, **overrides):
        config = dict(BASE, profile=profile, sql=SQL_WINDOW if profile == "worker_win" else SQL_LOOKUP)
        config.update(overrides)
        job = {
            "jobId": job_id,
            "plugin": dict(self.plugin),
            "operation": "snapshot",
            "input": {"snapshotId": stream},
            "placement": placement or {"mode": "required", "workerIds": [worker]},
            "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
            "config": config,
            "timeoutMs": timeout_ms,
        }
        return cli.ok_invoke(self.config, "jobs.submit", job)["run_id"]

    def wait_done(self, run_id, states=("Completed",), seconds=30):
        return self.wait_run_state(run_id, states, seconds)

    def cancel(self, run_id):
        try:
            cli.invoke(self.config, "jobs.cancel", {"runId": run_id})
        except Exception:
            pass
        try:
            return self.wait_done(run_id, ("Cancelled", "Failed", "Completed"), 20)
        except Exception:
            return self.run_record(run_id)

    def check_outputs(self, stream, expected, label):
        batches = self.outbox(stream)
        flat = [row for batch in batches for row in batch["rows"]]
        boundaries = [(batch["first_seq"], batch["next_seq"]) for batch in batches]
        contiguous = True
        position = 0
        for batch in batches:
            if batch["first_seq"] != position or batch["next_seq"] != position + len(batch["rows"]):
                contiguous = False
                break
            if [row["seq"] for row in batch["rows"]] != list(range(position, position + len(batch["rows"]))):
                contiguous = False
                break
            position = batch["next_seq"]
        self.check(
            label,
            contiguous
            and position == len(expected)
            and [row["event"] for row in flat] == expected,
            {
                "boundaries": boundaries,
                "rows": len(flat),
                "expected": len(expected),
                "actual": [row["event"] for row in flat][-2:],
                "wanted": expected[-2:],
            },
        )
        return boundaries

    def wait_plugins_count(self, stream_units_expected, seconds=20):
        # Advisory locks are held once per live shard session.
        self.wait_until(
            lambda: self.advisory_locks() == stream_units_expected,
            seconds,
            f"{stream_units_expected} live shard locks",
        )

    def cancel_running(self, runs, label):
        for run_id in runs:
            self.cancel(run_id)
        self.wait_until(lambda: self.advisory_locks() == 0, 20, f"all locks released: {label}")

    def lookup_entries(self, state):
        result = {}
        for unit, snapshot in enumerate(state["states"]):
            keys = []
            for entries in snapshot.get("operatorLists", []):
                if entries.get("name") == "entries":
                    for item in entries.get("values", []):
                        if isinstance(item, dict) and "key" in item:
                            keys.append(item["key"])
            result[unit] = keys
        return result

    def window_maps(self, state):
        result = {}
        for unit, snapshot in enumerate(state["states"]):
            maps = []
            for item in snapshot.get("keyedMaps", []):
                maps.append(
                    (
                        item.get("key"),
                        item.get("name"),
                        [(entry.get("mapKey"), entry.get("value")) for entry in item.get("entries", [])],
                    )
                )
            result[unit] = maps
        return result

    def window_timers(self, state):
        return {
            unit: [(timer.get("key"), timer.get("timestampMs")) for timer in snapshot.get("timers", [])]
            for unit, snapshot in enumerate(state["states"])
        }

    # --------------------------------------------------------------- lookup
    def lookup_scenario(self):
        print("[scale] lookup scenario", flush=True)
        stream = "lookup"
        names = {1: "east", 2: "west"}
        orders = [
            {"id": 1, "region": 1, "amount": 10, "ts": 1000},
            {"id": 2, "region": 2, "amount": 20, "ts": 2000},
            {"id": 3, "region": 1, "amount": 30, "ts": 3000},
            {"id": 4, "region": 2, "amount": 40, "ts": 4000},
            {"id": 5, "region": 1, "amount": 50, "ts": 5000},
            {"id": 6, "region": 2, "amount": 60, "ts": 6000},
        ]
        self.pg(
            "dims",
            "INSERT INTO public.regions VALUES (1,'east',1000),(2,'west',2000)",
        )
        self.send("lookupsrc", [{"input": "orders", "record": order} for order in orders[:2]])
        g1u0 = self.submit_job("lookup-g1-u0", "worker-a", stream, "worker_lookup")
        self.wait_done(g1u0, ("Running",), 40)
        self.wait_stream(stream, lambda s: s["next"] == 2 and s["sent"] == 2, "two initial lookups")
        self.check_outputs(
            stream,
            lookup_expected(orders[:2], names),
            "lookup baseline: two orders resolve cached dimension names",
        )
        self.details["lookupInitialEntries"] = self.lookup_entries(self.stream_info(stream))
        # Remove the dimension rows so any later cache miss would produce a
        # NULL lookup; migrated cache entries must still carry east/west.
        self.pg("dims", "DELETE FROM public.regions")
        # Pre-provision generation-2 shard 1, then rescale 1 -> 2.
        g2u1 = self.submit_job(
            "lookup-g2-u1", "worker-b", stream, "worker_lookup",
            generation=2, units=2, unit=1, action="standby", run_ms=15000, timeout_ms=30000,
        )
        control = self.submit_job(
            "lookup-rescale-g1-2", "worker-c", stream, "worker_lookup",
            generation=1, units=2, unit=0, action="rescale", session_mode="once", run_ms=0, timeout_ms=15000,
        )
        self.wait_done(control, ("Completed",), 25)
        self.wait_stream(stream, lambda s: s["epoch"] == 2 and s["units"] == 2 and s["target"] is None, "epoch 2")
        self.wait_done(g1u0, ("Completed",), 20)
        g2u0 = self.submit_job(
            "lookup-g2-u0", "worker-a", stream, "worker_lookup", generation=2, units=2, unit=0
        )
        for run_id in (g2u0, g2u1):
            self.wait_done(run_id, ("Running",), 30)
        state = self.stream_info(stream)
        entries = self.lookup_entries(state)
        self.details["lookupAfterScaleOut"] = {
            "entries": entries,
            "timers": self.window_timers(state),
            "epoch": state["epoch"],
            "units": state["units"],
            "next": state["next"],
            "sent": state["sent"],
        }
        self.check(
            "lookup scale-out 1->2 moves dimension cache entries to the owning shards",
            entries.get(0) == [[1]] and entries.get(1) == [[2]],
            entries,
        )
        self.send("lookupsrc", [{"input": "orders", "record": order} for order in orders[2:4]])
        self.wait_stream(stream, lambda s: s["next"] == 4 and s["sent"] == 4, "four lookups")
        self.check_outputs(
            stream,
            lookup_expected(orders[:4], names),
            "after 1->2 migration, cached east/west names survive deleted dimension rows",
        )
        # Scale in 2 -> 1 with a single control job, then a new generation-3 shard.
        control = self.submit_job(
            "lookup-rescale-g2-1", "worker-c", stream, "worker_lookup",
            generation=2, units=1, unit=0, action="rescale", session_mode="once", run_ms=0, timeout_ms=15000,
        )
        self.wait_done(control, ("Completed",), 25)
        self.wait_stream(stream, lambda s: s["epoch"] == 3 and s["units"] == 1, "epoch 3 scale-in")
        self.wait_done(g2u0, ("Completed",), 20)
        self.wait_done(g2u1, ("Completed",), 20)
        g3u0 = self.submit_job(
            "lookup-g3-u0", "worker-a", stream, "worker_lookup", generation=3, units=1, unit=0
        )
        self.wait_done(g3u0, ("Running",), 30)
        state = self.stream_info(stream)
        entries = self.lookup_entries(state)
        self.details["lookupAfterScaleIn"] = {
            "entries": entries,
            "epoch": state["epoch"],
            "units": state["units"],
        }
        self.check(
            "lookup scale-in 2->1 consolidates both cache entries into shard 0",
            entries.get(0) == [[1], [2]] and all(not value for unit, value in entries.items() if unit != 0),
            entries,
        )
        # Old generation must be refused while the new layout is live.
        stale = self.submit_job(
            "lookup-stale-g2", "worker-b", stream, "worker_lookup",
            generation=2, units=2, unit=0, timeout_ms=15000,
        )
        stale_record = self.wait_done(stale, ("Failed", "Completed", "Cancelled"), 25)
        self.details["lookupStale"] = {"state": stale_record.get("state"), "error": stale_record.get("error")}
        self.check(
            "lookup stale generation-2 job is rejected with stale_generation",
            stale_record.get("state") == "Failed"
            and "stale_generation" in json.dumps(stale_record, ensure_ascii=False),
            stale_record,
        )
        self.send("lookupsrc", [{"input": "orders", "record": order} for order in orders[4:6]])
        self.wait_stream(stream, lambda s: s["next"] == 6 and s["sent"] == 6, "six lookups")
        self.check_outputs(
            stream,
            lookup_expected(orders, names),
            "after 2->1 migration, all six outputs use the migrated cached names exactly once",
        )
        final = self.stream_info(stream)
        self.check(
            "lookup stream ends at epoch 3/units 1/next 6 with no stale write",
            final["epoch"] == 3 and final["units"] == 1 and final["next"] == 6 and final["sent"] == 6,
            final,
        )
        self.cancel(g3u0)
        self.wait_until(lambda: self.advisory_locks() == 0, 20, "lookup locks released")
        self.details["lookupPassed"] = True
        self.details["lookupBudgets"] = {
            "outputBuckets": 6,
            "orders": len(orders),
            "dimensionRowsDeletedBeforeMigration": True,
        }

    # --------------------------------------------------------------- window
    def window_scenario(self):
        print("[scale] window/timer scenario", flush=True)
        stream = "win"
        # Each event is (region, ts, amount, source_seq) in winsrc insertion order.
        stage0 = [
            ("east", 1000, 10, 0),
            ("west", 2000, 5, 1),
            ("east", 30000, 20, 2),
            ("north", 40000, 7, 3),
        ]
        stage1 = [
            ("east", 61000, 1, 4),
            ("west", 62000, 2, 5),
            ("north", 63000, 3, 6),
            ("east", 70000, 4, 7),
        ]
        stage4 = [
            ("east", 121000, 100, 9),
            ("west", 122000, 200, 10),
            ("north", 123000, 300, 11),
        ]
        stage8 = [
            ("west", 181000, 7, 13),
            ("north", 182000, 8, 14),
            ("east", 183000, 9, 15),
        ]
        self.send("winsrc", [{"input": "orders", "record": {"region": r, "amount": a, "ts": ts}} for r, ts, a, _ in stage0])
        g1u0 = self.submit_job("win-g1-u0", "worker-a", stream, "worker_win")
        self.wait_done(g1u0, ("Running",), 40)
        self.wait_stream(stream, lambda s: s["next"] == 4 and s["sent"] == 0, "four buffered events")
        state = self.stream_info(stream)
        timers = self.window_timers(state)
        maps = self.window_maps(state)
        self.details["windowGen1"] = {"timers": timers, "maps": maps, "next": state["next"], "sent": state["sent"]}
        self.check(
            "window gen1 buffers three timers and keyed sums without output before a watermark",
            state["sent"] == 0
            and len(timers[0]) == 3
            and sorted(key for key, _ in timers[0]) == [["east"], ["north"], ["west"]]
            and sorted((key, entries) for key, _, entries in maps[0])
            == [(["east"], [("0", 30)]), (["north"], [("0", 7)]), (["west"], [("0", 5)])],
            self.details["windowGen1"],
        )
        # Standby for generation 2, shard 1; rescale gen 1 units 1 -> 2.
        g2u1 = self.submit_job(
            "win-g2-u1", "worker-b", stream, "worker_win",
            generation=2, units=2, unit=1, action="standby", run_ms=15000, timeout_ms=30000,
        )
        control = self.submit_job(
            "win-rescale-g1-2", "worker-c", stream, "worker_win",
            generation=1, units=2, unit=0, action="rescale", session_mode="once", run_ms=0, timeout_ms=15000,
        )
        self.wait_done(control, ("Completed",), 25)
        self.wait_stream(stream, lambda s: s["epoch"] == 2 and s["units"] == 2 and s["target"] is None, "epoch 2")
        self.wait_done(g1u0, ("Completed",), 20)
        g2u0 = self.submit_job("win-g2-u0", "worker-a", stream, "worker_win", generation=2, units=2, unit=0)
        for run_id in (g2u0, g2u1):
            self.wait_done(run_id, ("Running",), 30)
        state = self.stream_info(stream)
        timers = self.window_timers(state)
        maps = self.window_maps(state)
        self.details["windowGen2"] = {
            "timers": timers,
            "maps": maps,
            "epoch": state["epoch"],
            "units": state["units"],
        }
        self.check(
            "window scale-out 1->2 redistributes keyed sums and timers to the owning shards",
            state["units"] == 2
            and sorted(key for key, _ in timers[0]) == [["west"]]
            and sorted(key for key, _ in timers[1]) == [["east"], ["north"]]
            and sorted((key, entries) for key, _, entries in maps[0])
            == [(["west"], [("0", 5)])]
            and sorted((key, entries) for key, _, entries in maps[1])
            == [(["east"], [("0", 30)]), (["north"], [("0", 7)])],
            self.details["windowGen2"],
        )
        self.send("winsrc", [{"input": "orders", "record": {"region": r, "amount": a, "ts": ts}} for r, ts, a, _ in stage1])
        self.wait_stream(stream, lambda s: s["next"] == 8 and s["sent"] == 0, "eight buffered events")
        # Standbys for generation 3 shards 2 and 3, then rescale gen 2 units 2 -> 4.
        g3u2 = self.submit_job(
            "win-g3-u2", "worker-c", stream, "worker_win",
            generation=3, units=4, unit=2, action="standby", run_ms=15000, timeout_ms=30000,
        )
        g3u3 = self.submit_job(
            "win-g3-u3", "worker-c", stream, "worker_win",
            generation=3, units=4, unit=3, action="standby", run_ms=15000, timeout_ms=30000,
        )
        for run_id in (g3u2, g3u3):
            self.wait_done(run_id, ("Running",), 30)
        control = self.submit_job(
            "win-rescale-g2-4", "worker-a", stream, "worker_win",
            generation=2, units=4, unit=0, action="rescale", session_mode="once", run_ms=0, timeout_ms=15000,
        )
        self.wait_done(control, ("Completed",), 25)
        self.wait_stream(stream, lambda s: s["epoch"] == 3 and s["units"] == 4 and s["target"] is None, "epoch 3")
        self.wait_done(g2u0, ("Completed",), 20)
        self.wait_done(g2u1, ("Completed",), 20)
        g3u0 = self.submit_job("win-g3-u0", "worker-a", stream, "worker_win", generation=3, units=4, unit=0)
        g3u1 = self.submit_job("win-g3-u1", "worker-b", stream, "worker_win", generation=3, units=4, unit=1)
        for run_id in (g3u0, g3u1, g3u2, g3u3):
            self.wait_done(run_id, ("Running",), 30)
        self.wait_plugins_count(4)
        state = self.stream_info(stream)
        timers = self.window_timers(state)
        maps = self.window_maps(state)
        self.details["windowGen3"] = {
            "timers": timers,
            "maps": maps,
            "epoch": state["epoch"],
            "units": state["units"],
        }
        self.check(
            "window scale-out 2->4 preserves all keys/timers across four shards (west->0, east+north->2)",
            state["units"] == 4
            and sorted(key for key, _ in timers[0]) == [["west"], ["west"]]
            and timers[1] == []
            and sorted(key for key, _ in timers[2]) == [["east"], ["east"], ["north"], ["north"]]
            and timers[3] == []
            and maps[1] == []
            and sorted((key, entries) for key, _, entries in maps[2])
            == [
                (["east"], [("0", 30), ("60000", 5)]),
                (["north"], [("0", 7), ("60000", 3)]),
            ]
            and maps[3] == []
            and sum(len(value) for value in timers.values()) == 6,
            self.details["windowGen3"],
        )
        # Stale generation 2 job must be rejected while generation 3 is live.
        stale = self.submit_job(
            "win-stale-g2", "worker-b", stream, "worker_win",
            generation=2, units=4, unit=0, timeout_ms=15000,
        )
        stale_record = self.wait_done(stale, ("Failed", "Completed", "Cancelled"), 25)
        self.details["windowStale"] = {"state": stale_record.get("state"), "error": stale_record.get("error")}
        self.check(
            "window stale generation-2 job is rejected with stale_generation",
            stale_record.get("state") == "Failed"
            and "stale_generation" in json.dumps(stale_record, ensure_ascii=False),
            stale_record,
        )
        # First watermark fires window 0 and window 1 from migrated timers.
        self.send("winsrc", [{"watermark": 130000}])
        self.wait_stream(stream, lambda s: s["next"] == 9 and s["sent"] == 6, "watermark 130000 fires six outputs")
        expected = window_expected(stage0 + stage1, 8, 130000, 4)
        self.details["windowOutputs1"] = expected
        self.check_outputs(
            stream,
            expected,
            "watermark 130000 emits window 0 and window 1 in unit/timer order from migrated timers",
        )
        state = self.stream_info(stream)
        self.details["windowAfterWatermark1"] = {
            "timers": self.window_timers(state),
            "maps": self.window_maps(state),
            "watermarks": [snapshot.get("watermark") for snapshot in state["states"]],
        }
        self.check(
            "fired timers and window sums are cleared; all four shards advanced to watermark 130000",
            all(value == [] for value in self.window_timers(state).values())
            and all(value == [] for value in self.window_maps(state).values())
            and all(snapshot.get("watermark") == 130000 for snapshot in state["states"]),
            self.details["windowAfterWatermark1"],
        )
        # Drain generation 3 (epoch 3 -> 4, paused), enqueue window 2 + watermark
        # while paused, then resume (epoch 4 -> 5) and fire from the resumed state.
        control = self.submit_job(
            "win-drain-g3", "worker-a", stream, "worker_win",
            generation=3, units=4, unit=0, action="drain", session_mode="once", run_ms=0, timeout_ms=15000,
        )
        self.wait_done(control, ("Completed",), 25)
        self.wait_stream(stream, lambda s: s["epoch"] == 4 and s["paused"] is True, "drained epoch 4")
        for run_id in (g3u0, g3u1, g3u2, g3u3):
            self.wait_done(run_id, ("Completed",), 20)
        self.wait_plugins_count(0)
        self.send("winsrc", [{"input": "orders", "record": {"region": r, "amount": a, "ts": ts}} for r, ts, a, _ in stage4])
        self.send("winsrc", [{"watermark": 200000}])
        time.sleep(1.0)
        self.check(
            "paused stream holds window-2 events and watermark without advancing",
            self.stream_info(stream)["next"] == 9 and self.stream_info(stream)["sent"] == 6,
            self.stream_info(stream)["next"],
        )
        control = self.submit_job(
            "win-resume-g4", "worker-b", stream, "worker_win",
            generation=4, units=4, unit=0, action="resume", session_mode="once", run_ms=0, timeout_ms=15000,
        )
        self.wait_done(control, ("Completed",), 25)
        self.wait_stream(stream, lambda s: s["epoch"] == 5 and s["paused"] is False, "resumed epoch 5")
        g5u0 = self.submit_job("win-g5-u0", "worker-a", stream, "worker_win", generation=5, units=4, unit=0)
        g5u1 = self.submit_job("win-g5-u1", "worker-a", stream, "worker_win", generation=5, units=4, unit=1)
        g5u2 = self.submit_job("win-g5-u2", "worker-b", stream, "worker_win", generation=5, units=4, unit=2)
        g5u3 = self.submit_job("win-g5-u3", "worker-c", stream, "worker_win", generation=5, units=4, unit=3)
        for run_id in (g5u0, g5u1, g5u2, g5u3):
            self.wait_done(run_id, ("Running",), 30)
        self.wait_stream(stream, lambda s: s["next"] == 13 and s["sent"] == 9, "watermark 200000 fires three outputs")
        expected2 = window_expected(stage4, 12, 200000, 4)
        self.details["windowOutputs2"] = expected2
        self.check_outputs(
            stream,
            window_expected(stage0 + stage1, 8, 130000, 4) + window_expected(stage4, 12, 200000, 4),
            "drain/resume preserved window-2 timers; resume emits three exact outputs once",
        )
        # Fault: kill worker-c (holds shard 3) before window-3 page arrives.
        # Shard 0 freezes the page; shards 1 and 2 prepare; no commit may occur
        # until a replacement shard-3 job is submitted on a free Worker.
        victim = self.nodes["worker-c"]
        victim.kill()
        victim.wait(timeout=10)
        self.wait_until(lambda: self.advisory_locks() == 3, 20, "shard 3 lock released after worker kill")
        try:
            before_cancel = self.run_record(g5u3)
        except Exception as error:
            before_cancel = {"error": repr(error)}
        self.details["killedShardRunBeforeCancel"] = {
            "state": before_cancel.get("state"),
            "assignments": before_cancel.get("assignments"),
            "error": before_cancel.get("error"),
        }
        # Explicit operator takeover: cancel the interrupted shard job so the
        # existing scheduler cannot silently re-queue it before the frozen-page
        # check. This is the manual step tested here (no new B1 scheduler).
        self.cancel(g5u3)
        self.wait_until(lambda: self.advisory_locks() == 3, 20, "shard 3 cancelled; three shards remain")
        time.sleep(0.5)
        self.send("winsrc", [{"input": "orders", "record": {"region": r, "amount": a, "ts": ts}} for r, ts, a, _ in stage8])
        self.send("winsrc", [{"watermark": 300000}])
        observed = []
        frozen = None
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            current = self.stream_info(stream)
            shape = {
                "next": current["next"],
                "sent": current["sent"],
                "page": len(current["page"]),
                "parts": [part is not None for part in current["parts"]],
                "epoch": current["epoch"],
                "paused": current["paused"],
            }
            if not observed or observed[-1] != shape:
                observed.append(shape)
                print(f"[scale] frozen-page observation {shape}", flush=True)
            if (
                current["next"] == 13
                and len(current["page"]) in (3, 4)
                and all(part is not None for part in current["parts"][:3])
                and current["parts"][3] is None
                and current["sent"] == 9
            ):
                frozen = current
                break
            time.sleep(0.15)
        self.details["windowFrozenObserved"] = observed[-12:]
        try:
            self.details["u3RunAfterCancel"] = self.run_record(g5u3)
        except Exception as error:
            self.details["u3RunAfterCancel"] = {"error": repr(error)}
        if frozen is None:
            raise AssertionError(
                f"frozen page not observed; states={observed[-5:]}; u3={self.details['u3RunAfterCancel']}"
            )
        state = self.stream_info(stream)
        self.details["windowFrozenPage"] = {
            "next": state["next"],
            "sent": state["sent"],
            "page": len(state["page"]),
            "parts": [part is not None for part in state["parts"]],
            "outboxRows": len(self.flat_events(stream)),
            "killedWorker": "worker-c",
        }
        self.check(
            "after killing the Worker holding shard 3, the frozen page stays uncommitted and invisible",
            state["next"] == 13
            and state["sent"] == 9
            and len(state["page"]) in (3, 4)
            and all(part is not None for part in state["parts"][:3])
            and state["parts"][3] is None
            and len(self.flat_events(stream)) == 9,
            self.details["windowFrozenPage"],
        )
        recovery = self.submit_job(
            "win-g5-u3-recover", "worker-b", stream, "worker_win", generation=5, units=4, unit=3
        )
        self.wait_done(recovery, ("Running",), 30)
        self.wait_stream(stream, lambda s: s["next"] == 17 and s["sent"] == 12, "replacement shard commits window 3")
        expected3 = window_expected(stage8, 16, 300000, 4)
        self.details["windowOutputs3"] = expected3
        full_expected = (
            window_expected(stage0 + stage1, 8, 130000, 4)
            + window_expected(stage4, 12, 200000, 4)
            + window_expected(stage8, 16, 300000, 4)
        )
        self.check_outputs(
            stream,
            full_expected,
            "replacement shard 3 commits the frozen window-3 page once; all twelve outputs are exact",
        )
        state = self.stream_info(stream)
        self.details["windowFinal"] = {
            "epoch": state["epoch"],
            "units": state["units"],
            "next": state["next"],
            "sent": state["sent"],
            "timers": self.window_timers(state),
            "maps": self.window_maps(state),
            "watermarks": [snapshot.get("watermark") for snapshot in state["states"]],
            "parts": state["parts"],
            "page": len(state["page"]),
        }
        self.check(
            "final window state is empty of timers/sums, page empty, epoch 5/units 4/next 17/sent 12",
            state["epoch"] == 5
            and state["units"] == 4
            and state["next"] == 17
            and state["sent"] == 12
            and len(state["page"]) == 0
            and state["parts"] == [None, None, None, None]
            and all(value == [] for value in self.window_timers(state).values())
            and all(value == [] for value in self.window_maps(state).values())
            and all(snapshot.get("watermark") == 300000 for snapshot in state["states"]),
            self.details["windowFinal"],
        )
        # Resource/slot release: cancel every running shard job and check locks.
        self.cancel_running([g5u0, g5u1, g5u2, recovery], "window")
        self.details["windowPassed"] = True
        self.details["windowBudgets"] = {
            "watermarks": [130000, 200000, 300000],
            "cdcSourceRecords": 17,
            "outputs": 12,
            "killedWorker": "worker-c",
            "replacementJob": "win-g5-u3-recover",
        }

    # --------------------------------------------------------------- summary
    def scale_summary(self):
        binaries = {}
        for name in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
            path = BIN / name
            if path.is_file():
                binaries[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        return {
            "ok": True,
            "checks": self.checks,
            "topology": {
                "coordinators": 1,
                "workers": 3,
                "workerNames": prod.WORKERS,
                "simulation": "Docker bridge network namespaces on one WSL2 host",
                "network": self.notes.get("network"),
                "sharedRuntimeStorage": True,
                "rustfsImage": self.notes.get("rustfsImage"),
                "rustfsImageId": self.notes.get("rustfsImageId"),
                "slotsPerWorker": 2,
                "cpuMillisPerWorker": 2000,
                "memoryMiBPerWorker": 1024,
                "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
                "policy": self.artifacts.get("policy"),
            },
            "artifacts": {
                "binaries": binaries,
                "plugin": self.artifacts.get("plugin"),
                "policySha256": self.artifacts.get("policySha256"),
            },
            "sharedStorage": {
                "metadataTables": self.notes.get("sharedMetadataTables"),
                "runtimeRecords": self.notes.get("sharedRuntimeRecords"),
                "s3Listing": self.notes.get("s3Listing"),
            },
            "details": self.details,
            "durationSeconds": self.notes.get("durationSeconds"),
            "checksTotal": len(self.checks),
        }


SUITE = "all"


def main():
    global SUITE
    parser = argparse.ArgumentParser()
    parser.add_argument("--delegated", action="store_true")
    parser.add_argument("--suite", choices=["lookup", "window", "all"], default="all")
    args = parser.parse_args()
    SUITE = args.suite
    if os.name == "nt":
        raise SystemExit("run inside WSL/Linux where Docker and systemd are available")
    for needed in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
        if not (BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {BIN / needed}")
    root = Path(tempfile.mkdtemp(prefix="flowra-stream-scale-"))
    topology = ScaleTopology(root, True)
    summary = {"ok": False, "checks": []}
    try:
        print(
            f"[scale] bin={BIN} suite={SUITE} cgroupRoot={os.environ.get('FLOWRA_CGROUP_ROOT')}",
            flush=True,
        )
        topology.run()
        summary = topology.scale_summary()
        print(
            json.dumps(
                {
                    "ok": True,
                    "checks": len(topology.checks),
                    "suite": SUITE,
                    "durationSeconds": summary.get("durationSeconds"),
                }
            ),
            flush=True,
        )
    except Exception as error:
        summary = {
            "ok": False,
            "error": repr(error),
            "checks": topology.checks,
            "details": topology.details,
        }
        raise
    finally:
        if SUMMARY_PATH:
            Path(SUMMARY_PATH).write_text(json.dumps(summary, indent=1, default=str) + "\n")
        # StreamTopology.run() closes its containers/network in its own finally.
        if KEEP:
            print(f"[scale] workspace kept at {root}", flush=True)
        else:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
