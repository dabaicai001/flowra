#!/usr/bin/env python3
"""B2 stream baseline: warmup, 3 steady rounds and a saturation round.

Linux/WSL2 + Docker only.  Reuses the A3 production topology
(scripts/test_stream_prod.py): 1 Coordinator + 3 Workers in separate Docker
network namespaces, production mode, TLS/mTLS, signed native policy, delegated
cgroup v2, shared PostgreSQL metadata/stream staging, shared RustFS objects,
and a real PostgreSQL trigger-CDC source through the resident stream-worker.

The workload is generated server-side by a PL/pgSQL procedure so the benchmark
does not measure Python/psql per-row startup.  The source side records the
database clock time immediately after each INSERT; an independent monitor
procedure in the `stage` database samples `stream_runs.sent` (and `next`,
`paused`, `changed_at`) at a fixed interval.  Per-row end-to-end latency is
observed_at - inserted_at, so it includes page accumulation, worker polling,
processing, PostgreSQL commit and the monitor interval.  All raw timestamps
and samples are kept in each round file.

This is a local reference-host baseline, not a production throughput claim.
No product code is changed by this script.  It writes evidence to
FLOWRA_STREAM_PERF_OUT (default docs/evidence/stream-perf).  Run:

    FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \\
    python3 -B scripts/bench_stream.py --profile formal \\
      --out /mnt/d/flowra/docs/evidence/stream-perf

Use --profile smoke --out /root/flowra-e2e/stream-perf-smoke for a correctness
smoke (not a published baseline).  It re-execs itself inside a dedicated
systemd-run Delegate=yes unit so Workers can create real cgroup v2 leaves.
"""
from __future__ import annotations

import argparse
import bisect
import hashlib
import json
import os
import platform
import secrets
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_BIN = "/root/flowra-f20-target/release"
DEFAULT_OUT = ROOT / "docs/evidence/stream-perf"
CLK_TCK = os.sysconf("SC_CLK_TCK")

# Frozen scenario parameters.  A profile is part of the evidence; do not edit
# defaults after a formal run (changes require a new dated run).
PRESETS = {
    "formal": {
        "warmup": {"rows": 1500, "rate": 100, "batch": 1},
        "steady": [
            {"rows": 2000, "rate": 100, "batch": 1},
            {"rows": 2000, "rate": 100, "batch": 1},
            {"rows": 2000, "rate": 100, "batch": 1},
        ],
        "saturation": {"rows": 6000, "batch": 6000, "sleep_ms": 0},
        "page_rows": 64,
        "poll_ms": 50,
        "run_ms": 5000,
        "timeout_ms": 900000,
        "monitor_interval_ms": 20,
        "resource_interval_ms": 200,
    },
    "smoke": {
        "warmup": {"rows": 60, "rate": 20, "batch": 1},
        "steady": [{"rows": 60, "rate": 20, "batch": 1}],
        "saturation": {"rows": 200, "batch": 20, "sleep_ms": 0},
        "page_rows": 64,
        "poll_ms": 50,
        "run_ms": 5000,
        "timeout_ms": 900000,
        "monitor_interval_ms": 20,
        "resource_interval_ms": 200,
    },
    "debug": {
        "warmup": {"rows": 60, "rate": 20, "batch": 1},
        "steady": [{"rows": 60, "rate": 20, "batch": 1}],
        "saturation": {"rows": 6000, "batch": 50, "sleep_ms": 0},
        "page_rows": 64,
        "poll_ms": 50,
        "run_ms": 5000,
        "timeout_ms": 900000,
        "monitor_interval_ms": 20,
        "resource_interval_ms": 200,
        "catchup_timeout": 60,
    },
    "debugcum": {
        "warmup": {"rows": 1500, "rate": 100, "batch": 1},
        "steady": [
            {"rows": 2000, "rate": 100, "batch": 1},
            {"rows": 2000, "rate": 100, "batch": 1},
            {"rows": 2000, "rate": 100, "batch": 1},
        ],
        "saturation": {"rows": 6000, "batch": 50, "sleep_ms": 0},
        "page_rows": 64,
        "poll_ms": 50,
        "run_ms": 5000,
        "timeout_ms": 900000,
        "monitor_interval_ms": 20,
        "resource_interval_ms": 200,
        "catchup_timeout": 30,
    },
    "debugsat": {
        "warmup": {"rows": 60, "rate": 20, "batch": 1},
        "steady": [{"rows": 60, "rate": 20, "batch": 1}],
        "saturation": {"rows": 6000, "batch": 500, "sleep_ms": 0},
        "page_rows": 64,
        "poll_ms": 50,
        "run_ms": 5000,
        "timeout_ms": 900000,
        "monitor_interval_ms": 20,
        "resource_interval_ms": 200,
        "catchup_timeout": 60,
    },
    "debugburst": {
        "warmup": {"rows": 60, "rate": 20, "batch": 1},
        "steady": [{"rows": 60, "rate": 20, "batch": 1}],
        "saturation": {"rows": 6000, "batch": 6000, "sleep_ms": 0},
        "page_rows": 64,
        "poll_ms": 50,
        "run_ms": 5000,
        "timeout_ms": 900000,
        "monitor_interval_ms": 20,
        "resource_interval_ms": 200,
        "catchup_timeout": 180,
    },
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _capture(cmd, timeout=20, env=None):
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env,
            cwd=str(ROOT),
        )
        return {
            "returncode": result.returncode,
            "stdout": result.stdout.strip(),
            "stderr": result.stderr.strip()[-2000:],
        }
    except Exception as error:  # preflight must never fail the run
        return {"returncode": None, "error": repr(error)}


def _lines(text: str):
    return [line for line in text.splitlines() if line.strip()]


def host_preflight() -> dict:
    """Capture other load before the benchmark; never kills anything."""
    procs = _capture(
        [
            "bash",
            "-lc",
            "pgrep -af 'test_stream|bench_stream|test_stream_faults|test_stream_e2e|test_stream_prod|cargo|rustc' || true",
        ]
    )
    own = {str(os.getpid()), str(os.getppid())}
    others = []
    for line in _lines(procs.get("stdout", "")):
        parts = line.split(None, 1)
        if parts and parts[0] in own:
            continue
        if "pgrep -af" in line:
            continue
        if "bench_stream.py" in line and "bash -lc" in line:
            continue
        others.append(line)
    containers = _capture(
        ["docker", "ps", "--format", "{{.Names}}\t{{.Image}}\t{{.Status}}"]
    )
    return {
        "capturedAt": utc_now(),
        "selfPid": os.getpid(),
        "otherLoadProcesses": others,
        "containers": _lines(containers.get("stdout", "")),
        "loadavg": Path("/proc/loadavg").read_text().strip(),
        "meminfo": "\n".join(Path("/proc/meminfo").read_text().splitlines()[:4]),
        "note": "Other Flowra containers/processes listed here mean the run is not an isolated baseline.",
    }


def _git_info() -> dict:
    info = {}
    for key, args in {
        "head": ["rev-parse", "HEAD"],
        "branch": ["rev-parse", "--abbrev-ref", "HEAD"],
        "describe": ["log", "-1", "--format=%h %ci %s"],
        # WSL git defaults differ from the Windows checkout's autocrlf=true;
        # without this, every CRLF worktree file looks modified from WSL.
        "status": ["-c", "core.autocrlf=true", "status", "--short"],
    }.items():
        info[key] = _capture(["git", *args]).get("stdout", "").strip()
    return info


def _docker_info() -> dict:
    version = _capture(["docker", "version", "--format", "{{.Server.Version}}"])
    return {
        "serverVersion": version.get("stdout", "").strip() or None,
        "images": {
            "postgres:16-alpine": _capture(
                ["docker", "image", "inspect", "postgres:16-alpine", "-f", "{{.Id}}"]
            ).get("stdout", "").strip()
            or None,
            "rustfs/rustfs:latest": _capture(
                ["docker", "image", "inspect", "rustfs/rustfs:latest", "-f", "{{.Id}}"]
            ).get("stdout", "").strip()
            or None,
        },
    }


def _cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return "unknown"


def _mem_total() -> int:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0


def collect_environment() -> dict:
    return {
        "capturedAt": utc_now(),
        "uname": " ".join(platform.uname()),
        "platform": platform.platform(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpuModel": _cpu_model(),
        "logicalCpus": os.cpu_count(),
        "memTotalBytes": _mem_total(),
        "loadavg": Path("/proc/loadavg").read_text().strip(),
        "cgroup": Path("/proc/self/cgroup").read_text().strip(),
        "wsl": " ".join(Path("/proc/version").read_text().split()),
        "git": _git_info(),
        "docker": _docker_info(),
    }


def percentile(sorted_values, fraction: float):
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    position = (len(sorted_values) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(sorted_values) - 1)
    weight = position - lower
    return sorted_values[lower] * (1.0 - weight) + sorted_values[upper] * weight


def latency_stats(values):
    if not values:
        return {"count": 0}
    ordered = sorted(float(v) for v in values)
    return {
        "count": len(ordered),
        "minMs": round(ordered[0], 3),
        "p50Ms": round(percentile(ordered, 0.50), 3),
        "p95Ms": round(percentile(ordered, 0.95), 3),
        "p99Ms": round(percentile(ordered, 0.99), 3),
        "maxMs": round(ordered[-1], 3),
        "meanMs": round(statistics.fmean(ordered), 3),
    }


def median(values):
    clean = [float(v) for v in values if v is not None]
    return round(statistics.median(clean), 3) if clean else None


def _delegate():
    """Re-exec inside a dedicated delegated cgroup v2 systemd unit."""
    parser = argparse.ArgumentParser(description="B2 stream performance baseline")
    parser.add_argument("--profile", choices=sorted(PRESETS), default="formal")
    parser.add_argument("--out", default=None)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    out = (
        Path(args.out).resolve()
        if args.out
        else (
            DEFAULT_OUT
            if args.profile == "formal"
            else Path(f"/root/flowra-e2e/stream-perf-{args.profile}-{int(time.time())}")
        )
    )
    out.mkdir(parents=True, exist_ok=True)
    preflight = host_preflight()
    (out / "preflight.json").write_text(json.dumps(preflight, indent=1) + "\n")
    print("[bench-stream] preflight", json.dumps(preflight, ensure_ascii=False), flush=True)

    os.makedirs("/root/flowra-io-test", exist_ok=True)
    envs = {
        "FLOWRA_P05_BIN_DIR": os.environ.get("FLOWRA_P05_BIN_DIR", DEFAULT_BIN),
        "FLOWRA_STREAM_PERF_PROFILE": args.profile,
        "FLOWRA_STREAM_PERF_OUT": str(out),
    }
    if args.keep:
        envs["FLOWRA_STREAM_PERF_KEEP"] = "1"
    unit = "flowra-stream-perf-" + secrets.token_hex(4)
    helper = Path("/root/flowra-io-test") / f"flowra-stream-perf-{secrets.token_hex(4)}.sh"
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
                "exec python3 -Bu scripts/bench_stream.py --delegated",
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
    command += ["bash", str(helper)]
    os.execvp(command[0], command)


if "--delegated" not in sys.argv:
    _delegate()

# Safe to import only now: test_stream_prod skips its own delegate() when the
# current argv already contains --delegated, and its main() is guarded.
os.environ.setdefault("FLOWRA_P05_BIN_DIR", DEFAULT_BIN)
import test_stream_prod as prod  # noqa: E402


PROFILE = os.environ.get("FLOWRA_STREAM_PERF_PROFILE", "formal")
OUTDIR = Path(os.environ.get("FLOWRA_STREAM_PERF_OUT", str(DEFAULT_OUT)))
KEEP = os.environ.get("FLOWRA_STREAM_PERF_KEEP") == "1"
SETTINGS = PRESETS[PROFILE]
assert prod.SHARED, "the benchmark requires the shared production topology"


class ResourceSampler(threading.Thread):
    def __init__(self, topology, interval_ms: int):
        super().__init__(daemon=True)
        self.topology = topology
        self.interval = max(0.05, interval_ms / 1000.0)
        self.stop_event = threading.Event()
        self.samples = []

    def run(self):
        while not self.stop_event.is_set():
            try:
                self.samples.append(self.topology.sample_resources())
            except Exception as error:  # sampling must not abort the run
                self.samples.append({"wallMs": int(time.time() * 1000), "error": repr(error)})
            self.stop_event.wait(self.interval)

    def stop(self):
        self.stop_event.set()
        self.join(timeout=5)


class BenchTopology(prod.StreamTopology):
    def __init__(self, root: Path, shared: bool, profile: str):
        super().__init__(root, shared)
        self.profile = profile
        self.settings = PRESETS[profile]
        self.bench = {
            "rounds": [],
            "events": [],
            "checks": [],
            "outboxRows": [],
            "batches": [],
        }

    # ------------------------------------------------------------- lifecycle
    def exercise(self):
        started = time.monotonic()
        self.notes["sharedRuntimeStorage"] = self.shared
        self.notes["sharedStreamStaging"] = "PostgreSQL database stage on container pg"
        print(f"[bench-stream] profile={self.profile} workspace={self.root} bin={prod.BIN}", flush=True)
        self.setup_services()
        self.setup_stream_databases()
        self.setup_bench_schema()
        self.write_vaults_and_profiles()
        self.configure_nodes()
        self.start_nodes()
        self.verify_shared_storage()
        self.run_benchmark()
        self.notes["durationSeconds"] = round(time.monotonic() - started, 2)

    # --------------------------------------------------------------- helpers
    def _sales(self, sql: str) -> str:
        return self.pg("sales", sql)

    def _stage(self, sql: str) -> str:
        return self.pg("stage", sql)

    def _psql_spawn(self, db: str, sql: str):
        return subprocess.Popen(
            [
                "docker",
                "exec",
                self.pg_name,
                "psql",
                "-X",
                "-q",
                "-U",
                "flowra",
                "-d",
                db,
                "-v",
                "ON_ERROR_STOP=1",
                "-Atc",
                sql,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def _proc_sample(self, pid):
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
            rest = stat.rsplit(")", 1)[1].split()
            ticks = int(rest[11]) + int(rest[12])
            rss = hwm = None
            for line in Path(f"/proc/{pid}/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) * 1024
                elif line.startswith("VmHWM:"):
                    hwm = int(line.split()[1]) * 1024
            return {"pid": pid, "cpuTicks": ticks, "rssBytes": rss, "hwmBytes": hwm}
        except (OSError, ValueError, IndexError):
            return None

    def _cgroup_sample(self, pid):
        try:
            relative = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]
            directory = Path("/sys/fs/cgroup") / relative.lstrip("/")
            root = Path(os.environ["FLOWRA_CGROUP_ROOT"])
            if not str(directory).startswith(str(root) + "/"):
                return {"error": "outside delegated root", "path": relative}

            def read(name):
                path = directory / name
                return path.read_text().strip() if path.exists() else None

            cpu_stat = read("cpu.stat") or ""
            usage_usec = None
            for line in cpu_stat.splitlines():
                if line.startswith("usage_usec "):
                    usage_usec = int(line.split()[1])
            def integer(name):
                value = read(name)
                return int(value) if value is not None else None
            return {
                "path": relative,
                "cpuUsageUsec": usage_usec,
                "memoryBytes": integer("memory.current"),
                "memoryPeakBytes": integer("memory.peak"),
                "memoryMax": read("memory.max"),
                "cpuMax": read("cpu.max"),
                "memorySwapMax": read("memory.swap.max"),
            }
        except Exception as error:
            return {"error": repr(error)}

    def sample_resources(self):
        wall_ms = int(time.time() * 1000)
        pids = self.stream_plugin_pids()
        plugin = None
        cgroup = None
        if len(pids) == 1:
            plugin = self._proc_sample(pids[0])
            cgroup = self._cgroup_sample(pids[0])
        nodes = {name: self._proc_sample(proc.pid) for name, proc in self.nodes.items()}
        try:
            load1 = float(Path("/proc/loadavg").read_text().split()[0])
        except (OSError, ValueError, IndexError):
            load1 = None
        return {
            "wallMs": wall_ms,
            "pluginPids": pids,
            "plugin": plugin,
            "cgroup": cgroup,
            "nodes": nodes,
            "load1": load1,
        }

    @staticmethod
    def _cpu_percent(samples, getter):
        total_ticks = 0
        total_seconds = 0.0
        previous = None
        previous_wall = None
        for sample in samples:
            current = getter(sample)
            if current is None or current.get("cpuTicks") is None:
                previous = None
                previous_wall = None
                continue
            if previous is not None and previous.get("pid") == current.get("pid"):
                dt = (sample["wallMs"] - previous_wall) / 1000.0
                delta = current["cpuTicks"] - previous["cpuTicks"]
                if dt > 0 and delta >= 0:
                    total_ticks += delta
                    total_seconds += dt
            previous = current
            previous_wall = sample["wallMs"]
        if total_seconds <= 0:
            return None
        return round((total_ticks / CLK_TCK) / total_seconds * 100.0, 2)

    @staticmethod
    def _peak_rss(samples, getter):
        values = []
        for sample in samples:
            current = getter(sample)
            if current:
                for key in ("rssBytes", "hwmBytes"):
                    if current.get(key) is not None:
                        values.append(current[key])
        return max(values) if values else None

    def _resource_summary(self, samples):
        plugin = lambda s: s.get("plugin")
        nodes = lambda name: (lambda s: (s.get("nodes") or {}).get(name))
        cpu = {
            "plugin": self._cpu_percent(samples, plugin),
            "nodes": {
                name: self._cpu_percent(samples, nodes(name))
                for name in ("coordinator", *prod.WORKERS)
            },
            "hostLoad1Max": max(
                (s["load1"] for s in samples if s.get("load1") is not None), default=None
            ),
        }
        node_values = [v for v in cpu["nodes"].values() if v is not None]
        cpu["flowraTotal"] = round((cpu["plugin"] or 0.0) + sum(node_values), 2)
        rss = {
            "pluginPeakBytes": self._peak_rss(samples, plugin),
            "nodesPeakBytes": {
                name: self._peak_rss(samples, nodes(name))
                for name in ("coordinator", *prod.WORKERS)
            },
        }
        cgroup_peak = None
        cgroup_cpu = None
        cgroup_cpu_start = None
        cgroup_cpu_end = None
        cgroup_mem_values = []
        cgroup_cpu_pairs = []
        previous = None
        for sample in samples:
            cg = sample.get("cgroup")
            if not isinstance(cg, dict) or cg.get("error"):
                continue
            if cg.get("memoryPeakBytes") is not None:
                cgroup_mem_values.append(cg["memoryPeakBytes"])
            if cg.get("memoryBytes") is not None:
                cgroup_mem_values.append(cg["memoryBytes"])
            usage = cg.get("cpuUsageUsec")
            if usage is not None:
                if previous is not None and sample["wallMs"] > previous["wallMs"]:
                    cgroup_cpu_pairs.append(
                        (usage - previous["usage"], (sample["wallMs"] - previous["wallMs"]) * 1000.0)
                    )
                previous = {"usage": usage, "wallMs": sample["wallMs"]}
        if cgroup_mem_values:
            cgroup_peak = max(cgroup_mem_values)
        if cgroup_cpu_pairs:
            total_usec = sum(d for d, _ in cgroup_cpu_pairs)
            total_wall = sum(w for _, w in cgroup_cpu_pairs)
            cgroup_cpu = round(total_usec / total_wall * 100.0, 2) if total_wall > 0 else None
        if samples:
            if samples[0].get("cgroup", {}).get("cpuUsageUsec") is not None:
                cgroup_cpu_start = samples[0]["cgroup"]["cpuUsageUsec"]
            if samples[-1].get("cgroup", {}).get("cpuUsageUsec") is not None:
                cgroup_cpu_end = samples[-1]["cgroup"]["cpuUsageUsec"]
        return {
            "cpuPercent": cpu,
            "peakRssBytes": rss,
            "cgroup": {
                "peakMemoryBytes": cgroup_peak,
                "cpuPercent": cgroup_cpu,
                "cpuUsageUsecFirst": cgroup_cpu_start,
                "cpuUsageUsecLast": cgroup_cpu_end,
            },
            "sampleCount": len(samples),
            "samples": samples,
        }

    # ---------------------------------------------------------- bench schema
    def setup_bench_schema(self):
        sales_sql = r"""
CREATE TABLE IF NOT EXISTS public.bench_input (
    id bigint PRIMARY KEY,
    tag text NOT NULL,
    region text NOT NULL,
    amount integer NOT NULL,
    inserted_at timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS public.bench_rounds (
    tag text PRIMARY KEY,
    rows integer NOT NULL,
    batch_size integer NOT NULL,
    sleep_ms integer NOT NULL,
    base_id bigint NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz NOT NULL
);
CREATE OR REPLACE PROCEDURE public.bench_produce(
    p_base bigint, p_rows integer, p_batch integer, p_sleep_ms integer, p_tag text)
LANGUAGE plpgsql AS $proc$
DECLARE
    i integer := 0;
    v_id bigint;
    v_region text;
    v_amount integer;
    v_started timestamptz := clock_timestamp();
BEGIN
    IF p_rows < 1 OR p_batch < 1 OR p_batch > p_rows OR p_sleep_ms < 0 THEN
        RAISE EXCEPTION 'invalid bench_produce parameters';
    END IF;
    WHILE i < p_rows LOOP
        FOR j IN 1..p_batch LOOP
            EXIT WHEN i >= p_rows;
            i := i + 1;
            v_id := p_base + i;
            v_region := (ARRAY['east','west','north','south'])[1 + ((v_id - 1) % 4)];
            v_amount := 10 + ((v_id * 37) % 90)::integer;
            INSERT INTO public.orders(id, region, amount) VALUES (v_id, v_region, v_amount);
            INSERT INTO public.bench_input(id, tag, region, amount, inserted_at)
                VALUES (v_id, p_tag, v_region, v_amount, clock_timestamp());
        END LOOP;
        COMMIT;
        EXIT WHEN i >= p_rows;
        IF p_sleep_ms > 0 THEN
            PERFORM pg_sleep(p_sleep_ms / 1000.0);
        END IF;
    END LOOP;
    INSERT INTO public.bench_rounds(tag, rows, batch_size, sleep_ms, base_id, started_at, finished_at)
        VALUES (p_tag, p_rows, p_batch, p_sleep_ms, p_base, v_started, clock_timestamp());
END
$proc$;
"""
        stage_sql = r"""
CREATE TABLE IF NOT EXISTS public.bench_samples (
    tag text NOT NULL,
    sampled_at timestamptz NOT NULL,
    sent bigint NOT NULL,
    next_offset bigint NOT NULL,
    epoch bigint NOT NULL,
    paused boolean NOT NULL,
    changed_at timestamptz
);
CREATE INDEX IF NOT EXISTS bench_samples_tag_time ON public.bench_samples(tag, sampled_at);
CREATE OR REPLACE PROCEDURE public.bench_monitor(
    p_tag text, p_target_sent bigint, p_max_ms integer, p_interval_ms integer)
LANGUAGE plpgsql AS $proc$
DECLARE
    v_started timestamptz := clock_timestamp();
    v_now timestamptz;
    v_sent bigint;
    v_next bigint;
    v_epoch bigint;
    v_paused boolean;
    v_changed timestamptz;
    v_elapsed_ms double precision;
BEGIN
    LOOP
        SELECT (body::jsonb->>'sent')::bigint,
               (body::jsonb->>'next')::bigint,
               (body::jsonb->>'epoch')::bigint,
               (body::jsonb->>'paused')::boolean,
               changed_at
          INTO v_sent, v_next, v_epoch, v_paused, v_changed
          FROM flowra_io.stream_runs WHERE stream = 'orders_stream';
        v_now := clock_timestamp();
        INSERT INTO public.bench_samples(tag, sampled_at, sent, next_offset, epoch, paused, changed_at)
            VALUES (p_tag, v_now, v_sent, v_next, v_epoch, v_paused, v_changed);
        EXIT WHEN v_sent >= p_target_sent;
        v_elapsed_ms := EXTRACT(EPOCH FROM (v_now - v_started)) * 1000.0;
        EXIT WHEN v_elapsed_ms >= p_max_ms;
        PERFORM pg_sleep(p_interval_ms / 1000.0);
    END LOOP;
END
$proc$;
CREATE OR REPLACE PROCEDURE public.bench_confirm_all(p_stream text)
LANGUAGE plpgsql AS $proc$
DECLARE
    r record;
    v_ok boolean;
BEGIN
    LOOP
        SELECT s.first_seq, s.handle, b.digest, b.staging_id
          INTO r
          FROM flowra_io.stream_outputs s
          JOIN flowra_io.batches b ON b.stream = s.stream AND b.handle = s.handle
         WHERE s.stream = p_stream
         ORDER BY s.first_seq
         LIMIT 1;
        EXIT WHEN NOT FOUND;
        SELECT flowra_io.confirm_output(p_stream, r.first_seq, r.handle, r.digest, r.staging_id)
          INTO v_ok;
        IF NOT v_ok THEN
            RAISE EXCEPTION 'benchmark confirm_output rejected head batch';
        END IF;
    END LOOP;
END
$proc$;
"""
        (self.root / "bench-sales.sql").write_text(sales_sql, newline="\n")
        (self.root / "bench-stage.sql").write_text(stage_sql, newline="\n")
        self.pg("sales", file=self.root / "bench-sales.sql")
        self.pg("stage", file=self.root / "bench-stage.sql")

    # ------------------------------------------------------------ benchmark
    def submit_bench(self, job_id: str, worker: str, config, timeout_ms: int):
        job = {
            "jobId": job_id,
            "plugin": dict(self.plugin),
            "operation": "snapshot",
            "input": {"snapshotId": prod.STREAM},
            "placement": {"mode": "required", "workerIds": [worker]},
            "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
            "config": config,
            "timeoutMs": timeout_ms,
        }
        return prod.cli.ok_invoke(self.config, "jobs.submit", job)

    def _read_samples(self, tag: str):
        text = self._stage(
            "SELECT (extract(epoch from sampled_at)*1000)::bigint || '|' || sent || '|' || "
            "next_offset || '|' || epoch || '|' || paused FROM public.bench_samples "
            f"WHERE tag='{tag}' ORDER BY sampled_at"
        )
        samples = []
        for line in text.splitlines():
            if not line.strip():
                continue
            at, sent, nxt, epoch, paused = line.split("|")
            samples.append(
                {
                    "sampledAtMs": int(at),
                    "sent": int(sent),
                    "nextOffset": int(nxt),
                    "epoch": int(epoch),
                    "paused": paused == "t",
                }
            )
        return samples

    def _read_inputs(self, tag: str):
        text = self._sales(
            "SELECT id || '|' || (extract(epoch from inserted_at)*1000)::bigint || '|' || "
            f"region || '|' || amount FROM public.bench_input WHERE tag='{tag}' ORDER BY id"
        )
        rows = []
        for line in text.splitlines():
            if not line.strip():
                continue
            identifier, at, region, amount = line.split("|")
            rows.append(
                {
                    "id": int(identifier),
                    "insertedAtMs": int(at),
                    "region": region,
                    "amount": int(amount),
                }
            )
        return rows

    def _read_round_meta(self, tag: str):
        text = self._sales(
            "SELECT (extract(epoch from started_at)*1000)::bigint || '|' || "
            "(extract(epoch from finished_at)*1000)::bigint || '|' || base_id || '|' || rows "
            f"FROM public.bench_rounds WHERE tag='{tag}'"
        ).strip()
        if not text:
            return None
        started, finished, base, rows = text.split("|")
        return {
            "startedAtMs": int(started),
            "finishedAtMs": int(finished),
            "baseId": int(base),
            "rows": int(rows),
        }

    def _collect_and_confirm_round(self, tag: str, sent_before: int, target_sent: int):
        """Read this round's staged outputs, then confirm/release the head batches.

        The stream worker deliberately never confirms outputs.  The benchmark
        acts as a synthetic consumer that has verified the outbox: between
        rounds it confirms head-of-line batches through the real maintenance
        procedure so the 1,024-batch staging cap does not stop the workload.
        Confirmation time is outside the round measurement window.
        """
        batches = self.outbox()
        flat = [row for batch in batches for row in batch["rows"]]
        seqs = [row["seq"] for row in flat]
        if seqs != list(range(sent_before, target_sent)):
            raise AssertionError(
                f"{tag}: outstanding outbox does not tile {sent_before}..{target_sent - 1}: "
                f"{len(seqs)} rows, first={seqs[:3]}, last={seqs[-3:]}"
            )
        batch_meta = [
            {"first_seq": batch["first_seq"], "next_seq": batch["next_seq"], "rows": len(batch["rows"])}
            for batch in batches
        ]
        usage = self._stage(
            "SELECT count(*)::text || '|' || coalesce(sum(octet_length(body)),0)::text "
            f"FROM flowra_io.batches WHERE stream='{prod.STREAM}'"
        ).strip()
        batch_count, batch_bytes = (int(value) for value in usage.split("|"))
        self._stage(f"CALL public.bench_confirm_all('{prod.STREAM}')")
        remaining = self._stage(
            "SELECT (SELECT count(*) FROM flowra_io.stream_outputs "
            f"WHERE stream='{prod.STREAM}')::text || '|' || "
            "(SELECT count(*) FROM flowra_io.batches "
            f"WHERE stream='{prod.STREAM}')::text || '|' || "
            f"(SELECT coalesce(sum(used),0) FROM flowra_io.capacity WHERE stream='{prod.STREAM}')::text"
        ).strip()
        if remaining.split("|")[0] != "0" or remaining.split("|")[1] != "0":
            raise AssertionError(f"{tag}: outbox not empty after confirmation: {remaining}")
        self.bench["outboxRows"].extend(flat)
        self.bench["batches"].extend(batch_meta)
        info = {
            "batchCount": batch_count,
            "batchBytes": batch_bytes,
            "rows": len(flat),
            "afterConfirm": remaining,
            "batches": batch_meta,
        }
        self.check(
            f"{tag}: outstanding batches tile {sent_before}..{target_sent - 1} and are confirmed/released before the next round",
            len(flat) == target_sent - sent_before,
            info,
        )
        return info

    def run_round(self, tag: str, kind: str, rows: int, batch: int, rate=None, sleep_ms: int = 0):
        state = self.stream_run()
        if state is None:
            raise AssertionError("stream_runs row is missing before the first round")
        sent_before = int(state["sent"])
        next_before = int(state["next"])
        base_id = int(
            (self._sales("SELECT COALESCE(max(id),0) FROM public.bench_input") or "0").strip()
        )
        if rate is not None:
            sleep_ms = max(1, round(1000.0 / rate))
        target_sent = sent_before + rows
        target_next = next_before + rows
        expected_seconds = rows * (sleep_ms / 1000.0) + 20.0
        producer_timeout = max(120.0, expected_seconds * 2.0 + 120.0)
        monitor_timeout = max(120.0, expected_seconds * 2.0 + 120.0)
        max_monitor_ms = int((expected_seconds + 120.0) * 1000)
        monitor = self._psql_spawn(
            "stage",
            f"CALL public.bench_monitor('{tag}', {target_sent}, {max_monitor_ms}, "
            f"{self.settings['monitor_interval_ms']})",
        )
        time.sleep(0.25)
        sampler = ResourceSampler(self, self.settings["resource_interval_ms"])
        sampler.start()
        producer = self._psql_spawn(
            "sales",
            f"CALL public.bench_produce({base_id}, {rows}, {batch}, {sleep_ms}, '{tag}')",
        )
        print(
            f"[bench-stream] round {tag} kind={kind} rows={rows} batch={batch} sleep_ms={sleep_ms}",
            flush=True,
        )
        try:
            producer_stdout, producer_stderr = producer.communicate(timeout=producer_timeout)
            if producer.returncode != 0:
                raise RuntimeError(
                    f"producer failed for {tag}: rc={producer.returncode} stderr={producer_stderr[-2000:]}"
                )
            try:
                self.wait_until(
                    lambda: (lambda current: current is not None and current["sent"] >= target_sent
                             and current["next"] >= target_next)(self.stream_run()),
                    self.settings.get("catchup_timeout", 300),
                    f"{tag} outbox catch-up",
                )
            except Exception:
                diagnostics = {
                    "tag": tag,
                    "targetSent": target_sent,
                    "targetNext": target_next,
                    "streamRun": self.stream_run(),
                    "runId": self.bench.get("runId"),
                    "runRecord": self.run_record(self.bench["runId"])
                    if self.bench.get("runId")
                    else None,
                    "pluginPids": self.stream_plugin_pids(),
                    "advisoryLocks": self.advisory_locks(),
                    "inputRows": self._sales("SELECT count(*) FROM public.bench_input").strip(),
                    "workerALogTail": self.logs["worker-a"].read_text(errors="replace")[-2000:],
                    "coordinatorLogTail": self.logs["coordinator"].read_text(errors="replace")[-2000:],
                }
                print(
                    "[bench-stream] catch-up diagnostics "
                    + json.dumps(diagnostics, ensure_ascii=False, default=str)[:6000],
                    flush=True,
                )
                raise
            monitor_stdout, monitor_stderr = monitor.communicate(timeout=monitor_timeout)
            if monitor.returncode != 0:
                raise RuntimeError(
                    f"monitor failed for {tag}: rc={monitor.returncode} stderr={monitor_stderr[-2000:]}"
                )
        finally:
            sampler.stop()
            if producer.poll() is None:
                producer.kill()
                producer.wait(timeout=10)
            if monitor.poll() is None:
                monitor.kill()
                monitor.wait(timeout=10)
        meta = self._read_round_meta(tag)
        if meta is None:
            raise AssertionError(f"bench_rounds row missing for {tag}")
        outbox_info = self._collect_and_confirm_round(tag, sent_before, target_sent)
        round_record = {
            "tag": tag,
            "kind": kind,
            "rows": rows,
            "batch": batch,
            "sleepMs": sleep_ms,
            "rateTarget": rate,
            "baseId": base_id,
            "sentBefore": sent_before,
            "sentAfter": target_sent,
            "nextBefore": next_before,
            "nextAfter": target_next,
            "producerMeta": meta,
            "producerStdout": producer_stdout[-1000:],
            "producerStderr": producer_stderr[-2000:],
            "monitorStdout": monitor_stdout[-1000:],
            "monitorStderr": monitor_stderr[-2000:],
            "outbox": outbox_info,
            "resourceSamples": sampler.samples,
        }
        self.bench["rounds"].append(round_record)
        print(
            f"[bench-stream] round {tag} caught up: sent {sent_before}->{target_sent}, "
            f"next {next_before}->{target_next}",
            flush=True,
        )

    def run_benchmark(self):
        job_id = "bench-stream"
        submitted = self.submit_bench(
            job_id,
            "worker-a",
            self.stream_config(
                action="run",
                session_mode="continuous-v1",
                generation=1,
                units=1,
                unit=0,
                run_ms=self.settings["run_ms"],
                poll_ms=self.settings["poll_ms"],
                page_rows=self.settings["page_rows"],
            ),
            timeout_ms=self.settings["timeout_ms"],
        )
        run_id = submitted["run_id"]
        self.bench["runId"] = run_id
        self.wait_run_state(run_id, ("Running",), 40)
        self.wait_until(
            lambda: self.stream_run() is not None and self.stream_plugin_pids(),
            30,
            "stream job and plugin process running",
        )
        self.check(
            "continuous-v1 stream job is Running on worker-a in the production topology",
            self.run_record(run_id).get("state") == "Running",
        )
        live, pids = self.capture_cgroup()
        self.bench["cgroup"] = live
        self.check(
            "stream plugin runs as a single process inside the delegated cgroup v2 subtree",
            live is not None,
            {"pids": pids, "cgroup": live},
        )
        log_a = self.logs["worker-a"].read_text(errors="replace")
        self.check(
            "worker-a records native_authorized for the signed stream-worker artifact",
            '"event":"native_authorized"' in log_a and self.plugin_digest in log_a,
        )
        self.bench["workerALogHasNativeAuthorized"] = True

        warmup = self.settings["warmup"]
        self.run_round("warmup", "warmup", warmup["rows"], warmup.get("batch", 1), warmup.get("rate"))
        for index, steady in enumerate(self.settings["steady"], 1):
            self.run_round(
                f"steady-{index}", "steady", steady["rows"], steady.get("batch", 1), steady.get("rate")
            )
        saturation = self.settings["saturation"]
        self.run_round(
            "saturation",
            "saturation",
            saturation["rows"],
            saturation.get("batch", 1),
            rate=None,
            sleep_ms=saturation.get("sleep_ms", 0),
        )
        self.verify_benchmark(run_id)
        self.pause_probe()
        # DB reads must happen before Topology.close() removes PostgreSQL.
        self.bench["rounds_summary"], self.bench["summary"] = self.bench_summary()

    def verify_benchmark(self, run_id: str):
        state = self.stream_run()
        self.wait_until(
            lambda: (lambda current: current is not None
                     and current["sent"] == current["next"] == self._inserted_total())(
                self.stream_run()
            ),
            60,
            "all inserted rows consumed and staged",
        )
        state = self.stream_run()
        total = self._inserted_total()
        self.bench["totalRows"] = total
        flat = self.bench.get("outboxRows", [])
        self.check(
            "outbox rows across confirmed rounds tile every output and source sequence 0..N-1",
            [row["seq"] for row in flat] == list(range(total))
            and [row["event"]["sourceSeq"] for row in flat] == list(range(total)),
            {
                "rows": len(flat),
                "total": total,
                "batches": len(self.bench.get("batches", [])),
            },
        )
        all_inputs = []
        text = self._sales(
            "SELECT id || '|' || (extract(epoch from inserted_at)*1000)::bigint || '|' || "
            "region || '|' || amount FROM public.bench_input ORDER BY id"
        )
        for line in text.splitlines():
            if not line.strip():
                continue
            identifier, at, region, amount = line.split("|")
            all_inputs.append(
                {
                    "id": int(identifier),
                    "insertedAtMs": int(at),
                    "region": region,
                    "amount": int(amount),
                }
            )
        self.bench["inputs"] = all_inputs
        sums = {}
        expected = []
        for item in all_inputs:
            region = item["region"]
            before = sums.get(region)
            after = (before or 0) + item["amount"]
            sums[region] = after
            expected.append(
                {
                    "sourceSeq": item["id"] - 1,
                    "port": "output",
                    "record": {
                        "before": None if before is None else {"region": region, "sum": before},
                        "after": {"region": region, "sum": after},
                    },
                }
            )
        actual = [row["event"] for row in flat]
        self.bench["events"] = actual
        self.check(
            "every output event equals the independently computed running per-region retract SUM",
            actual == expected,
            {"expected": len(expected), "actual": len(actual)},
        )
        self.check(
            "every inserted source row was consumed exactly once and staged once",
            state["next"] == total and state["sent"] == total and len(flat) == total,
            {"next": state["next"], "sent": state["sent"], "flat": len(flat), "total": total},
        )
        outbox_now = self._stage(
            "SELECT (SELECT count(*) FROM flowra_io.stream_outputs "
            f"WHERE stream='{prod.STREAM}')::text || '|' || "
            "(SELECT count(*) FROM flowra_io.batches "
            f"WHERE stream='{prod.STREAM}')::text || '|' || "
            f"(SELECT coalesce(sum(used),0) FROM flowra_io.capacity WHERE stream='{prod.STREAM}')::text"
        ).strip()
        self.check(
            "every round was confirmed/released through the maintenance path; staging is empty at the end",
            outbox_now == "0|0|0",
            {"outbox|batches|used": outbox_now},
        )
        self.check(
            "single-unit generation and layout stayed stable during the benchmark",
            state["units"] == 1 and state["epoch"] == 1 and state["paused"] is False,
            {"units": state["units"], "epoch": state["epoch"], "paused": state["paused"]},
        )
        self.check(
            "job remains Running on worker-a before the pause probe",
            self.run_record(run_id).get("state") == "Running",
        )
        last_after = {}
        for event in actual:
            record = event["record"]["after"]
            last_after[record["region"]] = record["sum"]
        source_sums = {}
        for item in all_inputs:
            source_sums[item["region"]] = source_sums.get(item["region"], 0) + item["amount"]
        self.check(
            "final stream state per region equals the source table SUM after all inserts",
            last_after == {key: source_sums[key] for key in sorted(last_after)}
            and sum(source_sums.values()) == sum(
                item["amount"] for item in all_inputs
            ),
            {"source": source_sums, "stream": last_after},
        )

    def _inserted_total(self) -> int:
        value = self._sales("SELECT COALESCE(max(id),0) FROM public.bench_input").strip()
        return int(value or "0")

    def pause_probe(self):
        state_before = self.stream_run()
        started = time.monotonic()
        drain = self.submit_bench(
            "bench-drain",
            "worker-c",
            self.stream_config(
                action="drain", session_mode="once", generation=1, units=1, unit=0, run_ms=0
            ),
            timeout_ms=30000,
        )
        self.wait_run_state(drain["run_id"], ("Completed",), 60)
        self.wait_until(
            lambda: (lambda state: state is not None and state["paused"] is True
                     and state["epoch"] == 2)(self.stream_run()),
            30,
            "drain paused generation 2",
        )
        self.bench["pauseProbe"] = {
            "seconds": round(time.monotonic() - started, 3),
            "runId": drain["run_id"],
            "sentBefore": state_before["sent"],
            "sentAfter": self.stream_run()["sent"],
            "epoch": self.stream_run()["epoch"],
        }
        self.check(
            "drain advances to paused generation 2 and preserves staged outputs",
            self.stream_run()["sent"] == state_before["sent"]
            and self.stream_run()["epoch"] == 2
            and self.stream_run()["paused"] is True,
            self.bench["pauseProbe"],
        )

    def bench_summary(self):
        # Per-round latency, throughput, backlog and resource envelope.
        inputs_by_round = {}
        for tag in [r["tag"] for r in self.bench["rounds"]]:
            inputs_by_round[tag] = self._read_inputs(tag)
        all_events = self.bench.get("events") or []
        rounds = []
        for round_record in self.bench["rounds"]:
            tag = round_record["tag"]
            samples = self._read_samples(tag)
            meta = round_record["producerMeta"]
            rows_in = inputs_by_round[tag]
            inserted = {item["id"]: item["insertedAtMs"] for item in rows_in}
            inserted_ms_sorted = sorted(item["insertedAtMs"] for item in rows_in)
            sent_values = [sample["sent"] for sample in samples]
            latency_rows = []
            for seq in range(round_record["sentBefore"], round_record["sentAfter"]):
                if seq >= len(all_events):
                    raise AssertionError(f"missing outbox event {seq} for {tag}")
                event = all_events[seq]
                source_seq = event["sourceSeq"]
                inserted_at = inserted.get(source_seq + 1)
                if inserted_at is None:
                    raise AssertionError(
                        f"round {tag} output {seq} references id {source_seq + 1} outside the round"
                    )
                index = bisect.bisect_right(sent_values, seq)
                if index >= len(samples):
                    raise AssertionError(
                        f"monitor did not observe output {seq} for {tag} (samples={len(samples)})"
                    )
                observed_at = samples[index]["sampledAtMs"]
                latency_rows.append(
                    {
                        "seq": seq,
                        "sourceSeq": source_seq,
                        "insertedAtMs": inserted_at,
                        "observedAtMs": observed_at,
                        "latencyMs": observed_at - inserted_at,
                    }
                )
            latencies = [row["latencyMs"] for row in latency_rows]
            if latencies and min(latencies) < 0:
                raise AssertionError(f"negative latency in {tag}: {min(latencies)}")
            elapsed_producer = max(0.001, (meta["finishedAtMs"] - meta["startedAtMs"]) / 1000.0)
            first_observed = min(row["observedAtMs"] for row in latency_rows)
            last_observed = max(row["observedAtMs"] for row in latency_rows)
            first_inserted = min(item["insertedAtMs"] for item in rows_in)
            span = max(0.001, (last_observed - first_observed) / 1000.0)
            effective_span = max(0.001, (last_observed - first_inserted) / 1000.0)
            max_backlog = 0
            max_offered_backlog = 0
            max_inflight = 0
            base_rows = round_record["sentBefore"]
            for sample in samples:
                produced = bisect.bisect_right(inserted_ms_sorted, sample["sampledAtMs"])
                max_offered_backlog = max(
                    max_offered_backlog, base_rows + produced - sample["sent"]
                )
                if sample["sampledAtMs"] >= meta["finishedAtMs"]:
                    max_backlog = max(
                        max_backlog, base_rows + round_record["rows"] - sample["sent"]
                    )
                max_inflight = max(max_inflight, sample["nextOffset"] - sample["sent"])
            resource = self._resource_summary(round_record["resourceSamples"])
            resource_slim = {key: value for key, value in resource.items() if key != "samples"}
            result = {
                "tag": tag,
                "kind": round_record["kind"],
                "rows": round_record["rows"],
                "batch": round_record["batch"],
                "sleepMs": round_record["sleepMs"],
                "rateTargetRowsPerSecond": round_record["rateTarget"],
                "producerSeconds": round((meta["finishedAtMs"] - meta["startedAtMs"]) / 1000.0, 3),
                "inputRowsPerSecond": round(round_record["rows"] / elapsed_producer, 3),
                "outboxRowsPerSecond": round(round_record["rows"] / span, 3),
                "effectiveRowsPerSecond": round(round_record["rows"] / effective_span, 3),
                "postProducerSeconds": round(max(0, last_observed - meta["finishedAtMs"]) / 1000.0, 3),
                "latencyMs": latency_stats(latencies),
                "firstObservedAtMs": first_observed,
                "lastObservedAtMs": last_observed,
                "firstInsertedAtMs": first_inserted,
                "maxBacklogRows": max_backlog,
                "maxOfferedBacklogRows": max_offered_backlog,
                "maxInflightRows": max_inflight,
                "samples": len(samples),
                "resource": resource_slim,
                "outbox": {
                    key: value
                    for key, value in (round_record.get("outbox") or {}).items()
                    if key != "batches"
                },
                "rawFile": f"rounds/{tag}.json",
                "producerStdout": round_record["producerStdout"],
                "producerStderr": round_record["producerStderr"],
                "monitorStdout": round_record["monitorStdout"],
                "monitorStderr": round_record["monitorStderr"],
            }
            rounds.append(result)
            raw = {
                "tag": tag,
                "kind": round_record["kind"],
                "params": {
                    "rows": round_record["rows"],
                    "batch": round_record["batch"],
                    "sleepMs": round_record["sleepMs"],
                    "rateTarget": round_record["rateTarget"],
                    "baseId": round_record["baseId"],
                    "sentBefore": round_record["sentBefore"],
                    "sentAfter": round_record["sentAfter"],
                    "nextBefore": round_record["nextBefore"],
                    "nextAfter": round_record["nextAfter"],
                },
                "producerMeta": meta,
                "outbox": round_record.get("outbox"),
                "latencyRows": latency_rows,
                "monitorSamples": samples,
                "resourceSamples": round_record["resourceSamples"],
            }
            (OUTDIR / "rounds").mkdir(parents=True, exist_ok=True)
            (OUTDIR / "rounds" / f"{tag}.json").write_text(json.dumps(raw, indent=1) + "\n")
        steady = [r for r in rounds if r["kind"] == "steady"]
        saturation = [r for r in rounds if r["kind"] == "saturation"]
        warmup = [r for r in rounds if r["kind"] == "warmup"]
        def median_field(items, path):
            values = []
            for item in items:
                value = item
                for key in path:
                    value = value.get(key) if isinstance(value, dict) else None
                    if value is None:
                        break
                if value is not None:
                    values.append(value)
            return median(values)
        def compact(item):
            return {
                "tag": item["tag"],
                "rows": item["rows"],
                "batch": item["batch"],
                "inputRowsPerSecond": item["inputRowsPerSecond"],
                "outboxRowsPerSecond": item["outboxRowsPerSecond"],
                "latencyMs": item["latencyMs"],
                "maxBacklogRows": item["maxBacklogRows"],
                "maxOfferedBacklogRows": item["maxOfferedBacklogRows"],
                "postProducerSeconds": item["postProducerSeconds"],
                "rawFile": item["rawFile"],
            }
        summary = {
            "warmup": [compact(item) for item in warmup],
            "steady": {
                "rounds": len(steady),
                "perRound": [compact(item) for item in steady],
                "median": {
                    "inputRowsPerSecond": median_field(steady, ["inputRowsPerSecond"]),
                    "outboxRowsPerSecond": median_field(steady, ["outboxRowsPerSecond"]),
                    "p50Ms": median_field(steady, ["latencyMs", "p50Ms"]),
                    "p95Ms": median_field(steady, ["latencyMs", "p95Ms"]),
                    "p99Ms": median_field(steady, ["latencyMs", "p99Ms"]),
                    "maxBacklogRows": median_field(steady, ["maxBacklogRows"]),
                    "maxOfferedBacklogRows": median_field(steady, ["maxOfferedBacklogRows"]),
                    "maxInflightRows": median_field(steady, ["maxInflightRows"]),
                    "pluginCpuPercent": median_field(steady, ["resource", "cpuPercent", "plugin"]),
                    "flowraTotalCpuPercent": median_field(steady, ["resource", "cpuPercent", "flowraTotal"]),
                    "pluginPeakRssBytes": median_field(steady, ["resource", "peakRssBytes", "pluginPeakBytes"]),
                    "cgroupPeakMemoryBytes": median_field(steady, ["resource", "cgroup", "peakMemoryBytes"]),
                },
                "ranges": {
                    "inputRowsPerSecond": [
                        min(i["inputRowsPerSecond"] for i in steady),
                        max(i["inputRowsPerSecond"] for i in steady),
                    ] if steady else [],
                    "p99Ms": [
                        min(i["latencyMs"]["p99Ms"] for i in steady),
                        max(i["latencyMs"]["p99Ms"] for i in steady),
                    ] if steady else [],
                },
            },
            "saturation": [compact(item) for item in saturation],
            "correctness": {
                "outputRows": len(all_events),
                "insertedRows": self.bench.get("totalRows"),
                "outboxBatches": len(self.bench.get("batches") or []),
                "checks": list(self.checks),
                "pauseProbe": self.bench.get("pauseProbe"),
            },
            "artifacts": {
                "roundFiles": [f"rounds/{r['tag']}.json" for r in rounds],
                "preflight": "preflight.json",
                "summary": "summary.json",
            },
        }
        return rounds, summary


def write_evidence(outdir: Path, topology, ok: bool, error, started_iso: str, duration: float):
    outdir.mkdir(parents=True, exist_ok=True)
    (outdir / "rounds").mkdir(parents=True, exist_ok=True)
    binaries = {}
    for name in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
        path = prod.BIN / name
        if path.is_file():
            binaries[name] = {"sha256": sha256_file(path), "mtime": datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat()}
    cgroup = getattr(topology, "bench", {}).get("cgroup")
    rounds = getattr(topology, "bench", {}).get("rounds_summary", [])
    bench = getattr(topology, "bench", {}).get("summary", {})
    raw_written = bool(rounds)
    if not bench:
        bench = {"error": "benchmark did not reach the evidence aggregation step"}
    summary = {
        "task": "B2 stream performance baseline",
        "profile": PROFILE,
        "status": "ok" if ok else "failed",
        "ok": ok,
        "error": error,
        "startedAt": started_iso,
        "durationSeconds": round(duration, 2),
        "candidate": {
            "branch": _git_info().get("branch"),
            "head": _git_info().get("head"),
            "gitStatusShort": _git_info().get("status"),
            "binDir": str(prod.BIN),
            "binaries": binaries,
            "plugin": topology.artifacts.get("plugin"),
            "policySha256": topology.artifacts.get("policySha256"),
            "note": "binaries were built from the checked-out source tree; SHA-256 and mtime are authoritative for this run",
        },
        "topology": {
            "coordinators": 1,
            "workers": len(prod.WORKERS),
            "workerNames": prod.WORKERS,
            "simulation": "Docker bridge network namespaces on one WSL2 host",
            "network": topology.notes.get("network"),
            "sharedRuntimeStorage": topology.notes.get("sharedRuntimeStorage"),
            "sharedStreamStaging": topology.notes.get("sharedStreamStaging"),
            "postgresImage": topology.notes.get("postgresImage"),
            "rustfsImage": topology.notes.get("rustfsImage"),
            "rustfsImageId": topology.notes.get("rustfsImageId"),
            "nodesOnline": [
                item.get("id") or item.get("node_id") or item.get("node")
                for item in (topology.notes.get("nodesOnline") or [])
                if isinstance(item, dict)
            ],
            "cgroup": cgroup,
        },
        "workload": {
            "stream": prod.STREAM,
            "source": "PostgreSQL trigger CDC on sales.public.orders (ops/postgres-cdc.sql)",
            "sql": "SELECT region, SUM(amount) FROM orders GROUP BY region",
            "sqlKey": "id",
            "units": 1,
            "pageRows": SETTINGS["page_rows"],
            "pollMs": SETTINGS["poll_ms"],
            "runMs": SETTINGS["run_ms"],
            "timeoutMs": SETTINGS["timeout_ms"],
            "producer": "server-side PL/pgSQL bench_produce: INSERT rows, COMMIT per batch, pg_sleep pacing",
            "warmup": SETTINGS["warmup"],
            "steady": SETTINGS["steady"],
            "saturation": SETTINGS["saturation"],
            "monitorIntervalMs": SETTINGS["monitor_interval_ms"],
            "resourceIntervalMs": SETTINGS["resource_interval_ms"],
            "latencyDefinition": "observed_at (first stage.bench_samples sample with stream_runs.sent > output seq) minus inserted_at recorded inside the source transaction; includes page accumulation, worker polling, processing, PostgreSQL commit and monitor sampling interval",
            "throughputDefinition": "inputRowsPerSecond = rows / (bench_produce finished_at - started_at); outboxRowsPerSecond = rows / (last observed - first observed); both from DB clock",
            "backlogDefinition": "maxBacklogRows = max over monitor samples at/after producer commit of (rows before round + rows in round - stream_runs.sent), i.e. committed rows not yet staged; maxOfferedBacklogRows = max over all samples of (base + rows whose inserted_at <= sample time - sent), which also counts rows still inside an uncommitted source transaction",
            "consumerMaintenance": "Between rounds the benchmark acts as a synthetic consumer after verifying the staged rows: it calls flowra_io.confirm_output for head batches in order (bench_confirm_all) and releases them. This keeps the 1,024-batch staging cap from stopping the workload; confirmation time is outside the measured round window and no Doris target is involved.",
        },
        "method": {
            "platform": "WSL2/Linux + Docker production topology; A3 StreamTopology reused",
            "rawData": "rounds/*.json contains per-row latency rows, monitor samples and resource samples",
            "percentiles": "linear interpolation on sorted per-row values",
            "clock": "PostgreSQL clock_timestamp() on the same service container; no Windows timing",
            "notProductionClaim": True,
            "limits": [
                "single WSL2 host, shared kernel/disk; Docker network namespaces simulate hosts",
                "three Workers online but the benchmark stream uses one unit; multi-unit scaling is not measured",
                "measurement includes PostgreSQL source-trigger and staging work, stream worker, monitor sampling and one host's scheduling noise; it is not a production SLA",
                "Doris delivery, settle process, Kafka input and primary-failover paths are not part of this baseline (see A3/A5 and task-1/task-3)",
                "outbox confirmation/release is benchmark maintenance between rounds; it is not a measured output-commit path and does not verify a Doris target",
                "drain/pause is measured once at the end; failure/Coordinator recovery timing is covered by A3/A5, not here",
            ],
        },
        "environment": collect_environment(),
        "preflight": json.loads((outdir / "preflight.json").read_text()) if (outdir / "preflight.json").exists() else None,
        "rounds": rounds,
        "summary": bench,
        "checks": list(topology.checks),
        "rawRoundsWritten": raw_written,
        "artifacts": {"binaries.sha256": "binaries.sha256", "environment.json": "environment.json", "environment.txt": "environment.txt", "rounds/": "rounds/"},
    }
    (outdir / "summary.json").write_text(json.dumps(summary, indent=1) + "\n")
    (outdir / "environment.json").write_text(json.dumps(summary["environment"], indent=1) + "\n")
    (outdir / "environment.txt").write_text(
        "\n".join(
            [
                f"capturedAt: {summary['environment'].get('capturedAt')}",
                f"uname: {summary['environment'].get('uname')}",
                f"cpuModel: {summary['environment'].get('cpuModel')}",
                f"logicalCpus: {summary['environment'].get('logicalCpus')}",
                f"memTotalBytes: {summary['environment'].get('memTotalBytes')}",
                f"loadavg: {summary['environment'].get('loadavg')}",
                f"cgroup: {summary['environment'].get('cgroup')}",
                f"docker: {json.dumps(summary['environment'].get('docker'), ensure_ascii=False)}",
                f"git: {json.dumps(summary['environment'].get('git'), ensure_ascii=False)}",
                f"otherLoad (preflight): {json.dumps((summary.get('preflight') or {}).get('otherLoadProcesses'), ensure_ascii=False)}",
                f"containers (preflight): {json.dumps((summary.get('preflight') or {}).get('containers'), ensure_ascii=False)}",
            ]
        )
        + "\n"
    )
    (outdir / "binaries.sha256").write_text(
        "\n".join(f"{item['sha256']}  {name}" for name, item in binaries.items()) + "\n"
    )
    print(f"[bench-stream] evidence written to {outdir}", flush=True)
    return summary


def main():
    if os.name == "nt":
        raise SystemExit("run inside WSL/Linux where Docker and systemd are available")
    if "FLOWRA_CGROUP_ROOT" not in os.environ:
        raise SystemExit("missing delegated cgroup root; run through this script's systemd-run wrapper")
    started_iso = utc_now()
    started = time.monotonic()
    OUTDIR.mkdir(parents=True, exist_ok=True)
    for needed in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
        if not (prod.BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {prod.BIN / needed}")
    if not prod.SHARED:
        raise SystemExit("shared production topology is required for this baseline")
    root = Path(tempfile.mkdtemp(prefix="flowra-stream-perf-"))
    topology = BenchTopology(root, True, PROFILE)
    ok, error = False, None
    try:
        print(f"[bench-stream] profile={PROFILE} out={OUTDIR} bin={prod.BIN}", flush=True)
        topology.run()
        ok = True
    except Exception as exc:
        error = repr(exc)
        traceback.print_exc()
    finally:
        duration = time.monotonic() - started
        try:
            summary = write_evidence(OUTDIR, topology, ok, error, started_iso, duration)
            print(json.dumps({"ok": ok, "error": error, "out": str(OUTDIR), "rounds": len(summary.get("rounds") or []), "durationSeconds": round(duration, 2)}, ensure_ascii=False), flush=True)
        except Exception:
            traceback.print_exc()
        if KEEP:
            print(f"[bench-stream] keeping workspace {root}", flush=True)
        else:
            shutil.rmtree(root, ignore_errors=True)
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
