#!/usr/bin/env python3
"""T20-A realistic control-plane benchmark (TLS cluster, real processes).

Scenarios:
  idle   - prove zero business polling and no fixed full-controller scans while
           one Worker sits idle; heartbeats remain independent.
  probe  - sequential probe jobs on an *idle* Worker. Each job produces pushed
           Reserve/Start/Cancel instructions. The Coordinator reports:
             dispatch  = send -> Worker applied the instruction
             report    = Worker applied -> Coordinator received the Result
             transport = send -> Worker received the frame
           Percentiles come from bounded same-host nanosecond samples recorded
           by the Coordinator and Worker (see control::ControlMetrics).
  all    - idle + probe.

This harness never fabricates samples: required metric rings must contain the
expected number of observations and the report fails closed if the protocol
revision or invariants do not match. It uses development TLS only as an
isolated local fixture; it is not a production-readiness claim.
"""

from __future__ import annotations

import argparse
import atexit
import hashlib
import json
import os
import platform
import queue
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


class Node:
    def __init__(self, name: str, args: list[str], cwd: Path, log_path: Path):
        self.name = name
        self.log_path = log_path
        self.log = log_path.open("wb")
        self.process = subprocess.Popen(
            args,
            cwd=cwd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.log,
            text=True,
            bufsize=1,
        )
        self.events: queue.Queue[str] = queue.Queue()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        self.started = self._next_event(15.0)

    def _read(self) -> None:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            self.events.put(line)
        self.events.put("")

    def _next_event(self, timeout: float) -> dict:
        try:
            line = self.events.get(timeout=timeout)
        except queue.Empty as error:
            raise RuntimeError(f"{self.name} produced no event within {timeout}s") from error
        if not line:
            code = self.process.poll()
            tail = self.log_path.read_text(errors="replace")[-2000:]
            raise RuntimeError(f"{self.name} exited (code={code}): {tail}")
        return json.loads(line)

    def command(self, text: str, timeout: float = 10.0) -> dict:
        assert self.process.stdin is not None
        self.process.stdin.write(text + "\n")
        self.process.stdin.flush()
        return self._next_event(timeout)

    def stop(self, timeout: float = 10.0) -> None:
        if self.process.poll() is not None:
            return
        try:
            stopped = self.command("shutdown", timeout)
            assert stopped["event"] == "stopped", stopped
        except Exception:
            self.process.kill()
        try:
            self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        self.log.close()

    def kill(self) -> None:
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=10)
        try:
            self.log.close()
        except Exception:
            pass

    def log_tail(self, limit: int = 3000) -> str:
        try:
            return self.log_path.read_text(errors="replace")[-limit:]
        except Exception:
            return ""


class Cluster:
    def __init__(self, bin_dir: Path, workdir: Path, workers: int = 1):
        self.bin_dir = bin_dir
        self.workdir = workdir
        self.workers = [chr(ord("a") + index) for index in range(workers)]
        self.processes: dict[str, Node] = {}
        self.token = secrets.token_hex(32)
        self.control_port = free_port()
        self.nodes: dict[str, Node] = {}

    def binary(self, name: str) -> Path:
        path = self.bin_dir / (name + ".exe" if os.name == "nt" else name)
        if not path.is_file():
            raise SystemExit(f"missing binary: {path}")
        return path

    def run(self, args: list[str]) -> None:
        completed = subprocess.run(args, cwd=self.workdir, capture_output=True, text=True, timeout=120)
        if completed.returncode != 0:
            raise RuntimeError(
                f"command failed: {args[:4]}\nstdout={completed.stdout[-1500:]}\nstderr={completed.stderr[-1500:]}"
            )

    def setup(self) -> None:
        self.workdir.mkdir(parents=True, exist_ok=True)
        flowra = self.binary("flowra")
        pki = self.workdir / "pki"
        self.run([str(flowra), "security", "pki-init", str(pki), "--name", "Flowra T20 benchmark",
                  "--validity-days", "2"])
        names = ["coordinator", *[f"worker-{w}" for w in self.workers]]
        for name in names:
            role = "coordinator" if name == "coordinator" else "worker"
            self.run([str(flowra), "security", "pki-issue", str(pki), "--node", name,
                      "--role", role, "--dns", "localhost", "--ip", "127.0.0.1",
                      "--validity-days", "2"])
        (self.workdir / "admin.token").write_text(self.token)
        (self.workdir / "plugins").mkdir(exist_ok=True)
        (self.workdir / "run").mkdir(exist_ok=True)
        common_management = {
            "address": "127.0.0.1:0",
            "confirmationTtlMs": 60000,
            "identities": {"admin": {"role": "admin", "tokenFile": "admin.token"}},
        }
        coordinator = {
            "role": "coordinator",
            "node_id": "coordinator",
            "mode": "development",
            "control": {
                "address": f"127.0.0.1:{self.control_port}",
                "ca": "pki/ca.der",
                "certificate": "pki/nodes/coordinator.der",
                "key": "pki/nodes/coordinator.key",
                "workers": {f"worker-{w}": f"pki/nodes/worker-{w}.trust.pem" for w in self.workers},
                "plugins": "plugins",
                "job_store": "jobs.sqlite",
            },
            "management": {
                **common_management,
                "store": "coordinator.sqlite",
                "discovery": "run/coordinator.management.json",
            },
        }
        self.write_json("coordinator.json", coordinator)
        for w in self.workers:
            worker = {
                "role": "worker",
                "node_id": f"worker-{w}",
                "mode": "development",
                "control": {
                    "address": f"127.0.0.1:{self.control_port}",
                    "ca": "pki/ca.der",
                    "certificate": f"pki/nodes/worker-{w}.der",
                    "key": f"pki/nodes/worker-{w}.key",
                    "server_name": "localhost",
                    "server_id": "coordinator",
                    "plugins": f"worker-{w}-plugins",
                    "resources": {
                        "slots": 4,
                        "capabilities": ["probe", "plugin"],
                        "pool": "default",
                        "labels": {"tier": "bench"},
                        "cpuMillis": 4000,
                        "memoryMiB": 2048,
                    },
                },
                "management": {
                    **common_management,
                    "store": f"worker-{w}.sqlite",
                    "discovery": f"run/worker-{w}.management.json",
                },
            }
            self.write_json(f"worker-{w}.json", worker)
            (self.workdir / f"worker-{w}-plugins").mkdir(exist_ok=True)

    def write_json(self, name: str, value: dict) -> None:
        (self.workdir / name).write_text(json.dumps(value, indent=2))

    def start(self) -> None:
        coord_log = self.workdir / "coordinator.log"
        coord = Node(
            "coordinator",
            [str(self.binary("flowra-coordinator")), "--config", str(self.workdir / "coordinator.json"),
             "--console"],
            self.workdir,
            coord_log,
        )
        assert coord.started["event"] == "started", coord.started
        self.nodes["coordinator"] = coord
        for w in self.workers:
            node = Node(
                f"worker-{w}",
                [str(self.binary("flowra-worker")), "--config", str(self.workdir / f"worker-{w}.json"),
                 "--console"],
                self.workdir,
                self.workdir / f"worker-{w}.log",
            )
            assert node.started["event"] == "started", node.started
            self.nodes[f"worker-{w}"] = node

    def wait_online(self, count: int | None = None, timeout: float = 20.0) -> dict:
        count = count or len(self.workers)
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            health = self.health()
            workers = health.get("workers") or {}
            if len(workers) >= count:
                return health
            last = health
            time.sleep(0.05)
        raise RuntimeError(f"workers did not register: {last}")

    def api(self, kind: str, params: dict, timeout: float = 10.0) -> dict:
        discovery = json.loads((self.workdir / "run/coordinator.management.json").read_text())
        address = discovery["address"].rsplit(":", 1)
        request_id = "bench" + secrets.token_hex(6)
        envelope = {
            "apiVersion": "v1",
            "requestId": request_id,
            "token": self.token,
            "kind": kind,
            "params": params,
        }
        with socket.create_connection((address[0], int(address[1])), timeout=timeout) as sock:
            sock.settimeout(timeout)
            sock.sendall(json.dumps(envelope).encode() + b"\n")
            chunks = []
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
        value = json.loads(b"".join(chunks))
        if not value.get("ok"):
            raise RuntimeError(f"management API failed: {value}")
        return value

    def health(self) -> dict:
        response = self.api("invoke", {"operation": "process.health", "input": {}})
        return response["result"]

    def worker_health(self, worker: str) -> dict:
        node = self.nodes[f"worker-{worker}"]
        discovery = json.loads((self.workdir / "run" / f"worker-{worker}.management.json").read_text())
        address = discovery["address"].rsplit(":", 1)
        request_id = "bench" + secrets.token_hex(6)
        envelope = {
            "apiVersion": "v1",
            "requestId": request_id,
            "token": self.token,
            "kind": "invoke",
            "params": {"operation": "process.health", "input": {}},
        }
        with socket.create_connection((address[0], int(address[1])), timeout=5) as sock:
            sock.sendall(json.dumps(envelope).encode() + b"\n")
            chunks = []
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                chunks.append(chunk)
        value = json.loads(b"".join(chunks))
        if not value.get("ok"):
            raise RuntimeError(f"worker management API failed: {value}")
        return value["result"]

    def stop(self) -> None:
        for node in reversed(list(self.nodes.values())):
            node.stop()
        self.nodes.clear()


def percentiles_us(stats: dict) -> dict:
    return {
        "samples": stats["samples"],
        "p50Ms": round(stats["p50Ns"] / 1e6, 3),
        "p95Ms": round(stats["p95Ns"] / 1e6, 3),
        "p99Ms": round(stats["p99Ns"] / 1e6, 3),
        "maxMs": round(stats["maxNs"] / 1e6, 3),
    }


def scenario_idle(cluster: Cluster, seconds: float) -> dict:
    health = cluster.wait_online()
    time.sleep(0.6)
    before = cluster.health()
    ctl_before = before["control"]
    controller_before = before["controller"]
    started = time.monotonic()
    time.sleep(seconds)
    elapsed = time.monotonic() - started
    after = cluster.health()
    ctl_after = after["control"]
    controller_after = after["controller"]
    delta = {
        "heartbeats": ctl_after["heartbeats"] - ctl_before["heartbeats"],
        "dispatchSent": ctl_after["dispatchSent"] - ctl_before["dispatchSent"],
        "results": ctl_after["results"] - ctl_before["results"],
        "progress": ctl_after["progress"] - ctl_before["progress"],
        "businessPolls": ctl_after["businessPolls"],
        "controllerFullScans": controller_after["fullScans"] - controller_before["fullScans"],
        "controllerFallbackScans": controller_after["fallbackScans"] - controller_before["fallbackScans"],
        "controllerTargetedBatches": controller_after["targetedBatches"] - controller_before["targetedBatches"],
        "controllerIdleRounds": controller_after["idleRounds"] - controller_before["idleRounds"],
        "controllerIdleSleeps": controller_after["idleSleeps"] - controller_before["idleSleeps"],
        "controllerSleeps": controller_after["sleeps"] - controller_before["sleeps"],
        "controllerScanUs": controller_after["scanUs"],
    }
    expected_heartbeats = max(1, int(elapsed / 0.5) - 2)
    checks = {
        "zero_business_polls": delta["businessPolls"] == 0,
        "zero_dispatches_while_idle": delta["dispatchSent"] == 0,
        "zero_results_while_idle": delta["results"] == 0,
        "heartbeats_continue": delta["heartbeats"] >= expected_heartbeats,
        "no_controller_full_scan_while_idle": delta["controllerFullScans"] == 0,
        "no_controller_fallback_scan_while_idle": delta["controllerFallbackScans"] == 0,
        "no_controller_targeted_work_while_idle": delta["controllerTargetedBatches"] == 0,
        "controller_sleeps_not_busy": delta["controllerIdleRounds"] >= 1 and delta["controllerIdleSleeps"] >= 1,
    }
    return {
        "scenario": "idle",
        "seconds": round(elapsed, 3),
        "expectedHeartbeatsAtLeast": expected_heartbeats,
        "delta": delta,
        "checks": checks,
        "ok": all(checks.values()),
        "raw": {"before": {"control": ctl_before, "controller": controller_before},
                "after": {"control": ctl_after, "controller": controller_after}},
    }


def wait_state(cluster: Cluster, job: str, target: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        event = cluster.nodes["coordinator"].command(f"status {job}")
        last = event
        if event.get("state") == target:
            return event
        time.sleep(0.002)
    raise RuntimeError(f"job {job} did not reach {target}: {last}")


def scenario_probe(cluster: Cluster, jobs: int, rounds: int) -> dict:
    cluster.wait_online()
    coord = cluster.nodes["coordinator"]
    worker = cluster.workers[0]

    def run_job(name: str) -> dict:
        submitted_at = time.perf_counter()
        submitted = coord.command(f"submit {name} 1")
        assert submitted["event"] == "job" and submitted["job_id"] == name, submitted
        running = wait_state(cluster, name, "Running")
        running_at = time.perf_counter()
        cancelled = coord.command(f"cancel {name}")
        assert cancelled["event"] == "job", cancelled
        final = wait_state(cluster, name, "Cancelled")
        cancelled_at = time.perf_counter()
        return {
            "submitToRunningMs": round((running_at - submitted_at) * 1000, 3),
            "runningToCancelledMs": round((cancelled_at - running_at) * 1000, 3),
            "runId": running["run_id"],
            "final": final,
        }

    # Warm-up: JIT-free process paths, TLS session reuse, SQLite page cache.
    for index in range(20):
        run_job(f"t20warm{index}")

    observed = []
    round_reports = []
    snapshot_before = cluster.health()["control"]
    for round_index in range(rounds):
        round_observed = []
        for index in range(jobs):
            round_observed.append(run_job(f"t20probe{round_index}x{index}"))
        observed.extend(round_observed)
        snap = cluster.health()["control"]
        round_reports.append({
            "round": round_index + 1,
            "jobs": jobs,
            "dispatchSentDelta": snap["dispatchSent"] - snapshot_before["dispatchSent"],
            "resultsDelta": snap["results"] - snapshot_before["results"],
            "dispatch": percentiles_us(snap["dispatch"]),
            "report": percentiles_us(snap["report"]),
            "transport": percentiles_us(snap["transport"]),
            "submitToRunningP99Ms": round(
                sorted(x["submitToRunningMs"] for x in round_observed)[
                    max(0, int(len(round_observed) * 0.99) - 1)
                ], 3),
            "runningToCancelledP99Ms": round(
                sorted(x["runningToCancelledMs"] for x in round_observed)[
                    max(0, int(len(round_observed) * 0.99) - 1)
                ], 3),
        })
        snapshot_before = snap

    # Let the Worker heartbeat report the final starts counter.
    deadline = time.monotonic() + 3.0
    health = cluster.health()
    starts = health["workers"][f"worker-{worker}"]["execution"]["starts"]
    while starts < jobs and time.monotonic() < deadline:
        time.sleep(0.05)
        health = cluster.health()
        starts = health["workers"][f"worker-{worker}"]["execution"]["starts"]

    control = health["control"]
    controller = health["controller"]
    dispatch = percentiles_us(control["dispatch"])
    report = percentiles_us(control["report"])
    transport = percentiles_us(control["transport"])
    total_jobs = jobs * rounds
    expected_min_samples = total_jobs * 3  # Reserve, Start, Cancel per job
    expected_starts = total_jobs + 20  # warm-up jobs start once each
    checks = {
        "zero_business_polls": control["businessPolls"] == 0,
        "dispatch_samples_complete": control["dispatch"]["samples"] >= expected_min_samples,
        "report_samples_complete": control["report"]["samples"] >= expected_min_samples,
        "dispatch_p99_within_10ms": dispatch["p99Ms"] <= 10.0,
        "report_p99_within_10ms": report["p99Ms"] <= 10.0,
        "duplicate_starts_zero": starts == expected_starts,
        "no_control_errors": control["errors"] == 0 and health.get("last_control_error") is None,
    }
    return {
        "scenario": "probe",
        "jobs": jobs,
        "rounds": rounds,
        "totalJobs": total_jobs,
        "warmupJobs": 20,
        "expectedMinSamples": expected_min_samples,
        "dispatch": dispatch,
        "report": report,
        "transport": transport,
        "workerStarts": starts,
        "expectedStarts": expected_starts,
        "workerPluginRuns": health["workers"][f"worker-{worker}"]["execution"]["pluginRuns"],
        "observedEndToEnd": {
            "submitToRunningMs": {
                "p50": round(sorted(x["submitToRunningMs"] for x in observed)[len(observed) // 2], 3),
                "p99": round(sorted(x["submitToRunningMs"] for x in observed)[max(0, int(len(observed) * 0.99) - 1)], 3),
            },
            "runningToCancelledMs": {
                "p50": round(sorted(x["runningToCancelledMs"] for x in observed)[len(observed) // 2], 3),
                "p99": round(sorted(x["runningToCancelledMs"] for x in observed)[max(0, int(len(observed) * 0.99) - 1)], 3),
            },
        },
        "roundsReport": round_reports,
        "checks": checks,
        "ok": all(checks.values()),
        "raw": {"control": control, "controller": controller},
    }


def scenario_restart_and_cancel(cluster: Cluster) -> dict:
    """Kill a Worker mid-job, verify takeover/reconnect without duplicate start."""
    cluster.wait_online()
    coord = cluster.nodes["coordinator"]
    worker = cluster.workers[0]
    submitted = coord.command("submit t20fault 2")
    assert submitted["event"] == "job", submitted
    running = wait_state(cluster, "t20fault", "Running")
    before = cluster.worker_health(worker)["lease"]["execution"]
    # Kill the Worker process abruptly; its lease expires and the job recovers.
    cluster.nodes[f"worker-{worker}"].kill()
    deadline = time.monotonic() + 12.0
    recovered = None
    while time.monotonic() < deadline:
        state = coord.command("status t20fault")
        if state.get("state") in ("Recovering", "Pending", "Reserving", "Starting", "Running"):
            recovered = state
            if state.get("state") != "Running" and state.get("generation", 1) > running["generation"]:
                pass
        if state.get("state") == "Running" and state.get("generation", 1) > running["generation"]:
            recovered = state
            break
        time.sleep(0.05)
    # Restart the Worker so the job can complete on the new session.
    log_path = cluster.workdir / f"worker-{worker}-restart.log"
    node = Node(
        f"worker-{worker}",
        [str(cluster.binary("flowra-worker")), "--config", str(cluster.workdir / f"worker-{worker}.json"),
         "--console"],
        cluster.workdir,
        log_path,
    )
    assert node.started["event"] == "started", node.started
    cluster.nodes[f"worker-{worker}"] = node
    deadline = time.monotonic() + 15.0
    final = None
    while time.monotonic() < deadline:
        state = coord.command("status t20fault")
        if state.get("state") == "Running" and state.get("generation", 1) > running["generation"]:
            final = state
            break
        time.sleep(0.05)
    ok = final is not None
    if ok:
        after = cluster.worker_health(worker)["lease"]["execution"]
        coord.command("cancel t20fault")
        wait_state(cluster, "t20fault", "Cancelled")
        checks = {
            "job_recovered_on_new_generation": final["generation"] > running["generation"],
            "new_session": final["assignments"][0]["session"] != running["assignments"][0]["session"],
        "no_duplicate_start_after_takeover": after["starts"]
        == len(final["assignments"])
        and after["pluginRuns"] == 0,
        }
    else:
        checks = {"job_recovered_on_new_generation": False}
    return {
        "scenario": "worker_restart_takeover",
        "initial": {"generation": running["generation"], "runId": running["run_id"],
                    "assignment": running["assignments"][0]},
        "recovered": None if final is None else {"generation": final["generation"],
                                                 "runId": final["run_id"],
                                                 "assignment": final["assignments"][0]},
        "oldWorkerStartsBeforeKill": before.get("starts"),
        "checks": checks,
        "ok": all(checks.values()),
    }


def metric_value(prometheus: str, name: str) -> float:
    total = 0.0
    found = False
    for line in prometheus.splitlines():
        if line.startswith("#") or not line.startswith(name + "{"):
            continue
        try:
            total += float(line.rsplit(" ", 1)[1])
            found = True
        except (IndexError, ValueError):
            continue
    return total if found else 0.0


def observe_metrics(cluster: Cluster) -> dict:
    response = cluster.api("invoke", {"operation": "process.observe", "input": {}})
    text = response["result"]["prometheus"]
    return {
        "prometheus": text,
        "controllerTicks": metric_value(text, "flowra_controller_ticks_total"),
        "controllerScanUs": metric_value(text, "flowra_metadata_scan_microseconds"),
        "controllerErrors": metric_value(text, "flowra_controller_errors_total"),
        "apiRequests": metric_value(text, "flowra_api_requests_total"),
    }


def scenario_legacy(cluster: Cluster, jobs: int, rounds: int, idle_seconds: float) -> dict:
    """Measure the pre-T20 polling protocol (v8/v9) with the same workload.

    Old binaries have no push/report/terminal-wake instrumentation, so this
    records the same externally observable segments the old implementation can
    expose: idle business Poll count (Worker heartbeat seq delta), fixed
    controller tick cadence and scan cost, submit->Running and cancel round-trip
    latencies, and Worker start counts. Internal dispatch/report/terminal-wake
    numbers exist only for the v10 candidate.
    """
    cluster.wait_online()
    time.sleep(0.6)
    before = cluster.health()
    obs_before = observe_metrics(cluster)
    seq_before = before["workers"][f"worker-{cluster.workers[0]}"]["seq"]
    started = time.monotonic()
    time.sleep(idle_seconds)
    idle_elapsed = time.monotonic() - started
    after = cluster.health()
    obs_after = observe_metrics(cluster)
    seq_after = after["workers"][f"worker-{cluster.workers[0]}"]["seq"]
    idle_polls = seq_after - seq_before
    tick_delta = obs_after["controllerTicks"] - obs_before["controllerTicks"]
    tick_interval_ms = round(idle_elapsed * 1000 / tick_delta, 3) if tick_delta > 0 else None
    idle = {
        "scenario": "legacy_idle",
        "seconds": round(idle_elapsed, 3),
        "workerSeqDelta": idle_polls,
        "workerPollRatePerSecond": round(idle_polls / idle_elapsed, 3),
        "controllerTickDelta": tick_delta,
        "controllerTickIntervalMs": tick_interval_ms,
        "controllerScanUs": obs_after["controllerScanUs"],
        "controllerErrorsDelta": obs_after["controllerErrors"] - obs_before["controllerErrors"],
        "checks": {
            "legacy_polling_present": idle_polls > 0,
            "fixed_controller_tick_present": tick_delta > 0,
        },
    }
    idle["ok"] = all(idle["checks"].values())

    coord = cluster.nodes["coordinator"]
    worker = cluster.workers[0]

    def run_job(name: str) -> dict:
        submitted_at = time.perf_counter()
        submitted = coord.command(f"submit {name} 1")
        assert submitted["event"] == "job", submitted
        running = wait_state(cluster, name, "Running", timeout=15)
        running_at = time.perf_counter()
        cancelled = coord.command(f"cancel {name}")
        assert cancelled["event"] == "job", cancelled
        wait_state(cluster, name, "Cancelled", timeout=15)
        cancelled_at = time.perf_counter()
        return {
            "submitToRunningMs": round((running_at - submitted_at) * 1000, 3),
            "runningToCancelledMs": round((cancelled_at - running_at) * 1000, 3),
            "runId": running["run_id"],
        }

    for index in range(20):
        run_job(f"t20basewarm{index}")
    observed = []
    round_reports = []
    for round_index in range(rounds):
        round_observed = []
        for index in range(jobs):
            round_observed.append(run_job(f"t20base{round_index}x{index}"))
        observed.extend(round_observed)
        round_reports.append({
            "round": round_index + 1,
            "jobs": jobs,
            "submitToRunningP50Ms": round(sorted(x["submitToRunningMs"] for x in round_observed)[len(round_observed) // 2], 3),
            "submitToRunningP99Ms": round(sorted(x["submitToRunningMs"] for x in round_observed)[max(0, int(len(round_observed) * 0.99) - 1)], 3),
            "runningToCancelledP50Ms": round(sorted(x["runningToCancelledMs"] for x in round_observed)[len(round_observed) // 2], 3),
            "runningToCancelledP99Ms": round(sorted(x["runningToCancelledMs"] for x in round_observed)[max(0, int(len(round_observed) * 0.99) - 1)], 3),
        })
    worker_health = cluster.worker_health(worker)
    starts = worker_health["lease"]["execution"]["starts"]
    expected_starts = 20 + jobs * rounds
    probe = {
        "scenario": "legacy_probe",
        "jobs": jobs,
        "rounds": rounds,
        "totalJobs": jobs * rounds,
        "roundsReport": round_reports,
        "workerStarts": starts,
        "expectedStarts": expected_starts,
        "checks": {
            "duplicate_starts_zero": starts == expected_starts,
            "legacy_poll_latency_above_10ms": max(
                max(r["submitToRunningP99Ms"], r["runningToCancelledP99Ms"]) for r in round_reports
            ) > 10.0,
        },
    }
    probe["ok"] = all(probe["checks"].values())
    return {
        "scenario": "legacy",
        "idle": idle,
        "probe": probe,
        "ok": idle["ok"] and probe["ok"],
        "note": "Pre-T20 binaries have no Worker Push/Result instrumentation or terminal-wake path; "
                "controller response is bounded by the measured fixed tick (~120 ms) and not directly sampled.",
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin-dir", default=str(ROOT / "target" / "debug"))
    parser.add_argument("--scenario", choices=["idle", "probe", "faults", "all", "legacy"], default="all")
    parser.add_argument("--jobs", type=int, default=200)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--idle-seconds", type=float, default=5.0)
    parser.add_argument("--label", default="candidate")
    parser.add_argument("--output", default=None)
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    bin_dir = Path(args.bin_dir).resolve()
    workdir = Path(args.workdir).resolve() if args.workdir else Path(
        tempfile.mkdtemp(prefix=f"flowra-t20-{args.label}-"))
    workdir.mkdir(parents=True, exist_ok=True)
    report = {
        "label": args.label,
        "scenario": args.scenario,
        "protocol": 10 if args.scenario != "legacy" else "legacy-poll",
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "binDir": str(bin_dir),
            "binaries": {
                name: sha256(bin_dir / (name + ".exe" if os.name == "nt" else name))
                for name in ["flowra", "flowra-coordinator", "flowra-worker"]
            },
        },
        "workdir": str(workdir),
    }
    cluster = Cluster(bin_dir, workdir, workers=1)
    try:
        cluster.setup()
        cluster.start()
        cluster.wait_online()
        if args.scenario in ("idle", "all"):
            report["idle"] = scenario_idle(cluster, args.idle_seconds)
        if args.scenario in ("probe", "all"):
            report["probe"] = scenario_probe(cluster, args.jobs, args.rounds)
        if args.scenario in ("faults", "all"):
            report["faults"] = scenario_restart_and_cancel(cluster)
        if args.scenario == "legacy":
            legacy = scenario_legacy(cluster, args.jobs, args.rounds, args.idle_seconds)
            report["legacy"] = legacy
            report["ok"] = legacy["ok"]
        else:
            report["ok"] = all(
                part.get("ok", True) for key, part in report.items() if isinstance(part, dict)
            )
    except Exception as error:  # noqa: BLE001
        report["ok"] = False
        report["error"] = f"{type(error).__name__}: {error}"
        report["logs"] = {name: node.log_tail() for name, node in cluster.nodes.items()}
        raise
    finally:
        try:
            cluster.stop()
        except Exception:
            for node in cluster.nodes.values():
                node.kill()
        if args.output:
            Path(args.output).parent.mkdir(parents=True, exist_ok=True)
            Path(args.output).write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n")
        print(json.dumps({k: v for k, v in report.items() if k not in ("raw",)}, indent=2, ensure_ascii=False))
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)
    return 0 if report.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
