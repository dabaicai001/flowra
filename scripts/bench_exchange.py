"""Local F04 release benchmark. Requires Python 3 and psutil for process sampling."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

import psutil


BIN = Path(__file__).resolve().parents[1] / "target" / "release"
EXT = ".exe" if os.name == "nt" else ""


def request(process, command):
    print(command, file=process.stdin, flush=True)
    return json.loads(process.stdout.readline())


def wait(process, command, predicate):
    deadline = time.monotonic() + 12
    while True:
        result = request(process, command)
        if predicate(result):
            return result
        if time.monotonic() >= deadline:
            raise TimeoutError((command, result))
        time.sleep(0.03)


def run(batch, delay, directory, children):
    subprocess.run([BIN / "examples" / ("dev_cluster" + EXT)], cwd=directory, check=True,
                   stdout=subprocess.DEVNULL)
    address = "127.0.0.1:0"
    for name in ("coordinator", "worker-a", "worker-b"):
        path = Path(directory) / "run" / "cluster" / (name + ".json")
        config = json.loads(path.read_text())
        config["control"]["address"] = address
        if name != "coordinator":
            config["control"]["exchange"].update(batch_records=batch, consume_delay_ms=delay)
        path.write_text(json.dumps(config))
        process = subprocess.Popen([BIN / ("flowra-" + config["role"] + EXT),
                                    "--config", path, "--console"],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        children.append(process)
        started = json.loads(process.stdout.readline())
        address = started["control_address"]
    c, a, b = children
    processes = [psutil.Process(p.pid) for p in children]

    def cpu():
        times = [p.cpu_times() for p in processes]
        return sum(t.user + t.system for t in times)

    def stats(worker):
        event = request(worker, "health")
        execution = event["lease"]["execution"]
        assert execution["starts"] == 1
        channel = execution["tasks"][0]["exchange"]
        assert channel["connected"] and channel["error"] is None
        assert channel["records"] == batch * channel["frames"]
        return channel

    request(c, "submit load 2 exchange")
    initial = wait(c, "status load", lambda event: event["state"] == "Running")
    assert [a["worker"] for a in initial["assignments"]] == ["worker-a", "worker-b"]
    time.sleep(2)
    previous = stats(a)
    for trial in range(1, 4):
        start_cpu, start = cpu(), time.monotonic()
        peak = 0
        while time.monotonic() - start < 3:
            peak = max(peak, sum(p.memory_info().rss for p in processes))
            time.sleep(0.05)
        current = stats(a)
        elapsed = time.monotonic() - start
        consumed = stats(b)
        assert current["direction"] == "send" and consumed["direction"] == "receive"
        assert current["peakInFlightBytes"] == 4 * 64 * batch
        assert consumed["records"] > 0 and current["records"] > previous["records"]
        job = request(c, "status load")
        assert job["state"] == "Running" and job["assignments"] == initial["assignments"]
        print(json.dumps(dict(batch=batch, delay_ms=delay, trial=trial,
                              records_s=round((current["records"] - previous["records"]) / elapsed),
                              cpu_pct=round((cpu() - start_cpu) * 100 / elapsed, 1),
                              peak_mib=round(peak / 2**20, 2), ack_us=current["ackUs"],
                              peak_bytes=current["peakInFlightBytes"],
                              waiting_ms=round((current["creditWaitUs"] - previous["creditWaitUs"]) / 1000))))
        previous = current
    start = time.monotonic()
    request(c, "cancel load")
    wait(c, "status load", lambda event: event["state"] == "Cancelled")
    print(json.dumps(dict(cancel_ms=round((time.monotonic() - start) * 1000))))
    for worker in (a, b):
        assert request(worker, "health")["lease"]["execution"]["free"]["slots"] == 2


if __name__ == "__main__":
    for size, slow in [(1, 0), (128, 0), (128, 50)]:
        with tempfile.TemporaryDirectory() as root:
            group = []
            try:
                run(size, slow, root, group)
            finally:
                for child in reversed(group):
                    if child.poll() is None:
                        try:
                            child.communicate("shutdown\n", timeout=5)
                        except subprocess.TimeoutExpired:
                            child.kill()
                            child.wait()
