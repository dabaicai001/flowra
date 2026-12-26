"""Isolated P08 load generator. No production client or plugin uses this file."""

import json
import socket
import sys
import threading
import time
from pathlib import Path


def main():
    host, port, token_file, round_id = sys.argv[1:]
    endpoint = (host, int(port))
    token = Path(token_file).read_text().strip()
    stop = threading.Event()
    lock = threading.Lock()
    stats = dict(ok=0, writes=0, reads=0, busy=0, timeout=0, errors=[],
                 maxResponseBytes=0, slowConnections=0)

    def slow_client():
        # Renew before the configured 1 s read deadline so the slow traffic
        # lasts for the entire measurement, not just the first sample.
        while not stop.is_set():
            try:
                with socket.create_connection(endpoint, timeout=2) as stream:
                    stream.sendall(b'{"apiVersion":"v1","requestId":"slow-partial"')
                    with lock:
                        stats["slowConnections"] += 1
                    stop.wait(0.75)
            except OSError as exc:
                with lock:
                    stats["errors"].append(type(exc).__name__)
                return

    def client(index):
        seq, revision = 0, 1
        while not stop.is_set():
            for _ in range(4):
                seq += 1
                request_id = f"p08-load-{round_id}-{index}-{seq}"
                write = index == 0
                if write:
                    # One writer owns one draft. Check every acknowledged CAS
                    # revision and read it back after the load has stopped.
                    kind = "invoke"
                    params = {"operation": "syncs.save", "requestId": request_id,
                              "input": {"syncId": f"p08-draft-{round_id}",
                                        "expectedRevision": revision, "name": request_id}}
                else:
                    kind = "resources.list"
                    params = {"resourceType": "sync"}
                request = {"apiVersion": "v1", "requestId": request_id,
                           "token": token, "kind": kind, "params": params}
                try:
                    with socket.create_connection(endpoint, timeout=2) as stream:
                        stream.sendall((json.dumps(request) + "\n").encode())
                        with stream.makefile("rb") as reader:
                            raw = reader.readline(512 * 1024 + 1)
                        response = json.loads(raw)
                    with lock:
                        stats["maxResponseBytes"] = max(len(raw), stats["maxResponseBytes"])
                        if response.get("ok") is True:
                            if write:
                                revision += 1
                                if response["result"]["revision"] != revision:
                                    stats["errors"].append("wrong_revision")
                                    return
                            stats["ok"] += 1
                            stats["writes" if write else "reads"] += 1
                        elif response.get("error", {}).get("code") == "server_busy":
                            stats["busy"] += 1
                        else:
                            stats["errors"].append(response.get("error", {}).get("code", "unexpected"))
                            return
                except TimeoutError:
                    with lock:
                        stats["timeout"] += 1
                    if write:
                        return
                except (ValueError, OSError, KeyError) as exc:
                    with lock:
                        stats["errors"].append(type(exc).__name__)
                    return
            stop.wait(0.5)

    threads = [threading.Thread(target=slow_client) for _ in range(3)]
    threads += [threading.Thread(target=client, args=(idx,)) for idx in range(4)]
    start = time.monotonic()
    for thread in threads:
        thread.start()
    sys.stdin.readline()
    stop.set()
    for thread in threads:
        thread.join()
    stats["durationSec"] = round(time.monotonic() - start, 3)
    print(json.dumps(stats))


if __name__ == "__main__":
    main()
