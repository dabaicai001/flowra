"""F17: exercise a real stalled mTLS consumer, heartbeat, Studio and Chromium."""
from contextlib import ExitStack
import hashlib
import json
import os
import socket
import ssl
import struct
import subprocess
import test_p02b_shared_storage as fixture


class Transfer:
    def configure(self, pki, paths):
        self.paths = paths
        self.pki = pki
        self.port = fixture.free_port()
        peers = {}
        for name in ("data-a", "data-b"):
            fixture.run([str(fixture.binary("flowra")), "security", "pki-issue", str(pki),
                         "--node", name, "--role", "worker", "--dns", name + ".internal",
                         "--ip", "127.0.0.1", "--validity-days", "2"])
            for fmt, ext, pem in [("x509", "der", "crt"), ("pkey", "key", "pem")]:
                fixture.run(["openssl", fmt, "-inform", "der", "-in", str(pki/"nodes"/f"{name}.{ext}"),
                             "-out", str(pki/f"{name}.{pem}")])
            port = self.port if name == "data-a" else fixture.free_port()
            peers[name] = dict(address=f"127.0.0.1:{port}", serverName=name+".internal",
                               trust="nodes/"+name+".trust.pem")
        for letter in "ab":
            name = "data-" + letter
            config = dict(node=name, peers=peers, certificate="nodes/"+name+".der", key="nodes/"+name+".key",
                          revocations="pki.json", ca="ca-bundle.pem", cacheBytes=65536,
                          inFlightBytes=65536, timeoutMs=20000)
            path = pki / (name + ".json")
            path.write_text(json.dumps(config))
            worker = paths["worker-" + letter]
            settings = json.loads(worker.read_text())
            (worker.parent/"policy.json").write_text("[]")
            settings["control"].update(native_policy="policy.json", transfer=str(path))
            worker.write_text(json.dumps(settings))

    def connect(self, name):
        ctx = ssl.create_default_context(cafile=str(self.pki/"ca-bundle.pem"))
        ctx.load_cert_chain(self.pki/(name+".crt"), self.pki/(name+".pem"))
        return ctx.wrap_socket(socket.create_connection(("127.0.0.1", self.port), 15),
                               server_hostname="data-a.internal")

    def verify(self, config):
        empty = fixture.ok_call(config, ["plugins", "list"])
        fixture.require(not empty["items"], "expected fresh shared catalog")
        # Transfer counters are negotiated only when a plugin is advertised.
        fixture.ok_invoke(config, "plugins.install", {"path":str(fixture.ROOT/"examples/plugins/normalize")})
        for name in ("worker-a", "worker-b"):
            fixture.ok_invoke(self.paths[name], "process.reload", {})
        def ready():
            nodes = fixture.ok_call(config, ["resources","list","node"])["items"]
            return sum(bool((n.get("execution") or {}).get("transfer")) for n in nodes) == 2
        fixture.wait_for(ready, 15, "two transfer reporters")
        port = fixture.free_port()
        address = f"127.0.0.1:{port}"
        data = b"z" * 65536

        def header(op, blob):
            return struct.pack(">4sIBB32sI", b"FRT1", 1, op, 1, hashlib.sha256(blob).digest(),
                               len(blob) if op == 1 else 0)

        def expect(peer, status, length):
            frame = b""
            while len(frame) < 9:
                block = peer.recv(9-len(frame))
                fixture.require(block, "transfer connection closed")
                frame += block
            fixture.require(struct.unpack(">IBI",frame) == (1,status,length), "wrong credit")

        with ExitStack() as stack:
            studio = stack.enter_context(subprocess.Popen([fixture.binary("flowra-studio"), "--development",
                    "--config", config, "--listen", address], cwd=config.parent, stdout=subprocess.DEVNULL))
            stack.callback(studio.terminate)
            fixture.wait_tcp(port, 10, "Studio")
            with self.connect("data-a") as publisher:
                publisher.sendall(header(1,data))
                expect(publisher,1,len(data))
                publisher.sendall(data)
                expect(publisher,2,len(data))
            reader = stack.enter_context(self.connect("data-b"))
            reader.sendall(header(2,data))
            expect(reader,2,len(data))
            # Hold the ACK until the browser observes a blocked publisher.
            waiting = stack.enter_context(self.connect("data-a"))
            waiting.sendall(header(1,b"x"))
            subprocess.run([os.environ.get("FLOWRA_NODE","node"), "studio-e2e/transfer.mjs", str(port)],
                           cwd=fixture.ROOT, timeout=18, check=True)
            remaining=len(data)
            while remaining:
                chunk=reader.recv(remaining)
                fixture.require(chunk and chunk == b"z"*len(chunk), "bad chunk")
                remaining -= len(chunk)
            reader.sendall(struct.pack(">IBI",1,2,len(data)))
            expect(waiting,1,1)
            waiting.sendall(b"x")
            expect(waiting,2,1)
            print("F17 slow reader released full window, waiting publisher completed")


if __name__ == "__main__":
    raise SystemExit(fixture.main(transfer_test=Transfer()))
