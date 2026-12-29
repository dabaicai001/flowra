#!/usr/bin/env python3
"""UI-02 OIDC end-to-end verification with a local HTTPS test IdP.

This is a local/CI integration fixture, not the enterprise IdP acceptance. It
starts a real ``flowra-studio`` binary in production mode (HTTPS + browser
mTLS + --auth-file) and drives the full authorization-code + PKCE S256 round
trip against a temporary HTTPS OpenID Provider embedded in this script:

* discovery, JWKS, authorization endpoint and token endpoint with RS256 ID
  tokens are generated with throw-away keys in a temporary workspace;
* the temporary CA is trusted only through the optional ``oidc.caFile`` policy
  field (PEM root bundle) added for enterprise private CAs; there is no
  insecure switch and no fallback to system/public roots for that CA;
* the browser is simulated with a client certificate, cookies and
  Sec-Fetch-Site/Origin headers matching the browser flow;
* rejections are verified for wrong state, missing browser binding, callback
  identity mismatch, replayed state/code, wrong nonce, wrong issuer, wrong
  audience, wrong subject, bad signature, expired token, PKCE mismatch,
  token-endpoint error, untrusted/wrong CA and the per-identity attempt limit;
* success is verified end to end: PKCE verifier hashed to the stored S256
  challenge, nonce matched, session cookie attributes, authenticated request
  reaching the management proxy, CSRF/content-type guards, logout and restart;
* two Studio processes behind a TCP-pass-through relay demonstrate that
  sessions live only in process memory: non-sticky routing drops the login or
  the session (401), a pinned/sticky route works, and a restart loses sessions.

No Coordinator is started, so authenticated API calls stop at the management
proxy with 503 ``management_not_configured``; that 503 (rather than 401) is the
evidence that the Studio session was accepted. Role/permission behaviour is
covered by the existing Rust control tests and studio-e2e browser suite.

Usage::

    python scripts/test_oidc.py
    python scripts/test_oidc.py --evidence-dir docs/evidence/ui02

The script needs a Python with ``cryptography`` to mint temporary X.509
material and RSA keys. On Windows the repository Python has no ``cryptography``
module, so the script falls back to WSL's ``python3`` (Ubuntu) for that one
step only; everything else runs in the invoking interpreter. All generated
credentials are random per run, live only in ``run/oidc-e2e-*`` and are
deleted together with the processes and ports on exit.
"""

from __future__ import annotations

import argparse
import base64
import datetime
import hashlib
import http.client
import http.server
import ipaddress
import json
import os
import platform
import secrets
import shutil
import socket
import socketserver
import ssl
import subprocess
import sys
import threading
import time
import traceback
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN_DIR = Path(os.environ.get("FLOWRA_BIN_DIR", ROOT / "target" / "debug")).resolve()
STUDIO = Path(os.environ.get("FLOWRA_STUDIO_BIN", BIN_DIR / ("flowra-studio.exe" if os.name == "nt" else "flowra-studio")))

CLIENT_ID = "flowra-studio-oidc-e2e"
ALICE_SUB = "alice-subject-7f3a61"
BOB_SUB = "bob-subject-9c21d4"
SESSION_TTL = 28800
SESSION_MAX_AGE_ATTR = f"Max-Age={SESSION_TTL}"

# ---------------------------------------------------------------------------
# Temporary PKI + IdP signing keys (run with any Python that has cryptography)
# ---------------------------------------------------------------------------

CERTGEN = r'''
import datetime
import ipaddress
import json
import sys
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

out = Path(sys.argv[1])
studio_ip = sys.argv[2]
out.mkdir(parents=True, exist_ok=True)
now = datetime.datetime.now(datetime.timezone.utc)
start = now - datetime.timedelta(minutes=30)
end = now + datetime.timedelta(days=2)


def dates(builder):
    if hasattr(builder, "not_valid_before_utc"):
        return builder.not_valid_before_utc(start).not_valid_after_utc(end)
    return builder.not_valid_before(start).not_valid_after(end)


def make_ca(cn):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    builder = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
    )
    builder = dates(builder).add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
    builder = builder.add_extension(
        x509.KeyUsage(
            digital_signature=False,
            content_commitment=False,
            key_encipherment=False,
            data_encipherment=False,
            key_agreement=False,
            key_cert_sign=True,
            crl_sign=True,
            encipher_only=False,
            decipher_only=False,
        ),
        critical=True,
    )
    builder = builder.add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
    return key, name, builder.sign(key, hashes.SHA256())


def issue(ca_key, ca_name, cn, dns=(), ips=(), eku=None):
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])
    san = [x509.DNSName(d) for d in dns] + [x509.IPAddress(ipaddress.ip_address(i)) for i in ips]
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
    )
    builder = dates(builder).add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
    builder = builder.add_extension(
        x509.KeyUsage(
            digital_signature=True,
            content_commitment=False,
            key_encipherment=False,
            data_encipherment=False,
            key_agreement=False,
            key_cert_sign=False,
            crl_sign=False,
            encipher_only=False,
            decipher_only=False,
        ),
        critical=True,
    )
    builder = builder.add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
    builder = builder.add_extension(
        x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False
    )
    if san:
        builder = builder.add_extension(x509.SubjectAlternativeName(san), critical=False)
    if eku:
        builder = builder.add_extension(x509.ExtendedKeyUsage(eku), critical=False)
    cert = builder.sign(ca_key, hashes.SHA256())
    return key, cert


def write_pem(path, cert):
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))


def write_key_pem(path, key):
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )


def write_key_der(path, key):
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.DER,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )


def write_cert_pem(path, cert):
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))


def write_cert_der(path, cert):
    path.write_bytes(cert.public_bytes(serialization.Encoding.DER))


ca_key, ca_name, ca_cert = make_ca("Flowra OIDC E2E Test CA")
rogue_key, rogue_name, rogue_cert = make_ca("Flowra OIDC E2E Rogue CA")
write_pem(out / "ca.pem", ca_cert)
write_key_pem(out / "ca.key", ca_key)
write_pem(out / "rogue-ca.pem", rogue_cert)
write_key_pem(out / "rogue-ca.key", rogue_key)

idp_key, idp_cert = issue(
    ca_key, ca_name, "idp.flowra.test",
    dns=["idp.flowra.test", "localhost"], ips=["127.0.0.1"],
    eku=[ExtendedKeyUsageOID.SERVER_AUTH],
)
write_cert_pem(out / "idp.pem", idp_cert)
write_key_pem(out / "idp.key", idp_key)

rogue_idp_key, rogue_idp_cert = issue(
    rogue_key, rogue_name, "idp-rogue.flowra.test",
    dns=["idp-rogue.flowra.test", "localhost"], ips=["127.0.0.1"],
    eku=[ExtendedKeyUsageOID.SERVER_AUTH],
)
write_cert_pem(out / "idp-rogue.pem", rogue_idp_cert)
write_key_pem(out / "idp-rogue.key", rogue_idp_key)

studio_key, studio_cert = issue(
    ca_key, ca_name, "studio.flowra.test",
    dns=["studio.flowra.test", "localhost"], ips=[studio_ip],
    eku=[ExtendedKeyUsageOID.SERVER_AUTH],
)
write_cert_pem(out / "studio.pem", studio_cert)
write_key_der(out / "studio.key", studio_key)  # flowra-studio expects PKCS#8 DER

for name in ("alice", "bob"):
    key, cert = issue(
        ca_key, ca_name, "browser-" + name,
        dns=["browser-" + name],
        eku=[ExtendedKeyUsageOID.CLIENT_AUTH],
    )
    write_cert_pem(out / ("browser-" + name + ".pem"), cert)
    write_key_pem(out / ("browser-" + name + ".key"), key)
    write_cert_der(out / ("browser-" + name + ".der"), cert)


def rsa_material():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    numbers = key.private_numbers()
    return {
        "n": format(numbers.public_numbers.n, "x"),
        "e": format(numbers.public_numbers.e, "x"),
        "d": format(numbers.d, "x"),
    }


(out / "meta.json").write_text(
    json.dumps({"rsa": {"good": rsa_material(), "bad": rsa_material()}}),
    encoding="utf-8",
)
'''


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def b64url_json(value: object) -> str:
    return b64url(json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode("utf-8"))


def rsa_sign_sha256(key: dict, message: bytes) -> bytes:
    """RSASSA-PKCS1-v1_5 with SHA-256 using raw n/d; avoids a hard dependency."""
    n = int(key["n"], 16)
    d = int(key["d"], 16)
    size = (n.bit_length() + 7) // 8
    digest = hashlib.sha256(message).digest()
    digest_info = bytes.fromhex("3031300d060960864801650304020105000420") + digest
    padding = b"\xff" * (size - len(digest_info) - 3)
    encoded = b"\x00\x01" + padding + b"\x00" + digest_info
    signature = pow(int.from_bytes(encoded, "big"), d, n)
    return signature.to_bytes(size, "big")


def sign_jwt(header: dict, claims: dict, key: dict) -> str:
    signing_input = b64url_json(header) + "." + b64url_json(claims)
    return signing_input + "." + b64url(rsa_sign_sha256(key, signing_input.encode("ascii")))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def parse_query(url: str) -> dict[str, str]:
    return {
        key: values[-1]
        for key, values in urllib.parse.parse_qs(
            urllib.parse.urlsplit(url).query, keep_blank_values=True
        ).items()
    }


def replace_query(url: str, **changes: str | None) -> str:
    parts = urllib.parse.urlsplit(url)
    query = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
    for key, value in changes.items():
        if value is None:
            query.pop(key, None)
        else:
            query[key] = [value]
    encoded = urllib.parse.urlencode([(k, v) for k, vs in query.items() for v in vs])
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, encoded, parts.fragment))


def wsl_path(path: Path) -> str:
    text = str(path.resolve())
    if len(text) >= 2 and text[1] == ":":
        return "/mnt/" + text[0].lower() + text[2:].replace("\\", "/")
    raise RuntimeError(f"cannot map {text} into WSL")


def free_port(host: str) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind((host, 0))
        return probe.getsockname()[1]


def can_bind(host: str, port: int) -> bool:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind((host, port))
        return True
    except OSError:
        return False


def primary_ipv4() -> str:
    override = os.environ.get("FLOWRA_OIDC_STUDIO_IP", "").strip()
    if override:
        return override
    candidates: list[str] = []
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            candidates.append(info[4][0])
    except OSError:
        pass
    try:
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            probe.connect(("192.0.2.1", 9))
            candidates.append(probe.getsockname()[0])
        finally:
            probe.close()
    except OSError:
        pass
    def rank(address: str) -> int:
        ip = ipaddress.ip_address(address)
        if ip in ipaddress.ip_network("198.18.0.0/15"):
            return 9  # benchmarking range used by local TUN proxies; avoid by default
        for network in ("192.168.0.0/16", "10.0.0.0/8", "172.16.0.0/12"):
            if ip in ipaddress.ip_network(network):
                return 0
        return 1

    usable = [
        address
        for address in candidates
        if not (ipaddress.ip_address(address).is_loopback or ipaddress.ip_address(address).is_link_local or ipaddress.ip_address(address).is_unspecified)
    ]
    if usable:
        return sorted(set(usable), key=lambda address: (rank(address), address))[0]
    raise RuntimeError("no non-loopback IPv4 address available for Studio production --listen")


# ---------------------------------------------------------------------------
# Local OpenID Provider (HTTPS, RS256, PKCE S256, one-time codes)
# ---------------------------------------------------------------------------


class IdpState:
    def __init__(self, issuer: str, client_id: str, client_secret: str, keys: dict):
        self.lock = threading.Lock()
        self.issuer = issuer
        self.client_id = client_id
        self.client_secret = client_secret
        self.keys = keys
        self.default_sub = ALICE_SUB
        self.scenario: dict = {}
        self.codes: dict[str, dict] = {}
        self.authorize_requests: list[dict] = []
        self.token_requests: list[dict] = []
        self.discovery_requests = 0
        self.jwks_requests = 0
        self.metadata = {
            "issuer": issuer,
            "authorization_endpoint": issuer + "/authorize",
            "token_endpoint": issuer + "/token",
            "jwks_uri": issuer + "/jwks",
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"],
            "scopes_supported": ["openid"],
        }
        self.jwks = {
            "keys": [
                {
                    "kty": "RSA",
                    "use": "sig",
                    "alg": "RS256",
                    "kid": "flowra-oidc-e2e-rs256",
                    "n": b64url(int(keys["good"]["n"], 16).to_bytes((int(keys["good"]["n"], 16).bit_length() + 7) // 8, "big")),
                    "e": b64url(int(keys["good"]["e"], 16).to_bytes((int(keys["good"]["e"], 16).bit_length() + 7) // 8, "big")),
                }
            ]
        }

    def set_scenario(self, **values: object) -> None:
        with self.lock:
            self.scenario = dict(values)

    def token_requests_since(self, marker: int) -> list[dict]:
        with self.lock:
            return [dict(item) for item in self.token_requests[marker:]]

    def authorize_requests_since(self, marker: int) -> list[dict]:
        with self.lock:
            return [dict(item) for item in self.authorize_requests[marker:]]


class IdpHandler(http.server.BaseHTTPRequestHandler):
    server_version = "FlowraTestIdP/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, *args: object) -> None:  # keep test output clean
        pass

    def _send(self, status: int, body: bytes, content_type: str = "application/json") -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def _redirect(self, location: str) -> None:
        self.send_response(302)
        self.send_header("Location", location)
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()

    @property
    def idp(self) -> IdpState:
        return self.server.idp  # type: ignore[attr-defined]

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/.well-known/openid-configuration":
            with self.idp.lock:
                self.idp.discovery_requests += 1
            return self._send(200, json.dumps(self.idp.metadata).encode("utf-8"))
        if parsed.path == "/jwks":
            with self.idp.lock:
                self.idp.jwks_requests += 1
            return self._send(200, json.dumps(self.idp.jwks).encode("utf-8"))
        if parsed.path == "/authorize":
            params = parse_query(self.path)
            scenario = dict(self.idp.scenario)
            code = secrets.token_urlsafe(24)
            stored = dict(params)
            if scenario.get("pkce_tamper"):
                stored["code_challenge"] = b64url(hashlib.sha256(b"tampered-verifier").digest())
            record = {
                "response_type": params.get("response_type"),
                "client_id": params.get("client_id"),
                "redirect_uri": params.get("redirect_uri"),
                "scope": params.get("scope"),
                "code_challenge_method": params.get("code_challenge_method"),
                "code_challenge_len": len(params.get("code_challenge", "")),
                "state_len": len(params.get("state", "")),
                "nonce_len": len(params.get("nonce", "")),
                "state_sha256_8": sha256_hex(params.get("state", "").encode())[:8],
                "nonce_sha256_8": sha256_hex(params.get("nonce", "").encode())[:8],
                "challenge_sha256_8": sha256_hex(params.get("code_challenge", "").encode())[:8],
            }
            with self.idp.lock:
                self.idp.codes[code] = {
                    "params": stored,
                    "scenario": scenario,
                    "used": False,
                    "created": time.time(),
                }
                self.idp.authorize_requests.append(record)
            redirect_uri = params.get("redirect_uri", "")
            query = {"code": code, "state": params.get("state", "")}
            separator = "&" if "?" in redirect_uri else "?"
            return self._redirect(redirect_uri + separator + urllib.parse.urlencode(query))
        return self._send(404, b'{"error":"not_found"}')

    def do_POST(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path != "/token":
            return self._send(404, b'{"error":"not_found"}')
        length = int(self.headers.get("Content-Length", "0") or 0)
        body = self.rfile.read(min(length, 65536)).decode("utf-8", "replace")
        form = parse_query("?" + body)
        header = self.headers.get("Authorization", "")
        basic: tuple[str, str] | None = None
        if header.lower().startswith("basic "):
            try:
                decoded = base64.b64decode(header[6:]).decode("utf-8")
                user, secret = decoded.split(":", 1)
                basic = (user, secret)
            except Exception:
                basic = None
        record: dict = {
            "client_auth": "basic" if basic else ("post" if "client_secret" in form else "none"),
            "grant_type": form.get("grant_type"),
            "redirect_uri_matches": False,
            "code_verifier_present": bool(form.get("code_verifier")),
            "pkce_s256_match": False,
            "issued": False,
            "rejected": None,
            "detail": None,
        }

        def reject(error: str, detail: str) -> None:
            record["rejected"] = error
            record["detail"] = detail
            with self.idp.lock:
                self.idp.token_requests.append(record)
            self._send(400, json.dumps({"error": error}).encode("utf-8"))

        client_id, client_secret = basic if basic else (form.get("client_id", ""), form.get("client_secret", ""))
        if client_id != self.idp.client_id or not secrets.compare_digest(client_secret, self.idp.client_secret):
            return reject("invalid_client", "bad_client_credentials")
        if form.get("grant_type") != "authorization_code":
            return reject("invalid_request", "unsupported_grant_type")
        code = form.get("code", "")
        with self.idp.lock:
            entry = self.idp.codes.get(code)
        if entry is None:
            return reject("invalid_grant", "unknown_code")
        if entry["used"]:
            return reject("invalid_grant", "code_reused")
        if time.time() - entry["created"] > 120:
            return reject("invalid_grant", "code_expired")
        params = entry["params"]
        record["redirect_uri_matches"] = form.get("redirect_uri") == params.get("redirect_uri")
        if not record["redirect_uri_matches"]:
            return reject("invalid_grant", "redirect_uri_mismatch")
        verifier = form.get("code_verifier", "")
        computed = b64url(hashlib.sha256(verifier.encode("ascii")).digest()) if verifier else ""
        record["pkce_s256_match"] = bool(verifier) and secrets.compare_digest(computed, params.get("code_challenge", ""))
        if not record["pkce_s256_match"]:
            return reject("invalid_grant", "pkce_mismatch")
        scenario = entry["scenario"]
        with self.idp.lock:
            entry["used"] = True
        if scenario.get("token_error"):
            return reject("invalid_grant", "scenario_token_error")
        now = int(time.time())
        nonce = params.get("nonce", "")
        claims = {
            "iss": scenario.get("iss", self.idp.issuer),
            "sub": scenario.get("sub", self.idp.default_sub),
            "aud": scenario.get("aud", self.idp.client_id),
            "exp": now + int(scenario.get("exp_offset", 300)),
            "iat": now,
            "nonce": scenario.get("nonce", nonce),
        }
        signing_key = scenario.get("signing_key", "good")
        token = sign_jwt(
            {"alg": "RS256", "kid": "flowra-oidc-e2e-rs256", "typ": "JWT"},
            claims,
            self.idp.keys[signing_key],
        )
        record["issued"] = True
        record["claims_check"] = {
            "nonce_matches_authorize": claims["nonce"] == nonce,
            "issuer_matches_provider": claims["iss"] == self.idp.issuer,
            "audience_matches_client": claims["aud"] == self.idp.client_id,
            "subject_matches_alice": claims["sub"] == ALICE_SUB,
            "expired": claims["exp"] < now,
            "signing_key": signing_key,
        }
        with self.idp.lock:
            self.idp.token_requests.append(record)
        response = {
            "access_token": secrets.token_urlsafe(24),
            "token_type": "Bearer",
            "expires_in": 300,
            "scope": "openid",
            "id_token": token,
        }
        return self._send(200, json.dumps(response).encode("utf-8"))


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request, client_address) -> None:  # expected TLS probe failures
        pass


def start_idp(state: IdpState, workspace: Path, port: int, cert: str = "idp.pem", key: str = "idp.key"):
    server = ThreadingHTTPServer(("127.0.0.1", port), IdpHandler)
    server.idp = state  # type: ignore[attr-defined]
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(str(workspace / cert), str(workspace / key))
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, name="oidc-idp", daemon=True)
    thread.start()
    return server


# ---------------------------------------------------------------------------
# TCP pass-through "load balancer" used for the multi-node session check
# ---------------------------------------------------------------------------


class TcpRelay:
    """Raw TCP relay (no TLS termination), so browser mTLS reaches Studio.

    Studio answers with ``Connection: close`` and no keep-alive, so every HTTP
    request is a new TCP connection. A real TLS-pass-through LB therefore needs
    source-IP affinity (or an L7 session-cookie layer that this mTLS Studio
    explicitly does not support because it requires the client certificate).
    ``fixed`` models a pinned/sticky browser; ``script``/``round_robin`` model
    a non-sticky LB that sends successive connections to different nodes.
    """

    def __init__(self, host: str, port: int, backends: dict[str, int]):
        self.host = host
        self.port = port
        self.backends = backends
        self.lock = threading.Lock()
        self.mode = "fixed"
        self.fixed = "A"
        self.script: list[str] = []
        self.index = 0
        self.connections: list[str] = []
        outer = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                name = outer._pick()
                backend = outer.backends[name]
                try:
                    upstream = socket.create_connection((outer.host, backend), timeout=20)
                except OSError:
                    return
                upstream.settimeout(None)
                self.request.settimeout(None)

                def pump(source: socket.socket, target: socket.socket) -> None:
                    try:
                        while True:
                            chunk = source.recv(65536)
                            if not chunk:
                                break
                            target.sendall(chunk)
                    except OSError:
                        pass
                    finally:
                        try:
                            target.shutdown(socket.SHUT_WR)
                        except OSError:
                            pass

                worker = threading.Thread(target=pump, args=(self.request, upstream), daemon=True)
                worker.start()
                pump(upstream, self.request)
                worker.join(timeout=5)
                try:
                    upstream.close()
                except OSError:
                    pass

        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        self.server = Server((host, port), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, name="oidc-relay", daemon=True)
        self.thread.start()

    def _pick(self) -> str:
        with self.lock:
            if self.mode == "fixed":
                name = self.fixed
            elif self.mode == "script":
                name = self.script[min(self.index, len(self.script) - 1)]
                self.index += 1
            else:  # round_robin
                name = "A" if self.index % 2 == 0 else "B"
                self.index += 1
            self.connections.append(name)
            return name

    def configure(self, mode: str, *, fixed: str = "A", script: list[str] | None = None) -> None:
        with self.lock:
            self.mode = mode
            self.fixed = fixed
            self.script = list(script or [])
            self.index = 0
            self.connections.clear()

    def stop(self) -> None:
        try:
            self.server.shutdown()
            self.server.server_close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# HTTP client helpers (browser with mTLS client cert and cookie jar)
# ---------------------------------------------------------------------------


class Response:
    def __init__(self, status: int, headers: list[tuple[str, str]], body: bytes):
        self.status = status
        self.headers = headers
        self.body = body

    def header(self, name: str) -> str | None:
        lowered = name.lower()
        for key, value in self.headers:
            if key.lower() == lowered:
                return value
        return None

    @property
    def set_cookies(self) -> list[str]:
        return [value for key, value in self.headers if key.lower() == "set-cookie"]

    def json(self):
        return json.loads(self.body.decode("utf-8"))


def make_ssl_context(ca: Path, cert: Path | None = None, key: Path | None = None) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=str(ca))
    if cert is not None and key is not None:
        context.load_cert_chain(str(cert), str(key))
    return context


class Browser:
    def __init__(self, label: str, ca: Path, cert: Path, key: Path):
        self.label = label
        self.context = make_ssl_context(ca, cert, key)
        self.cookies: dict[str, str] = {}

    def _store_cookie(self, header: str) -> None:
        parts = [part.strip() for part in header.split(";") if part.strip()]
        if not parts or "=" not in parts[0]:
            return
        name, value = parts[0].split("=", 1)
        attributes: dict[str, str] = {}
        for part in parts[1:]:
            if "=" in part:
                key, val = part.split("=", 1)
                attributes[key.strip().lower()] = val.strip()
            else:
                attributes[part.lower()] = ""
        if value == "" or attributes.get("max-age") == "0":
            self.cookies.pop(name, None)
        else:
            self.cookies[name] = value

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        body: bytes | None = None,
        content_type: str | None = None,
    ) -> Response:
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "https":
            raise RuntimeError(f"test client only speaks https: {url}")
        host = parts.hostname or ""
        port = parts.port or 443
        target = parts.path or "/"
        if parts.query:
            target += "?" + parts.query
        outgoing: dict[str, str] = {
            "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
            "User-Agent": "flowra-oidc-e2e/1.0",
        }
        if self.cookies:
            outgoing["Cookie"] = "; ".join(f"{name}={value}" for name, value in self.cookies.items())
        if content_type:
            outgoing["Content-Type"] = content_type
        if headers:
            outgoing.update(headers)
        connection = http.client.HTTPSConnection(host, port, context=self.context, timeout=20)
        try:
            connection.request(method, target, body=body, headers=outgoing)
            raw = connection.getresponse()
            payload = raw.read()
            response = Response(raw.status, list(raw.getheaders()), payload)
        finally:
            connection.close()
        for header_value in response.set_cookies:
            self._store_cookie(header_value)
        return response


def https_get(url: str, ca: Path, timeout: float = 20) -> Response:
    """Plain HTTPS GET without a client certificate (used for the IdP)."""
    parts = urllib.parse.urlsplit(url)
    context = make_ssl_context(ca)
    connection = http.client.HTTPSConnection(parts.hostname or "", parts.port or 443, context=context, timeout=timeout)
    target = (parts.path or "/") + ("?" + parts.query if parts.query else "")
    try:
        connection.request("GET", target, headers={"Accept": "text/html,application/json"})
        raw = connection.getresponse()
        return Response(raw.status, list(raw.getheaders()), raw.read())
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Studio process management
# ---------------------------------------------------------------------------


class StudioProcess:
    def __init__(self, name: str, args: list[str], out_path: Path, err_path: Path, expected_address: str):
        self.name = name
        self.expected_address = expected_address
        self.out_path = out_path
        self.err_path = err_path
        self.out = open(out_path, "wb")
        self.err = open(err_path, "wb")
        self.started: dict | None = None
        self.proc = subprocess.Popen(
            [str(STUDIO), *args],
            cwd=str(ROOT),
            stdin=subprocess.DEVNULL,
            stdout=self.out,
            stderr=self.err,
        )

    def wait_started(self, timeout: float = 20) -> dict:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"Studio {self.name} exited with {self.proc.returncode}: {self.error_text()[-1500:]}"
                )
            text = self.stdout_text()
            for line in text.splitlines():
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if event.get("event") == "studio_started":
                    self.started = event
                    if event.get("address") != self.expected_address:
                        raise RuntimeError(
                            f"Studio {self.name} announced {event.get('address')} instead of {self.expected_address}"
                        )
                    return event
            time.sleep(0.05)
        raise RuntimeError(f"Studio {self.name} did not start in {timeout}s: {self.error_text()[-1500:]}")

    def stdout_text(self) -> str:
        try:
            self.out.flush()
        except Exception:
            pass
        return self.out_path.read_text(encoding="utf-8", errors="replace")

    def error_text(self) -> str:
        try:
            self.err.flush()
        except Exception:
            pass
        return self.err_path.read_text(encoding="utf-8", errors="replace")

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        for handle in (self.out, self.err):
            try:
                handle.close()
            except Exception:
                pass


def parse_events(text: str) -> list[dict]:
    events = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            value = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(value, dict) and "event" in value:
            events.append(value)
    return events


def count_event(events: list[dict], name: str, **filters: object) -> int:
    return sum(
        1
        for event in events
        if event.get("event") == name and all(event.get(key) == value for key, value in filters.items())
    )


# ---------------------------------------------------------------------------
# Test recorder
# ---------------------------------------------------------------------------


class Recorder:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.lines: list[str] = []
        self.sections: list[str] = []

    def log(self, text: str = "") -> None:
        self.lines.append(text)
        print(text, flush=True)

    def section(self, title: str) -> None:
        self.sections.append(title)
        self.log("")
        self.log(f"== {title} ==")

    def check(self, check_id: str, passed: bool, expected: object, observed: object) -> bool:
        entry = {
            "id": check_id,
            "passed": bool(passed),
            "expected": expected,
            "observed": observed,
        }
        self.checks.append(entry)
        state = "PASS" if passed else "FAIL"
        self.log(f"[{state}] {check_id}")
        self.log(f"       expected: {json.dumps(expected, ensure_ascii=False)}")
        self.log(f"       observed: {json.dumps(observed, ensure_ascii=False, default=str)}")
        return bool(passed)

    def failed(self) -> list[dict]:
        return [item for item in self.checks if not item["passed"]]


# ---------------------------------------------------------------------------
# Suite
# ---------------------------------------------------------------------------


class Suite:
    def __init__(self, rec: Recorder, keep_temp: bool = False):
        self.rec = rec
        self.keep_temp = keep_temp
        self.studio_ip = primary_ipv4()
        self.workspace = ROOT / "run" / f"oidc-e2e-{os.getpid()}-{secrets.token_hex(3)}"
        self.workspace.mkdir(parents=True, exist_ok=False)
        self.idp_port = 0
        self.idp_issuer = ""
        self.idp: IdpState | None = None
        self.idp_server = None
        self.keys: dict = {}
        self.client_secret = "oidc-e2e-secret-" + secrets.token_hex(16)
        self.secret_file = self.workspace / "client-secret.txt"
        self.secret_file.write_text(self.client_secret, encoding="utf-8")
        self.studios: dict[str, StudioProcess] = {}
        self.ports: list[tuple[str, int]] = []
        self.relay: TcpRelay | None = None
        self.procs: list[StudioProcess] = []
        self.meta: dict = {}

        self.ca = self.workspace / "ca.pem"
        self.rogue_ca = self.workspace / "rogue-ca.pem"
        self.alice: Browser
        self.bob: Browser

    # -- setup -------------------------------------------------------------

    def generate_material(self) -> None:
        certgen = self.workspace / "certgen.py"
        certgen.write_text(CERTGEN, encoding="utf-8")
        commands = []
        try:
            import cryptography  # type: ignore  # noqa: F401

            commands.append([sys.executable, str(certgen), str(self.workspace), self.studio_ip])
        except Exception:
            pass
        wsl = shutil.which("wsl") or shutil.which("wsl.exe")
        if wsl:
            commands.append([wsl, "-e", "python3", wsl_path(certgen), wsl_path(self.workspace), self.studio_ip])
        errors = []
        for command in commands:
            try:
                result = subprocess.run(command, capture_output=True, timeout=180)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{type(exc).__name__}: {exc}")
                continue
            if result.returncode != 0:
                errors.append(result.stderr.decode("utf-8", "replace")[-600:])
                continue
            meta_path = self.workspace / "meta.json"
            deadline = time.time() + 8
            while not meta_path.exists() and time.time() < deadline:
                time.sleep(0.1)
            if meta_path.exists():
                self.meta = json.loads(meta_path.read_text(encoding="utf-8"))
                return
            errors.append("meta.json was not written")
        raise RuntimeError(
            "cannot generate temporary X.509/RSA material: need Python 'cryptography' or WSL python3; "
            + " | ".join(errors)
        )

    def write_browser_bindings(self) -> Path:
        bindings = [
            {"sha256": sha256_hex((self.workspace / "browser-alice.der").read_bytes()), "identity": "alice"},
            {"sha256": sha256_hex((self.workspace / "browser-bob.der").read_bytes()), "identity": "bob"},
        ]
        path = self.workspace / "browser-identities.json"
        path.write_text(json.dumps(bindings), encoding="utf-8")
        return path

    def write_policy(self, name: str, *, port: int, ca_file: str | None, redirect_base_port: int | None = None) -> Path:
        callback_port = redirect_base_port if redirect_base_port is not None else port
        policy: dict = {
            "accounts": {
                "alice": {"subject": ALICE_SUB},
                "bob": {"subject": BOB_SUB},
            },
            "oidc": {
                "issuer": self.idp_issuer,
                "clientId": CLIENT_ID,
                "redirectUri": f"https://{self.studio_ip}:{callback_port}/api/v1/auth/callback",
                "clientSecretFile": str(self.secret_file),
            },
        }
        if ca_file is not None:
            policy["oidc"]["caFile"] = str(self.workspace / ca_file)
        path = self.workspace / f"accounts-{name}.json"
        path.write_text(json.dumps(policy), encoding="utf-8")
        return path

    def start_studio(self, name: str, port: int, policy_path: Path, bindings_path: Path) -> StudioProcess:
        out_path = self.workspace / f"studio-{name}.out.log"
        err_path = self.workspace / f"studio-{name}.err.log"
        expected = f"https://{self.studio_ip}:{port}"
        args = [
            "--config",
            str(self.workspace / "coordinator.json"),
            "--listen",
            f"{self.studio_ip}:{port}",
            "--tls-cert",
            str(self.workspace / "studio.pem"),
            "--tls-key",
            str(self.workspace / "studio.key"),
            "--tls-ca",
            str(self.ca),
            "--browser-identities",
            str(bindings_path),
            "--auth-file",
            str(policy_path),
        ]
        process = StudioProcess(name, args, out_path, err_path, expected)
        self.procs.append(process)
        self.studios[name] = process
        process.wait_started()
        self.ports.append((self.studio_ip, port))
        return process

    def prepare(self) -> None:
        self.generate_material()
        self.alice = Browser(
            "alice", self.ca, self.workspace / "browser-alice.pem", self.workspace / "browser-alice.key"
        )
        self.bob = Browser(
            "bob", self.ca, self.workspace / "browser-bob.pem", self.workspace / "browser-bob.key"
        )
        self.idp_port = free_port("127.0.0.1")
        self.idp_issuer = f"https://127.0.0.1:{self.idp_port}"
        self.idp = IdpState(self.idp_issuer, CLIENT_ID, self.client_secret, self.meta["rsa"])
        self.idp_server = start_idp(self.idp, self.workspace, self.idp_port)
        self.ports.append(("127.0.0.1", self.idp_port))
        # Deliberately not a usable management config: the Studio proxy reports
        # management_not_configured with 503 once the session is accepted.
        (self.workspace / "coordinator.json").write_text(
            json.dumps({"role": "coordinator", "node_id": "oidc-e2e", "mode": "production"}),
            encoding="utf-8",
        )
        self.bindings = self.write_browser_bindings()

    # -- browser/auth helpers ---------------------------------------------

    @staticmethod
    def nav_same_origin() -> dict[str, str]:
        return {
            "Sec-Fetch-Site": "same-origin",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Dest": "document",
            "Accept": "text/html,application/xhtml+xml",
        }

    @staticmethod
    def nav_cross_site() -> dict[str, str]:
        return {
            "Sec-Fetch-Site": "cross-site",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Dest": "document",
            "Accept": "text/html,application/xhtml+xml",
        }

    def api_get(self, browser: Browser, base: str, path: str, **headers: str) -> Response:
        merged = {"Sec-Fetch-Site": "same-origin"}
        merged.update(headers)
        return browser.request("GET", base + path, headers=merged)

    def api_post(self, browser: Browser, base: str, path: str, payload: object, **headers: str) -> Response:
        merged = {"Sec-Fetch-Site": "same-origin", "Origin": base}
        merged.update(headers)
        return browser.request(
            "POST",
            base + path,
            body=json.dumps(payload).encode("utf-8"),
            content_type="application/json",
            headers=merged,
        )

    def start_sso(self, browser: Browser, base: str) -> Response:
        return browser.request("GET", base + "/api/v1/auth/sso", headers=self.nav_same_origin())

    def authorize_at_idp(self, authorize_url: str) -> Response:
        return https_get(authorize_url, self.ca)

    def begin_flow(self, browser: Browser, base: str) -> dict:
        """SSO initiation + IdP authorize; returns the callback URL and parts."""
        response = self.start_sso(browser, base)
        info: dict = {
            "sso_status": response.status,
            "sso_location": response.header("location"),
            "sso_set_cookie": response.set_cookies,
        }
        location = info["sso_location"]
        if response.status != 303 or not location or not location.startswith(self.idp_issuer):
            return info
        info["authorize_params"] = parse_query(location)
        idp_response = self.authorize_at_idp(location)
        info["idp_status"] = idp_response.status
        info["callback_url"] = idp_response.header("location")
        return info

    def finish_flow(self, browser: Browser, callback_url: str) -> Response:
        return browser.request("GET", callback_url, headers=self.nav_cross_site())

    def login(self, browser: Browser, base: str, scenario: dict | None = None) -> dict:
        self.idp.set_scenario(**(scenario or {}))
        info = self.begin_flow(browser, base)
        if info.get("callback_url"):
            info["callback"] = self.finish_flow(browser, info["callback_url"])
        self.idp.set_scenario()
        return info

    @staticmethod
    def session_set_cookie(response: Response) -> str | None:
        for item in response.set_cookies:
            if item.startswith("flowra_session=") and "Max-Age=0" not in item:
                return item
        return None

    @staticmethod
    def session_cleared(response: Response) -> bool:
        return any(item.startswith("flowra_session=") and "Max-Age=0" in item for item in response.set_cookies)

    def logout(self, browser: Browser, base: str) -> Response:
        return self.api_post(browser, base, "/api/v1/auth/logout", {})

    def events(self, name: str) -> list[dict]:
        return parse_events(self.studios[name].error_text())

    def token_marker(self) -> int:
        return len(self.idp.token_requests)

    def authorize_marker(self) -> int:
        return len(self.idp.authorize_requests)

    # -- main OIDC scenarios ----------------------------------------------

    def run_main(self) -> None:
        self.rec.section("Single Studio: OIDC authorization-code + PKCE end to end")
        main_port = free_port(self.studio_ip)
        policy = self.write_policy("main", port=main_port, ca_file="ca.pem")
        self.start_studio("main", main_port, policy, self.bindings)
        base = f"https://{self.studio_ip}:{main_port}"
        alice = self.alice

        # 1. Public options + anonymous handling.
        response = self.api_get(alice, base, "/api/v1/auth/options")
        body = response.json()
        self.rec.check(
            "main.options_advertises_sso",
            response.status == 200 and body == {"ok": True, "sso": True, "password": False},
            "200 {ok:true, sso:true, password:false}",
            {"status": response.status, "body": body},
        )
        anonymous = "no response"
        try:
            context = make_ssl_context(self.ca)
            connection = http.client.HTTPSConnection(self.studio_ip, main_port, context=context, timeout=6)
            connection.request("GET", "/api/v1/auth/options")
            anonymous = f"HTTP {connection.getresponse().status}"
            connection.close()
        except (ssl.SSLError, OSError, http.client.HTTPException) as exc:
            anonymous = f"TLS/client-certificate failure: {type(exc).__name__}"
        self.rec.check(
            "main.anonymous_browser_rejected",
            anonymous.startswith("TLS/client-certificate failure"),
            "TLS client certificate required; no HTTP response without one",
            {"result": anonymous},
        )
        response = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.unauthenticated_api_401",
            response.status == 401 and response.json().get("error", {}).get("code") == "login_required",
            "401 login_required before login",
            {"status": response.status, "body": response.json()},
        )

        # 4. Wrong state burns the pending sign-in (single use) and never exchanges a code.
        marker = self.token_marker()
        events_before = len(self.events("main"))
        info = self.begin_flow(alice, base)
        authorize_params = info.get("authorize_params", {})
        self.rec.check(
            "main.authorize_request_shape",
            info.get("sso_status") == 303
            and authorize_params.get("response_type") == "code"
            and authorize_params.get("client_id") == CLIENT_ID
            and authorize_params.get("redirect_uri") == base + "/api/v1/auth/callback"
            and "openid" in authorize_params.get("scope", "").split()
            and authorize_params.get("code_challenge_method") == "S256"
            and len(authorize_params.get("code_challenge", "")) == 43
            and bool(authorize_params.get("state"))
            and bool(authorize_params.get("nonce"))
            and len(info.get("callback_url", "")) > 0,
            "303 to IdP with response_type=code, PKCE S256 challenge, state and nonce; IdP redirects with code",
            {
                "sso_status": info.get("sso_status"),
                "authorize_params": {
                    key: authorize_params.get(key)
                    for key in (
                        "response_type",
                        "client_id",
                        "redirect_uri",
                        "scope",
                        "code_challenge_method",
                    )
                },
                "code_challenge_len": len(authorize_params.get("code_challenge", "")),
                "state_present": bool(authorize_params.get("state")),
                "nonce_present": bool(authorize_params.get("nonce")),
            },
        )
        self._first_authorize = {
            "state": authorize_params.get("state"),
            "nonce": authorize_params.get("nonce"),
            "challenge": authorize_params.get("code_challenge"),
        }
        oidc_cookie = next((c for c in info["sso_set_cookie"] if c.startswith("flowra_oidc=")), "")
        self.rec.check(
            "main.browser_binding_cookie_attributes",
            all(part in oidc_cookie for part in ("HttpOnly", "Path=/", "SameSite=Lax", "Secure", "Max-Age=300")),
            "flowra_oidc HttpOnly; Path=/; SameSite=Lax; Secure; Max-Age=300",
            {"set_cookie_attributes": [p.strip() for p in oidc_cookie.split(";")[1:]]},
        )
        tampered = replace_query(info["callback_url"], state="tampered-state-value")
        response = self.finish_flow(alice, tampered)
        self.rec.check(
            "main.state_mismatch_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(self.idp.token_requests) == marker,
            "303 /?login=failed, no session, no token exchange for wrong state",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_requests": len(self.idp.token_requests) - marker,
            },
        )
        response_retry = self.finish_flow(alice, info["callback_url"])
        self.rec.check(
            "main.state_single_use",
            response_retry.status == 303
            and response_retry.header("location") == "/?login=failed"
            and self.session_set_cookie(response_retry) is None
            and len(self.idp.token_requests) == marker,
            "retry with the original state after a mismatch also fails (pending consumed once)",
            {
                "status": response_retry.status,
                "location": response_retry.header("location"),
                "token_requests": len(self.idp.token_requests) - marker,
            },
        )
        events = self.events("main")[events_before:]
        self.rec.check(
            "main.state_mismatch_audited",
            count_event(events, "studio_oidc_denied") == 2 and count_event(events, "studio_login") == 0,
            "two studio_oidc_denied events, no studio_login",
            {"events": [event.get("event") for event in events]},
        )

        # 5. Missing browser-binding cookie is rejected without burning the pending entry.
        marker = self.token_marker()
        info = self.begin_flow(alice, base)
        saved_binding = alice.cookies.pop("flowra_oidc", None)
        response = self.finish_flow(alice, info["callback_url"])
        self.rec.check(
            "main.missing_binding_cookie_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(self.idp.token_requests) == marker
            and saved_binding is not None,
            "callback without flowra_oidc cookie fails before code exchange",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_requests": len(self.idp.token_requests) - marker,
                "binding_cookie_present": saved_binding is not None,
            },
        )
        assert saved_binding is not None
        alice.cookies["flowra_oidc"] = saved_binding
        response = self.finish_flow(alice, info["callback_url"])
        session_cookie = self.session_set_cookie(response)
        self.rec.check(
            "main.binding_cookie_required_for_callback",
            response.status == 303
            and response.header("location") == "/"
            and session_cookie is not None
            and len(self.idp.token_requests) == marker + 1,
            "same code+state succeeds only when the binding cookie is sent back",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": session_cookie is not None,
                "token_requests": len(self.idp.token_requests) - marker,
            },
        )
        self.logout(alice, base)

        # 6. Another browser identity cannot complete someone else's pending sign-in.
        marker = self.token_marker()
        self.idp.set_scenario()
        info = self.begin_flow(alice, base)
        alice_binding = alice.cookies.get("flowra_oidc")
        self.bob.cookies.clear()
        if alice_binding:
            self.bob.cookies["flowra_oidc"] = alice_binding
        response = self.finish_flow(self.bob, info["callback_url"])
        self.rec.check(
            "main.callback_identity_mismatch_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(self.idp.token_requests) == marker,
            "bob's client certificate cannot complete alice's pending sign-in; no token exchange",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_requests": len(self.idp.token_requests) - marker,
            },
        )
        self.bob.cookies.clear()
        alice.cookies.pop("flowra_oidc", None)
        response = self.finish_flow(alice, info["callback_url"])
        self.rec.check(
            "main.identity_mismatch_consumes_pending",
            response.status == 303 and response.header("location") == "/?login=failed",
            "alice's original callback cannot be reused after the failed cross-identity attempt",
            {"status": response.status, "location": response.header("location")},
        )

        # 7. Successful sign-in: token request proof, session, proxy, guards, logout.
        marker = self.token_marker()
        events_before = len(self.events("main"))
        info = self.login(alice, base)
        callback = info["callback"]
        session_cookie = self.session_set_cookie(callback)
        token_requests = self.idp.token_requests_since(marker)
        self.rec.check(
            "main.login_success",
            info["sso_status"] == 303
            and info.get("idp_status") == 302
            and callback.status == 303
            and callback.header("location") == "/"
            and session_cookie is not None
            and len(token_requests) == 1
            and token_requests[0].get("issued") is True
            and token_requests[0].get("client_auth") == "basic"
            and token_requests[0].get("redirect_uri_matches") is True
            and token_requests[0].get("pkce_s256_match") is True
            and token_requests[0].get("claims_check", {}).get("nonce_matches_authorize") is True,
            "303 '/' + flowra_session; token exchange uses client auth, matching redirect_uri and PKCE S256",
            {
                "sso_status": info["sso_status"],
                "idp_authorize_status": info.get("idp_status"),
                "callback_status": callback.status,
                "callback_location": callback.header("location"),
                "session_cookie_issued": session_cookie is not None,
                "token_request": token_requests[0] if token_requests else None,
            },
        )
        attributes = [part.strip() for part in (session_cookie or "").split(";")[1:]]
        self.rec.check(
            "main.session_cookie_attributes",
            session_cookie is not None
            and all(
                part in attributes
                for part in ("HttpOnly", "Path=/", "SameSite=Strict", SESSION_MAX_AGE_ATTR, "Secure")
            ),
            "flowra_session HttpOnly; Path=/; SameSite=Strict; Max-Age=28800; Secure",
            {"attributes": attributes},
        )
        # state/nonce/challenge uniqueness across the two sign-in attempts.
        previous = self._first_authorize
        current = {
            "state": parse_query(info["sso_location"]).get("state"),
            "nonce": parse_query(info["sso_location"]).get("nonce"),
            "challenge": parse_query(info["sso_location"]).get("code_challenge"),
        }
        self.rec.check(
            "main.state_nonce_pkce_unique_per_attempt",
            all(previous[key] and current[key] and previous[key] != current[key] for key in current),
            "state, nonce and PKCE challenge differ between sign-in attempts",
            {key: previous[key] != current[key] for key in current},
        )
        self.rec.check(
            "main.pkce_s256_verified_by_idp",
            bool(token_requests) and token_requests[0].get("pkce_s256_match") is True,
            "IdP recomputes base64url(sha256(code_verifier)) and matches the authorize challenge",
            {"code_verifier_present": token_requests[0].get("code_verifier_present") if token_requests else None, "pkce_s256_match": token_requests[0].get("pkce_s256_match") if token_requests else None},
        )
        events = self.events("main")[events_before:]
        self.rec.check(
            "main.login_event",
            count_event(events, "studio_login", identity="alice", sso=True) == 1,
            "studio_login {identity:alice, sso:true}",
            {"events": events},
        )
        # Authenticated request reaches the management proxy (503, not 401).
        response = self.api_get(alice, base, "/api/v1/studio")
        body = response.json()
        self.rec.check(
            "main.authenticated_session_reaches_proxy",
            response.status == 503 and body.get("ok") is False and body.get("error", {}).get("code") == "management_not_configured",
            "503 management_not_configured (session accepted; no Coordinator in this fixture)",
            {"status": response.status, "body": body},
        )
        # Bogus session cookie is rejected.
        real_cookie = alice.cookies.get("flowra_session")
        alice.cookies["flowra_session"] = "0" * 64
        response = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.bogus_session_cookie_401",
            response.status == 401 and response.json().get("error", {}).get("code") == "login_required",
            "401 login_required for an unknown session token",
            {"status": response.status, "body": response.json()},
        )
        assert real_cookie is not None
        alice.cookies["flowra_session"] = real_cookie
        # CSRF / content-type guards.
        response = self.api_get(alice, base, "/api/v1/studio", **{"Sec-Fetch-Site": "cross-site"})
        self.rec.check(
            "main.cross_site_request_rejected",
            response.status == 403 and response.json().get("error", {}).get("code") == "permission_denied",
            "403 permission_denied for Sec-Fetch-Site: cross-site even with a valid session",
            {"status": response.status, "body": response.json()},
        )
        response = alice.request(
            "POST",
            base + "/api/v1/auth/logout",
            body=b"{}",
            content_type="application/json",
            headers={"Sec-Fetch-Site": "same-origin", "Origin": "https://evil.example"},
        )
        self.rec.check(
            "main.origin_mismatch_rejected",
            response.status == 403 and response.json().get("error", {}).get("code") == "permission_denied",
            "403 permission_denied for mismatched Origin on a state-changing POST",
            {"status": response.status, "body": response.json()},
        )
        response = alice.request(
            "POST",
            base + "/api/v1/auth/logout",
            body=b"{}",
            content_type="text/plain",
            headers={"Sec-Fetch-Site": "same-origin", "Origin": base},
        )
        self.rec.check(
            "main.non_json_post_rejected",
            response.status == 403 and response.json().get("error", {}).get("code") == "permission_denied",
            "403 permission_denied for non-JSON POST",
            {"status": response.status, "body": response.json()},
        )
        response = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.session_survives_blocked_writes",
            response.status == 503,
            "session remains valid after rejected CSRF/logout attempts (503 from proxy)",
            {"status": response.status},
        )
        # Logout.
        events_before = len(self.events("main"))
        response = self.logout(alice, base)
        self.rec.check(
            "main.logout_success",
            response.status == 200
            and response.json() == {"ok": True}
            and self.session_cleared(response),
            "200 {ok:true} and flowra_session cleared with Max-Age=0",
            {
                "status": response.status,
                "body": response.json(),
                "set_cookie_attributes": [p.strip() for p in next((c for c in response.set_cookies if c.startswith("flowra_session=")), "").split(";")[1:]],
            },
        )
        logged_out_cookie = real_cookie
        alice.cookies["flowra_session"] = logged_out_cookie
        response = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.logout_invalidates_session",
            response.status == 401 and response.json().get("error", {}).get("code") == "login_required",
            "old session cookie rejected with 401 after logout",
            {"status": response.status, "body": response.json()},
        )
        alice.cookies.pop("flowra_session", None)
        events = self.events("main")[events_before:]
        self.rec.check(
            "main.logout_event",
            count_event(events, "studio_logout", identity="alice") == 1,
            "studio_logout {identity:alice}",
            {"events": events},
        )
        response = self.logout(alice, base)
        self.rec.check(
            "main.logout_idempotent",
            response.status == 200 and response.json() == {"ok": True},
            "200 {ok:true} for logout without a session",
            {"status": response.status, "body": response.json()},
        )
        # 8. Rejections driven by the IdP's token/claims behaviour.
        negative_cases = [
            ("nonce_mismatch", {"nonce": "wrong-nonce-value"}, "nonce_matches_authorize", False),
            ("issuer_mismatch", {"iss": "https://other-issuer.invalid"}, "issuer_matches_provider", False),
            ("audience_mismatch", {"aud": "some-other-client"}, "audience_matches_client", False),
            ("subject_mismatch", {"sub": "mallory-subject-000"}, "subject_matches_alice", False),
            ("bad_signature", {"signing_key": "bad"}, "signing_key", "bad"),
            ("expired_token", {"exp_offset": -3600}, "expired", True),
        ]
        relogins = []
        for suffix, scenario, field, expected_value in negative_cases:
            self.run_negative_claims_case(
                base, suffix=suffix, scenario=scenario, field=field, expected_value=expected_value
            )
            relogins.append(self.relogin_and_logout(alice, base))
        self.rec.check(
            "main.negative_cases_relogin_resets_attempts",
            all(relogins),
            "a successful login after each rejected claim resets the per-identity attempt counter",
            {"relogins_ok": relogins},
        )

        # PKCE mismatch: IdP stores a different challenge, so the real verifier fails.
        marker = self.token_marker()
        events_before = len(self.events("main"))
        self.idp.set_scenario(pkce_tamper=True)
        info = self.begin_flow(alice, base)
        response = self.finish_flow(alice, info["callback_url"])
        self.idp.set_scenario()
        token_requests = self.idp.token_requests_since(marker)
        events = self.events("main")[events_before:]
        self.rec.check(
            "main.pkce_mismatch_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(token_requests) == 1
            and token_requests[0].get("pkce_s256_match") is False
            and token_requests[0].get("rejected") == "invalid_grant"
            and count_event(events, "studio_oidc_denied") == 1
            and count_event(events, "studio_login") == 0,
            "IdP rejects a mismatched S256 verifier with invalid_grant; Studio redirects to /?login=failed",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_request": token_requests[0] if token_requests else None,
                "events": [event.get("event") for event in events],
            },
        )
        alice.cookies.clear()

        # Token endpoint error response.
        marker = self.token_marker()
        self.idp.set_scenario(token_error=True)
        info = self.begin_flow(alice, base)
        response = self.finish_flow(alice, info["callback_url"])
        self.idp.set_scenario()
        token_requests = self.idp.token_requests_since(marker)
        self.rec.check(
            "main.token_endpoint_error_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(token_requests) == 1
            and token_requests[0].get("rejected") == "invalid_grant"
            and token_requests[0].get("detail") == "scenario_token_error",
            "token endpoint 400 invalid_grant fails closed to /?login=failed",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_request": token_requests[0] if token_requests else None,
            },
        )
        alice.cookies.clear()

        # Authorization code reuse: valid session from flow 1, flow 2 gets flow 1's code.
        marker = self.token_marker()
        info1 = self.login(alice, base)
        session1 = self.session_set_cookie(info1["callback"])
        code1 = parse_query(info1["callback_url"]).get("code", "")
        info2 = self.begin_flow(alice, base)
        callback2 = info2["callback_url"]
        state2 = parse_query(callback2).get("state", "")
        response = self.finish_flow(alice, replace_query(callback2, code=code1))
        token_requests = self.idp.token_requests_since(marker)
        self.rec.check(
            "main.code_reuse_rejected",
            session1 is not None
            and response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(token_requests) == 2
            and token_requests[0].get("issued") is True
            and token_requests[1].get("rejected") == "invalid_grant"
            and token_requests[1].get("detail") == "code_reused"
            and bool(state2),
            "IdP rejects a replayed authorization code with invalid_grant; no new session",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_requests": token_requests,
            },
        )
        # The failed attempt consumed flow 2's pending entry; flow 1's session survives.
        response = self.finish_flow(alice, callback2)
        self.rec.check(
            "main.failed_exchange_consumes_pending",
            response.status == 303 and response.header("location") == "/?login=failed",
            "flow 2's pending entry is consumed even when the token exchange fails",
            {"status": response.status, "location": response.header("location")},
        )
        response = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.existing_session_survives_failed_login",
            response.status == 503,
            "flow 1's session remains valid after flow 2 fails (503 from proxy)",
            {"status": response.status},
        )
        # Replay the already-used callback of flow 1 too.
        response = self.finish_flow(alice, info1["callback_url"])
        self.rec.check(
            "main.callback_replay_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None,
            "replaying a consumed callback URL fails without a new token exchange",
            {"status": response.status, "location": response.header("location")},
        )
        self.logout(alice, base)
        alice.cookies.clear()

        # 9. Per-identity attempt limit (6 per minute).
        bob = self.bob
        authorize_marker = self.authorize_marker()
        statuses = []
        for _ in range(7):
            response = self.start_sso(bob, base)
            location = response.header("location")
            if response.status == 303 and location and location.startswith(self.idp_issuer):
                # Follow the redirect to the IdP but do not complete the callback:
                # the attempt is counted and a pending entry is created.
                idp_response = self.authorize_at_idp(location)
                statuses.append((response.status, "idp", idp_response.status))
            else:
                statuses.append((response.status, location))
                break
        authorize_requests = len(self.idp.authorize_requests) - authorize_marker
        self.rec.check(
            "main.per_identity_attempt_limit",
            len(statuses) == 7
            and all(item[:2] == (303, "idp") and item[2] == 302 for item in statuses[:6])
            and statuses[6] == (303, "/?login=failed")
            and authorize_requests == 6,
            "6 SSO attempts per identity per minute allowed; the 7th is rejected before the IdP",
            {
                "attempts_observed": len(statuses),
                "first_six_reached_idp": all(item[:2] == (303, "idp") and item[2] == 302 for item in statuses[:6]),
                "seventh_location": statuses[6][1] if len(statuses) > 6 else None,
                "idp_authorize_requests": authorize_requests,
            },
        )
        bob.cookies.clear()

        # 10. Secrets never appear in Studio logs (checked again at the end).
        self.check_logs_clean("main")

    def relogin_and_logout(self, browser: Browser, base: str) -> bool:
        info = self.login(browser, base)
        callback = info.get("callback")
        cookie = self.session_set_cookie(callback) if callback is not None else None
        if cookie is None:
            return False
        self.logout(browser, base)
        browser.cookies.pop("flowra_oidc", None)
        return True

    def run_negative_claims_case(self, base: str, *, suffix: str, scenario: dict, field: str, expected_value: object) -> None:
        alice = self.alice
        alice.cookies.clear()
        marker = self.token_marker()
        events_before = len(self.events("main"))
        self.idp.set_scenario(**scenario)
        info = self.begin_flow(alice, base)
        response = self.finish_flow(alice, info["callback_url"])
        self.idp.set_scenario()
        token_requests = self.idp.token_requests_since(marker)
        events = self.events("main")[events_before:]
        claims_check = token_requests[0].get("claims_check", {}) if token_requests else {}
        self.rec.check(
            f"main.{suffix}_rejected",
            response.status == 303
            and response.header("location") == "/?login=failed"
            and self.session_set_cookie(response) is None
            and len(token_requests) == 1
            and token_requests[0].get("issued") is True
            and claims_check.get(field) == expected_value
            and count_event(events, "studio_oidc_denied") == 1
            and count_event(events, "studio_login") == 0,
            f"ID token with {field}={expected_value!r} is rejected; 303 /?login=failed and studio_oidc_denied",
            {
                "status": response.status,
                "location": response.header("location"),
                "session_cookie_issued": self.session_set_cookie(response) is not None,
                "token_request": token_requests[0] if token_requests else None,
                "events": [event.get("event") for event in events],
            },
        )
        alice.cookies.clear()

    def check_logs_clean(self, name: str) -> None:
        texts = [self.studios[name].stdout_text(), self.studios[name].error_text()]
        joined = "\n".join(texts)
        session_values = [value for value in self.alice.cookies.values() if len(value) >= 32]
        leaked = [label for label, secret in [("client_secret", self.client_secret), *[("cookie", value) for value in session_values]] if secret in joined]
        self.rec.check(
            f"logs.{name}_no_secrets",
            not leaked,
            "client secret and session/binding cookie values absent from Studio stdout/stderr",
            {"leaked": leaked, "log_bytes": len(joined)},
        )

    # -- CA trust failure modes -------------------------------------------

    def run_ca_negative(self) -> None:
        self.rec.section("Single Studio: CA trust is explicit and fail-closed")
        cases = [
            ("no-ca", None, "Studio trusts only built-in public roots; temp CA is not trusted"),
            ("wrong-ca", "rogue-ca.pem", "Studio trusts a different CA; IdP certificate is not trusted"),
        ]
        for name, ca_file, description in cases:
            port = free_port(self.studio_ip)
            policy = self.write_policy(name, port=port, ca_file=ca_file)
            self.start_studio(name, port, policy, self.bindings)
            base = f"https://{self.studio_ip}:{port}"
            browser = Browser(
                f"ca-{name}", self.ca, self.workspace / "browser-alice.pem", self.workspace / "browser-alice.key"
            )
            discovery_before = self.idp.discovery_requests
            events_before = len(self.events(name))
            response = self.start_sso(browser, base)
            events = self.events(name)[events_before:]
            self.rec.check(
                f"ca.{name}_rejected",
                response.status == 303
                and response.header("location") == "/?login=failed"
                and self.session_set_cookie(response) is None
                and self.idp.discovery_requests == discovery_before,
                description + "; no session, discovery endpoint never reached",
                {
                    "status": response.status,
                    "location": response.header("location"),
                    "session_cookie_issued": self.session_set_cookie(response) is not None,
                    "idp_discovery_requests_delta": self.idp.discovery_requests - discovery_before,
                    "events": [event.get("event") for event in events],
                },
            )
            self.studios[name].stop()

    # -- multi-node session affinity --------------------------------------

    def run_multinode(self) -> None:
        self.rec.section("Two Studio nodes + TCP pass-through relay: session is process-local")
        relay_port = free_port(self.studio_ip)
        port_a = free_port(self.studio_ip)
        port_b = free_port(self.studio_ip)
        self.relay = TcpRelay(self.studio_ip, relay_port, {"A": port_a, "B": port_b})
        self.ports.append((self.studio_ip, relay_port))
        # Both nodes share one policy whose redirectUri is the entry (relay) URL.
        policy = self.write_policy("nodes", port=port_a, ca_file="ca.pem", redirect_base_port=relay_port)
        self.start_studio("nodeA", port_a, policy, self.bindings)
        self.start_studio("nodeB", port_b, policy, self.bindings)
        proxy = f"https://{self.studio_ip}:{relay_port}"
        node_a = f"https://{self.studio_ip}:{port_a}"
        node_b = f"https://{self.studio_ip}:{port_b}"

        def browser(label: str) -> Browser:
            return Browser(
                label,
                self.ca,
                self.workspace / "browser-alice.pem",
                self.workspace / "browser-alice.key",
            )

        # M1: pinned/sticky route (all connections to node A).
        self.relay.configure("fixed", fixed="A")
        browser_a = browser("sticky-a")
        marker = self.token_marker()
        info = self.login(browser_a, proxy)
        session_a = self.session_set_cookie(info["callback"])
        response = self.api_get(browser_a, proxy, "/api/v1/studio")
        self.rec.check(
            "multinode.sticky_login_and_session",
            info.get("sso_status") == 303
            and info.get("callback") is not None
            and info["callback"].status == 303
            and info["callback"].header("location") == "/"
            and session_a is not None
            and response.status == 503
            and self.relay.connections == ["A", "A", "A"]
            and len(self.idp.token_requests_since(marker)) == 1,
            "sticky relay sends SSO, callback and API request to node A: login succeeds, session accepted (503)",
            {
                "relay_backends": list(self.relay.connections),
                "callback_status": info["callback"].status if info.get("callback") else None,
                "session_cookie_issued": session_a is not None,
                "proxy_status": response.status,
            },
        )
        node_a_events = self.events("nodeA")
        node_b_events = self.events("nodeB")
        self.rec.check(
            "multinode.session_created_on_node_a_only",
            count_event(node_a_events, "studio_login", identity="alice", sso=True) == 1
            and count_event(node_b_events, "studio_login") == 0,
            "node A logs studio_login; node B has none",
            {
                "nodeA_events": [event.get("event") for event in node_a_events],
                "nodeB_events": [event.get("event") for event in node_b_events],
            },
        )

        # M2: non-sticky login breaks: SSO on A, callback lands on B.
        self.relay.configure("script", script=["A", "B"])
        browser_b = browser("nonsticky-login")
        marker = self.token_marker()
        events_b_before = count_event(self.events("nodeB"), "studio_oidc_denied")
        info = self.login(browser_b, proxy)
        callback = info.get("callback")
        node_b_events = self.events("nodeB")
        self.rec.check(
            "multinode.nonsticky_login_fails",
            callback is not None
            and callback.status == 303
            and callback.header("location") == "/?login=failed"
            and self.session_set_cookie(callback) is None
            and len(self.idp.token_requests) == marker
            and self.relay.connections == ["A", "B"]
            and count_event(node_b_events, "studio_oidc_denied") == events_b_before + 1
            and not browser_b.cookies.get("flowra_session"),
            "SSO on node A and callback on node B: node B does not know the binding/pending state; login fails",
            {
                "relay_backends": list(self.relay.connections),
                "callback_status": callback.status if callback else None,
                "callback_location": callback.header("location") if callback else None,
                "session_cookie_issued": self.session_set_cookie(callback) is not None if callback else None,
                "token_requests_delta": len(self.idp.token_requests) - marker,
                "nodeB_oidc_denied_delta": count_event(self.events("nodeB"), "studio_oidc_denied") - events_b_before,
            },
        )

        # M3: non-sticky session drops after a successful login on A.
        self.relay.configure("script", script=["A", "A", "B"])
        browser_c = browser("nonsticky-session")
        info = self.login(browser_c, proxy)
        session_c = self.session_set_cookie(info.get("callback"))
        proxy_response = self.api_get(browser_c, proxy, "/api/v1/studio")
        direct_a = self.api_get(browser_c, node_a, "/api/v1/studio")
        direct_b = self.api_get(browser_c, node_b, "/api/v1/studio")
        self.rec.check(
            "multinode.nonsticky_session_drops",
            session_c is not None
            and proxy_response.status == 401
            and proxy_response.json().get("error", {}).get("code") == "login_required"
            and direct_a.status == 503
            and direct_b.status == 401
            and self.relay.connections == ["A", "A", "B"],
            "session cookie issued by A is unknown to B: proxy request routed to B returns 401; direct A returns 503",
            {
                "relay_backends": list(self.relay.connections),
                "session_cookie_issued": session_c is not None,
                "proxy_status": proxy_response.status,
                "proxy_error": proxy_response.json().get("error", {}).get("code"),
                "direct_node_a_status": direct_a.status,
                "direct_node_b_status": direct_b.status,
            },
        )

        # M4: node B issues and accepts its own independent session.
        self.relay.configure("fixed", fixed="B")
        browser_d = browser("sticky-b")
        info = self.login(browser_d, proxy)
        session_d = self.session_set_cookie(info.get("callback"))
        proxy_response = self.api_get(browser_d, proxy, "/api/v1/studio")
        direct_a = self.api_get(browser_d, node_a, "/api/v1/studio")
        direct_b = self.api_get(browser_d, node_b, "/api/v1/studio")
        self.rec.check(
            "multinode.node_b_independent_login",
            session_d is not None
            and proxy_response.status == 503
            and direct_a.status == 401
            and direct_b.status == 503
            and self.relay.connections == ["B", "B", "B"],
            "sticky relay pinned to B: login succeeds on B, B accepts, A rejects the same cookie",
            {
                "relay_backends": list(self.relay.connections),
                "session_cookie_issued": session_d is not None,
                "proxy_status": proxy_response.status,
                "direct_node_a_status": direct_a.status,
                "direct_node_b_status": direct_b.status,
            },
        )

        # M5: node B restart loses its in-memory sessions; node A is unaffected.
        node_b_proc = self.studios["nodeB"]
        node_b_proc.stop()
        self.procs.remove(node_b_proc)
        self.start_studio("nodeB", port_b, policy, self.bindings)
        direct_b_after = self.api_get(browser_d, node_b, "/api/v1/studio")
        direct_a_after = self.api_get(browser_a, node_a, "/api/v1/studio")
        self.rec.check(
            "multinode.restart_invalidates_node_sessions",
            direct_b_after.status == 401
            and direct_a_after.status == 503,
            "after node B restarts, its old session returns 401; node A's own session is still accepted (503)",
            {
                "node_b_after_restart_status": direct_b_after.status,
                "node_a_session_status": direct_a_after.status,
            },
        )
        # Fresh login on the restarted node B works.
        self.relay.configure("fixed", fixed="B")
        browser_e = browser("sticky-b-after-restart")
        info = self.login(browser_e, proxy)
        session_e = self.session_set_cookie(info.get("callback"))
        proxy_response = self.api_get(browser_e, proxy, "/api/v1/studio")
        self.rec.check(
            "multinode.restarted_node_accepts_new_login",
            session_e is not None and proxy_response.status == 503,
            "fresh login on the restarted node B succeeds and its session is accepted (503)",
            {"session_cookie_issued": session_e is not None, "proxy_status": proxy_response.status},
        )

        # Cleanup relay-specific browsers on the node that owns each session.
        for browser_item, target in (
            (browser_a, node_a),
            (browser_c, node_a),
            (browser_d, node_b),
            (browser_e, node_b),
        ):
            if browser_item.cookies.get("flowra_session"):
                self.logout(browser_item, target)

    # -- restart of the main node (in-memory session) ----------------------

    def run_restart(self) -> None:
        self.rec.section("Single Studio: process restart invalidates sessions")
        main = self.studios["main"]
        main_port = int(main.expected_address.rsplit(":", 1)[1])
        base = f"https://{self.studio_ip}:{main_port}"
        alice = self.alice
        alice.cookies.clear()
        # bob was rate-limited above for 60s; alice's limit was cleared by logins.
        info = self.login(alice, base)
        session = self.session_set_cookie(info.get("callback"))
        before = self.api_get(alice, base, "/api/v1/studio")
        main.stop()
        self.procs.remove(main)
        policy = self.write_policy("main-restart", port=main_port, ca_file="ca.pem")
        self.start_studio("main-restart", main_port, policy, self.bindings)
        old = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.restart_invalidates_session",
            session is not None and before.status == 503 and old.status == 401,
            "session accepted before restart (503) is rejected after restart (401)",
            {"session_cookie_issued": session is not None, "before_status": before.status, "after_status": old.status},
        )
        alice.cookies.clear()
        info = self.login(alice, base)
        fresh = self.api_get(alice, base, "/api/v1/studio")
        self.rec.check(
            "main.relogin_after_restart",
            self.session_set_cookie(info.get("callback")) is not None and fresh.status == 503,
            "fresh sign-in after restart works and is accepted (503)",
            {"session_cookie_issued": self.session_set_cookie(info.get("callback")) is not None, "status": fresh.status},
        )
        self.logout(alice, base)

    # -- cleanup + evidence ------------------------------------------------

    def cleanup(self) -> dict:
        result: dict = {}
        stopped = []
        for process in list(self.procs):
            try:
                process.stop()
            except Exception as exc:  # noqa: BLE001
                result.setdefault("stop_errors", []).append(f"{process.name}: {exc}")
            stopped.append(process.name)
        self.procs = []
        if self.relay is not None:
            self.relay.stop()
            self.relay = None
        if self.idp_server is not None:
            try:
                self.idp_server.shutdown()
                self.idp_server.server_close()
            except Exception as exc:  # noqa: BLE001
                result.setdefault("stop_errors", []).append(f"idp: {exc}")
            self.idp_server = None
        result["studios_stopped"] = stopped
        time.sleep(0.4)
        ports_released = {f"{host}:{port}": can_bind(host, port) for host, port in self.ports}
        result["ports_released"] = ports_released
        result["all_ports_released"] = all(ports_released.values())
        if self.keep_temp:
            result["workspace"] = str(self.workspace)
            result["temp_removed"] = False
        else:
            try:
                shutil.rmtree(self.workspace, ignore_errors=False)
                result["temp_removed"] = True
            except Exception as exc:  # noqa: BLE001
                result["temp_removed"] = False
                result["temp_error"] = f"{type(exc).__name__}: {exc}"
        return result

    def idp_summary(self) -> dict:
        if self.idp is None:
            return {}
        with self.idp.lock:
            summary = {
                "issuer": self.idp.issuer,
                "discovery_requests": self.idp.discovery_requests,
                "jwks_requests": self.idp.jwks_requests,
                "authorize_requests": len(self.idp.authorize_requests),
                "token_requests": len(self.idp.token_requests),
                "token_request_outcomes": [
                    {
                        "client_auth": item.get("client_auth"),
                        "pkce_s256_match": item.get("pkce_s256_match"),
                        "redirect_uri_matches": item.get("redirect_uri_matches"),
                        "issued": item.get("issued"),
                        "rejected": item.get("rejected"),
                        "detail": item.get("detail"),
                    }
                    for item in self.idp.token_requests
                ],
            }
        return summary

    def studio_events_summary(self) -> dict:
        result = {}
        for name, process in self.studios.items():
            events = parse_events(process.error_text())
            result[name] = {
                "event_counts": {
                    event_name: count_event(events, event_name)
                    for event_name in sorted({event.get("event", "") for event in events})
                },
                "logins": [
                    {"identity": event.get("identity"), "sso": event.get("sso")}
                    for event in events
                    if event.get("event") == "studio_login"
                ],
                "logouts": [
                    {"identity": event.get("identity")}
                    for event in events
                    if event.get("event") == "studio_logout"
                ],
            }
        return result


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="UI-02 OIDC + multi-node session end-to-end verification")
    parser.add_argument("--evidence-dir", type=Path, default=None, help="write oidc-e2e.json and oidc-e2e.txt here")
    parser.add_argument("--keep-temp", action="store_true", help="keep the temporary workspace for debugging")
    parser.add_argument("--skip-multinode", action="store_true", help="skip the two-Studio relay section")
    return parser.parse_args(argv)


def git_head() -> str:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=str(ROOT), capture_output=True, text=True, timeout=15
        )
        return result.stdout.strip() if result.returncode == 0 else "unknown"
    except Exception:  # noqa: BLE001
        return "unknown"


def git_worktree_changes(paths: list[str]) -> list[str]:
    try:
        result = subprocess.run(
            ["git", "status", "--porcelain", "--", *paths],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=15,
        )
        if result.returncode != 0:
            return ["unknown"]
        return [line for line in result.stdout.splitlines() if line.strip()]
    except Exception:  # noqa: BLE001
        return ["unknown"]


def main(argv: list[str]) -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        pass
    args = parse_args(argv)
    rec = Recorder()
    suite: Suite | None = None
    cleanup: dict = {}
    unexpected: str | None = None
    started_at = time.time()
    rec.log("Flowra UI-02 OIDC local IdP end-to-end verification")
    try:
        suite = Suite(rec, keep_temp=args.keep_temp)
        rec.log(f"workspace: {suite.workspace}")
        rec.log(f"studio binary: {STUDIO}")
        rec.log(f"studio listen IP: {suite.studio_ip}")
        suite.prepare()
        rec.log(f"test IdP issuer: {suite.idp_issuer} (RS256, PKCE S256, HTTPS with temporary CA)")
        suite.run_main()
        suite.run_ca_negative()
        if not args.skip_multinode:
            suite.run_multinode()
        suite.run_restart()
    except Exception as exc:  # noqa: BLE001
        unexpected = f"{type(exc).__name__}: {exc}"
        rec.check(
            "harness.unexpected_error",
            False,
            "no unexpected harness error",
            {"error": unexpected, "traceback": traceback.format_exc(limit=8)},
        )
    finally:
        idp_summary: dict = {}
        events_summary: dict = {}
        if suite is not None:
            # Capture log/IdP summaries before cleanup removes the workspace.
            try:
                idp_summary = suite.idp_summary()
            except Exception as exc:  # noqa: BLE001
                rec.log(f"could not summarise IdP: {exc}")
            try:
                events_summary = suite.studio_events_summary()
            except Exception as exc:  # noqa: BLE001
                rec.log(f"could not summarise Studio events: {exc}")
            try:
                cleanup = suite.cleanup()
            except Exception as exc:  # noqa: BLE001
                cleanup = {"cleanup_error": f"{type(exc).__name__}: {exc}"}
        duration = round(time.time() - started_at, 2)
        failed = rec.failed()
        rec.log("")
        rec.log(f"Summary: {len(rec.checks) - len(failed)}/{len(rec.checks)} checks passed in {duration}s")
        for item in failed:
            rec.log(f"FAILED: {item['id']} expected={json.dumps(item['expected'], ensure_ascii=False)} observed={json.dumps(item['observed'], ensure_ascii=False, default=str)}")
        rec.log(
            "Cleanup: "
            + json.dumps(
                {key: value for key, value in cleanup.items() if key != "workspace"},
                ensure_ascii=False,
            )
        )
        evidence = {
            "task": "UI-02 OIDC local IdP authorization-code/PKCE end-to-end and multi-node session affinity",
            "result": "passed" if not failed and not unexpected and cleanup.get("all_ports_released") and cleanup.get("temp_removed") else "failed",
            "local_verification_only": True,
            "enterprise_idp_verified": False,
            "started_at": datetime.datetime.fromtimestamp(started_at, datetime.timezone.utc).isoformat(),
            "duration_seconds": duration,
            "git_head": git_head(),
            "worktree_changes_for_this_task": git_worktree_changes(
                [
                    "crates/flowra/src/studio/auth.rs",
                    "scripts/test_oidc.py",
                    "docs/ui02.md",
                    "docs/evidence/ui02",
                ]
            ),
            "environment": {
                "platform": platform.platform(),
                "python": sys.version.split()[0],
                "studio_binary": str(STUDIO),
                "studio_binary_sha256": sha256_hex(STUDIO.read_bytes()) if STUDIO.exists() else None,
                "studio_binary_mtime_utc": datetime.datetime.fromtimestamp(
                    STUDIO.stat().st_mtime, datetime.timezone.utc
                ).isoformat()
                if STUDIO.exists()
                else None,
                "studio_listen_ip": suite.studio_ip if suite else None,
                "broker": "none (temporary HTTPS IdP embedded in scripts/test_oidc.py)",
            },
            "idp": idp_summary,
            "studio_events": events_summary,
            "checks": rec.checks,
            "cleanup": cleanup,
            "not_verified": [
                "Real enterprise IdP: actual signing key/algorithm policy, certificate chain/HSM, JWKS rotation, opaque or encrypted ID tokens, pairwise subjects, multi-tenant issuer rules, IdP-initiated logout and revocation.",
                "8-hour Studio session TTL expiry was not waited out in the E2E (covered by Rust unit test studio::auth::tests::production_identity_session_expiry_and_logout_are_enforced); pending 5-minute expiry was not waited out (code review: 300s retain; single-use verified).",
                "No real Coordinator behind Studio: authenticated requests prove session acceptance by reaching the management proxy (503 management_not_configured); role permissions are covered by existing Rust control tests and studio-e2e.",
                "Multi-node check uses two Studio processes on one host behind a TCP pass-through relay (fixed backend = pinned/sticky, scripted/round-robin = non-sticky); no real external load balancer, source-IP affinity, multi-host network, TLS session resumption or shared session store was used.",
                "CA revocation (CRL/OCSP) and CA rotation while Studio is running are not exercised; caFile is read at startup and requires restart.",
            ],
            "covered_by_existing_tests": {
                "rust_unit": "crates/flowra/src/studio/auth.rs: production_identity_session_expiry_and_logout_are_enforced; rejects_ambiguous_enterprise_subjects_and_plaintext; oidc_ca_file_is_validated_and_loaded_at_startup",
                "browser": "studio-e2e/workflow.mjs (password login, roles, logout hidden); not re-run by this script",
            },
        }
        if args.evidence_dir is not None:
            try:
                evidence_dir = args.evidence_dir if args.evidence_dir.is_absolute() else ROOT / args.evidence_dir
                evidence_dir.mkdir(parents=True, exist_ok=True)
                (evidence_dir / "oidc-e2e.json").write_text(
                    json.dumps(evidence, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
                )
                rec.log(f"evidence written: {evidence_dir / 'oidc-e2e.json'} and oidc-e2e.txt")
                (evidence_dir / "oidc-e2e.txt").write_text("\n".join(rec.lines) + "\n", encoding="utf-8")
            except Exception as exc:  # noqa: BLE001
                rec.log(f"could not write evidence: {exc}")
    ok = not rec.failed() and unexpected is None and bool(cleanup.get("all_ports_released")) and bool(cleanup.get("temp_removed"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
