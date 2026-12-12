"""Controlled, shadow-only integration against one private loopback service."""
import fcntl
from http.client import HTTPConnection, RemoteDisconnected
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
from socketserver import TCPServer
import sqlite3
import struct
import sys
import tempfile
from threading import Thread
from time import time
from urllib.parse import parse_qs, urlencode, urlsplit

from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore
from foundry_lost_receipt_demo.tool import WriteTool


def require(condition, label):
    if not condition:
        raise RuntimeError(label)
    print("PASS:", label, flush=True)


def test_network_boundary():
    """Refuse to run outside a network namespace with only loopback."""
    interfaces = {row.split(":", 1)[0].strip()
                  for row in Path("/proc/net/dev").read_text().splitlines()[2:]}
    require(interfaces == {"lo"}, "only loopback exists")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        current = fcntl.ioctl(sock, 0x8913, struct.pack("16sh", b"lo", 0))
        flags = struct.unpack_from("h", current, 16)[0]
        fcntl.ioctl(sock, 0x8914, struct.pack("16sh", b"lo", flags | 1))
    attempts = []

    def audit(event, args):
        if event in ("socket.connect", "socket.getaddrinfo", "socket.gethostbyname",
                     "socket.gethostbyaddr", "socket.getnameinfo"):
            attempts.append((event, args[1] if event == "socket.connect" else args[0]))

    sys.addaudithook(audit)
    for family, target in ((socket.AF_INET, ("192.0.2.1", 443)),
                           (socket.AF_INET6, ("2001:db8::1", 443, 0, 0))):
        with socket.socket(family) as probe:
            probe.settimeout(1)
            try:
                probe.connect(target)
            except OSError as error:
                import errno
                require(error.errno == errno.ENETUNREACH,
                        "kernel denied IPv%d external route" % (4 if family == socket.AF_INET else 6))
            else:
                raise RuntimeError("external connection unexpectedly succeeded")
    require({value[0] for event, value in attempts if event == "socket.connect"}
            == {"192.0.2.1", "2001:db8::1"}, "audit recorded both rejected connect attempts")
    socket.getaddrinfo("127.0.0.1", 80, flags=socket.AI_NUMERICHOST)
    require(any(event == "socket.getaddrinfo" for event, _ in attempts),
            "audit recorded numeric resolver control")
    attempts.clear()
    return attempts


def run(directory, attempts):
    payload = "payload-" + secrets.token_hex(16)
    write_key = "write-" + secrets.token_hex(16)
    read_key = "read-" + secrets.token_hex(16)
    receipt_secret = "response-" + secrets.token_hex(16)
    denied = []
    service_db = directory / "destination.sqlite"
    with sqlite3.connect(service_db) as db:
        db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, action TEXT, attempt TEXT, payload TEXT)")

    class Destination(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def response(self, code, value):
            data = json.dumps(value).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            if self.headers.get("Authorization") != "Bearer " + write_key:
                denied.append(1)
                return self.response(403, None)
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if data["mode"] == "unconfirmed":
                self.close_connection = True
                return
            with sqlite3.connect(service_db) as db:
                saved = db.execute("INSERT INTO orders(action, attempt, payload) VALUES (?, ?, ?)",
                                   (data["action"], data["attempt"], data["payload"])).lastrowid
            if data["mode"] == "receipt_lost":
                self.close_connection = True
                return
            self.response(201, {"id": saved, "private_receipt": receipt_secret})

        def do_GET(self):
            if self.headers.get("Authorization") != "Bearer " + read_key:
                return self.response(403, None)
            action = parse_qs(urlsplit(self.path).query)["action"][0]
            uri = service_db.as_uri() + "?mode=ro"
            with sqlite3.connect(uri, uri=True) as db:
                rows = db.execute("SELECT id, action, attempt FROM orders WHERE action = ?",
                                  (action,)).fetchall()
            self.response(200, rows)

    class LoopbackServer(HTTPServer):
        def server_bind(self):
            # HTTPServer otherwise tries a hostname lookup at startup.
            TCPServer.server_bind(self)
            self.server_name, self.server_port = self.server_address

    server = LoopbackServer(("127.0.0.1", 0), Destination)
    thread = Thread(target=server.serve_forever)
    thread.start()

    def request(method, path, key, data=None):
        connection = HTTPConnection("127.0.0.1", server.server_port, timeout=2)
        try:
            connection.request(method, path, body=None if data is None else json.dumps(data),
                               headers={"Authorization": "Bearer " + key})
            with connection.getresponse() as response:
                return response.status, json.loads(response.read())
        finally:
            connection.close()

    def readback_for(action):
        def readback(prior):
            status, rows = request("GET", "/orders?" + urlencode({"action": action}), read_key)
            if status != 200:
                raise RuntimeError("destination read denied or unavailable")
            for record, saved_action, saved_attempt in rows:
                if saved_action == action and saved_attempt in prior:
                    yield dict(action_id=action, attempt_id=saved_attempt,
                               evidence_id=f"internal-order-{record}", source="destination",
                               signal="landed", delivery_id=str(record), reliable=True,
                               observed_as_of=time())
        return readback

    evidence_path = directory / "evidence.sqlite"
    known_results, known_errors, writes = [], [], []

    def write(*, action, attempt, mode):
        writes.append((action, attempt))
        try:
            status, result = request("POST", "/orders", write_key,
                                     dict(action=action, attempt=attempt, payload=payload, mode=mode))
        except RemoteDisconnected:
            error = TimeoutError("receipt unavailable: " + receipt_secret)
            known_errors.append(error)
            raise error
        if status != 201:
            raise RuntimeError("destination rejected write")
        known_results.append(result)
        return result

    try:
        status, _ = request("POST", "/orders", read_key, {})
        require(status == 403 and len(denied) == 1, "destination denies writes using readback credential")
        scenarios = (("normal", "LANDED", 1), ("receipt_lost", "LANDED", 2),
                     ("unconfirmed", "UNKNOWN", 2))
        for mode, verdict, expected_rows in scenarios:
            with SQLiteEvidenceStore(evidence_path) as store:
                tool = WriteTool(store, write, readback=readback_for(mode), guard=False)
                try:
                    result = tool.invoke(mode, "attempt-1", action=mode, attempt="attempt-1",
                                         mode=mode)
                except TimeoutError as error:
                    require(mode != "normal" and error is known_errors[-1],
                            f"{mode}: agent receives the original exception")
                else:
                    require(mode == "normal" and result is known_results[-1],
                            "normal: agent receives the original result")
                previous = len(attempts)
                require(tool.check(mode, refresh=False).state == "UNKNOWN",
                        f"{mode}: UNKNOWN before independent proof")
                require(len(attempts) == previous, f"{mode}: stored-only check makes no network call")
            # Reopen from disk and make the readback independently of the original call.
            with SQLiteEvidenceStore(evidence_path) as reopened:
                verifier = WriteTool(reopened, write, readback=readback_for(mode), guard=False)
                require(verifier.check(mode).state == verdict, f"{mode}: {verdict} after readback")
            with sqlite3.connect(service_db) as db:
                require(db.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == expected_rows,
                        f"{mode}: destination commit count {expected_rows}")
        require(writes == [(mode, "attempt-1") for mode, _, _ in scenarios],
                "one invocation per agent write; no Foundry retry or extra write")
        with sqlite3.connect(evidence_path) as db:
            require(db.execute("SELECT COUNT(*) FROM invocations").fetchone()[0] == 3
                    and db.execute("SELECT COUNT(*) FROM evidence").fetchone()[0] == 2,
                    "evidence store contains three attempts and two matching proofs")
            require(not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'guarded_intents'").fetchone(),
                    "guard never activated")
        for marker in (payload, write_key, read_key, receipt_secret):
            require(all(marker.encode() not in file.read_bytes()
                        for file in directory.glob("evidence.sqlite*")),
                    "seeded private value absent from evidence DB and sidecars")
        require(bool(attempts) and all(
            (event == "socket.connect" and address == ("127.0.0.1", server.server_port))
            or (event == "socket.getaddrinfo" and address == "127.0.0.1")
            for event, address in attempts), "recorded network calls limited to the test destination")
        print(f"Observed {len(attempts)} Python connect/resolver events on numeric loopback.")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


if __name__ == "__main__":
    os.umask(0o077)
    network_attempts = test_network_boundary()
    with tempfile.TemporaryDirectory(prefix="foundry-shadow-") as directory:
        run(Path(directory), network_attempts)
