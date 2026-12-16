"""Synthetic loopback appointment receiver used by the demo and drills."""
from __future__ import annotations

from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from urllib.parse import parse_qs, urlsplit


@dataclass
class SyntheticReceiverState:
    mode: str = "normal"
    posts: list[dict[str, str]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)
    revision: int = 1

    def post(self, row: dict[str, str]) -> None:
        with self.lock:
            self.posts.append(row)
            self.revision += 1

    def read(self, marker: str) -> list[dict[str, str]]:
        with self.lock:
            return [dict(row) for row in self.posts if row["marker"] == marker]

    def mutate(self, marker: str, action: str) -> None:
        with self.lock:
            if action == "edit":
                for row in self.posts:
                    if row["marker"] == marker:
                        row["marker"] = "edited-synthetic-marker"
            elif action == "delete":
                self.posts[:] = [row for row in self.posts if row["marker"] != marker]
            self.revision += 1


class _Handler(BaseHTTPRequestHandler):
    server_version = "FoundrySynthetic/1"

    def log_message(self, *_args):
        return

    @property
    def state(self) -> SyntheticReceiverState:
        return self.server.state  # type: ignore[attr-defined]

    def send_json(self, status: int, payload: object) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        parsed = urlsplit(self.path)
        query = parse_qs(parsed.query)
        if parsed.path == "/snapshot":
            with self.state.lock:
                revision = self.state.revision
            self.send_json(200, {"revision": revision, "observed_at": time.time()})
            return
        if parsed.path == "/appointments":
            if self.state.mode == "slow":
                time.sleep(2.4)
            if self.state.mode == "rate_limited":
                self.send_json(429, {"error": "synthetic_rate_limit"})
                return
            marker = query.get("marker", [""])[0]
            rows = self.state.read(marker)
            if self.state.mode == "mismatch" and rows:
                rows[0]["marker"] = "wrong-marker"
            self.send_json(200, {"rows": rows, "has_more": False})
            return
        self.send_json(404, {"error": "not_found"})

    def do_POST(self):
        if self.path != "/appointments":
            self.send_json(404, {"error": "not_found"})
            return
        length = int(self.headers.get("Content-Length", "0"))
        try:
            body = json.loads(self.rfile.read(length).decode() or "{}")
        except (ValueError, UnicodeDecodeError):
            self.send_json(400, {"error": "bad_json"})
            return
        marker = str(body.get("marker", ""))
        grant_id = str(body.get("grant_id", ""))
        self.state.post({"marker": marker, "grant_id": grant_id})
        if self.state.mode == "hold_post":
            time.sleep(2.4)
        self.send_json(202, {"accepted": True, "server_receipt": "synthetic-only"})


class _LocalServer(ThreadingHTTPServer):
    request_queue_size = 256


class SyntheticServer:
    def __init__(self, mode: str = "normal"):
        self.state = SyntheticReceiverState(mode=mode)
        self.server = _LocalServer(("127.0.0.1", 0), _Handler)
        self.server.state = self.state  # type: ignore[attr-defined]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_port}"

    def __enter__(self) -> "SyntheticServer":
        self.thread.start()
        return self

    def __exit__(self, *_args) -> None:
        self.server.shutdown()
        self.thread.join(timeout=3)
        self.server.server_close()
