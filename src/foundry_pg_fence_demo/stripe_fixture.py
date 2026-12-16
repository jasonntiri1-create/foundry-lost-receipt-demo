"""Small stateful Stripe-shaped TEST fixture used when no Stripe test key exists.

This is intentionally not stripe-mock: it models only the account, captured
PaymentIntent, refund idempotency, and filtered refund-list behavior exercised
by the proof. It never leaves loopback and never contains production records.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import threading
import time
from urllib.parse import parse_qs, urlsplit


ACCOUNT_ID = "acct_TestFixture"


@dataclass
class SyntheticStripeState:
    account_id: str = ACCOUNT_ID
    payment_intents: dict[str, dict] = field(default_factory=dict)
    refunds: dict[str, dict] = field(default_factory=dict)
    idempotency: dict[str, tuple[str, str]] = field(default_factory=dict)
    refund_post_markers: list[str] = field(default_factory=list)
    refund_post_attempts: int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)


def _json_body(handler: BaseHTTPRequestHandler) -> dict:
    length = int(handler.headers.get("Content-Length", "0"))
    try:
        value = json.loads(handler.rfile.read(length).decode() or "{}")
    except (ValueError, UnicodeDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


class _Handler(BaseHTTPRequestHandler):
    server_version = "FoundryStripeFixture/1"

    def log_message(self, *_args):
        return

    @property
    def state(self) -> SyntheticStripeState:
        return self.server.state  # type: ignore[attr-defined]

    def reply(self, status: int, payload: object, *, replayed: bool = False) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        if replayed:
            self.send_header("Idempotent-Replayed", "true")
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def authorized(self) -> bool:
        return (self.headers.get("Authorization", "").startswith("Bearer sk_test_")
                and self.headers.get("Stripe-Account") == self.state.account_id)

    def do_GET(self):
        parsed = urlsplit(self.path)
        if not self.authorized():
            self.reply(401, {"error": {"type": "authentication_error"}})
            return
        if parsed.path == "/v1/account":
            self.reply(200, {"id": self.state.account_id, "livemode": False, "object": "account"})
            return
        if parsed.path == "/v1/refunds":
            payment_intent = parse_qs(parsed.query).get("payment_intent", [""])[0]
            with self.state.lock:
                data = [dict(row) for row in self.state.refunds.values()
                        if row["payment_intent"] == payment_intent]
            self.reply(200, {"object": "list", "data": data, "has_more": False, "livemode": False})
            return
        self.reply(404, {"error": {"type": "invalid_request_error"}})

    def do_POST(self):
        parsed = urlsplit(self.path)
        if not self.authorized():
            self.reply(401, {"error": {"type": "authentication_error"}})
            return
        body = _json_body(self)
        marker = body.get("metadata", {}).get("foundry_marker") if isinstance(body.get("metadata"), dict) else None
        if parsed.path == "/v1/payment_intents":
            if not isinstance(marker, str) or not marker.startswith("FDR1:") or body.get("livemode") is True:
                self.reply(400, {"error": {"type": "invalid_request_error"}})
                return
            intent_id = "pi_synth" + hashlib.sha256((marker + str(time.time_ns())).encode()).hexdigest()[:24]
            row = {"id": intent_id, "object": "payment_intent", "account": self.state.account_id,
                   "amount": int(body.get("amount", 0)), "currency": str(body.get("currency", "")),
                   "metadata": {"foundry_marker": marker}, "status": "succeeded", "livemode": False,
                   "amount_received": int(body.get("amount", 0)), "captured": True}
            with self.state.lock:
                self.state.payment_intents[intent_id] = row
            self.reply(200, row)
            return
        if parsed.path != "/v1/refunds":
            self.reply(404, {"error": {"type": "invalid_request_error"}})
            return
        key = self.headers.get("Idempotency-Key", "")
        if not key:
            self.reply(400, {"error": {"type": "invalid_request_error", "code": "idempotency_key_required"}})
            return
        intent_id = str(body.get("payment_intent", ""))
        amount = int(body.get("amount", 0))
        currency = str(body.get("currency", ""))
        payload_hash = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        with self.state.lock:
            self.state.refund_post_attempts += 1
            self.state.refund_post_markers.append(str(marker))
            prior = self.state.idempotency.get(key)
            if prior is not None:
                if prior[0] != payload_hash:
                    self.reply(400, {"error": {"type": "idempotency_error", "code": "idempotency_key_reuse"}})
                    return
                self.reply(200, self.state.refunds[prior[1]], replayed=True)
                return
            intent = self.state.payment_intents.get(intent_id)
            if intent is None or amount <= 0 or currency != intent["currency"] or marker is None:
                self.reply(400, {"error": {"type": "invalid_request_error"}})
                return
            refund_id = "re_synth_" + hashlib.sha256((key + payload_hash).encode()).hexdigest()[:24]
            row = {"id": refund_id, "object": "refund", "account": self.state.account_id,
                   "payment_intent": intent_id, "amount": amount, "currency": currency,
                   "metadata": {"foundry_marker": marker}, "status": "succeeded", "livemode": False}
            self.state.idempotency[key] = (payload_hash, refund_id)
            self.state.refunds[refund_id] = row
        self.reply(200, row)


class _LocalServer(ThreadingHTTPServer):
    request_queue_size = 128


class SyntheticStripeServer:
    """Loopback fixture with Stripe-shaped routes and stateful idempotency."""

    def __init__(self):
        self.state = SyntheticStripeState()
        self.server = _LocalServer(("127.0.0.1", 0), _Handler)
        self.server.state = self.state  # type: ignore[attr-defined]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.server.server_port}"

    def __enter__(self) -> "SyntheticStripeServer":
        self.thread.start()
        return self

    def __exit__(self, *_args) -> None:
        self.server.shutdown()
        self.thread.join(timeout=3)
        self.server.server_close()
