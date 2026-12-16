"""Loopback-only HTTP transport.  The engine never accepts a vendor URL."""
from __future__ import annotations

from dataclasses import dataclass
import http.client
import ipaddress
import json
import time
from urllib.parse import urlsplit, urlencode
from typing import Callable


def retry_after_seconds(value: str | None) -> float:
    from datetime import datetime, timezone
    from email.utils import parsedate_to_datetime
    from math import isfinite
    if not value:
        return 0.0
    try:
        delay = float(value)
    except ValueError:
        try:
            stamp = parsedate_to_datetime(value)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            delay = (stamp - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return 0.0
    return max(0.0, delay) if isfinite(delay) else 0.0


class UnsafeDestination(ValueError):
    pass


def validate_loopback(base_url: str):
    parsed = urlsplit(base_url)
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise UnsafeDestination("destination must be plain HTTP loopback with no credentials/query")
    if parsed.path not in {"", "/"}:
        raise UnsafeDestination("destination must not include a path")
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError as exc:
        raise UnsafeDestination("destination hostname must be a literal loopback IP") from exc
    if not address.is_loopback:
        raise UnsafeDestination("non-loopback HTTP destinations are rejected")
    return parsed


@dataclass
class HTTPResult:
    status: int
    body: object
    elapsed_ms: float
    headers: dict[str, str] | None = None


class LoopbackHTTP:
    def __init__(self, base_url: str, timeout: float = 2.0,
                 transport: Callable[..., HTTPResult] | None = None):
        self.base = validate_loopback(base_url)
        self.timeout = timeout
        self.transport = transport
        self.post_count = 0

    def request(self, method: str, route: str, *, query: dict[str, str] | None = None,
                body: dict[str, object] | None = None, timeout: float | None = None) -> HTTPResult:
        if not route.startswith("/") or "//" in route:
            raise UnsafeDestination("route is not a single path")
        target = route + (("?" + urlencode(query)) if query else "")
        if self.transport is not None:
            if method == "POST":
                self.post_count += 1
            return self.transport(method, route, query=query, body=body,
                                  timeout=self.timeout if timeout is None else min(self.timeout, timeout))
        raw = json.dumps(body, separators=(",", ":")).encode() if body is not None else None
        headers = {"Accept": "application/json", "Connection": "close"}
        if raw is not None:
            headers["Content-Type"] = "application/json"
        started = time.perf_counter_ns()
        conn = http.client.HTTPConnection(self.base.hostname, self.base.port or 80, timeout=self.timeout if timeout is None else min(self.timeout, timeout))
        try:
            conn.request(method, target, body=raw, headers=headers)
            if method == "POST":
                self.post_count += 1
            response = conn.getresponse()
            payload = response.read()
            try:
                decoded = json.loads(payload.decode() or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError):
                decoded = {}
            return HTTPResult(response.status, decoded, (time.perf_counter_ns() - started) / 1_000_000,
                              {k.lower(): v for k, v in response.getheaders()})
        finally:
            conn.close()
