"""Fail-closed Stripe TEST-mode transport and exact-object checks."""
from __future__ import annotations

from dataclasses import dataclass
import http.client
import json
from urllib.parse import urlencode, urlsplit
from typing import Callable

from .http import retry_after_seconds


STRIPE_API_URL = "https://api.stripe.com"


class StripeSafetyError(RuntimeError):
    pass


class StripeAPIError(RuntimeError):
    def __init__(self, status: int, code: str, *, retry_after: str | None = None):
        super().__init__(f"stripe HTTP {status}: {code}")
        self.status = status
        self.code = code
        self.retry_after = retry_after_seconds(retry_after)


@dataclass(frozen=True)
class StripeResponse:
    status: int
    body: dict
    replayed: bool = False
    headers: dict[str, str] | None = None


def require_test_key(api_key: str) -> None:
    if not (api_key.startswith("sk_test_") or api_key.startswith("rk_test_")):
        raise StripeSafetyError("Stripe TEST key required (sk_test_ or rk_test_)")


def require_account(account_id: str) -> None:
    if not account_id.startswith("acct_") or len(account_id) <= 5:
        raise StripeSafetyError("configured Stripe account identity is required")


class StripeClient:
    def __init__(self, api_key: str, account_id: str, *, base_url: str = STRIPE_API_URL,
                 fixture: bool = False, timeout: float = 2.0,
                 transport: Callable[..., StripeResponse] | None = None):
        require_test_key(api_key)
        require_account(account_id)
        parsed = urlsplit(base_url)
        if fixture:
            if parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or parsed.path not in ("", "/"):
                raise StripeSafetyError("fixture must be a plain loopback HTTP endpoint")
        elif base_url != STRIPE_API_URL:
            raise StripeSafetyError("real Stripe endpoint is fixed to https://api.stripe.com")
        self.api_key = api_key
        self.account_id = account_id
        self.base_url = base_url.rstrip("/")
        self.fixture = fixture
        self.timeout = timeout
        self.transport = transport
        self.post_count = 0

    def _request(self, method: str, route: str, *, body: dict | None = None,
                 idempotency_key: str | None = None) -> StripeResponse:
        if not route.startswith("/v1/") or "//" in route:
            raise StripeSafetyError("Stripe route is outside the fixed API surface")
        if self.transport is not None:
            if not self.fixture:
                raise StripeSafetyError("injected transport is available only in fixture mode")
            if method == "POST":
                self.post_count += 1
            return self.transport(method, route, body=body, idempotency_key=idempotency_key,
                                  timeout=self.timeout)
        parsed = urlsplit(self.base_url)
        connection = (http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=self.timeout)
                      if parsed.scheme == "http" else
                      http.client.HTTPSConnection(parsed.hostname, parsed.port or 443, timeout=self.timeout))
        raw = json.dumps(body, separators=(",", ":")).encode() if body is not None else None
        headers = {"Authorization": f"Bearer {self.api_key}", "Stripe-Account": self.account_id,
                   "Accept": "application/json", "Connection": "close"}
        if raw is not None:
            headers["Content-Type"] = "application/json"
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        try:
            connection.request(method, route, body=raw, headers=headers)
            if method == "POST":
                self.post_count += 1
            response = connection.getresponse()
            payload = response.read()
            if 300 <= response.status < 400 or response.getheader("Location"):
                raise StripeSafetyError("Stripe redirects are rejected")
            try:
                decoded = json.loads(payload.decode() or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise StripeSafetyError("Stripe returned non-JSON data") from exc
            if not isinstance(decoded, dict):
                raise StripeSafetyError("Stripe returned an invalid object")
            if response.status >= 400:
                error = decoded.get("error", {}) if isinstance(decoded.get("error"), dict) else {}
                raise StripeAPIError(response.status, str(error.get("code", "request_failed")),
                                     retry_after=response.getheader("Retry-After"))
            return StripeResponse(response.status, decoded, response.getheader("Idempotent-Replayed") == "true",
                                  {k.lower(): v for k, v in response.getheaders()})
        finally:
            connection.close()

    def _check_test_object(self, obj: dict) -> None:
        if obj.get("livemode") is not False:
            raise StripeSafetyError("Stripe object was not explicitly livemode=false")
        if obj.get("account") not in (None, self.account_id):
            raise StripeSafetyError("Stripe object account mismatch")

    def verify_account(self) -> dict:
        response = self._request("GET", "/v1/account")
        if response.body.get("id") != self.account_id or response.body.get("livemode") is not False:
            raise StripeSafetyError("configured Stripe account identity/livemode was not verified")
        return response.body

    def create_captured_payment_intent(self, *, amount: int, currency: str, marker: str) -> dict:
        self.verify_account()
        response = self._request("POST", "/v1/payment_intents", body={
            "amount": amount, "currency": currency, "confirm": True,
            "capture_method": "automatic", "metadata": {"foundry_marker": marker},
        }, idempotency_key="fdr1-intent-" + marker[5:])
        self._check_test_object(response.body)
        if (response.body.get("status") != "succeeded" or response.body.get("captured") is not True
                or response.body.get("amount") != amount or response.body.get("currency") != currency
                or response.body.get("metadata", {}).get("foundry_marker") != marker):
            raise StripeSafetyError("captured synthetic PaymentIntent did not match exactly")
        return response.body

    def create_refund(self, *, payment_intent: str, amount: int, currency: str,
                      marker: str, idempotency_key: str) -> StripeResponse:
        self.verify_account()
        response = self._request("POST", "/v1/refunds", body={
            "payment_intent": payment_intent, "amount": amount, "currency": currency,
            "metadata": {"foundry_marker": marker},
        }, idempotency_key=idempotency_key)
        self._check_test_object(response.body)
        return response

    def refund_page(self, *, payment_intent: str) -> tuple[list[dict], bool]:
        self.verify_account()
        route = "/v1/refunds?" + urlencode({"payment_intent": payment_intent, "limit": "100"})
        response = self._request("GET", route)
        self._check_test_object(response.body)
        data = response.body.get("data")
        if not isinstance(data, list):
            raise StripeSafetyError("Stripe refund list was not bounded data")
        for row in data:
            if not isinstance(row, dict):
                raise StripeSafetyError("Stripe refund list contained a non-object")
            self._check_test_object(row)
        return data, response.body.get("has_more") is False

    def list_refunds(self, *, payment_intent: str) -> list[dict]:
        rows, _ = self.refund_page(payment_intent=payment_intent)
        return rows


def exact_succeeded_refunds(rows: list[dict], *, account_id: str, payment_intent: str,
                            amount: int, currency: str, marker: str) -> list[dict]:
    exact = []
    for row in rows:
        if (row.get("account") not in (None, account_id) or row.get("payment_intent") != payment_intent
                or row.get("amount") != amount or row.get("currency") != currency
                or row.get("metadata", {}).get("foundry_marker") != marker):
            continue
        if row.get("livemode") is not False:
            continue
        if row.get("status") == "succeeded":
            exact.append(row)
    return exact
