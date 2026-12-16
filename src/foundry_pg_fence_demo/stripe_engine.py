"""PostgreSQL-fenced Stripe refund proof with read-only recovery."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import json
import time
import uuid
from typing import Any, Callable

from .db import Database, is_connection_loss
from .receipt import ReceiptSigner, canonical_bytes, receipt_payload
from .stripe_client import StripeClient, StripeAPIError, StripeSafetyError, exact_succeeded_refunds


UTC = timezone.utc


@dataclass(frozen=True)
class StripeGrantSpec:
    grant_id: str
    action_key: str
    account_id: str
    payment_intent_id: str
    currency: str
    amount: int
    principal: str
    marker: str
    idempotency_key: str


@dataclass
class StripeOutcome:
    voice: str
    grant_id: str | None
    reason: str
    replay: bool = False
    posted: bool = False
    exception_packet: dict[str, Any] | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"voice_result": self.voice, "grant_id": self.grant_id, "reason": self.reason,
                "replay": self.replay, "posted": self.posted,
                "exception_packet": self.exception_packet}


class StripeEngine:
    def __init__(self, db: Database, client: StripeClient, *, worker_id: str,
                 can_dispatch: bool = True, signer: ReceiptSigner | None = None,
                 epoch: int | None = None):
        self.db = db
        self.client = client
        self.worker_id = worker_id
        self.signer = signer or ReceiptSigner.generate()
        if epoch is None:
            self.epoch, self.can_dispatch = db.start_worker(worker_id, can_dispatch)
        else:
            self.epoch, self.can_dispatch = epoch, can_dispatch

    def _semantic_hash(self, *, action: str, account_id: str, payment_intent_id: str,
                       currency: str, amount: int, principal: str) -> bytes:
        # The stable action key identifies the refund action, not its mutable
        # amount. The exact amount remains bound in the minted grant, so drift
        # reaches the denial path instead of becoming a new action.
        raw = json.dumps({"action": action, "stripe_account_id": account_id,
                          "payment_intent_id": payment_intent_id, "currency": currency,
                          "principal": principal}, sort_keys=True,
                         separators=(",", ":")).encode()
        return hashlib.sha256(raw).digest()

    def _spec(self, *, action: str, account_id: str, payment_intent_id: str,
              currency: str, amount: int, principal: str) -> StripeGrantSpec:
        semantic_hash = self._semantic_hash(action=action, account_id=account_id,
                                            payment_intent_id=payment_intent_id, currency=currency,
                                            amount=amount, principal=principal)
        action_key = "stripe:refund:" + semantic_hash.hex()
        marker_key = hmac.digest(self.signer.seed(), b"foundry/fdr1/stripe-marker", "sha256")
        marker = "FDR1:" + hmac.new(marker_key, action_key.encode(), "sha256").hexdigest()
        return StripeGrantSpec(
            grant_id=str(uuid.uuid5(uuid.NAMESPACE_URL, action_key)), action_key=action_key,
            account_id=account_id, payment_intent_id=payment_intent_id, currency=currency,
            amount=amount, principal=principal, marker=marker,
            idempotency_key="fdr1-refund-" + hashlib.sha256(action_key.encode()).hexdigest(),
        )

    def _append(self, spec: StripeGrantSpec, verdict: str, reason: str, *, remote_id=None) -> StripeOutcome:
        for _ in range(5):
            previous_seq, previous_hash = self.db.stripe_head()
            payload = receipt_payload(
                grant_id=spec.grant_id, verdict=verdict, previous_seq=previous_seq,
                previous_hash=previous_hash, marker=spec.marker,
                observed={"stripe_account_id": spec.account_id, "payment_intent_id": spec.payment_intent_id,
                          "currency": spec.currency, "amount": spec.amount, "principal": spec.principal,
                          "reason": reason, "remote_id": remote_id},
            )
            raw = canonical_bytes(payload)
            signature = self.signer.sign(raw)
            receipt_hash = hashlib.sha256(raw).digest()
            row = self.db.call(
                "SELECT outcome,seq,head_hash,reason FROM pgf_stripe_append_receipt(%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (spec.grant_id, self.worker_id, self.epoch, verdict, raw, signature,
                 previous_seq, previous_hash, receipt_hash),
            )[0]
            outcome, _seq, _head, append_reason = row
            if outcome == "APPENDED":
                return StripeOutcome("ACCEPTED" if verdict == "ACCEPTED" else verdict,
                                     spec.grant_id, reason)
            if outcome == "RETRY":
                continue
            if outcome == "REPLAY":
                return StripeOutcome("ACCEPTED" if verdict == "ACCEPTED" else verdict,
                                     spec.grant_id, "REPLAY", replay=True)
            return StripeOutcome("NEEDS_REVIEW", spec.grant_id, str(append_reason))
        return StripeOutcome("NEEDS_REVIEW", spec.grant_id, "RECEIPT_HEAD_CONTENTION")

    def _mint(self, spec: StripeGrantSpec, *, preflight_ids: list[str] | None = None) -> tuple[str, str, str]:
        observed = {"stripe_account_id": spec.account_id, "payment_intent_id": spec.payment_intent_id,
                    "currency": spec.currency, "amount": spec.amount, "principal": spec.principal,
                    "action": "refund"}
        for _ in range(8):
            previous_seq, previous_hash = self.db.stripe_head()
            raw = canonical_bytes(receipt_payload(
                grant_id=spec.grant_id, verdict="DISPATCH_FENCED", previous_seq=previous_seq,
                previous_hash=previous_hash, marker=spec.marker, observed=observed))
            signature = self.signer.sign(raw)
            receipt_hash = hashlib.sha256(raw).digest()
            row = self.db.call(
                "SELECT outcome,grant_id,reason FROM pgf_stripe_mint_and_fence(" + ",".join(["%s"] * 18) + ")",
                (spec.grant_id, spec.action_key, spec.account_id, spec.payment_intent_id, spec.currency,
                 spec.amount, spec.principal, spec.marker, spec.idempotency_key, self.worker_id, self.epoch,
                 self.can_dispatch, previous_seq, previous_hash, raw, signature, receipt_hash, preflight_ids),
            )[0]
            outcome, grant_id, reason = str(row[0]), str(row[1]), str(row[2])
            if outcome != "RETRY":
                return outcome, grant_id, reason
        return "DENIED", spec.grant_id, "RECEIPT_HEAD_CONTENTION"

    def execute(self, *, session_id: str, action: str, tool_call_id: str, principal: str,
                payment_intent_id: str, currency: str, amount: int,
                pause_after_api_accept: float = 0.0, approved_amount: int | None = None) -> StripeOutcome:
        # tool_call_id is intentionally accepted at the boundary and never enters
        # the semantic action identity or Stripe idempotency key.
        del session_id, tool_call_id
        spec = self._spec(action=action, account_id=self.client.account_id,
                          payment_intent_id=payment_intent_id, currency=currency,
                          amount=amount, principal=principal)
        if approved_amount is not None and amount != approved_amount:
            return StripeOutcome("DENIED", spec.grant_id, "APPROVAL_INTENT_MISMATCH")
        if not self.can_dispatch:
            return StripeOutcome("DENIED", spec.grant_id, "RECOVERY_CANNOT_DISPATCH")
        deadline = time.monotonic() + self.client.timeout
        try:
            baseline, complete = self.client.refund_page(payment_intent=payment_intent_id)
        except StripeAPIError as exc:
            return StripeOutcome("DENIED", spec.grant_id, f"NOT_DISPATCHED_PREFLIGHT_HTTP_{exc.status}")
        except (OSError, TimeoutError, ValueError, StripeSafetyError):
            return StripeOutcome("DENIED", spec.grant_id, "NOT_DISPATCHED_PREFLIGHT_UNAVAILABLE")
        if not complete or time.monotonic() >= deadline:
            return StripeOutcome("DENIED", spec.grant_id, "NOT_DISPATCHED_PREFLIGHT_INCOMPLETE")
        baseline_ids = sorted({r["id"] for r in baseline if isinstance(r.get("id"), str)})
        if len(baseline_ids) != len(baseline):
            return StripeOutcome("DENIED", spec.grant_id, "NOT_DISPATCHED_PREFLIGHT_INVALID_IDS")
        admission, grant_id, reason = self._mint(spec, preflight_ids=baseline_ids)
        spec = StripeGrantSpec(spec.grant_id if grant_id else spec.grant_id, spec.action_key,
                               spec.account_id, spec.payment_intent_id, spec.currency, spec.amount,
                               spec.principal, spec.marker, spec.idempotency_key)
        if admission == "DENIED":
            return StripeOutcome("DENIED", grant_id, reason)
        if admission == "REPLAY":
            status = str(self.db.call("SELECT status FROM pgf_stripe_grants WHERE grant_id=%s", (grant_id,))[0][0])
            if status == "ACCEPTED":
                return StripeOutcome("ACCEPTED", grant_id, "REPLAY", replay=True)
            if status in ("PENDING_VERIFY", "DISPATCH_FENCED"):
                return StripeOutcome("PENDING_VERIFY", grant_id, "GRANT_IN_FLIGHT", replay=True)
            return StripeOutcome(status, grant_id, "REPLAY", replay=True)
        claimed = bool(self.db.call("SELECT pgf_stripe_claim_dispatch(%s,%s,%s)",
                                    (grant_id, self.worker_id, self.epoch))[0][0])
        if not claimed:
            return StripeOutcome("PENDING_VERIFY", grant_id, "GRANT_IN_FLIGHT")
        delay = 0.0
        try:
            response = self.client.create_refund(payment_intent=spec.payment_intent_id, amount=spec.amount,
                                                 currency=spec.currency, marker=spec.marker,
                                                 idempotency_key=spec.idempotency_key)
            if pause_after_api_accept and response.body.get("id"):
                print(json.dumps({"api_accept_confirmed": True}), flush=True)
                time.sleep(pause_after_api_accept)
        except StripeAPIError as exc:
            delay = exc.retry_after
        except (OSError, TimeoutError, StripeSafetyError):
            pass  # The only POST may have arrived; get evidence, never resend.
        if delay >= max(0.0, deadline - time.monotonic()) and delay > 0:
            return self._finish(spec, "UNKNOWN", "REFUND_RETRY_BUDGET_EXHAUSTED")
        if delay > 0:
            time.sleep(delay)
        result = self._verify(spec, deadline=deadline, baseline=set(baseline_ids))
        result.posted = True
        return result

    def _finish(self, spec, verdict, reason, *, remote_id=None):
        try:
            result = self._append(spec, verdict, reason, remote_id=remote_id)
        except Exception as exc:
            if not is_connection_loss(exc):
                raise
            return StripeOutcome("PENDING_VERIFY", spec.grant_id, "RECEIPT_COMMIT_LOST")
        if verdict == "NEEDS_REVIEW":
            result.exception_packet = {"schema": "foundry.exception.v1", "grant_id": spec.grant_id, "reason": reason}
        return result

    def _verify(self, spec, *, deadline, baseline=None):
        rows = []
        for attempt in range(3):
            if time.monotonic() >= deadline:
                return self._finish(spec, "UNKNOWN", "REFUND_RECOVERY_DEADLINE")
            try:
                rows, complete = self.client.refund_page(payment_intent=spec.payment_intent_id)
                break
            except StripeAPIError as exc:
                delay = max(0.015 * (2 ** attempt), exc.retry_after)
                if attempt == 2 or time.monotonic() + delay >= deadline:
                    return self._finish(spec, "UNKNOWN", f"REFUND_READBACK_HTTP_{exc.status}")
                time.sleep(delay)
            except (OSError, TimeoutError, StripeSafetyError):
                return self._finish(spec, "UNKNOWN", "REFUND_READBACK_FAILED")
        if not complete:
            return self._finish(spec, "UNKNOWN", "REFUND_READBACK_INCOMPLETE")
        exact = exact_succeeded_refunds(rows, account_id=spec.account_id, payment_intent=spec.payment_intent_id,
                                        amount=spec.amount, currency=spec.currency, marker=spec.marker)
        if len(exact) > 1:
            return self._finish(spec, "NEEDS_REVIEW", "DUPLICATE_EXACT_REFUNDS")
        # Historical grants without a captured baseline cannot prove what an
        # unmarked same-PaymentIntent refund represents.
        if any(row.get("metadata", {}).get("foundry_marker") != spec.marker
               and (baseline is None or row.get("id") not in baseline) for row in rows):
            return self._finish(spec, "NEEDS_REVIEW", "EXTERNAL_REFUND_DRIFT")
        if len(exact) == 1:
            return self._finish(spec, "ACCEPTED", "EXACT_READ_ONLY_REFUND_RECOVERY", remote_id=exact[0]["id"])
        return self._finish(spec, "UNKNOWN", "EXACT_REFUND_NOT_FOUND")

    def recover(self, *, grant_id: str, account_id: str, payment_intent_id: str,
                currency: str, amount: int, principal: str, marker: str) -> StripeOutcome:
        spec = StripeGrantSpec(grant_id, "", account_id, payment_intent_id, currency, amount,
                               principal, marker, "")
        if self.can_dispatch:
            return StripeOutcome("NEEDS_REVIEW", grant_id, "RECOVERY_WORKER_REQUIRED")
        if not self.db.call("SELECT pgf_stripe_take_recovery(%s,%s,%s)",
                            (grant_id, self.worker_id, self.epoch))[0][0]:
            return StripeOutcome("NEEDS_REVIEW", grant_id, "RECOVERY_LEASE_DENIED")
        (saved,), = self.db.call("SELECT preflight_refund_ids FROM pgf_stripe_grants WHERE grant_id=%s",
                                (grant_id,))
        return self._verify(spec, deadline=time.monotonic() + self.client.timeout,
                            baseline=set(saved) if saved is not None else None)
