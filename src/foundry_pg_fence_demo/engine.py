"""Admission, fenced dispatch, recovery, and receipt orchestration."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import time
import uuid
from typing import Any

from .db import Database, is_connection_loss
from .http import HTTPResult, LoopbackHTTP, retry_after_seconds
from .receipt import ReceiptSigner, canonical_bytes, receipt_payload


UTC = timezone.utc
TERMINAL = {"BOOKED", "PENDING_VERIFY", "UNKNOWN", "NEEDS_REVIEW", "DENIED"}


class PreflightError(RuntimeError):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass
class Timing:
    db_ms: float = 0.0
    crypto_ms: float = 0.0
    upstream_socket_ms: float = 0.0
    waits_ms: float = 0.0
    elapsed_ms: float = 0.0
    auxiliary_calls: int = 0


@dataclass
class Outcome:
    voice: str
    grant_id: str | None
    reason: str
    replay: bool = False
    posted: bool = False
    exception_packet: dict[str, Any] | None = None
    timing: Timing = field(default_factory=Timing)

    def as_dict(self) -> dict[str, Any]:
        return {"voice_result": self.voice, "grant_id": self.grant_id, "reason": self.reason,
                "replay": self.replay, "posted": self.posted,
                "exception_packet": self.exception_packet,
                "timing_ms": self.timing.__dict__}


def _unambiguous(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    zero = value.replace(fold=0)
    one = value.replace(fold=1)
    if zero.utcoffset() != one.utcoffset():
        raise PreflightError("AMBIGUOUS_LOCAL_TIME")
    return value


class Engine:
    def __init__(self, db: Database, base_url: str, *, worker_id: str, can_dispatch: bool = True,
                 timeout: float = 2.0, signer: ReceiptSigner | None = None,
                 transport=None):
        self.db = db
        self.http = LoopbackHTTP(base_url, timeout=timeout, transport=transport)
        self.worker_id = worker_id
        self.epoch, self.can_dispatch = db.start_worker(worker_id, can_dispatch)
        self.timeout = timeout
        self.signer = signer or ReceiptSigner.generate()
        self.last_post_error: str | None = None

    def _db(self, sql: str, params: tuple[Any, ...], timing: Timing) -> list[tuple[Any, ...]]:
        started = time.perf_counter_ns()
        rows = self.db.call(sql, params)
        timing.db_ms += (time.perf_counter_ns() - started) / 1_000_000
        return rows

    def _intent_hash(self, intent: dict[str, Any]) -> bytes:
        # tool_call_id is deliberately excluded: it is a retry/replay identity,
        # not a new intended appointment.
        raw = json.dumps(intent, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(raw).digest()

    def _marker(self, session_id: str, intent_hash: bytes) -> str:
        marker_key = hmac.digest(self.signer.seed(), b"foundry/fdr1/marker", "sha256")
        return "FDR1:" + hmac.new(marker_key, session_id.encode() + b":" + intent_hash, "sha256").hexdigest()

    def _snapshot(self, timing: Timing) -> tuple[int, datetime]:
        started = time.monotonic()
        request_at = datetime.now(UTC)
        try:
            result = self.http.request("GET", "/snapshot")
        except (OSError, TimeoutError) as exc:
            raise PreflightError("SNAPSHOT_UNAVAILABLE") from exc
        timing.upstream_socket_ms += result.elapsed_ms
        if result.status != 200 or not isinstance(result.body, dict):
            raise PreflightError(f"SNAPSHOT_HTTP_{result.status}")
        if time.monotonic() - started >= self.timeout:
            raise PreflightError("SNAPSHOT_TOO_SLOW")
        try:
            revision = int(result.body["revision"])
            observed = float(result.body["observed_at"])
            server = float(result.body.get("serverDateTime", observed))
        except (TypeError, ValueError, KeyError, OverflowError) as exc:
            raise PreflightError("SNAPSHOT_MALFORMED") from exc
        if not 0 <= server - observed <= self.timeout:
            raise PreflightError("SNAPSHOT_VENDOR_AGE_INVALID")
        # The receiver's clock is not compared to the host's UTC clock.
        return revision, request_at - timedelta(seconds=server - observed)

    @staticmethod
    def _exception_packet(grant_id: str | None, reason: str, **extra: Any) -> dict[str, Any]:
        return {"schema": "foundry.exception.v1", "grant_id": grant_id,
                "reason": reason, "safe": True, **extra}

    def execute(self, *, session_id: str, tool_call_id: str, clinic_id: int = 1,
                principal: str = "demo-principal", patient_key: str = "synthetic-patient",
                provider_id: int = 10, chair_id: int = 20,
                start_at: datetime | None = None, duration_minutes: int = 30,
                velocity_cap: int = 100, clinic_velocity_cap: int = 200, recover: bool = True,
                approved_intent_hash: bytes | None = None) -> Outcome:
        timing = Timing(); started = time.perf_counter_ns()
        try:
            start_at = _unambiguous(start_at or (datetime.now(UTC) + timedelta(days=1)))
        except PreflightError as exc:
            return Outcome("DENIED", None, exc.reason, timing=timing)
        end_at = start_at + timedelta(minutes=duration_minutes)
        deadline = datetime.now(UTC) + timedelta(seconds=self.timeout)
        intent = {"clinic_id": clinic_id, "principal": principal, "patient_key": patient_key,
                  "provider_id": provider_id, "chair_id": chair_id, "start_at": start_at.isoformat(),
                  "end_at": end_at.isoformat(), "duration_minutes": duration_minutes}
        intent_hash = self._intent_hash(intent)
        if approved_intent_hash is not None and not hmac.compare_digest(intent_hash, approved_intent_hash):
            timing.elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            approved = str(uuid.uuid5(uuid.NAMESPACE_URL, session_id + ":" + approved_intent_hash.hex()))
            return Outcome("DENIED", approved, "APPROVAL_INTENT_MISMATCH", timing=timing)
        marker = self._marker(session_id, intent_hash)
        # Stable for the immutable session+intent tuple.  A changing
        # tool_call_id therefore cannot create a second grant or POST.
        grant_id = str(uuid.uuid5(uuid.NAMESPACE_URL, session_id + ":" + intent_hash.hex()))
        try:
            snapshot_revision, snapshot_at = self._snapshot(timing)
        except PreflightError as exc:
            timing.elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            return Outcome("DENIED", None, "NOT_DISPATCHED_" + exc.reason, timing=timing)
        for _ in range(128):
            head_started = time.perf_counter_ns()
            seq, prev = self.db.head()
            timing.db_ms += (time.perf_counter_ns()-head_started)/1e6
            tc = time.perf_counter_ns()
            raw = canonical_bytes(receipt_payload(grant_id=grant_id, verdict="DISPATCH_FENCED", previous_seq=seq, previous_hash=prev, marker=marker, observed={"synthetic": True}))
            sig, digest = self.signer.sign(raw), hashlib.sha256(raw).digest()
            timing.crypto_ms += (time.perf_counter_ns()-tc)/1e6
            params = (grant_id, session_id, intent_hash, self.worker_id, self.epoch, self.can_dispatch,
                clinic_id, principal, patient_key, provider_id, chair_id, start_at, end_at, marker,
                snapshot_revision, snapshot_at, deadline, timedelta(seconds=self.timeout), velocity_cap, clinic_velocity_cap, seq, prev, raw, sig, digest)
            rows = self._db("SELECT outcome,grant_id,reason FROM pgf_admit_and_fence("+",".join(["%s"]*len(params))+")", params, timing)
            admission, existing_id, reason = str(rows[0][0]), str(rows[0][1]), str(rows[0][2])
            if admission != "RETRY": break
        if admission == "DENIED" or admission == "RETRY":
            timing.elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            return Outcome("DENIED", existing_id, reason, timing=timing)
        grant_id = existing_id
        if admission == "REPLAY":
            timing.elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            return Outcome(reason if reason in ("BOOKED", "NEEDS_REVIEW") else "PENDING_VERIFY", grant_id, "REPLAY", replay=True, timing=timing)
        dispatch_outcome, dispatch_marker, route = "DISPATCH", marker, "/appointments"
        posted = False
        post_retry_after = 0.0
        remaining = (deadline - datetime.now(UTC)).total_seconds() - 0.1
        if remaining <= 0:
            timing.elapsed_ms = (time.perf_counter_ns()-started)/1e6
            return Outcome("PENDING_VERIFY", grant_id, "FENCED_DEADLINE", timing=timing)
        if dispatch_outcome == "DISPATCH":
            # The function call committed before this external call.  Body is
            # synthetic and contains only the opaque FDR1 marker and grant id.
            ok = self._db("SELECT pgf_claim_dispatch(%s,%s,%s)",
                          (grant_id, self.worker_id, self.epoch), timing)[0][0]
            if not ok:
                return Outcome("PENDING_VERIFY", grant_id, "DISPATCH_LEASE_NO_LONGER_OWNED", timing=timing)
            http_started = time.perf_counter_ns()
            posted = True
            try:
                response = self.http.request("POST", str(route), body={
                    "grant_id": grant_id, "marker": str(dispatch_marker),
                    "scope": {"clinic_id": clinic_id, "provider_id": provider_id, "chair_id": chair_id,
                              "start_at": start_at.isoformat(), "end_at": end_at.isoformat()},
                }, timeout=remaining)
                timing.upstream_socket_ms += response.elapsed_ms
                post_retry_after = self._retry_after(response)
            except Exception as exc:
                timing.upstream_socket_ms += (time.perf_counter_ns()-http_started)/1e6
                self.last_post_error = type(exc).__name__
        if not recover:
            timing.elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            return Outcome("PENDING_VERIFY", grant_id, "POST_SENT_READBACK_DEFERRED", replay=admission == "REPLAY",
                           posted=posted, timing=timing)
        try:
            outcome = self.recover(grant_id=grant_id, marker=marker, timing=timing, deadline=deadline,
                                   initial_retry_after=post_retry_after, max_polls=3)
        except Exception as exc:
            if not is_connection_loss(exc):
                raise
            outcome = Outcome("PENDING_VERIFY", grant_id, "RECEIPT_COMMIT_LOST", timing=timing)
        outcome.replay = admission == "REPLAY"
        outcome.posted = posted
        outcome.timing.elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return outcome

    @staticmethod
    def _retry_after(result: HTTPResult) -> float:
        return retry_after_seconds((result.headers or {}).get("retry-after"))

    def _overlap(self, grant_id, rows, timing):
        if not rows:
            return False
        (clinic, provider, chair, start, end), = self._db(
            "SELECT clinic_id,provider_id,chair_id,start_at,end_at FROM pgf_grants WHERE grant_id=%s",
            (grant_id,), timing)
        for row in rows:
            scope = row["scope"]
            other_start = datetime.fromisoformat(scope["start_at"])
            other_end = datetime.fromisoformat(scope["end_at"])
            if other_end <= other_start:
                raise ValueError("bad appointment interval")
            if (scope["clinic_id"] == clinic and (scope["provider_id"] == provider or scope["chair_id"] == chair)
                and other_start < end and start < other_end):
                return True
        return False

    def recover(self, *, grant_id: str, marker: str, timing: Timing | None = None,
                max_polls: int = 1, deadline: datetime | None = None,
                initial_retry_after: float = 0.0) -> Outcome:
        timing = timing or Timing()
        if not self.can_dispatch and not self._db("SELECT pgf_take_recovery(%s,%s,%s)",(grant_id,self.worker_id,self.epoch), timing)[0][0]:
            return Outcome("NEEDS_REVIEW", grant_id, "RECOVERY_LEASE_DENIED", timing=timing)
        # Recovery workers are created with can_dispatch=False.  This method
        # only GETs the exact marker and appends a verdict; it never fences POST.
        budget = self.timeout if deadline is None else (deadline-datetime.now(UTC)).total_seconds()-0.1
        ends = time.monotonic() + max(0.0, budget)
        if initial_retry_after:
            if initial_retry_after >= max(0.0, ends-time.monotonic()):
                return self._append_receipt(grant_id, marker, "UNKNOWN", "READBACK_RETRY_BUDGET_EXHAUSTED", timing)
            time.sleep(initial_retry_after)
        for attempt in range(1, max_polls + 1):
            remaining = ends-time.monotonic()
            if remaining <= 0:
                return self._append_receipt(grant_id, marker, "UNKNOWN", "READBACK_DEADLINE", timing)
            http_started = time.perf_counter_ns()
            remote_id = None
            try:
                response = self.http.request("GET", "/appointments", query={"marker": marker}, timeout=remaining)
                timing.upstream_socket_ms += response.elapsed_ms
                if response.status in (429, 502, 503, 504) and attempt < max_polls:
                    delay = max(self._retry_after(response), .015 * (2 ** (attempt-1)))
                    if time.monotonic() + delay >= ends:
                        return self._append_receipt(grant_id, marker, "UNKNOWN", "READBACK_RETRY_BUDGET_EXHAUSTED", timing)
                    time.sleep(delay)
                    continue
                if response.status == 429:
                    voice, reason = "UNKNOWN", "READBACK_RATE_LIMITED"
                elif response.status != 200:
                    voice, reason = "UNKNOWN", f"READBACK_HTTP_{response.status}"
                else:
                    rows = response.body.get("rows", []) if isinstance(response.body, dict) else []
                    exact = [row for row in rows if row.get("marker") == marker and row.get("grant_id") == grant_id]
                    complete = isinstance(response.body, dict) and response.body.get("has_more") is False \
                        and response.body.get("truncated") is not True
                    if not complete or len(rows) >= 100:
                        voice, reason = "UNKNOWN", "READBACK_INCOMPLETE"
                    elif self._overlap(grant_id, response.body.get("other_appointments", []), timing):
                        voice, reason = "NEEDS_REVIEW", "EXTERNAL_DRIFT_AFTER_FENCE"
                    elif len(exact) == 1:
                        remote_id = exact[0].get("AptNum")
                        voice, reason = "BOOKED", "EXACT_FDR1_READBACK"
                    elif not rows:
                        voice, reason = "UNKNOWN", "READBACK_EMPTY"
                    else:
                        voice, reason = "NEEDS_REVIEW", "READBACK_MISMATCH_OR_DUPLICATE"
            except TimeoutError:
                timing.upstream_socket_ms += (time.perf_counter_ns()-http_started)/1e6
                voice, reason = "UNKNOWN", "READBACK_TIMEOUT"
            except Exception as exc:
                voice, reason = "UNKNOWN", f"READBACK_{type(exc).__name__}"
            try:
                outcome = self._append_receipt(grant_id, marker, voice, reason, timing, remote_id=remote_id)
                if voice == "NEEDS_REVIEW":
                    outcome.exception_packet = self._exception_packet(grant_id, reason)
                return outcome
            except Exception as exc:
                if not is_connection_loss(exc):
                    raise
                return Outcome("PENDING_VERIFY", grant_id, "RECEIPT_COMMIT_LOST", timing=timing)
        return Outcome("PENDING_VERIFY", grant_id, "POLL_DEFERRED", timing=timing)

    def recover_due(self, limit: int = 10, min_age_s: float = 2.1) -> list[Outcome]:
        if self.can_dispatch:
            raise ValueError("the recovery worker cannot be dispatch-enabled")
        rows = self.db.call("""SELECT o.grant_id,o.request_marker FROM pgf_outbox o
            JOIN pgf_grants g USING(grant_id) WHERE o.method='GET'
            AND g.status IN ('DISPATCH_FENCED','PENDING_VERIFY','UNKNOWN')
            AND g.deadline_at <= clock_timestamp()
            AND o.created_at <= clock_timestamp()-(%s * interval '1 second')
            AND o.created_at > clock_timestamp()-interval '15 minutes'
            ORDER BY g.updated_at,o.outbox_id LIMIT %s""", (min_age_s,limit))
        return [self.recover(grant_id=str(g),marker=str(marker)) for g,marker in rows]

    def _append_receipt(self, grant_id: str, marker: str, voice: str, reason: str, timing: Timing, *, remote_id=None) -> Outcome:
        for _attempt in range(4):
            head_started = time.perf_counter_ns()
            previous_seq, previous_hash = self.db.head()
            timing.db_ms += (time.perf_counter_ns() - head_started) / 1_000_000
            payload = receipt_payload(grant_id=grant_id, verdict=voice, previous_seq=previous_seq,
                                      previous_hash=previous_hash, marker=marker,
                                      observed={"reason": reason, "synthetic": True, "remote_id": remote_id})
            crypto_started = time.perf_counter_ns()
            raw = canonical_bytes(payload)
            signature = self.signer.sign(raw)
            receipt_hash = hashlib.sha256(raw).digest()
            timing.crypto_ms += (time.perf_counter_ns() - crypto_started) / 1_000_000
            rows = self._db("SELECT outcome,seq,head_hash,reason FROM pgf_append_verdict_receipt(%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                            (grant_id, self.worker_id, self.epoch, voice, raw, signature, previous_seq, previous_hash, receipt_hash), timing)
            result, seq, _head_hash, append_reason = rows[0]
            if result == "APPENDED":
                return Outcome(voice, grant_id, reason, timing=timing)
            if result == "RETRY":
                continue
            return Outcome("NEEDS_REVIEW", grant_id, str(append_reason), timing=timing)
        return Outcome("NEEDS_REVIEW", grant_id, "RECEIPT_HEAD_CONTENTION", timing=timing)
