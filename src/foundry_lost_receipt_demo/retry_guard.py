"""Opt-in, conservative write dispatch on top of Foundry's evidence store."""
from __future__ import annotations

from dataclasses import asdict, dataclass
import re
import sqlite3
import time
from typing import Any, Callable, Iterable, Mapping

from .shadow import Evidence, LANDED, NOT_LANDED, ShadowObserver, ShadowVerifier, SQLiteEvidenceStore, UNKNOWN


class ReconciliationRequired(RuntimeError):
    """No write was made by this invocation; an operator may need to reconcile."""

    def __init__(self, state: str, reason: str) -> None:
        self.state = state
        self.reason = reason
        super().__init__(f"{state}: {reason}")


@dataclass(frozen=True)
class VerifiedReceipt:
    """Independent confirmation, not a reconstruction of the lost response."""

    delivery_id: str
    evidence_ids: tuple[str, ...]


Readback = Callable[[tuple[str, ...]], Iterable[Evidence | Mapping[str, Any]]]


class RetryGuard:
    """Serialize claims in one shared local SQLite store, including across restart.

    Only register one logical action ID per immutable intent. All write attempts
    for that action must go through this guard, and the wrapped transport must
    not retry internally. A readback adapter is read-only and owns its deadline.
    """

    def __init__(self, store: SQLiteEvidenceStore, *, clock: Callable[[], float] = time.time):
        self.store = store
        self.clock = clock
        self.verifier = ShadowVerifier(store)
        with store.db:
            store.db.execute(
                "CREATE TABLE IF NOT EXISTS guarded_intents "
                "(action_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL)"
            )

    def _prior(self, action_id: str) -> tuple[str | None, tuple[str, ...]]:
        db = self.store.db
        binding = db.execute(
            "SELECT fingerprint FROM guarded_intents WHERE action_id = ?", (action_id,)
        ).fetchone()
        attempts = tuple(row[0] for row in db.execute(
            "SELECT attempt_id FROM invocations WHERE action_id = ? ORDER BY rowid", (action_id,)
        ))
        return (None if binding is None else binding[0]), attempts

    @staticmethod
    def _validate_binding(binding: str | None, fingerprint: str, attempts: tuple[str, ...]):
        if binding is not None and binding != fingerprint:
            raise ReconciliationRequired(UNKNOWN, "action ID belongs to a different intent")
        if binding is None and attempts:
            raise ReconciliationRequired(UNKNOWN, "cannot adopt attempts recorded outside the guard")

    def invoke(
        self,
        action_id: str,
        attempt_id: str,
        intent_fingerprint: str,
        write: Callable[[], Any],
        *,
        readback: Readback | None = None,
    ) -> Any | VerifiedReceipt:
        """Dispatch a safe write, return independent confirmation, or raise without sending."""
        if any(not isinstance(value, str) or not value.strip() for value in (action_id, attempt_id)):
            raise ValueError("stable action and attempt IDs are required")
        if not isinstance(intent_fingerprint, str) or not re.fullmatch(r"[a-f0-9]{64}", intent_fingerprint):
            raise ValueError("intent_fingerprint must be a lowercase SHA-256 hex digest")
        try:
            binding, prior = self._prior(action_id)
            self._validate_binding(binding, intent_fingerprint, prior)
        except sqlite3.Error:
            raise ReconciliationRequired(UNKNOWN, "guard storage unavailable; write not dispatched") from None

        if prior and readback is not None:
            try:
                # Validate the entire batch before recording it: it cannot attach
                # evidence to any action or attempt outside this readback scope.
                facts = [
                    Evidence.from_mapping(asdict(fact) if isinstance(fact, Evidence) else fact)
                    for fact in readback(prior)
                ]
                if any(fact.action_id != action_id or fact.attempt_id not in prior for fact in facts):
                    raise ValueError("readback escaped the requested action or attempt scope")
                self.store.add_evidence_batch(facts)
            except Exception:
                raise ReconciliationRequired(UNKNOWN, "readback unavailable or invalid; write not dispatched") from None

        db = self.store.db
        try:
            # No network access inside this transaction. A second worker will see
            # the durable in-flight claim even if the first one has since exited.
            with db:
                db.execute("BEGIN IMMEDIATE")
                binding, current = self._prior(action_id)
                self._validate_binding(binding, intent_fingerprint, current)
                all_facts = self.store.evidence_for(action_id)
                if binding is None and all_facts:
                    raise ReconciliationRequired(UNKNOWN, "cannot adopt evidence recorded outside the guard")

                as_of = self.clock()
                result = self.verifier.assess(action_id, as_of=as_of)
                known_deliveries = {
                    f.delivery_id for f in all_facts
                    if f.source == "destination" and f.signal == "landed"
                    and f.correlation == "action_and_attempt" and f.reliable and f.delivery_id is not None
                }
                if result.state == LANDED:
                    if result.distinct_deliveries != 1 or len(known_deliveries) != 1:
                        raise ReconciliationRequired(UNKNOWN, "multiple deliveries; reconcile manually")
                    return VerifiedReceipt(result.delivery_ids[0], result.evidence_ids)
                if known_deliveries:
                    raise ReconciliationRequired(UNKNOWN, "recorded delivery evidence requires reconciliation")
                if current:
                    if attempt_id in current:
                        raise ReconciliationRequired(result.state, "attempt ID was already used; write not dispatched")
                    terminal = {
                        f.attempt_id for f in all_facts
                        if f.source == "provider" and f.signal == "not_landed"
                        and f.correlation == "action_and_attempt" and f.reliable and f.conclusive
                        and not f.retrospective and f.observed_as_of is not None and f.observed_as_of <= as_of
                    }
                    if result.state != NOT_LANDED or not set(current).issubset(terminal):
                        raise ReconciliationRequired(
                            result.state if result.state != NOT_LANDED else UNKNOWN,
                            "previous write is not safely retryable; reconcile or hand off",
                        )
                if binding is None:
                    db.execute("INSERT INTO guarded_intents VALUES (?, ?)", (action_id, intent_fingerprint))
                db.execute(
                    "INSERT INTO invocations(action_id, attempt_id, outcome) VALUES (?, ?, 'in_flight')",
                    (action_id, attempt_id),
                )
        except sqlite3.Error:
            raise ReconciliationRequired(UNKNOWN, "guard storage unavailable; write not dispatched") from None

        # The claim is committed before the actual write. Observer call preserves
        # the initial error/return so the existing runtime handles it normally.
        return ShadowObserver(self.store).invoke(action_id, attempt_id, write)
