"""Local, read-only shadow verification for one already-issued tool call.

This module deliberately does not know how to send a message. It stores a
small, allow-listed record of an invocation and separately supplied evidence,
then reports what that evidence can support. It never retries or changes a
caller's visible result.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping as ABCMapping
from dataclasses import asdict, dataclass
import json
from math import isfinite
from pathlib import Path
import sqlite3
import sys
from typing import Any, Callable, Iterable, Mapping, Optional


SCHEMA = "foundry.shadow_verifier.v1"
REPLAY_SCHEMA = "foundry.shadow_replay.v1"
UNKNOWN = "UNKNOWN"
STILL_QUEUED = "STILL_QUEUED"
LANDED = "LANDED"
NOT_LANDED = "NOT_LANDED"
DO_NOT_RETRY = "DO_NOT_RETRY"
NEEDS_RECONCILIATION = "UNKNOWN/NEEDS_RECONCILIATION"

_SOURCES = {"queue", "destination", "provider"}
_SIGNALS = {
    "queue": {"accepted", "owned"},
    "destination": {"landed"},
    "provider": {"not_landed"},
}
_EVIDENCE_FIELDS = {
    "evidence_id", "action_id", "attempt_id", "source", "signal",
    "correlation", "delivery_id", "observed_as_of", "retrospective",
    "event_time", "event_time_basis", "reliable", "conclusive",
}


def _id(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a non-empty stable string")
    return value


def _flag(value: Mapping[str, Any], key: str, default: bool = False) -> bool:
    result = value.get(key, default)
    if not isinstance(result, bool):
        raise ValueError(f"{key} must be a boolean")
    return result


def _optional_number(value: Any, label: str) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a number or null")
    try:
        value = float(value)
    except (OverflowError, ValueError) as error:
        raise ValueError(f"{label} must be finite") from error
    if not isfinite(value):
        raise ValueError(f"{label} must be finite")
    return value


@dataclass(frozen=True)
class Evidence:
    """An allow-listed fact supplied by an independent observer.

    ``event_time`` is descriptive source timing only. It is never treated as
    the time at which the evidence became known. ``observed_as_of`` is the
    only field used for historical assessment; null means that timing is
    unknown. A retrospective record is visible in the latest view but cannot
    prove that a fact was known before a retry.
    """

    evidence_id: str
    action_id: str
    attempt_id: str
    source: str
    signal: str
    correlation: str = "action_and_attempt"
    delivery_id: Optional[str] = None
    observed_as_of: Optional[float] = None
    retrospective: bool = False
    event_time: Optional[float] = None
    event_time_basis: Optional[str] = None
    reliable: bool = False
    conclusive: bool = False

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "Evidence":
        if not isinstance(value, ABCMapping):
            raise ValueError("evidence must be an object")
        unknown = set(value) - _EVIDENCE_FIELDS
        if unknown:
            raise ValueError(
                "unsupported evidence fields: " + ", ".join(sorted(unknown))
            )
        source = _id(value.get("source"), "source")
        signal = _id(value.get("signal"), "signal")
        if source not in _SOURCES:
            raise ValueError(f"unsupported evidence source: {source}")
        if signal not in _SIGNALS[source]:
            raise ValueError(f"unsupported {source} evidence signal: {signal}")
        correlation = _id(value.get("correlation", "action_and_attempt"), "correlation")
        delivery_id = value.get("delivery_id")
        if delivery_id is not None:
            delivery_id = _id(delivery_id, "delivery_id")
        evidence = cls(
            evidence_id=_id(value.get("evidence_id"), "evidence_id"),
            action_id=_id(value.get("action_id"), "action_id"),
            attempt_id=_id(value.get("attempt_id"), "attempt_id"),
            source=source,
            signal=signal,
            correlation=correlation,
            delivery_id=delivery_id,
            observed_as_of=_optional_number(value.get("observed_as_of"), "observed_as_of"),
            retrospective=_flag(value, "retrospective"),
            event_time=_optional_number(value.get("event_time"), "event_time"),
            event_time_basis=value.get("event_time_basis"),
            reliable=_flag(value, "reliable", source == "destination"),
            conclusive=_flag(value, "conclusive"),
        )
        if evidence.event_time_basis is not None:
            _id(evidence.event_time_basis, "event_time_basis")
        return evidence


class SQLiteEvidenceStore:
    """Durable local store containing no message bodies or tool arguments."""

    def __init__(self, path: str | Path = ":memory:") -> None:
        self.path = str(path)
        self.db = sqlite3.connect(self.path)
        self.db.execute("PRAGMA busy_timeout = 1000")
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS invocations (
                action_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL,
                outcome TEXT NOT NULL,
                exception_type TEXT,
                PRIMARY KEY (action_id, attempt_id)
            );
            CREATE TABLE IF NOT EXISTS evidence (
                evidence_id TEXT PRIMARY KEY,
                action_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL,
                source TEXT NOT NULL,
                signal TEXT NOT NULL,
                correlation TEXT NOT NULL,
                delivery_id TEXT,
                observed_as_of REAL,
                retrospective INTEGER NOT NULL,
                event_time REAL,
                event_time_basis TEXT,
                reliable INTEGER NOT NULL,
                conclusive INTEGER NOT NULL
            );
            DROP INDEX IF EXISTS one_destination_record;
            CREATE INDEX IF NOT EXISTS evidence_by_action_delivery
                ON evidence(action_id, delivery_id);
            """
        )
        self.db.commit()

    def close(self) -> None:
        self.db.close()

    def __enter__(self) -> "SQLiteEvidenceStore":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def record_invocation_start(self, action_id: str, attempt_id: str) -> None:
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO invocations(action_id, attempt_id, outcome) VALUES (?, ?, ?)",
                (_id(action_id, "action_id"), _id(attempt_id, "attempt_id"), "in_flight"),
            )

    def record_invocation_outcome(
        self, action_id: str, attempt_id: str, outcome: str,
        exception_type: Optional[str] = None,
    ) -> None:
        action_id = _id(action_id, "action_id")
        attempt_id = _id(attempt_id, "attempt_id")
        if outcome not in {"returned", "raised"}:
            raise ValueError("outcome must be returned or raised")
        if exception_type is not None:
            _id(exception_type, "exception_type")
        with self.db:
            updated = self.db.execute(
                """
                UPDATE invocations
                   SET outcome = ?, exception_type = ?
                 WHERE action_id = ? AND attempt_id = ? AND outcome = 'in_flight'
                """,
                (outcome, exception_type, action_id, attempt_id),
            )
            if updated.rowcount == 0:
                self.db.execute(
                    """
                    INSERT OR IGNORE INTO invocations(
                        action_id, attempt_id, outcome, exception_type
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (action_id, attempt_id, outcome, exception_type),
                )

    @staticmethod
    def _checked_evidence(evidence: Evidence | Mapping[str, Any]) -> Evidence:
        return Evidence.from_mapping(asdict(evidence) if isinstance(evidence, Evidence) else evidence)

    def add_evidence(self, evidence: Evidence | Mapping[str, Any]) -> bool:
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            return self._insert_evidence(self._checked_evidence(evidence))

    def add_evidence_batch(self, evidence: Iterable[Evidence | Mapping[str, Any]]) -> None:
        items = tuple(self._checked_evidence(item) for item in evidence)
        if items:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                for item in items:
                    self._insert_evidence(item)

    def _insert_evidence(self, item: Evidence) -> bool:
        columns = (
            item.action_id, item.attempt_id, item.source, item.signal,
            item.correlation, item.delivery_id, item.observed_as_of,
            int(item.retrospective), item.event_time, item.event_time_basis,
            int(item.reliable), int(item.conclusive),
        )
        existing = self.db.execute(
            """
            SELECT action_id, attempt_id, source, signal, correlation,
                   delivery_id, observed_as_of, retrospective, event_time,
                   event_time_basis, reliable, conclusive
              FROM evidence WHERE evidence_id = ?
            """,
            (item.evidence_id,),
        ).fetchone()
        if existing is not None:
            if tuple(existing) != columns:
                raise ValueError(
                    f"evidence_id already exists with different content: {item.evidence_id}"
                )
            return False

        if item.source == "destination" and item.delivery_id is not None:
            existing_deliveries = self.db.execute(
                """
                SELECT action_id, attempt_id, source, signal, correlation,
                       delivery_id, observed_as_of, retrospective, event_time,
                       event_time_basis, reliable, conclusive
                  FROM evidence
                 WHERE action_id = ? AND delivery_id = ? AND source = 'destination'
                """,
                (item.action_id, item.delivery_id),
            ).fetchall()
            # Exact re-observations add nothing, but stronger or better-timed
            # evidence for the same delivery must still be stored.
            if columns in existing_deliveries:
                return False

        self.db.execute(
            """
            INSERT INTO evidence(
                evidence_id, action_id, attempt_id, source, signal, correlation,
                delivery_id, observed_as_of, retrospective, event_time,
                event_time_basis, reliable, conclusive
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                item.evidence_id, item.action_id, item.attempt_id, item.source,
                item.signal, item.correlation, item.delivery_id,
                item.observed_as_of, int(item.retrospective), item.event_time,
                item.event_time_basis, int(item.reliable), int(item.conclusive),
            ),
        )
        return True

    def evidence_for(self, action_id: str) -> list[Evidence]:
        rows = self.db.execute(
            """
            SELECT evidence_id, action_id, attempt_id, source, signal, correlation,
                   delivery_id, observed_as_of, retrospective, event_time,
                   event_time_basis, reliable, conclusive
            FROM evidence WHERE action_id = ? ORDER BY rowid
            """,
            (action_id,),
        )
        return [
            Evidence(
                evidence_id=row[0], action_id=row[1], attempt_id=row[2], source=row[3],
                signal=row[4], correlation=row[5], delivery_id=row[6],
                observed_as_of=row[7], retrospective=bool(row[8]), event_time=row[9],
                event_time_basis=row[10], reliable=bool(row[11]), conclusive=bool(row[12]),
            )
            for row in rows
        ]


@dataclass(frozen=True)
class Assessment:
    action_id: str
    state: str
    hint: str
    as_of: Optional[float]
    evidence_ids: tuple[str, ...]
    delivery_ids: tuple[str, ...]
    reason: str

    @property
    def distinct_deliveries(self) -> int:
        return len(self.delivery_ids)


class ShadowVerifier:
    """Correlates separately recorded evidence without taking any action."""

    def __init__(self, store: SQLiteEvidenceStore) -> None:
        self.store = store

    def add_evidence(self, evidence: Evidence | Mapping[str, Any]) -> bool:
        return self.store.add_evidence(evidence)

    def assess(self, action_id: str, as_of: Optional[float] = None) -> Assessment:
        action_id = _id(action_id, "action_id")
        if as_of is not None:
            as_of = _optional_number(as_of, "as_of")
        facts = [
            item for item in self.store.evidence_for(action_id)
            if as_of is None or (
                not item.retrospective
                and item.observed_as_of is not None
                and item.observed_as_of <= as_of
            )
        ]
        correlated = [item for item in facts if item.correlation == "action_and_attempt"]
        destinations = [
            item for item in correlated if item.source == "destination"
            and item.signal == "landed" and item.delivery_id is not None and item.reliable
        ]
        rejected = {
            item.attempt_id for item in correlated if item.source == "provider"
            and item.signal == "not_landed" and item.conclusive
        }
        # A queue observation is a point-in-time fact, not an indefinite lease.
        queues = [
            item for item in correlated if as_of is not None
            and item.source == "queue" and item.signal in {"accepted", "owned"}
            and item.reliable and item.observed_as_of == as_of
        ]
        landed_attempts = {item.attempt_id for item in destinations}
        queued_attempts = {item.attempt_id for item in queues}
        conflicting_attempts = (landed_attempts | queued_attempts) & rejected
        attempts = {item.attempt_id for item in correlated}
        attempts.update(row[0] for row in self.store.db.execute(
            "SELECT attempt_id FROM invocations WHERE action_id = ?", (action_id,)
        ))
        if conflicting_attempts:
            state = UNKNOWN
            reason = "conflicting correlated evidence leaves state unresolved"
        elif destinations:
            state = LANDED
            reason = "correlated destination evidence confirms delivery"
        elif queues:
            state = STILL_QUEUED
            reason = "correlated reliable queue ownership observed at the decision"
        elif rejected and attempts <= rejected:
            state = NOT_LANDED
            reason = "conclusive provider evidence covers every known attempt"
        else:
            state = UNKNOWN
            reason = "no qualifying correlated evidence; errors and unknown timing do not decide state"
        return Assessment(
            action_id=action_id, state=state,
            hint=DO_NOT_RETRY if state in {LANDED, STILL_QUEUED} else NEEDS_RECONCILIATION,
            as_of=as_of,
            evidence_ids=tuple(item.evidence_id for item in facts),
            delivery_ids=tuple(dict.fromkeys(item.delivery_id for item in destinations if item.delivery_id)),
            reason=reason,
        )


class ShadowObserver:
    """Wrap one existing function call while failing open on store errors."""

    def __init__(self, store: Any) -> None:
        self.store = store

    @classmethod
    def from_sqlite(cls, path: str | Path) -> "ShadowObserver":
        try:
            return cls(SQLiteEvidenceStore(path))
        except BaseException:
            return cls(None)

    def _record(self, method: str, *args: Any) -> None:
        try:
            if self.store is not None:
                getattr(self.store, method)(*args)
        except BaseException:
            # Evidence is advisory. Never replace or trigger a tool outcome.
            pass

    def invoke(
        self, action_id: str, attempt_id: str, function: Callable[..., Any],
        *args: Any, **kwargs: Any,
    ) -> Any:
        """Call ``function`` exactly once and preserve its result or exception."""
        self._record("record_invocation_start", action_id, attempt_id)
        try:
            result = function(*args, **kwargs)
        except BaseException as error:
            exception_type = f"{type(error).__module__}.{type(error).__qualname__}"
            self._record(
                "record_invocation_outcome", action_id, attempt_id, "raised", exception_type
            )
            raise
        self._record("record_invocation_outcome", action_id, attempt_id, "returned")
        return result


def _load_case(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("shadow case root must be an object")
    if value.get("schema") != "foundry.shadow.case.v1":
        raise ValueError("unsupported shadow case schema")
    forbidden = {"body", "message", "content", "payload", "text"}
    if any(key in value for key in forbidden):
        raise ValueError("shadow case must not contain message bodies or payloads")
    _id(value.get("case_id"), "case_id")
    action_id = _id(value.get("action_id"), "action_id")
    attempts = value.get("attempts")
    evidence = value.get("evidence")
    if not isinstance(attempts, list) or not isinstance(evidence, list):
        raise ValueError("shadow case requires attempts and evidence arrays")
    if _optional_number(value.get("retry_decision_as_of"), "retry_decision_as_of") is None:
        raise ValueError("shadow case requires retry_decision_as_of")
    attempt_ids: set[str] = set()
    for attempt in attempts:
        if not isinstance(attempt, dict):
            raise ValueError("attempts must contain objects")
        attempt_id = _id(attempt.get("attempt_id"), "attempt_id")
        if attempt_id in attempt_ids:
            raise ValueError("attempt IDs must be unique")
        attempt_ids.add(attempt_id)
        if any(key in attempt for key in {"message", "body", "payload"}):
            raise ValueError("attempts must not contain message bodies or payloads")
        tool_result = attempt.get("tool_result")
        if not isinstance(tool_result, ABCMapping):
            raise ValueError("each attempt needs a tool_result object")
        if tool_result.get("kind") not in ("success", "error"):
            raise ValueError("each attempt needs a success or error tool_result")
    for raw in evidence:
        if not isinstance(raw, ABCMapping):
            raise ValueError("evidence must contain objects")
        item = Evidence.from_mapping(raw)
        if item.action_id != action_id or item.attempt_id not in attempt_ids:
            raise ValueError("evidence must reference the case action and an attempt")
    return value


def _replay(path: Path, db_path: Optional[Path]) -> dict[str, Any]:
    case = _load_case(path)
    store_target: str | Path = db_path if db_path is not None else ":memory:"
    with SQLiteEvidenceStore(store_target) as store:
        verifier = ShadowVerifier(store)
        for attempt in case["attempts"]:
            store.record_invocation_start(case["action_id"], attempt["attempt_id"])
            tool_result = attempt.get("tool_result", {})
            kind = tool_result.get("kind")
            if kind == "success":
                store.record_invocation_outcome(case["action_id"], attempt["attempt_id"], "returned")
            elif kind == "error":
                store.record_invocation_outcome(
                    case["action_id"], attempt["attempt_id"], "raised", "provider.error"
                )
            else:
                raise ValueError("each attempt needs a success or error tool_result")
        for raw in case["evidence"]:
            verifier.add_evidence(raw)
        retry_as_of = _optional_number(case.get("retry_decision_as_of"), "retry_decision_as_of")
        before_retry = verifier.assess(case["action_id"], as_of=retry_as_of)
        latest = verifier.assess(case["action_id"])
        deliveries = []
        seen_deliveries: set[str] = set()
        for item in store.evidence_for(case["action_id"]):
            if (
                item.source != "destination"
                or item.signal != "landed"
                or item.correlation != "action_and_attempt"
                or item.delivery_id is None
                or not item.reliable
                or item.delivery_id in seen_deliveries
            ):
                continue
            seen_deliveries.add(item.delivery_id)
            deliveries.append({
                "attempt_id": item.attempt_id,
                "delivery_id": item.delivery_id,
                "event_time": item.event_time,
                "event_time_basis": item.event_time_basis,
                "retrospective": item.retrospective,
                "observation_time": item.observed_as_of,
            })
        return {
            "schema": REPLAY_SCHEMA,
            "case_id": case["case_id"],
            "action_id": case["action_id"],
            "attempts": case["attempts"],
            "retry_decision": {
                "as_of": retry_as_of, "state": before_retry.state,
                "hint": before_retry.hint, "reason": before_retry.reason,
            },
            "latest": {
                "state": latest.state, "hint": latest.hint, "reason": latest.reason,
                "distinct_confirmed_deliveries": latest.distinct_deliveries,
                "delivery_ids": list(latest.delivery_ids),
            },
            "queue_at_failure": case.get(
                "queue_assessment_at_failure",
                {"state": UNKNOWN, "basis": ["no qualifying queue evidence"]},
            ),
            "deliveries": deliveries,
            "live_prevention_claim": "none: local retrospective replay only; no live integration was run",
            "limits": [
                "Queue acceptance at failure is UNKNOWN; no queue evidence is inferred.",
                "Observed Matrix server timestamps are not commit times.",
                "Unknown observation timing cannot establish what was knowable before retry.",
                "Stable local IDs do not represent exact redacted Matrix source IDs.",
            ],
        }


def _format_summary(summary: Mapping[str, Any]) -> str:
    retry = summary["retry_decision"]
    latest = summary["latest"]
    lines = [
        f"Case: {summary['case_id']}",
        f"Action: {summary['action_id']}",
        f"Attempts recorded: {len(summary['attempts'])} (original and repeated attempts kept separate)",
        f"At +{retry['as_of']:.1f}s retry decision: {retry['state']} ({retry['reason']})",
        f"Actionable hint then: {retry['hint']}",
        "Destination evidence (later retrospective confirmation):",
    ]
    for delivery in summary["deliveries"]:
        if delivery["event_time"] is None:
            timing = "observed Matrix server timestamp unknown"
        else:
            timing = f"observed Matrix server timestamp +{delivery['event_time']:.1f}s"
        lines.append(
            f"  {delivery['attempt_id']}: LANDED; {timing}; observation timing unknown"
        )
    lines.extend([
        f"Latest shadow state: {latest['state']}; {latest['distinct_confirmed_deliveries']} observed deliveries",
        f"Actionable hint now: {latest['hint']}",
        "Queue state at failure: UNKNOWN (no inferred queue ownership or acceptance)",
        "Foundry live prevention claim: NONE (retrospective local replay)",
    ])
    return "\n".join(lines)


def main(argv: Optional[Iterable[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Local read-only shadow verifier")
    commands = parser.add_subparsers(dest="command", required=True)
    replay = commands.add_parser("replay", help="replay a redacted evidence case")
    replay.add_argument("case", type=Path)
    replay.add_argument("--db", type=Path, help="optional durable SQLite evidence store")
    replay.add_argument("--json", action="store_true", help="print the summary as JSON")
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        summary = _replay(args.case, args.db)
    except (OSError, ValueError, sqlite3.Error) as error:
        print(f"shadow replay error: {error}", file=sys.stderr)
        return 2
    if args.json:
        print(json.dumps(summary, indent=2, sort_keys=True))
    else:
        print(_format_summary(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
