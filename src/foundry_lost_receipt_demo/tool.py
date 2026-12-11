"""Wrap one synchronous write tool, observe-only unless guard=True."""
from dataclasses import asdict, replace
from time import time
from typing import Any, Callable

from .retry_guard import Readback, RetryGuard
from .shadow import Assessment, Evidence, NOT_LANDED, ShadowObserver, ShadowVerifier, SQLiteEvidenceStore, UNKNOWN, NEEDS_RECONCILIATION

DIDNT_LAND = "DIDNT_LAND"


class WriteTool:
    """Bind the existing write callable and an optional read-only proof adapter."""

    def __init__(self, store: SQLiteEvidenceStore, write: Callable[..., Any], *,
                 readback: Readback | None = None, guard: bool = False):
        if type(guard) is not bool:
            raise TypeError("guard must be True or False")
        self.store = store
        self.write = write
        self.readback = readback
        self.observer = ShadowObserver(store)
        self.verifier = ShadowVerifier(store)
        self.protection = RetryGuard(store) if guard else None

    def _proof(self, action_id: str, prior: tuple[str, ...]) -> list[Evidence]:
        if not prior or self.readback is None:
            return []
        rows = [Evidence.from_mapping(asdict(x) if isinstance(x, Evidence) else x)
                for x in self.readback(prior)]
        if any(x.action_id != action_id or x.attempt_id not in prior for x in rows):
            raise ValueError("readback must reference this action and one of its attempts")
        return rows

    def invoke(self, action_id: str, attempt_id: str, *,
               intent_fingerprint: str | None = None, **tool_args: Any) -> Any:
        """Run the original write, or apply the explicit opt-in guard first."""
        if self.protection is None:
            return self.observer.invoke(action_id, attempt_id, self.write, **tool_args)
        if intent_fingerprint is None:
            raise ValueError("protection requires an intent_fingerprint")
        return self.protection.invoke(
            action_id, attempt_id, intent_fingerprint, lambda: self.write(**tool_args),
            readback=lambda prior: self._proof(action_id, prior),
        )

    def check(self, action_id: str, *, refresh: bool = True,
              as_of: float | None = None) -> Assessment:
        """Optionally read destination proof; never dispatch this tool's write."""
        if refresh and as_of is not None:
            raise ValueError("for a historical check, pass refresh=False")
        if refresh and self.readback is not None:
            prior = tuple(row[0] for row in self.store.db.execute(
                "SELECT attempt_id FROM invocations WHERE action_id = ? ORDER BY rowid",
                (action_id,),
            ))
            try:
                proofs = self._proof(action_id, prior)
                self.store.add_evidence_batch(proofs)
            except Exception:
                return Assessment(action_id, UNKNOWN, NEEDS_RECONCILIATION, time(), (), (),
                                  "readback unavailable or invalid; no new conclusion")
            # Queue custody is a point-in-time fact. Do not silently advance a
            # connector's observed timestamp to the current decision time.
        result = self.verifier.assess(action_id, as_of=as_of if as_of is not None else time())
        return replace(result, state=DIDNT_LAND) if result.state == NOT_LANDED else result
