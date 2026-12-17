"""Separate the caller deadline from an already submitted fenced write."""
from __future__ import annotations

from concurrent.futures import Future, wait
from dataclasses import dataclass
from math import isfinite
from time import monotonic
from typing import Generic, TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class CallerDecision(Generic[T]):
    outcome: T | None
    reason: str

    @property
    def pending(self) -> bool:
        return self.outcome is None


def wait_for_caller(
    future: Future[T], *, deadline: float, response_reserve: float = 0.25
) -> CallerDecision[T]:
    """Use an absolute monotonic deadline from request entry.

    On pending, the response must not confirm a write or authorize another.
    It does not claim admission, dispatch, acceptance, or persistent custody.
    The caller owns its response serialization and transport. The host owns
    bounded submission, durable fences, and independent read-only recovery.
    This function never cancels or resubmits work.
    """
    now = monotonic()
    if not isfinite(deadline) or not isfinite(response_reserve) or response_reserve <= 0:
        raise ValueError("a finite deadline and positive response reserve are required")
    cutoff = deadline - response_reserve
    if now >= cutoff:
        return CallerDecision(None, "CALLER_BUDGET_EXHAUSTED")
    if not future.done():
        wait((future,), timeout=cutoff - now)
    if monotonic() >= cutoff or not future.done():
        return CallerDecision(None, "CALLER_BUDGET_EXHAUSTED")
    if future.cancelled():
        return CallerDecision(None, "WORKER_STATE_UNCERTAIN")
    # A worker's own TimeoutError is not a timeout of the caller wait.
    return CallerDecision(future.result(), "WORKER_RESULT")
