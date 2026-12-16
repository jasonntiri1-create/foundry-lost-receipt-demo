"""Local fixture comparator: availability, write, readback, at most one retry.

A positive patient/window read deliberately does not verify action identity.
A failed or empty read permits one retry; this is the modeled workflow, not
a claim about any real operator's system.
"""
from threading import local as ThreadLocal
from time import perf_counter_ns, sleep


def write_readback_retry(fixture, drift: bool = False, timeout: float = 2.0, *, escalate=None) -> tuple[str, float]:
    """Return the caller-facing status and total milliseconds in fixture HTTP calls."""
    http_ns = 0
    query = {"drift": "1" if drift else "0"}

    def timed(fn, *args, **kwargs):
        nonlocal http_ns
        started = perf_counter_ns()
        try:
            return fn(*args, **kwargs)
        except TimeoutError:
            return 0, None
        finally:
            http_ns += perf_counter_ns() - started

    def done(status):
        return status, http_ns / 1_000_000

    status, body = timed(fixture.request, "GET", "/availability", query=query, timeout=timeout)
    if not (200 <= status < 300 and isinstance(body, dict)):
        return done("UNKNOWN")
    if body.get("available") is False:
        return done("DENIED")
    if body.get("available") is not True:
        return done("UNKNOWN")

    status, _ = timed(fixture.write, drift=drift, timeout=timeout)
    if 200 <= status < 300:
        return done("VERIFIED")
    if status not in (0, 408, 429) and status < 500:
        return done("UNKNOWN")

    started = perf_counter_ns()
    sleep(.025)  # compressed wait branch; fixtures do not model real vendor propagation.
    meter = getattr(fixture, "local", None)
    if isinstance(meter, ThreadLocal):
        meter.workflow_wait_ms = (perf_counter_ns()-started)/1_000_000
    status, body = timed(fixture.request, "GET", "/patient-window", query=query, timeout=timeout)
    if 200 <= status < 300 and isinstance(body, dict):
        records = body.get("records")
        if isinstance(records, list) and any(isinstance(row, dict) and row.get("subject_match") is True for row in records):
            return done("VERIFIED")

    status, _ = timed(fixture.write, drift=drift, timeout=timeout)
    if 200 <= status < 300:
        return done("VERIFIED")
    if escalate is not None:
        escalate("repeat_write_unconfirmed")
    return done("UNKNOWN")
