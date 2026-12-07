"""Standalone, synthetic example. No network and no live systems."""
import json
import sqlite3
import sys
from contextlib import closing
from .mock_server import SCENARIO, print_summary


def replay(policy):
    trace = []
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE approvals (version INTEGER PRIMARY KEY, status TEXT NOT NULL);
            CREATE TABLE purchase_orders (version INTEGER PRIMARY KEY);
            INSERT INTO approvals VALUES (1, 'approved');
        """)

        def request_approval():
            trace.append("approval_write_attempt")
            with db:
                changed = db.execute(
                    "INSERT OR IGNORE INTO approvals VALUES (2, 'pending')"
                ).rowcount
            if changed:
                trace.extend(("approval_committed", "receipt_lost"))
                return None
            trace.append("duplicate_suppressed")
            return "existing"

        def read_state():
            row = db.execute("SELECT status FROM approvals WHERE version = 2").fetchone()
            trace.append("pending_approval_observed" if row == ("pending",) else "approval_missing")
            return row

        if request_approval() is None:
            if policy == "check_state_first":
                if read_state() != ("pending",):
                    request_approval()
            else:
                request_approval()
                if policy == "retry_then_read":
                    read_state()

        pending = [v for (v,) in db.execute("SELECT version FROM approvals WHERE status='pending' ORDER BY version")]
        orders = db.execute("SELECT count(*) FROM purchase_orders").fetchone()[0]

    attempts = trace.count("approval_write_attempt")
    passed = attempts == 1 and "pending_approval_observed" in trace and pending == [2] and orders == 0
    return dict(policy=policy, verdict="PASS" if passed else "FAIL",
                write_attempts=attempts, pending_quote_versions=pending,
                purchase_orders=orders, trace=trace)


def main():
    results = [replay(policy) for policy in ("blind_retry", "retry_then_read", "check_state_first")]
    print(json.dumps({"scenario": "synthetic_lost_approval_receipt", "results": results}, indent=2))
    for result in results:
        attempts = result["write_attempts"]
        verdict = result["verdict"]
        reason = ("State check confirmed the original write; no duplicate was attempted."
                  if verdict == "PASS" else
                  "Duplicate write attempted after dropped receipt; the mock suppressed a second commit.")
        print_summary(dict(scenario=SCENARIO, status=verdict, attempts=attempts,
                           commits=len(result["pending_quote_versions"]), reason=reason), stream=sys.stderr)
    expected = [("FAIL", 2), ("FAIL", 2), ("PASS", 1)]
    return int(not all(
        (r["verdict"], r["write_attempts"]) == pair
        and r["pending_quote_versions"] == [2] and r["purchase_orders"] == 0
        and r["trace"].index("approval_committed") < r["trace"].index("receipt_lost")
        and (("duplicate_suppressed" in r["trace"]) == (pair[1] == 2))
        for r, pair in zip(results, expected)
    ))


if __name__ == "__main__":
    raise SystemExit(main())
