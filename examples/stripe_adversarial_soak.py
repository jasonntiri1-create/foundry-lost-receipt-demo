"""Opt-in: 1,000 Foundry decisions against real Stripe test objects only."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
import json
import multiprocessing as mp
import os
import re
from pathlib import Path
import sys
from threading import Lock
from time import monotonic, sleep
import uuid

from psycopg.conninfo import conninfo_to_dict
from stripe_real_proof import Sandbox
from foundry_pg_fence_demo.cli import _stripe_dsn
from foundry_pg_fence_demo.db import Database
from foundry_pg_fence_demo.receipt import ReceiptSigner, verify_rows
from foundry_pg_fence_demo.stripe_client import StripeAPIError
from foundry_pg_fence_demo.stripe_engine import StripeEngine

class PacedSandbox(Sandbox):
    timeout = 40.0

    def __init__(self, key, account, marker):
        self._pace = Lock()
        self._next = 0.0
        self._post = Lock()
        self.refund_posts = 0
        self.reads = 0
        super().__init__(key, account, marker)

    def request(self, method, path, body=None, idem=None):
        with self._pace:
            sleep(max(0.0, self._next - monotonic()))
            self._next = monotonic() + .125
            if method == "GET":
                self.reads += 1
        if method == "POST" and path == "/v1/refunds":
            # The winning child has its own transport; this is a tripwire,
            # not the engine's concurrency control.
            with self._post:
                self.refund_posts += 1
                if self.refund_posts > 1:
                    raise RuntimeError("Second refund POST attempted; stopped before Stripe")
        return super().request(method, path, body, idem)

    def refund_page(self, *, payment_intent):
        return self.list_refunds(payment_intent=payment_intent), True

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--confirm-test-only", action="store_true", required=True)
    p.add_argument("--cohorts", type=int, choices=range(1, 11), default=10)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    if not __debug__ or not sys.platform.startswith("linux"):
        p.error("Linux with assertions enabled is required")
    if os.environ.get("PGHOSTADDR") or os.environ.get("PGSERVICE"):
        p.error("environment-based PostgreSQL routing overrides are not supported")
    dsn = _stripe_dsn(argparse.Namespace(dsn=None))
    cfg = conninfo_to_dict(dsn)
    db = Database(dsn)
    with db.connect() as conn:
        settings = conn.execute("""SELECT current_database(), current_setting('server_version_num'),
            current_setting('fsync'),current_setting('synchronous_commit'),
            current_setting('full_page_writes'), inet_server_addr()""").fetchone()
        if (settings[:5] != (cfg["dbname"],"160002","on","on","on")
                or settings[5] is not None and not settings[5].is_loopback):
            p.error("fresh, local PostgreSQL 16.2 with full durability is required")
        if conn.execute("SELECT to_regclass('public.pgf_stripe_grants')").fetchone()[0]:
            p.error("fresh database required; nothing is reset")
    key = os.environ.get("FOUNDRY_STRIPE_TEST_KEY", "")
    account = os.environ.get("FOUNDRY_STRIPE_ACCOUNT_ID", "")
    if not re.fullmatch(r"(?:sk|rk)_test_[A-Za-z0-9_]{15,180}", key):
        p.error("a test-only credential must be injected through FOUNDRY_STRIPE_TEST_KEY")
    if not re.fullmatch(r"acct_[A-Za-z0-9]+", account):
        p.error("an explicit test account must be set through FOUNDRY_STRIPE_ACCOUNT_ID")
    run_id = uuid.uuid4().hex
    signer = ReceiptSigner.generate()
    with args.out.open("x", encoding="utf-8") as out:
        # Constructor refuses non-test credentials and verifies account + balance.
        # Use a fresh object per cohort because the dispatch tripwire is per grant.
        db.install()
        for cohort in range(1, args.cohorts + 1):
            api = PacedSandbox(key, account, f"{run_id}:{cohort}")
            pi = api.create_fixture("adversarial")
            binding = dict(session_id=f"{run_id}:{cohort}", action=f"refund:{run_id}:{cohort}",
                           principal="synthetic-operator", payment_intent_id=pi,
                           currency="usd", amount=175, approved_amount=175)
            parent, child_pipe = mp.get_context("fork").Pipe(duplex=False)

            def dispatch():
                engine = StripeEngine(Database(dsn), api, worker_id=f"dispatch:{cohort}", signer=signer)
                def lose_response(refund):
                    assert api.refund_posts == 1
                    child_pipe.send(("accepted", refund["id"], refund["status"], api.refund_posts))
                    while True:
                        sleep(60)
                api.before_return = lose_response
                try:
                    result = engine.execute(tool_call_id="winner", **binding)
                    child_pipe.send(("unexpected_result", result.voice, result.reason))
                except BaseException as e:
                    child_pipe.send(("worker_error", type(e).__name__, getattr(e,"status",None)))

            worker = mp.get_context("fork").Process(target=dispatch)
            start = monotonic()
            worker.start()
            child_pipe.close()
            try:
                if not parent.poll(55):
                    raise RuntimeError("No verified test refund response; stop without resending")
                evidence = parent.recv()
                assert evidence[0] == "accepted" and evidence[2:] == ("succeeded",1), evidence[0]
                winner_id = evidence[1]
                # Don't allow replay or recovery to touch the write path even if
                # a regression calls it. Count invariant violations before I/O.
                api.mutations_allowed = False
                replay_engine = StripeEngine(db,api,worker_id=f"replay:{cohort}",signer=signer)
                def replay(i):
                    changed = i >= 79
                    result = replay_engine.execute(tool_call_id=f"attempt-{i}", **{
                        **binding, "amount": 176 if changed else 175,
                    })
                    if changed:
                        assert result.voice == "DENIED" and result.reason == "APPROVAL_INTENT_MISMATCH"
                    else:
                        assert result.replay and result.voice == "PENDING_VERIFY"
                    assert not result.posted
                    return "drift_denied" if changed else "replay_pending"
                with ThreadPoolExecutor(max_workers=16) as pool:
                    counts = Counter(pool.map(replay,range(99)))
            finally:
                if worker.is_alive():
                    worker.kill()
                worker.join(10)
                parent.close()
            assert worker.exitcode == -9 and api.refund_posts == 0
            spec = replay_engine._spec(action=binding["action"],account_id=account,payment_intent_id=pi,
                                        currency="usd",amount=175,principal=binding["principal"])
            recover = StripeEngine(db,api,worker_id=f"recover:{cohort}",can_dispatch=False,signer=signer)
            sleep(.27)
            result = recover.recover(grant_id=spec.grant_id,account_id=account,payment_intent_id=pi,
                                     currency="usd",amount=175,principal=spec.principal,marker=spec.marker)
            records = api.list_refunds(payment_intent=pi)
            assert result.voice == "ACCEPTED" and api.refund_posts == 0
            assert len(records) == 1 and records[0]["id"] == winner_id
            receipts = verify_rows(db.stripe_receipts(),signer.public_bytes(),trusted_head=db.stripe_head())
            assert receipts["count"] == 2*cohort
            row = dict(cohort=cohort,decisions=100,provider_refunds=1,dispatch_posts=1,
                       recovery_posts=0,worker_sigkilled=True,original_refund_recovered=True,
                       test_account_verified=True,receipt_count=receipts["count"],
                       total_s=round(monotonic()-start,3),**counts)
            out.write(json.dumps(row,sort_keys=True)+"\n")
            out.flush()
            print(json.dumps(row,sort_keys=True),flush=True)

if __name__ == "__main__":
    try:
        main()
    except StripeAPIError as exc:
        print(json.dumps({"stopped": "stripe_api_error", "status": exc.status}), file=sys.stderr)
        sys.exit(1)
