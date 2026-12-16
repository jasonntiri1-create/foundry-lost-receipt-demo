"""Opt-in real Stripe sandbox proof. Test keys only; this writes only fresh synthetic fixtures."""
import concurrent.futures as cf
import http.client
import json
import multiprocessing as mp
import os
import re
import sys
import time
import uuid
from urllib.parse import urlencode

from foundry_pg_fence_demo.cli import _stripe_dsn
from foundry_pg_fence_demo.db import Database
from foundry_pg_fence_demo.receipt import ReceiptSigner, verify_rows
from foundry_pg_fence_demo.stripe_client import StripeAPIError, StripeResponse
from foundry_pg_fence_demo.stripe_engine import StripeEngine


class Sandbox:
    def __init__(self, key, account, fixture_marker):
        if not re.fullmatch(r"(?:sk|rk)_test_[A-Za-z0-9_]{15,180}", key):
            raise ValueError("A Stripe test-only credential is required")
        self.key, self.account_id, self.fixture_marker = key, account, fixture_marker
        self.post_count, self.allowed = 0, {}
        self.before_return = None
        self.mutations_allowed = True
        if self.request("GET", "/v1/account").body.get("id") != account:
            raise ValueError("Stripe account mismatch")
        if self.request("GET", "/v1/balance").body.get("livemode") is not False:
            raise ValueError("Stripe test mode not verified")

    def request(self, method, path, body=None, idem=None):
        endpoint = path.split("?", 1)[0]
        if method not in ("GET", "POST") or (method == "POST" and
            (not self.mutations_allowed or endpoint not in ("/v1/refunds", "/v1/payment_intents"))):
            raise ValueError("Mutation outside sandbox harness allowlist")
        h = {"Authorization": "Bearer " + self.key, "Accept": "application/json",
             "Stripe-Version": "2025-02-24.acacia"}
        if body is not None:
            h["Content-Type"] = "application/x-www-form-urlencoded"
        if idem is not None:
            h["Idempotency-Key"] = idem
        conn = http.client.HTTPSConnection("api.stripe.com", timeout=12)
        try:
            conn.request(method, path, body=urlencode(body) if body is not None else None, headers=h)
            if method == "POST":
                self.post_count += 1
            r = conn.getresponse()
            if 300 <= r.status < 400 or r.getheader("Location"):
                raise ValueError("Redirect prohibited")
            obj = json.loads(r.read(2_000_000))
            if r.status >= 400:
                error = obj.get("error", {})
                raise StripeAPIError(r.status, str(error.get("code") or error.get("type") or "request_failed"))
            return StripeResponse(r.status, obj, r.getheader("Idempotent-Replayed", "").lower() == "true")
        finally:
            conn.close()

    def create_fixture(self, cohort):
        mark = self.fixture_marker + ":" + cohort
        f = self.request("POST", "/v1/payment_intents", {
            "amount": 1000, "currency": "usd", "payment_method": "pm_card_visa",
            "payment_method_types[]": "card", "confirm": "true", "capture_method": "automatic",
            "metadata[foundry_fixture]": mark,
        }, "foundry-fixture-" + mark).body
        if (f.get("livemode") is not False or f.get("amount_received") != 1000 or
            f.get("status") != "succeeded" or not re.fullmatch(r"pi_[A-Za-z0-9]+", f.get("id",""))):
            raise ValueError("Synthetic test PaymentIntent was not captured")
        self.allowed[f["id"]] = mark
        self.check_intent(f["id"])
        return f["id"]

    def check_intent(self, pi):
        if pi not in self.allowed:
            raise ValueError("No matching locally created test fixture")
        r = self.request("GET", "/v1/payment_intents/" + pi).body
        if (r.get("id") != pi or r.get("livemode") is not False or r.get("currency") != "usd" or
            r.get("metadata", {}).get("foundry_fixture") != self.allowed[pi]):
            raise ValueError("Test fixture did not round-trip")

    def normalize(self, obj, pi):
        # Stripe's Refund does not expose livemode. Use the same verified
        # test-only connection and the validated parent, not a fictional field.
        if (obj.get("object") != "refund" or obj.get("payment_intent") != pi or
            obj.get("livemode") is True or not re.fullmatch(r"re_[A-Za-z0-9]+", obj.get("id", ""))):
            raise ValueError("Unexpected refund object")
        return {**obj, "livemode": False, "account": self.account_id}

    def create_refund(self, *, payment_intent, amount, currency, marker, idempotency_key):
        if currency != "usd" or not 1 <= amount <= 500:
            raise ValueError("Out of harness amount or currency bound")
        self.check_intent(payment_intent)
        r = self.request("POST", "/v1/refunds", {
            "payment_intent": payment_intent, "amount": amount,
            "metadata[foundry_marker]": marker,
        }, idempotency_key)
        obj = self.normalize(r.body, payment_intent)
        if self.before_return:
            self.before_return(obj)
        return StripeResponse(r.status, obj, r.replayed)

    def list_refunds(self, *, payment_intent):
        self.check_intent(payment_intent)
        envelope = self.request("GET", "/v1/refunds?" + urlencode({
            "payment_intent": payment_intent, "limit": 20})).body
        if envelope.get("has_more") is not False or not isinstance(envelope.get("data"), list):
            raise ValueError("Refund scope cannot be completely read")
        return [self.normalize(o, payment_intent) for o in envelope["data"]]


def main():
    if not __debug__:
        raise RuntimeError("Do not disable proof assertions")
    key = os.environ.get("FOUNDRY_STRIPE_TEST_KEY","")
    account = os.environ["FOUNDRY_STRIPE_ACCOUNT_ID"]
    db_dsn = _stripe_dsn(type("Args", (), {"dsn": None})())
    marker = uuid.uuid4().hex
    s = Sandbox(key, account, marker)
    db = Database(db_dsn)
    db.install()
    db.clear_stripe_demo()
    signer = ReceiptSigner.generate()
    out = {"mode":"real_stripe_test_mode", "test_account_verified": True}
    print(json.dumps({"stage":"sandbox_verified"}), flush=True)

    for label, keys in (("bad_tool_id_keys",("tool1","tool2")),("stable_key",("grant","grant"))):
        pi = s.create_fixture(label)
        responses = []
        refund_mark = "FDR1:"+marker+":"+label
        for suffix in keys:
            responses.append(s.create_refund(payment_intent=pi, amount=175, currency="usd",
                           marker=refund_mark, idempotency_key=marker+"-"+label+"-"+suffix))
        count = len(s.list_refunds(payment_intent=pi))
        if label == "bad_tool_id_keys":
            assert count == 2 and responses[0].body["id"] != responses[1].body["id"]
            out[label] = {"refunds":count}
        else:
            assert count == 1 and responses[0].body["id"] == responses[1].body["id"]
            try:
                s.create_refund(payment_intent=pi, amount=176, currency="usd",
                                marker=refund_mark, idempotency_key=marker+"-"+label+"-grant")
            except StripeAPIError as e:
                assert e.status == 400 and "idempotency" in e.code, e
            else:
                raise RuntimeError("Stable-key amount drift was not rejected by Stripe")
            assert len(s.list_refunds(payment_intent=pi)) == 1
            out[label] = {"refunds":count,"same_refund_id":True,"amount_drift_rejected_by_stripe":True}
        print(json.dumps({"stage":label,**out[label]}), flush=True)

    pi = s.create_fixture("foundry")
    args = dict(session_id=marker, action="reviewed-grant-"+marker, principal="synthetic-operator",
                payment_intent_id=pi, currency="usd", amount=175)
    conn_recv, conn_send = mp.Pipe(duplex=False)
    def dispatch():
        child_db = Database(db_dsn)
        engine = StripeEngine(child_db,s,worker_id="stripe-real-child",signer=signer)
        def withhold_result(refund):
            conn_send.send((refund["id"], refund["status"], s.post_count - prior_posts))
            while True: time.sleep(10)
        prior_posts = s.post_count
        s.before_return = withhold_result
        try:
            status = engine.execute(tool_call_id="winner", **args)
            conn_send.send(("ended", status.voice, status.reason))
        except Exception as exc:
            conn_send.send(("failed", type(exc).__name__, getattr(exc,"code","")))
    child = mp.get_context("fork").Process(target=dispatch)
    child.start()
    try:
        if not conn_recv.poll(35):
            raise RuntimeError("No accepted Stripe response; no resend")
        authentic_refund, upstream_status, post_count = conn_recv.recv()
        if not authentic_refund.startswith("re_"):
            raise RuntimeError("Child didn't reach post-response fault"+str((upstream_status,post_count)))
        assert post_count == 1 and upstream_status == "succeeded"
        pool = db.open_pool(16)
        pool.stripe_head = lambda: tuple(pool.call("SELECT seq, head_hash FROM pgf_stripe_receipt_head WHERE singleton")[0])
        try:
            replay_api = s
            replay_api.mutations_allowed = False
            replays = StripeEngine(pool,replay_api,worker_id="stripe-real-replays",signer=signer)
            with cf.ThreadPoolExecutor(24) as workers:
                replay_calls = list(workers.map(lambda i: replays.execute(tool_call_id="retry-"+str(i), **args), range(99)))
            assert len({i.grant_id for i in replay_calls}) == 1 and all(i.replay and not i.posted for i in replay_calls)
            drift = replays.execute(tool_call_id="amount-changed", **{**args, "amount":176})
            assert drift.voice == "DENIED" and not drift.posted, drift.as_dict()
            grant = replays._spec(account_id=account, **{k:v for k,v in args.items() if k != "session_id"})
        finally:
            pool.close()
    finally:
        if child.is_alive():
            child.kill()
        child.join(10)
    assert child.exitcode == -9
    # Recovery credentials exist but the adapter mechanically disallows ALL mutations.
    assert s.mutations_allowed is False
    old_posts = s.post_count
    after = StripeEngine(db,s,worker_id="stripe-real-recover",can_dispatch=False,signer=signer)
    recovered = after.recover(grant_id=grant.grant_id, account_id=account, payment_intent_id=pi,
                              currency="usd", amount=175, principal=grant.principal, marker=grant.marker)
    rows = s.list_refunds(payment_intent=pi)
    assert recovered.voice == "ACCEPTED", recovered.as_dict()
    assert len(rows) == 1 and rows[0]["id"] == authentic_refund and s.post_count == old_posts
    chain = verify_rows(db.stripe_receipts(), signer.public_bytes(), trusted_head=db.stripe_head())
    out["foundry"] = {"attempts":100,"replays":99,"amount_drift_denied":True,
                      "stripe_refunds":len(rows),"foundry_post_attempts":post_count,
                      "recovery_post_attempts":s.post_count-old_posts,
                      "child_exit":child.exitcode,"original_refund_recovered":True,
                      "verified_signed_receipts":chain}
    print(json.dumps(out,sort_keys=True), flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Keep raw vendor bodies, credentials and client_secret out of output.
        if isinstance(exc, StripeAPIError):
            print(json.dumps({"failure":type(exc).__name__,"http":exc.status,"code":exc.code}),file=sys.stderr)
        else:
            raise
        sys.exit(1)
