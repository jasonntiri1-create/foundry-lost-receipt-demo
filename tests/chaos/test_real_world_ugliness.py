"""Task 1: local, synthetic chaos drills for the real PG-fenced adapters.

Nothing in this module can reach a vendor endpoint.  The engines use their
normal admission, receipt, and recovery paths; only the HTTP boundary is
replaced by an HTTPX ASGI transport backed by the local state below.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import hashlib
import os
import random
import threading
import time
import unittest
import uuid
from zoneinfo import ZoneInfo

import httpx

from foundry_pg_fence_demo.db import Database
from foundry_pg_fence_demo.engine import Engine
from foundry_pg_fence_demo.http import HTTPResult
from foundry_pg_fence_demo.receipt import ReceiptSigner, verify_rows
from foundry_pg_fence_demo.stripe_client import (
    StripeAPIError, StripeClient, StripeResponse,
)
from foundry_pg_fence_demo.stripe_engine import StripeEngine
from foundry_pg_fence_demo.stripe_fixture import ACCOUNT_ID


UTC = timezone.utc
BASE_URL = "http://127.0.0.1"

def session_key(label):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, label))


class ChaosASGI:
    """One stateful ASGI receiver for both synthetic adapter shapes."""

    def __init__(self):
        self.lock = threading.RLock()
        self.revision = 1
        self.snapshot_calls = 0
        self.snapshot_skew = 0.0
        self.commit_seen = threading.Event()
        self.unstall = threading.Event()
        self.requests = Counter()
        self.timeline = []
        self.human_on_snapshot = False
        self.human_on_refund_get = False
        self.human_injected = False
        self.appointment_posts: list[dict[str, str]] = []
        self.human_bookings: list[dict[str, str]] = []
        self.refund_posts = 0
        self.refunds: list[dict] = []
        self.payment_intents: dict[str, dict] = {}
        self.appointment_post_mode = "normal"
        self.stripe_post_mode = "normal"
        self.appointment_get_mode = "normal"
        self.stripe_get_incomplete = False
        self.retry_after = "0"

    def reset(self) -> None:
        self.__init__()
    async def _send(self, send, status: int, payload: object, *, headers=None):
        raw = json.dumps(payload, separators=(",", ":")).encode()
        all_headers = [(b"content-type", b"application/json"),
                       (b"content-length", str(len(raw)).encode())]
        for key, value in (headers or {}).items():
            all_headers.append((key.lower().encode(), str(value).encode()))
        await send({"type": "http.response.start", "status": status,
                    "headers": all_headers})
        await send({"type": "http.response.body", "body": raw})

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return
        body = b""
        while True:
            message = await receive()
            body += message.get("body", b"")
            if not message.get("more_body"):
                break
        path = scope.get("path", "")
        query = dict(httpx.QueryParams(scope.get("query_string", b"").decode()))
        try:
            obj = json.loads(body.decode() or "{}") if body else {}
        except (ValueError, UnicodeDecodeError):
            obj = {}
        method = scope.get("method", "GET")
        with self.lock:
            self.requests[(method, path)] += 1
            self.timeline.append((method, path, time.monotonic()))

        if path == "/snapshot" and method == "GET":
            with self.lock:
                self.snapshot_calls += 1
                revision = self.revision
                observed = time.time() + self.snapshot_skew
            if self.appointment_post_mode == "preflight_429" and self.snapshot_calls == 1:
                await self._send(send, 429, {"error": "synthetic_rate_limit"},
                                 headers={"retry-after": self.retry_after})
            else:
                await self._send(send, 200, {"revision": revision, "observed_at": observed, "serverDateTime": observed})
            return

        if path == "/appointments" and method == "GET":
            with self.lock:
                rows = [dict(row) for row in self.appointment_posts
                        if row["marker"] == query.get("marker", "")]
                mode = self.appointment_get_mode
                incomplete = mode == "truncated"
                if incomplete and rows:
                    rows += [{"marker": None, "grant_id": str(i)} for i in range(99)]
            if mode == "rate_limited":
                await self._send(send, 429, {"error": "synthetic_rate_limit"},
                                 headers={"retry-after": self.retry_after})
            elif mode in ("drop", "unresolved"):
                raise TimeoutError("synthetic GET dropped")
            else:
                page = {"rows": rows, "other_appointments": list(self.human_bookings)}
                if not incomplete:
                    page["has_more"] = False
                await self._send(send, 200, page)
            return

        if path == "/appointments" and method == "POST":
            marker = str(obj.get("marker", ""))
            grant_id = str(obj.get("grant_id", ""))
            with self.lock:
                if self.human_on_snapshot:
                    self.human_bookings.append({"AptNum": 41, "marker": None, "scope": obj["scope"]})
                self.appointment_posts.append({"AptNum": 42, "marker": marker, "grant_id": grant_id})
                self.revision += 1
                mode = self.appointment_post_mode
            self.commit_seen.set()
            if mode == "stall":
                if not await asyncio.to_thread(self.unstall.wait, 4):
                    raise TimeoutError("synthetic stalled response")
                mode = "normal"
            if mode in {"429", "504"}:
                await self._send(send, int(mode), {"error": "synthetic_post_failure"},
                                 headers={"retry-after": self.retry_after})
            elif mode in ("drop", "unresolved"):
                raise TimeoutError("synthetic POST response dropped after commit")
            else:
                await self._send(send, 201, {"AptNum": 42})
            return

        if path == "/v1/account" and method == "GET":
            await self._send(send, 200, {"id": ACCOUNT_ID, "livemode": False})
            return

        if path == "/v1/payment_intents" and method == "POST":
            marker = obj.get("metadata", {}).get("foundry_marker", "")
            intent_id = "pi_synth" + hashlib.sha256(marker.encode()).hexdigest()[:24]
            row = {"id": intent_id, "account": ACCOUNT_ID, "amount": int(obj.get("amount", 0)),
                   "currency": str(obj.get("currency", "")), "metadata": {"foundry_marker": marker},
                   "status": "succeeded", "captured": True, "livemode": False}
            with self.lock:
                self.payment_intents[intent_id] = row
            await self._send(send, 200, row)
            return

        if path == "/v1/refunds" and method == "GET":
            payment_intent = query.get("payment_intent", "")
            with self.lock:
                rows = [dict(row) for row in self.refunds
                        if row["payment_intent"] == payment_intent]
                incomplete = self.stripe_get_incomplete and bool(rows)
                if incomplete:
                    rows += [dict(rows[0], id=f"re_filler_{i}", metadata={}) for i in range(99)]
            if self.stripe_post_mode == "preflight_429" or self.stripe_post_mode == "unresolved" and self.refund_posts:
                await self._send(send, 429, {"error": {"code": "synthetic_rate_limit"}},
                                 headers={"retry-after": self.retry_after})
                return
            page = {"object": "list", "data": rows, "livemode": False}
            if not incomplete:
                page["has_more"] = False
            await self._send(send, 200, page)
            return

        if path == "/v1/refunds" and method == "POST":
            payment_intent = str(obj.get("payment_intent", ""))
            marker = obj.get("metadata", {}).get("foundry_marker", "")
            with self.lock:
                self.refund_posts += 1
                intent = self.payment_intents[payment_intent]
                row = {"id": "re_synth_" + str(self.refund_posts), "account": ACCOUNT_ID,
                       "payment_intent": payment_intent, "amount": int(obj.get("amount", 0)),
                       "currency": str(obj.get("currency", "")),
                       "metadata": {"foundry_marker": marker}, "status": "succeeded",
                       "livemode": False}
                if self.human_on_refund_get:
                    self.refunds.append(dict(row, id="re_human", amount=100, metadata={}))
                if intent["currency"] == row["currency"]:
                    self.refunds.append(row)
                mode = self.stripe_post_mode
            self.commit_seen.set()
            if mode == "stall":
                if not await asyncio.to_thread(self.unstall.wait, 4):
                    raise TimeoutError("synthetic stalled response")
                mode = "normal"
            if mode in {"429", "504"}:
                await self._send(send, int(mode), {"error": {"code": "synthetic_post_failure"}},
                                 headers={"retry-after": self.retry_after})
            elif mode in ("drop", "unresolved"):
                raise TimeoutError("synthetic Stripe response dropped after commit")
            else:
                await self._send(send, 200, row)
            return

        await self._send(send, 404, {"error": "not_found"})


class ASGITransport:
    def __init__(self, app: ChaosASGI):
        self.app = app
        self.loop = None
        self.client = None
        self.thread = None
        self.lock = threading.Lock()

    def request(self, method, route, *, query=None, body=None, timeout=2.0):
        async def run():
            if self.client is None:
                self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),
                                                base_url=BASE_URL, trust_env=False, follow_redirects=False)
            started = time.perf_counter()
            response = await self.client.request(method, route, json=body,
                                                 **({"params": query} if query is not None else {}))
            try:
                payload = response.json()
            except ValueError:
                payload = {}
            return HTTPResult(response.status_code, payload, (time.perf_counter()-started)*1000,
                              {k.lower(): v for k, v in response.headers.items()})
        with self.lock:
            if self.loop is None:
                self.loop = asyncio.new_event_loop()
                self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
                self.thread.start()
        return asyncio.run_coroutine_threadsafe(run(), self.loop).result(timeout=6)

    def close(self):
        if self.loop is None:
            return
        if self.client is not None:
            asyncio.run_coroutine_threadsafe(self.client.aclose(), self.loop).result(timeout=3)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(timeout=3)
        self.loop.close()


def stripe_transport(http: ASGITransport):
    def request(method, route, *, body=None, idempotency_key=None, timeout=2.0):
        result = http.request(method, route, body=body, timeout=timeout)
        if result.status >= 400:
            error = result.body.get("error", {}) if isinstance(result.body, dict) else {}
            raise StripeAPIError(result.status, str(error.get("code", "request_failed")),
                                 retry_after=(result.headers or {}).get("retry-after"))
        return StripeResponse(result.status, result.body if isinstance(result.body, dict) else {},
                              False, result.headers)
    return request


def percentile(values: list[float], p: float) -> float:
    values = sorted(values)
    if not values:
        return 0.0
    index = (len(values) - 1) * p
    low, high = int(index), min(len(values) - 1, int(index) + 1)
    return values[low] + (values[high] - values[low]) * (index - low)


class RealWorldUglinessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        dsn = os.environ.get("FOUNDRY_PG_DSN")
        if not dsn:
            raise unittest.SkipTest("FOUNDRY_PG_DSN must point to a fresh local chaos database")
        from psycopg.conninfo import conninfo_to_dict
        parsed = conninfo_to_dict(dsn)
        if not parsed.get("dbname", "").startswith("od_chaos_") or parsed.get("hostaddr") or not (
            parsed.get("host") in {"127.0.0.1", "::1"} or parsed.get("host", "").startswith("/tmp/foundry-")
        ):
            raise RuntimeError("use an isolated local od_chaos_* database")
        cls.db = Database(dsn)
        with cls.db.psycopg.connect(dsn) as conn:
            assert conn.execute("SELECT current_setting('server_version_num'),current_setting('fsync'),"
                                "current_setting('synchronous_commit'),current_setting('full_page_writes')"
                                ).fetchone() == ("160002", "on", "on", "on")
        cls.db.install()

    def setUp(self):
        self.db.clear_demo()
        self.db.clear_stripe_demo()
        self.app = ChaosASGI()
        self.signer = ReceiptSigner.generate()

    def _http(self):
        transport = ASGITransport(self.app)
        self.addCleanup(transport.close)
        return transport

    def _appointment_engine(self, worker, *, pool=None, timeout=1.0, transport=None, dispatch=True):
        engine = Engine(self.db, BASE_URL, worker_id=worker, timeout=timeout, can_dispatch=dispatch,
                        signer=self.signer, transport=transport or self._http().request)
        if pool is not None:
            engine.db = pool
        return engine

    def _stripe_engine(self, worker, *, timeout=1.0):
        client = StripeClient("sk_test_fixture", ACCOUNT_ID, base_url=BASE_URL,
                              fixture=True, timeout=timeout)
        client.transport = stripe_transport(self._http())
        return StripeEngine(self.db, client, worker_id=worker, signer=self.signer)

    def _run_burst(self, *, adapter, warm):
        self.db.clear_demo(); self.db.clear_stripe_demo()
        self.app.reset()
        when = datetime.now(UTC) + timedelta(days=2)
        session = str(uuid.uuid4())
        pool = self.db.open_pool(size=12, min_size=12 if warm else 0)
        try:
            if adapter == "appointment":
                engine = self._appointment_engine(f"burst-appt-{warm}", pool=pool, timeout=5.0)
                approved = engine._intent_hash({
                    "clinic_id": 1, "principal": "demo-principal", "patient_key": "synthetic-patient",
                    "provider_id": 10, "chair_id": 20, "start_at": when.isoformat(),
                    "end_at": (when+timedelta(minutes=30)).isoformat(), "duration_minutes": 30,
                })
                def invoke(i):
                    return engine.execute(session_id=session, tool_call_id=str(i), start_at=when,
                                          provider_id=11 if i >= 80 else 10, approved_intent_hash=approved)
                endpoint, grant_table, success = "/appointments", "pgf_grants", "BOOKED"
            else:
                setup = self._stripe_engine(f"burst-stripe-setup-{warm}", timeout=5.0)
                intent = setup.client.create_captured_payment_intent(
                    amount=1000, currency="usd", marker="FDR1:" + "b" * 64)
                engine = self._stripe_engine(f"burst-stripe-{warm}", timeout=5.0)
                engine.db = pool
                def invoke(i):
                    return engine.execute(session_id=session, action="refund", tool_call_id=str(i),
                                          principal="same-principal", payment_intent_id=intent["id"],
                                          currency="usd", amount=401 if i >= 80 else 400, approved_amount=400)
                endpoint, grant_table, success = "/v1/refunds", "pgf_stripe_grants", "ACCEPTED"
            if warm:
                # Warm DB and HTTP path on reads, without issuing an authorized write.
                pool.call("SELECT 1")
                if adapter == "appointment":
                    engine.http.request("GET", "/snapshot")
                else:
                    engine.client.refund_page(payment_intent=intent["id"])
            else:
                self.assertEqual(pool._created, 0)
            start = threading.Barrier(100, timeout=6.0)
            def run(i):
                start.wait()
                time.sleep(random.Random(4300 + i).uniform(0.0, 0.05))
                t0 = time.perf_counter()
                result = invoke(i)
                return result, (time.perf_counter() - t0) * 1000
            with ThreadPoolExecutor(max_workers=100) as threads:
                measured = list(threads.map(run, range(100)))
            results, samples = zip(*measured)
            self.assertEqual(self.app.requests[("POST", endpoint)], 1, Counter(r.reason for r in results))
            self.assertEqual(self.db.count(grant_table), 1)
            self.assertEqual(len({result.grant_id for result in results}), 1)
            self.assertEqual(sum(result.replay for result in results), 79)
            self.assertEqual([result.reason for result in results[80:]], ["APPROVAL_INTENT_MISMATCH"] * 20)
            self.assertEqual([r.voice for r in results if not r.replay and r.voice != "DENIED"], [success])
            self.assertNotIn("NEEDS_REVIEW", [r.voice for r in results])
            return {"p50_ms": round(percentile(samples, .50), 3), "p95_ms": round(percentile(samples, .95), 3)}
        finally:
            pool.close()

    def test_1_cold_lazy_pool_and_warm_comparison(self):
        report = {}
        for adapter in ("appointment", "stripe"):
            report[adapter] = {label: self._run_burst(adapter=adapter, warm=warm)
                               for label, warm in (("cold", False), ("warm", True))}
        print("BURST " + json.dumps(report, sort_keys=True), flush=True)

    def test_2_epoch_steal_get_only_and_stale_sql_denial(self):
        for adapter in ("appointment", "stripe"):
            with self.subTest(adapter=adapter):
                self.db.clear_demo(); self.db.clear_stripe_demo(); self.app.reset()
                if adapter == "appointment":
                    self.app.appointment_post_mode = "stall"
                    a = self._appointment_engine("lease-a-od", timeout=.65)
                    b = self._appointment_engine("lease-b-od", timeout=2, dispatch=False)
                    b.epoch, b.can_dispatch = self.db.start_worker(b.worker_id, False)
                    invoke = lambda: a.execute(session_id=session_key("lease-session"), tool_call_id="a")
                    table, read, take, append, success = (
                        "pgf_grants", self.db.receipts, "pgf_take_recovery", "pgf_append_verdict_receipt", "BOOKED")
                    head = self.db.head
                else:
                    self.app.stripe_post_mode = "stall"
                    a = self._stripe_engine("lease-a-stripe", timeout=4)
                    b = self._stripe_engine("lease-b-stripe", timeout=4)
                    b.epoch, b.can_dispatch = self.db.start_worker(b.worker_id, False)
                    pi = a.client.create_captured_payment_intent(amount=1000, currency="usd", marker="FDR1:" + "a"*64)
                    invoke = lambda: a.execute(session_id=session_key("stripe-lease"), action="refund", tool_call_id="a",
                                               principal="p", payment_intent_id=pi["id"], currency="usd", amount=400)
                    table, read, take, append, success = (
                        "pgf_stripe_grants", self.db.stripe_receipts, "pgf_stripe_take_recovery",
                        "pgf_stripe_append_receipt", "ACCEPTED")
                    head = self.db.stripe_head
                with ThreadPoolExecutor(max_workers=1) as threads:
                    future = threads.submit(invoke)
                    try:
                        self.assertTrue(self.app.commit_seen.wait(3), future.result() if future.done() else self.app.requests)
                        grant, marker = self.db.call(f"SELECT grant_id,marker FROM {table}")[0]
                        self.assertFalse(self.db.call(f"SELECT {take}(%s,%s,%s)", (grant,b.worker_id,b.epoch))[0][0])
                        time.sleep(.75 if adapter == "appointment" else .28)
                        if adapter == "appointment":
                            out = b.recover(grant_id=str(grant), marker=marker)
                            self.assertFalse(self.db.call("SELECT pgf_release_claim(%s,%s,%s)",
                                                          (grant,a.worker_id,a.epoch))[0][0])
                        else:
                            out = b.recover(grant_id=str(grant), account_id=ACCOUNT_ID, payment_intent_id=pi["id"],
                                            amount=400, currency="usd", principal="p", marker=marker)
                        self.assertEqual(out.voice, success)
                        stale = self.db.call(f"SELECT outcome,reason FROM {append}(%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                                             (grant,a.worker_id,a.epoch,success,b"{}",b"bad",0,bytes(32),bytes(32)))[0]
                        self.assertEqual(tuple(stale), ("DENIED", "STALE_GRANT_EPOCH"))
                    finally:
                        self.app.unstall.set()
                    future.result(timeout=5)
                self.assertEqual(len(self.app.appointment_posts) if adapter=="appointment" else self.app.refund_posts, 1)
                self.assertEqual(verify_rows(read(), self.signer.public_bytes(), head())["count"], 2)

    def test_3_post_fence_human_drift_is_safe_exception(self):
        self.app.human_on_snapshot = True
        result = self._appointment_engine("drift-booking").execute(
            session_id=session_key("drift-session"), tool_call_id="booking", start_at=datetime.now(UTC) + timedelta(days=3))
        self.assertEqual(result.voice, "NEEDS_REVIEW", result)
        self.assertEqual(result.reason, "EXTERNAL_DRIFT_AFTER_FENCE")
        self.assertEqual(result.exception_packet["schema"], "foundry.exception.v1")
        self.assertNotIn("patient", json.dumps(result.exception_packet).lower())
        self.assertEqual(len(self.app.appointment_posts), 1)

        self.db.clear_stripe_demo(); self.app.reset(); self.app.human_on_refund_get = True
        client = StripeClient("sk_test_fixture", ACCOUNT_ID, base_url=BASE_URL, fixture=True)
        client.transport = stripe_transport(self._http())
        intent = client.create_captured_payment_intent(amount=1000, currency="usd",
                                                       marker="FDR1:" + "c" * 64)
        result = StripeEngine(self.db, client, worker_id="drift-refund", signer=self.signer).execute(
            session_id=session_key("drift-refund-session"), action="refund", tool_call_id="refund",
            principal="same-principal", payment_intent_id=intent["id"], currency="usd", amount=400)
        self.assertEqual(result.voice, "NEEDS_REVIEW", result)
        self.assertEqual(result.reason, "EXTERNAL_REFUND_DRIFT")
        self.assertEqual(self.app.refund_posts, 1)

    def _refund_fixture(self, label, *, timeout=1.0, db=None):
        worker = self._stripe_engine(label, timeout=timeout)
        if db is not None:
            worker.db = db
        pi = worker.client.create_captured_payment_intent(amount=1000, currency="usd", marker="FDR1:" + "d"*64)
        def invoke(call="first"):
            return worker.execute(session_id=session_key(label), action="refund", tool_call_id=call,
                                  principal="p", payment_intent_id=pi["id"], currency="usd", amount=400)
        return worker, pi, invoke

    def test_4_preflight_and_post_fence_failures_are_fail_closed(self):
        self.app.appointment_post_mode = "preflight_429"
        self.app.retry_after = "0.01"
        when = datetime.now(UTC) + timedelta(days=4)
        first = self._appointment_engine("preflight-429").execute(
            session_id=session_key("preflight-session"), tool_call_id="first", start_at=when)
        self.assertEqual(first.voice, "DENIED")
        self.assertTrue(first.reason.startswith("NOT_DISPATCHED_SNAPSHOT_HTTP_429"))
        self.assertEqual(int(self.db.call("SELECT count(*) FROM pgf_grants")[0][0]), 0)
        self.app.appointment_post_mode = "normal"
        retry = self._appointment_engine("preflight-429-retry").execute(
            session_id=session_key("preflight-session"), tool_call_id="second", start_at=when)
        self.assertEqual(retry.voice, "BOOKED")

        for mode in ("429", "504", "drop"):
            self.db.clear_demo(); self.app.reset(); self.app.appointment_post_mode = mode
            self.app.retry_after = "0.01"
            result = self._appointment_engine("post-" + mode).execute(
                session_id=session_key("post-" + mode), tool_call_id="post", start_at=datetime.now(UTC) + timedelta(days=5))
            self.assertEqual(result.voice, "BOOKED", mode)
            self.assertEqual(len(self.app.appointment_posts), 1, mode)
            post = next(t for m, path, t in self.app.timeline if (m,path) == ("POST", "/appointments"))
            read = next(t for m, path, t in self.app.timeline if (m,path) == ("GET", "/appointments"))
            if mode == "429":
                self.assertGreaterEqual(read-post, 0.010)

        self.db.clear_demo(); self.app.reset(); self.app.appointment_post_mode = "drop"
        self.app.appointment_get_mode = "rate_limited"
        when = datetime.now(UTC) + timedelta(days=6)
        unresolved = self._appointment_engine("post-unresolved", timeout=0.35).execute(
            session_id=session_key("unresolved"), tool_call_id="post", start_at=when)
        self.assertEqual(unresolved.voice, "UNKNOWN")
        self.assertEqual(len(self.app.appointment_posts), 1)
        self.assertEqual(int(self.db.call("SELECT count(*) FROM pgf_claims")[0][0]), 3)
        replay = self._appointment_engine("post-unresolved-retry").execute(
            session_id=session_key("unresolved"), tool_call_id="another", start_at=when)
        self.assertEqual(replay.voice, "PENDING_VERIFY")
        self.assertEqual(len(self.app.appointment_posts), 1)

        for mode in ("preflight_429", "429", "504", "drop", "unresolved"):
            with self.subTest(stripe=mode):
                self.db.clear_stripe_demo(); self.app.reset()
                self.app.stripe_post_mode = mode
                self.app.retry_after = "0.01" if mode != "unresolved" else "1"
                _, _, invoke = self._refund_fixture("stripe-fault-" + mode, timeout=.55)
                result = invoke()
                if mode == "preflight_429":
                    self.assertEqual(result.reason, "NOT_DISPATCHED_PREFLIGHT_HTTP_429")
                    self.assertEqual(self.db.count("pgf_stripe_grants"), 0)
                    self.assertEqual(self.app.refund_posts, 0)
                    self.app.stripe_post_mode = "normal"
                    result = invoke("later")
                expected = "UNKNOWN" if mode == "unresolved" else "ACCEPTED"
                self.assertEqual(result.voice, expected, result)
                self.assertEqual(self.app.refund_posts, 1)
                if mode == "429":
                    post = next(t for m,path,t in self.app.timeline if (m,path)==("POST","/v1/refunds"))
                    read = next(t for m,path,t in self.app.timeline if (m,path)==("GET","/v1/refunds") and t>post)
                    self.assertGreaterEqual(read-post, .010)
                self.assertEqual(self.db.count("pgf_stripe_outbox"), 1)
                if expected == "UNKNOWN":
                    self.assertEqual(self.db.call("SELECT status FROM pgf_stripe_grants")[0][0], "UNKNOWN")

    def test_5_clock_dst_and_truncated_readback(self):
        self.app.snapshot_skew = 90.0
        skew = self._appointment_engine("skew").execute(
            session_id=session_key("skew"), tool_call_id="skew", start_at=datetime.now(UTC) + timedelta(days=7))
        self.assertEqual(skew.voice, "BOOKED")
        self.assertEqual(int(self.db.call("SELECT count(*) FROM pgf_grants")[0][0]), 1)

        ambiguous = datetime(2026, 11, 1, 1, 30, tzinfo=ZoneInfo("America/New_York"))
        dst = self._appointment_engine("dst").execute(session_id=session_key("dst"), tool_call_id="dst", start_at=ambiguous)
        self.assertEqual((dst.voice, dst.reason), ("DENIED", "AMBIGUOUS_LOCAL_TIME"))

        self.db.clear_demo(); self.app.reset(); self.app.appointment_get_mode = "truncated"
        result = self._appointment_engine("truncated").execute(
            session_id=session_key("truncated"), tool_call_id="truncated", start_at=datetime.now(UTC) + timedelta(days=8))
        self.assertEqual((result.voice, result.reason), ("UNKNOWN", "READBACK_INCOMPLETE"))
        self.assertEqual(int(self.db.call("SELECT count(*) FROM pgf_claims")[0][0]), 3)

        self.app.reset()
        self.app.stripe_get_incomplete = True
        _, _, invoke = self._refund_fixture("stripe-truncated")
        result = invoke()
        self.assertEqual((result.voice, result.reason), ("UNKNOWN", "REFUND_READBACK_INCOMPLETE"))
        self.assertEqual(self.app.refund_posts, 1)

    def test_6_killed_finalize_recovers_and_offline_chain_tamper_rejected(self):
        dsn = os.environ["FOUNDRY_PG_DSN"]
        state = {"done": False, "target": "pgf_append_verdict_receipt"}

        def kill_before_commit(conn, sql, _params):
            if state["done"] or state["target"] not in sql:
                return
            state["done"] = True
            with conn.cursor() as cur:
                cur.execute("SELECT pg_backend_pid()")
                pid = cur.fetchone()[0]
            killer = self.db.psycopg.connect(dsn, autocommit=True)
            try:
                with killer.cursor() as cur:
                    cur.execute("SELECT pg_terminate_backend(%s, 2000)", (pid,))
                    assert cur.fetchone() == (True,)
            finally:
                killer.close()

        killed_db = Database(dsn, before_commit=kill_before_commit)
        engine = Engine(killed_db, BASE_URL, worker_id="kill-finalize", timeout=.6,
                        signer=self.signer, transport=self._http().request)
        recovered = engine.execute(session_id=session_key("kill-session"), tool_call_id="kill",
                                   start_at=datetime.now(UTC) + timedelta(days=9))
        self.assertEqual(recovered.voice, "PENDING_VERIFY")
        self.assertTrue(state["done"])
        self.assertEqual(self.db.count("pgf_receipts"), 1)
        grant, marker = self.db.call("SELECT grant_id,marker FROM pgf_grants")[0]
        time.sleep(.65)
        verifier = self._appointment_engine("fresh-finalize", dispatch=False)
        result = verifier.recover(grant_id=str(grant), marker=marker)
        self.assertEqual(result.voice, "BOOKED")
        self.assertEqual(len(self.app.appointment_posts), 1)
        self.assertEqual(self.db.count("pgf_receipts"), 2)
        self.assertEqual(json.loads(self.db.receipts()[-1][5])["observed"]["remote_id"], 42)

        state.update(done=False, target="pgf_stripe_append_receipt")
        self.app.reset()
        _, pi, invoke = self._refund_fixture("stripe-finalize-crash", db=killed_db)
        initial = invoke()
        self.assertEqual(initial.voice, "PENDING_VERIFY", initial)
        self.assertTrue(state["done"])
        self.assertEqual(self.db.count("pgf_stripe_receipts"), 1)
        grant, marker = self.db.call("SELECT grant_id,marker FROM pgf_stripe_grants")[0]
        time.sleep(.28)
        verifier = self._stripe_engine("fresh-stripe-finalize")
        verifier.epoch, verifier.can_dispatch = self.db.start_worker(verifier.worker_id, False)
        result = verifier.recover(grant_id=str(grant), account_id=ACCOUNT_ID, payment_intent_id=pi["id"],
                                  amount=400, currency="usd", principal="p", marker=marker)
        self.assertEqual(result.voice, "ACCEPTED", result)
        self.assertEqual(self.app.refund_posts, 1)
        self.assertEqual(verify_rows(self.db.stripe_receipts(), self.signer.public_bytes(),
                                     self.db.stripe_head())["count"], 2)
        self.assertEqual(json.loads(self.db.stripe_receipts()[-1][5])["observed"]["remote_id"], "re_synth_1")

        self.db.clear_demo(); self.app.reset()
        for i in range(3):
            out = self._appointment_engine(f"chain-{i}").execute(
                session_id=session_key(f"chain-session-{i}"), tool_call_id=str(i),
                start_at=datetime.now(UTC) + timedelta(days=10, hours=i))
            self.assertEqual(out.voice, "BOOKED")
        rows = self.db.receipts()
        trusted = self.db.head()
        verify_rows(rows, self.signer.public_bytes(), trusted)

        altered = list(rows)
        altered[1] = (*altered[1][:5], altered[1][5] + b"x", altered[1][6])
        with self.assertRaises(ValueError):
            verify_rows(altered, self.signer.public_bytes(), trusted)
        with self.assertRaises(ValueError):
            verify_rows([rows[0], rows[2]], self.signer.public_bytes(), trusted)
        with self.assertRaises(ValueError):
            verify_rows([rows[1], rows[0], rows[2]], self.signer.public_bytes(), trusted)
        swapped = list(rows)
        swapped[1] = (*swapped[1][:3], swapped[0][4], *swapped[1][5:])
        with self.assertRaises(ValueError):
            verify_rows(swapped, self.signer.public_bytes(), trusted)


if __name__ == "__main__":
    unittest.main()
