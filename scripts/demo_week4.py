#!/usr/bin/env python3
"""Replay three partner-facing outcomes on a disposable, durable PostgreSQL fence."""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
from datetime import datetime, timedelta, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
from pathlib import Path
import threading
import time
from urllib.parse import parse_qs, urlsplit
import uuid

import httpx
import psycopg
from psycopg.conninfo import conninfo_to_dict

from foundry_pg_fence_demo.caller_deadline import wait_for_caller
from foundry_pg_fence_demo.db import Database
from foundry_pg_fence_demo.engine import Engine
from foundry_pg_fence_demo.http import HTTPResult
from foundry_pg_fence_demo.receipt import ReceiptSigner, verify_rows
from foundry_pg_fence_demo.stripe_client import StripeAPIError, StripeClient, StripeResponse
from foundry_pg_fence_demo.stripe_engine import StripeEngine

UTC = timezone.utc
CASES = ("verified", "dropped", "conflict", "truncated")
ADAPTERS = ("appointment", "stripe")
ACCOUNT = "acct_week4synthetic"
DEMO_SEED = hashlib.sha256(b"week4 local demo only; public non-secret signing seed").digest()
VOICE_BUDGET = 2.0


def checked_database(dsn: str, *, fresh: bool = False) -> Database:
    p = conninfo_to_dict(dsn)
    host = p.get("host", "")
    try:
        loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = host.startswith("/tmp/foundry-") and "," not in host and ".." not in host
    if (not loopback or not p.get("dbname", "").startswith("od_week4_")
            or p.get("service") or p.get("hostaddr") or os.environ.get("PGHOSTADDR")
            or os.environ.get("PGSERVICE")):
        raise ValueError("use a fresh od_week4_* database with a literal loopback host or private Foundry socket")
    with psycopg.connect(dsn) as conn:
        name, version, fsync, sync, pages, addr = conn.execute(
            """SELECT current_database(), current_setting('server_version_num'), current_setting('fsync'),
                      current_setting('synchronous_commit'), current_setting('full_page_writes'),
                      inet_server_addr()"""
        ).fetchone()
        if (name, version, fsync, sync, pages) != (p["dbname"], "160002", "on", "on", "on") or (
            addr is not None and not ipaddress.ip_address(str(addr)).is_loopback
        ):
            raise ValueError("expected disposable local PostgreSQL 16.2 with all durability settings on")
        if fresh and conn.execute(
            "SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname IN ('pgf_grants','pgf_stripe_grants','week4_minimal'))"
        ).fetchone()[0]:
            raise ValueError("database already contains demo tables; create a fresh database instead of resetting it")
    return Database(dsn)


def scenario(adapter: str, case: str, trial: int) -> dict:
    if adapter not in ADAPTERS or case not in CASES or trial < 0:
        raise ValueError("invalid replay")
    grant = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"foundry.week4.{adapter}.{case}.{trial}"))
    start = datetime(2030, 1, 1, 14, tzinfo=UTC) + timedelta(days=trial * len(CASES) + CASES.index(case))
    return {"grant_id": grant, "calls": [
        *({"tool_id": f"parallel-{i}", "drift": False} for i in range(6)),
        {"tool_id": "alternate", "drift": True},
    ], "start_at": start, "amount": 400, "alternate_amount": 401}


class Destination:
    """State belongs to one fixture, with an independent simulated operator."""
    def __init__(self, adapter, case):
        self.adapter, self.case = adapter, case
        self.posts, self.records, self.events = [], [], []
        self.lock = threading.Lock()
        self.committed = threading.Event()

    def route(self, method, path, query, body):
        with self.lock:
            self.events.append((method, path, time.monotonic()))
            if method == "GET" and path == "/snapshot":
                return 200, {"revision": len(self.records), "observed_at": time.time()}, 0
            if method == "GET" and path == "/v1/account":
                return 200, {"id": ACCOUNT, "livemode": False}, 0
            if method == "GET" and path == "/operator":
                return 200, {"posts": len(self.posts), "records": len(self.records),
                             "competing": any(r.get("human") for r in self.records),
                             "truncated": self.case == "truncated"}, 0
            if path == "/appointments" and method == "GET":
                candidates = [r for r in self.records if r.get("marker") == query.get("marker") and not r.get("human")]
                conflicts = [r for r in self.records if r.get("human")]
                if self.case == "truncated" and candidates:
                    return 200, {"rows": candidates[:1] + [{"AptNum": n + 1000} for n in range(99)]}, 0
                return 200, {"rows": candidates, "has_more": False, "other_appointments": conflicts}, 0
            if path == "/v1/refunds" and method == "GET":
                candidates = [r for r in self.records if r.get("payment_intent") == query.get("payment_intent")]
                if self.case == "truncated" and candidates:
                    visible = [r for r in candidates if not r.get("human")]
                    fillers = [dict(visible[0], id=f"re_filler{n}", metadata={}) for n in range(99)]
                    return 200, {"data": visible[:1] + fillers, "livemode": False, "has_more": True}, 0
                return 200, {"data": candidates, "livemode": False, "has_more": False}, 0
            expected_path = "/appointments" if self.adapter == "appointment" else "/v1/refunds"
            if method == "POST" and path == expected_path:
                n = len(self.posts) + 1
                if self.adapter == "appointment":
                    if n == 1 and self.case in ("conflict", "truncated"):
                        self.records.append({"AptNum": 900, "marker": None, "scope": body["scope"], "human": True})
                    row = {**body, "AptNum": n}
                else:
                    row = {**body, "livemode": False, "status": "succeeded", "id": f"re_week4{n}", "account": ACCOUNT,
                           "currency": body.get("currency", "usd")}
                    if n == 1 and self.case in ("conflict", "truncated"):
                        self.records.append(dict(row, id="re_human1", amount=100, metadata={}, human=True))
                self.records.append(row)
                self.posts.append(row)
                self.committed.set()
                return (201 if self.adapter == "appointment" else 200), row, (
                    2.60 if self.case == "dropped" and n == 1 else 0.025
                )
            return 404, {"error": {"code": "fixture_route_not_found"}}, 0


class Fixture(AbstractContextManager):
    def __init__(self, adapter, case):
        self.adapter, self.case = adapter, case
        self.state = Destination(adapter, case)
        self.plan = scenario(adapter, case, 0)
        self.local = threading.local()
        self.server = self.client = self.thread = None

    def __enter__(self):
        state = self.state
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_request(self):
                target = urlsplit(self.path)
                query = {k: v[0] for k, v in parse_qs(target.query).items()}
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                status, reply, delay = state.route(self.command, target.path, query,
                                                   json.loads(body) if body else {})
                if delay:
                    time.sleep(delay)
                data = json.dumps(reply, separators=(",", ":")).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            do_GET = do_POST = handle_request

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": .04}, daemon=True)
        self.thread.start()
        self.client = httpx.Client(base_url=self.url, trust_env=False, follow_redirects=False)
        return self

    def __exit__(self, *exc):
        self.client.close()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(1)

    def request(self, method, path, *, body=None, query=None, timeout=VOICE_BUDGET):
        start = time.perf_counter()
        try:
            response = self.client.request(method, path, json=body, timeout=timeout,
                                           **({"params": query} if query is not None else {}))
            self.local.headers = dict(response.headers)
            return response.status_code, response.json()
        except httpx.TimeoutException as exc:
            raise TimeoutError("synthetic response missed the caller deadline") from exc
        finally:
            self.local.http_ms = getattr(self.local, "http_ms", 0.0) + (time.perf_counter()-start)*1000

    def appointment_http(self, method, route, *, body=None, query=None, timeout=VOICE_BUDGET):
        start = time.perf_counter()
        status, payload = self.request(method, route, body=body, query=query, timeout=timeout)
        return HTTPResult(status, payload, (time.perf_counter()-start)*1000, self.local.headers)

    def stripe_http(self, method, route, *, body=None, idempotency_key=None, timeout=VOICE_BUDGET):
        status, payload = self.request(method, route, body=body, timeout=timeout)
        if status >= 400:
            raise StripeAPIError(status, payload["error"]["code"], retry_after=self.local.headers.get("retry-after"))
        return StripeResponse(status, payload, False, self.local.headers)

    def scope(self, drift=False):
        start = self.plan["start_at"] + timedelta(minutes=30 if drift else 0)
        return {"clinic_id": 1, "provider_id": 10, "chair_id": 20,
                "start_at": start.isoformat(), "end_at": (start+timedelta(minutes=30)).isoformat()}

    def write(self, drift=False, timeout=VOICE_BUDGET):
        """An ordinary tool invocation with no Foundry protection attached."""
        key = self.plan["grant_id"]
        if self.adapter == "appointment":
            return self.request("POST", "/appointments",
                                body={"grant_id": key, "marker": None, "scope": self.scope(drift)}, timeout=timeout)
        return self.request("POST", "/v1/refunds", timeout=timeout,
                            body={"payment_intent": "pi_week4synthetic", "currency": "usd", "metadata": {},
                                  "amount": self.plan["alternate_amount" if drift else "amount"]})

    def inspect(self):
        """One measurable operator lookup, separate from automated readback."""
        _, evidence = self.request("GET", "/operator")
        return evidence


def run_foundry(dsn, adapter, case, fixture, trial=0):
    """Execute one deterministic replay; do not clear any database data."""
    db = checked_database(dsn) if isinstance(dsn, str) else dsn
    plan = scenario(adapter, case, trial)
    fixture.plan = plan
    signer = ReceiptSigner.from_seed(DEMO_SEED)
    is_appt = adapter == "appointment"
    head = db.head if is_appt else db.stripe_head
    rows = db.receipts if is_appt else db.stripe_receipts
    begin_seq = head()[0]
    start_at = plan["start_at"]
    session = plan["grant_id"]
    delayed = case == "dropped"
    if is_appt:
        engine = Engine(db, fixture.url, worker_id=f"{adapter}-{session}", timeout=VOICE_BUDGET,
                        signer=signer, transport=fixture.appointment_http)
        approved = engine._intent_hash({**fixture.scope(), "principal": "demo-principal",
                                        "patient_key": "synthetic-patient", "duration_minutes": 30})
        def execute(call):
            return engine.execute(session_id=session, tool_call_id=call["tool_id"],
                                  start_at=start_at + timedelta(minutes=30 if call["drift"] else 0),
                                  approved_intent_hash=approved, recover=not delayed)
        table = "pgf_grants"
    else:
        client = StripeClient("sk_test_week4_fixture", ACCOUNT, base_url=fixture.url, fixture=True,
                              timeout=2.25 if delayed else VOICE_BUDGET, transport=fixture.stripe_http)
        engine = StripeEngine(db, client, worker_id=f"{adapter}-{session}", signer=signer)
        def execute(call):
            return engine.execute(session_id=session, action=f"refund-{session}", tool_call_id=call["tool_id"],
                                  principal="demo-principal", payment_intent_id="pi_week4synthetic", currency="usd",
                                  amount=plan["alternate_amount" if call["drift"] else "amount"],
                                  approved_amount=plan["amount"])
        table = "pgf_stripe_grants"
    samples = []
    barrier = threading.Barrier(6, timeout=3)
    def run(call, *, parallel):
        if parallel:
            barrier.wait()
        fixture.local.http_ms = 0.0
        t0 = time.monotonic()
        outcome = execute(call)
        elapsed = (time.monotonic()-t0)*1000
        samples.append(max(0.0, elapsed-fixture.local.http_ms))
        return outcome

    batch = time.monotonic()
    voice_ms = None
    with ThreadPoolExecutor(max_workers=7) as threads:
        futures = [threads.submit(run, call, parallel=True) for call in plan["calls"][:-1]]
        def run_alternate():
            if not fixture.state.committed.wait(max(0, batch + 1.5 - time.monotonic())):
                raise AssertionError("no POST reached synthetic receiver within 1.5 seconds")
            return run(plan["calls"][-1], parallel=False)

        alternate_future = threads.submit(run_alternate)
        if delayed:
            # Observe the primary caller before waiting on fixture ground truth,
            # the alternate proposal, or other batch workers.
            decision = wait_for_caller(futures[0], deadline=batch + VOICE_BUDGET)
            initial = "PENDING_VERIFY" if decision.pending else decision.outcome.voice
            voice_ms = (time.monotonic()-batch)*1000
            assert initial == "PENDING_VERIFY", initial
            assert voice_ms <= VOICE_BUDGET * 1000, (adapter, trial, voice_ms)
        alternate = alternate_future.result(timeout=2)
        assert alternate.voice == "DENIED" and alternate.reason == "APPROVAL_INTENT_MISMATCH"
        normal = [future.result(timeout=4) for future in futures]

    first = [item for item in normal if not item.replay]
    assert len(first) == 1 and len({item.grant_id for item in [*normal, alternate]}) == 1, normal
    winner = first[0]
    grant = winner.grant_id
    assert db.call(f"SELECT count(*) FROM {table} WHERE grant_id=%s", (grant,))[0][0] == 1
    if delayed:
        marker = db.call(f"SELECT marker FROM {table} WHERE grant_id=%s", (grant,))[0][0]
        assert marker.startswith("FDR1:")
        recovery_from = len(fixture.state.events)
        deadline = time.monotonic()+2.5
        if is_appt:
            worker = Engine(db, fixture.url, worker_id=f"recover-{session}", can_dispatch=False,
                            signer=signer, transport=fixture.appointment_http)
            recover = lambda: worker.recover(grant_id=grant, marker=marker)
        else:
            worker = StripeEngine(db, client, worker_id=f"recover-{session}", can_dispatch=False, signer=signer)
            recover = lambda: worker.recover(grant_id=grant, account_id=ACCOUNT,
                                              payment_intent_id="pi_week4synthetic", currency="usd",
                                              amount=plan["amount"], principal="demo-principal", marker=marker)
        while True:
            winner = recover()
            if winner.reason != "RECOVERY_LEASE_DENIED" or time.monotonic() >= deadline:
                break
            time.sleep(.012)
        recovery_events = fixture.state.events[recovery_from:]
        assert recovery_events and all(m == "GET" for m, _, _ in recovery_events)
        assert any(path in ("/appointments", "/v1/refunds") for _, path, _ in recovery_events)
    final = "LANDED" if winner.voice in ("BOOKED", "ACCEPTED") else winner.voice
    if not delayed:
        initial = final
    e2e = (time.monotonic()-batch)*1000
    verified = verify_rows(rows(), signer.public_bytes(), trusted_head=head())
    receipts = verified["count"]-begin_seq
    assert receipts >= 2 and len(fixture.state.posts) == 1
    expected = {"verified": "LANDED", "dropped": "LANDED", "conflict": "NEEDS_REVIEW", "truncated": "UNKNOWN"}
    assert final == expected[case], winner

    # Time one scripted staff-read step, not a person or remediation.
    packet = None
    if final == "NEEDS_REVIEW":
        packet = {"schema": "foundry.staff-exception.v1", "action_id": grant,
                  "adapter": adapter, "state": final, "reason": winner.reason,
                  "safe_to_retry": False, "next_step": "Review overlapping destination records before taking action."}
    triage_start = time.monotonic()
    triage_steps = 0
    if packet:
        json.loads(json.dumps(packet))
        triage_steps = 1
    if final == "UNKNOWN":
        db.call(f"SELECT status FROM {table} WHERE grant_id=%s", (grant,))
        triage_steps = 1
    triage_ms = (time.monotonic()-triage_start)*1000 if triage_steps else 0.0
    truth = fixture.inspect()
    return {"adapter": adapter, "case": case, "posts": truth["posts"], "records": truth["records"],
            "initial_status": initial, "initial_spoken": "I can't confirm that yet." if delayed else None,
            "voice_ms": voice_ms, "final_status": final, "replays": sum(r.replay for r in normal),
            "drift_blocked_before_http": True, "fresh_recovery_only_get": delayed, "receipts_verified": receipts,
            "local_ms": sum(samples)/len(samples), "local_samples_ms": samples, "e2e_ms": e2e,
            "triage_ms": triage_ms, "triage_steps": triage_steps,
            "false_confirm": final == "LANDED" and truth["competing"], "unresolved": final == "UNKNOWN",
            "staff_exception": packet}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dsn", default=os.environ.get("FOUNDRY_PG_DSN"), help="fresh disposable od_week4_* database")
    p.add_argument("--adapter", choices=(*ADAPTERS, "both"), default="both")
    p.add_argument("--output-dir", type=Path, default=Path("week4-demo-output"))
    args = p.parse_args()
    if not args.dsn:
        p.error("set FOUNDRY_PG_DSN or --dsn")
    db = checked_database(args.dsn, fresh=True)
    db.install()
    args.output_dir.mkdir(parents=True, exist_ok=False)
    results = []
    for adapter in ADAPTERS if args.adapter == "both" else (args.adapter,):
        for case in CASES[:3]:
            with Fixture(adapter, case) as fixture:
                row = run_foundry(db, adapter, case, fixture)
            results.append(row)
            print(f"{adapter:11} {case:9} {row['initial_status']} -> {row['final_status']}"
                  f" | POST={row['posts']} | replay={row['replays']} | signed receipts={row['receipts_verified']}")
            if row["staff_exception"]:
                print("  Staff: review overlapping records. Do not retry.")
    (args.output_dir/"results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    with (args.output_dir/"staff-exceptions.jsonl").open("x", encoding="utf-8") as f:
        for row in results:
            if row["staff_exception"]:
                f.write(json.dumps(row["staff_exception"], sort_keys=True)+"\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
