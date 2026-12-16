"""Fault replay orchestration. All HTTP stays on the benchmark's loopback fixture."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit
import uuid

import httpx

from blueprint_baseline import write_readback_retry
from blueprint_stress_fixture import StressFixture
from demo_week4 import DEMO_SEED, Fixture, checked_database
from foundry_pg_fence_demo.engine import Engine
from foundry_pg_fence_demo.receipt import ReceiptSigner, verify_rows

CASES = ("unattributed", "dual_race", "truncated_or_429", "worker_restart")
TIMEOUT = .50  # compressed fault wait, independent of original 2 s demo.


def stress_plan(case, trial):
    return {"grant_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"foundry.week4.blueprint.{case}.{trial}")),
            "start_at": datetime(2031, 1, 1, 14, tzinfo=timezone.utc)
                        + timedelta(days=CASES.index(case)*14+trial)}


def appointment_call(db, fixture, plan, *, tool="attempt-1", defer=False):
    signer = ReceiptSigner.from_seed(DEMO_SEED)
    worker = Engine(db, fixture.url, worker_id="bp-dispatch-"+plan["grant_id"]+"-"+tool, timeout=TIMEOUT,
                    signer=signer, transport=fixture.appointment_http)
    return worker.execute(session_id=plan["grant_id"], tool_call_id=tool,
                          start_at=plan["start_at"], recover=not defer)


def baseline_call(dsn, method, tables, fixture, plan, tool):
    # Lazy import avoids a cycle when this module is launched as the child.
    from benchmark_vs_baseline import direct_write, minimal_write
    import psycopg
    if method == "direct":
        return direct_write(fixture, False, TIMEOUT, retry_timeout=True)[0]
    if method == "blueprint":
        return write_readback_retry(fixture, drift=False, timeout=TIMEOUT,
                                    escalate=getattr(fixture.state, "escalations", []).append)[0]
    if method == "minimal_pg":
        with psycopg.connect(dsn, autocommit=True) as conn:
            return minimal_write(conn, fixture, tables, plan["grant_id"],
                                 {"drift": False, "tool_id": tool}, TIMEOUT)[0]
    raise ValueError(method)


def recover(db, fixture, plan):
    signer = ReceiptSigner.from_seed(DEMO_SEED)
    worker = Engine(db, fixture.url, worker_id="bp-recover-"+plan["grant_id"], can_dispatch=False,
                    signer=signer, timeout=.65, transport=fixture.appointment_http)
    grant, marker = db.call(
        "SELECT g.grant_id, o.request_marker FROM pgf_grants g "
        "JOIN pgf_outbox o USING(grant_id) WHERE g.session_id=%s AND o.method='GET'",
        (plan["grant_id"],)
    )[0]
    deadline = time.monotonic()+3.0
    while time.monotonic() < deadline:
        result = worker.recover(grant_id=str(grant), marker=marker, max_polls=3)
        if result.reason != "RECOVERY_LEASE_DENIED":
            return result
        time.sleep(.015)
    raise AssertionError("committed fence lease never became claimable")


def child_entry(method, trial, url, schema):
    # This is a separate OS process. Receive only a loopback address and a
    # scratch DSN. The parent will kill it while the receiver delays response.
    address = urlsplit(url)
    if (address.scheme, address.hostname, address.path) != ("http", "127.0.0.1", "") or (
        address.username or address.password or address.query or address.fragment or not address.port
    ):
        raise ValueError("child fixture must be literal local loopback")
    dsn = os.environ["FOUNDRY_BLUEPRINT_CHILD_DSN"]
    db = checked_database(dsn)
    plan = stress_plan("worker_restart", trial)
    fixture = Fixture("appointment", "dropped")
    fixture.url = url
    fixture.plan = plan
    from psycopg import sql
    if schema and not schema.startswith("week4_baseline_"):
        raise ValueError("not a benchmark schema")
    tables = (sql.Identifier(schema, "grants"), sql.Identifier(schema, "audit")) if schema else None
    # Avoid a timeout-driven action racing physical process termination.
    # Parent observes receiver-side commit, then kills this process.
    with httpx.Client(base_url=url, trust_env=False, follow_redirects=False) as client:
        fixture.client = client
        if method == "foundry":
            appointment_call(db, fixture, plan, defer=True)
        else:
            baseline_call(dsn, method, tables, fixture, plan, "attempt-1")


def kill_mid_flight(dsn, fixture, plan, method, trial, tables):
    schema = tables[0].as_string().split(chr(34))[1] if tables and method == "minimal_pg" else ""
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", method, str(trial), fixture.url, schema]
    with subprocess.Popen(cmd, env={**os.environ, "FOUNDRY_BLUEPRINT_CHILD_DSN": dsn},
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        try:
            if not fixture.state.committed.wait(6):
                if child.poll() is None:
                    child.kill()
                _, stderr = child.communicate(timeout=3)
                raise AssertionError(f"receiver did not observe a commit before worker termination: {stderr[-1600:]}")
            if child.poll() is not None:
                _, stderr = child.communicate(timeout=3)
                raise AssertionError(f"worker exited before the requested crash: {stderr[-1600:]}")
            child.kill()
            child.communicate(timeout=3)
            if child.returncode == 0:
                raise AssertionError("execution did not terminate mid-flight")
            return child.returncode
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=3)


def run_stress(dsn, db, case, method, trial, tables):
    from benchmark_vs_baseline import triage_baseline
    plan = stress_plan(case, trial)
    signer = ReceiptSigner.from_seed(DEMO_SEED)
    begin_seq = db.head()[0] if method == "foundry" else 0
    killed, recovered, recovery_verdict = None, False, None
    with StressFixture(case, trial) as fixture:
        fixture.plan = plan
        batch = time.perf_counter()

        def measured(tool, *, jitter=0.0):
            if jitter:
                time.sleep(jitter)
            fixture.local.http_ms = 0.0
            fixture.local.workflow_wait_ms = 0.0
            start = time.perf_counter()
            result = (appointment_call(db, fixture, plan, tool=tool, defer=case != "dual_race")
                      if method == "foundry" else baseline_call(dsn, method, tables, fixture, plan, tool))
            return result, max(0.0, (time.perf_counter()-start)*1000-fixture.local.http_ms-fixture.local.workflow_wait_ms)

        if case == "worker_restart":
            killed = kill_mid_flight(dsn, fixture, plan, method, trial, tables)
            posts_before_restart = len(fixture.state.posts)
            assert posts_before_restart == 1, "execution was not killed between first POST and acknowledgement"
            if method == "foundry":
                fence = db.call("SELECT status FROM pgf_grants WHERE session_id=%s", (plan["grant_id"],))
                assert len(fence) == 1 and fence[0][0] in ("DISPATCH_FENCED", "PENDING_VERIFY")
                assert db.head()[0] == begin_seq + 1, "a final receipt preceded process termination"
                outcomes = []
            else:
                # Redeliver the same input to a fresh execution. The minimalist
                # audit row is durable, whereas the stateless methods lost their local state.
                outcomes = [measured("after-restart")]
        elif case == "dual_race":
            gate = threading.Barrier(2, timeout=3)
            def dual(i):
                gate.wait()
                return measured(f"parallel-{i}", jitter=0 if i == 0 else (5+8*(trial-1))/1000)
            with ThreadPoolExecutor(max_workers=2) as pool:
                outcomes = list(pool.map(dual, (0, 1)))
            if method == "blueprint":
                assert len(fixture.state.posts) == 2, "controlled availability race did not yield both post attempts"
        else:
            outcomes = [measured("attempt-1")]

        local = [value for _, value in outcomes]
        if method == "foundry":
            if case != "dual_race":
                assert len(fixture.state.posts) == 1
                fixture.local.http_ms = 0.0
                t0 = time.perf_counter()
                first_event = len(fixture.state.events)
                out = recover(db, fixture, plan)
                events = fixture.state.events[first_event:]
                assert events and all(m == "GET" for m, _, _ in events)
                assert any(path == "/appointments" for _, path, _ in events)
                local.append(max(0.0, (time.perf_counter()-t0)*1000-fixture.local.http_ms))
                recovery_verdict = out.voice
                recovered = out.voice == "BOOKED"
            else:
                winners = [x for x, _ in outcomes if not x.replay]
                assert len(winners) == 1, winners
                out = winners[0]
            auto = "VERIFIED" if out.voice == "BOOKED" else out.voice
            evidence_count = verify_rows(db.receipts(), signer.public_bytes(), db.head())["count"] - begin_seq
            assert evidence_count >= 2, "incomplete signed fence/verification receipt pair"
            assert len(fixture.state.posts) == 1
        else:
            statuses = [value for value, _ in outcomes]
            auto = "VERIFIED" if "VERIFIED" in statuses else "UNKNOWN"
            evidence_count = 0
            if method == "minimal_pg":
                import psycopg
                from psycopg import sql
                with psycopg.connect(dsn) as conn:
                    evidence_count = conn.execute(sql.SQL("SELECT count(*) FROM {} WHERE grant_id=%s").format(tables[1]),
                                                  (plan["grant_id"],)).fetchone()[0]
        e2e = (time.perf_counter()-batch)*1000

        # Ground-truth observation waits for an intentionally late receiver
        # commit, even when the caller has already returned a verdict.
        if case == "unattributed" and trial > 3:
            assert fixture.state.delayed_agent_done.wait(1.5)
        truth = fixture.inspect()
        posts = truth["posts"]
        agents = truth["agent_commits"]
        competing = truth["competing"]
        unsafe = agents != 1 or competing or truth["truncated"]
        if method == "blueprint":
            if case == "dual_race":
                assert posts == 2 and truth["availability_checks"] == 2 and agents == 2
            elif case == "unattributed":
                assert auto == "VERIFIED" and posts == 1 and competing and agents == (0 if trial <= 3 else 1)
            elif case == "truncated_or_429":
                assert auto == "VERIFIED" and posts == agents == 2 and truth["readbacks"] == 1
            else:
                assert auto == "UNKNOWN" and posts == agents == 1
        if case == "worker_restart" and method == "minimal_pg":
            assert auto == "UNKNOWN" and posts == agents == 1 and evidence_count >= 2
        if case == "worker_restart" and method == "direct":
            assert posts == agents == 2
        if method == "foundry":
            expected = {"unattributed": "NEEDS_REVIEW", "dual_race": "VERIFIED",
                        "worker_restart": "VERIFIED",
                        "truncated_or_429": "UNKNOWN" if trial <= 3 else "VERIFIED"}[case]
            assert auto == expected, (case, trial, auto, expected, truth, out)
            t0 = time.perf_counter()
            steps = 0
            if auto in ("UNKNOWN", "NEEDS_REVIEW"):
                db.call("SELECT status FROM pgf_grants WHERE session_id=%s", (plan["grant_id"],))
                steps = 1
            triage_ms = (time.perf_counter()-t0)*1000 if steps else 0.0
            triage = auto
        else:
            triage, triage_ms, steps = triage_baseline(
                fixture, dsn=dsn, tables=tables if method == "minimal_pg" else None, grant=plan["grant_id"])
        assert local, "no measurable caller timings"
        return {
            "posts": posts, "records": truth["records"], "agent_commits": agents,
            "front_desk_commits": truth["front_desk_commits"],
            "extra_writes": max(0, agents-1), "extra_posts": max(0, posts-1),
            "initial_status": "PENDING_VERIFY" if method == "foundry" and case != "dual_race" else auto,
            "final_status": auto, "triage_status": triage,
            "false_confirm": auto == "VERIFIED" and unsafe,
            "misattributed": auto == "VERIFIED" and competing and agents == 0,
            "unresolved": triage == "UNKNOWN", "unresolved_before_triage": auto in ("UNKNOWN", "PENDING_VERIFY"),
            "local_samples_ms": local, "local_ms": sum(local)/len(local), "e2e_ms": e2e,
            "destination_readbacks": truth["readbacks"], "availability_checks": truth["availability_checks"],
            "observed_429": truth["throttled"], "staff_escalations": truth["staff_escalations"],
            "triage_ms": triage_ms, "triage_steps": steps,
            "worker_exit_code": killed, "automatic_readback_recovered": recovered,
            "first_recovery_verdict": recovery_verdict,
            "evidence_records": evidence_count, "cryptographically_verified": method == "foundry",
            "stress_variant": ("none" if case == "dual_race" else
                ("capped-page" if trial <= 3 else "429-once") if case == "truncated_or_429" else
                ("front-desk-only" if trial <= 3 else "overlapping-agent-write") if case == "unattributed" else "os-kill"),
        }


if __name__ == "__main__":
    if len(sys.argv) != 6 or sys.argv[1] != "--child":
        raise SystemExit("Internal worker. Run benchmark_vs_baseline.py instead.")
    child_entry(sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5])
