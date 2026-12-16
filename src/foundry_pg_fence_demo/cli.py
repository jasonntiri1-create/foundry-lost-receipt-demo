"""CLI for the local PostgreSQL fence hackathon package."""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import time
import uuid

from .db import Database
from .engine import Engine
from .receiver import SyntheticServer
from .receipt import ReceiptSigner, verify_rows
from .stripe_client import StripeAPIError, StripeClient, StripeSafetyError, exact_succeeded_refunds
from .stripe_engine import StripeEngine
from .stripe_fixture import SyntheticStripeServer, ACCOUNT_ID


UTC = timezone.utc


def _dsn(args) -> str:
    value = args.dsn or os.environ.get("FOUNDRY_PG_DSN")
    if not value:
        raise SystemExit("FOUNDRY_PG_DSN or --dsn is required; the demo refuses JSON/file fallback")
    from psycopg.conninfo import conninfo_to_dict
    cfg=conninfo_to_dict(value)
    host, name=cfg.get("host",""), cfg.get("dbname","")
    if (not (host in ("127.0.0.1","::1") or host.startswith("/tmp/foundry-"))
        or not name.startswith(("od_","foundry_")) or cfg.get("hostaddr") or cfg.get("service")):
        raise SystemExit("Expected an explicit local disposable Foundry/OD database")
    return value


def _stripe_dsn(args) -> str:
    value = args.dsn or os.environ.get("FOUNDRY_PG_DSN")
    if not value:
        raise SystemExit("--dsn or FOUNDRY_PG_DSN is required")
    try:
        from psycopg.conninfo import conninfo_to_dict
        cfg = conninfo_to_dict(value)
        host, name = cfg.get("host", ""), cfg.get("dbname", "")
    except ImportError:
        fields = dict(re.findall(r"(\w+)=('(?:[^']|'')*'|[^\s]+)", value))
        host, name = fields.get("host", ""), fields.get("dbname", "")
    if (not (host in ("127.0.0.1", "::1") or host.startswith("/tmp/foundry-"))
            or not name.startswith("od_stripe_") or "hostaddr=" in value or "service=" in value):
        raise SystemExit("Stripe proof requires a distinct local od_stripe_* PostgreSQL database")
    return value


def _common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--dsn", help="private disposable PostgreSQL DSN")


def _fresh_time(offset: int = 1) -> datetime:
    return datetime.now(UTC) + timedelta(days=offset)


def _report_line(scenario: str, outcome) -> str:
    # Sanitized JSONL: opaque scenario names/reasons only, no synthetic IDs.
    return json.dumps({"scenario": scenario, "voice_result": outcome.voice,
                       "reason": outcome.reason, "posted": outcome.posted,
                       "replay": outcome.replay}, sort_keys=True)


def verify(args) -> int:
    db = Database(_dsn(args)); db.install(); db.clear_demo()
    results: dict[str, object] = {}
    with SyntheticServer("normal") as server:
        base = server.base_url
        # Drill 1: one immutable grant, 100 changing tool_call_ids.
        engine = Engine(db, base, worker_id="drill-replay")
        session = str(uuid.uuid4()); start = _fresh_time()
        with ThreadPoolExecutor(max_workers=100) as ex:
            calls = list(ex.map(lambda i: engine.execute(session_id=session, tool_call_id=f"tool-{i}", start_at=start), range(100)))
        assert len(server.state.posts) == 1 and len({x.grant_id for x in calls}) == 1 and sum(x.replay for x in calls) == 99, "100-call race failed"
        results["changing_tool_call_ids"] = {"post_count": len(server.state.posts),
            "booked": sum(x.voice == "BOOKED" for x in calls),
            "replays": sum(x.replay for x in calls),
            "actions": db.count("pgf_grants")}

        # Drill 2: two sessions collide on all half-open resources.
        db.clear_demo(); server.state.posts.clear()
        a = Engine(db, base, worker_id="drill-two-a")
        b = Engine(db, base, worker_id="drill-two-b")
        same = _fresh_time()
        with ThreadPoolExecutor(max_workers=2) as ex:
            one=ex.submit(a.execute,session_id=str(uuid.uuid4()),tool_call_id="a",start_at=same)
            two=ex.submit(b.execute,session_id=str(uuid.uuid4()),tool_call_id="b",start_at=same)
            first,second=one.result(),two.result()
        assert len(server.state.posts) == 1 and {first.voice,second.voice} == {"BOOKED","DENIED"}, "resource race failed"
        results["two_sessions_same_resources"] = {"post_count": len(server.state.posts),
            "voices": [first.voice, second.voice], "only_one_post": len(server.state.posts) == 1}

        # Drill 3: kill a real child after receiver records POST; recovery has
        # can_dispatch=false and only performs the exact-marker GET.
        db.clear_demo(); server.state.posts.clear()
        child_session = str(uuid.uuid4()); child_start = _fresh_time()
        child_cmd = [sys.executable, "-m", "foundry_pg_fence_demo", "child-dispatch",
                     "--dsn", db.dsn, "--base-url", base, "--session-id", child_session,
                     "--worker-id", "drill-child", "--start", child_start.isoformat()]
        server.state.mode = "hold_post"
        shared_key=ReceiptSigner.generate()
        child = subprocess.Popen(child_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env={**os.environ,"FOUNDRY_PG_SIGNING_SEED":shared_key.seed().hex()})
        deadline = time.monotonic() + 4
        while len(server.state.posts) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        if not server.state.posts or child.poll() is not None:
            child.kill(); _, stderr = child.communicate(timeout=4)
            raise RuntimeError("POST was not observed from a live child: "+stderr[-1500:])
        child.kill(); child.wait(timeout=4)
        server.state.mode = "normal"
        recovery = Engine(db, base, worker_id="drill-recovery", can_dispatch=False, signer=shared_key)
        recovery_limit = time.monotonic() + 5
        due = recovery.recover_due(limit=1,min_age_s=0)
        while not due and time.monotonic() < recovery_limit:
            time.sleep(.025)
            due = recovery.recover_due(limit=1,min_age_s=0)
        assert len(due)==1, "recovery could not discover the outbox row"
        recovered=due[0]
        assert verify_rows(db.receipts(), shared_key.public_bytes(), trusted_head=db.head())["count"] == 2
        assert recovered.voice == "BOOKED" and len(server.state.posts) == 1 and child.returncode != 0
        results["hard_kill_after_post"] = {"post_count": len(server.state.posts),
            "recovered_voice": recovered.voice, "recovery_can_dispatch": recovery.can_dispatch,
            "child_returncode": child.returncode}

        # Additional checks: changes at the synthetic destination must not confirm.
        for action in ("edit", "delete"):
            db.clear_demo(); server.state.posts.clear()
            edit_engine = Engine(db, base, worker_id=f"drill-{action}")
            sid = str(uuid.uuid4()); when = _fresh_time()
            pending = edit_engine.execute(session_id=sid, tool_call_id="one", start_at=when, recover=False)
            marker = db.call("SELECT request_marker FROM pgf_outbox WHERE grant_id=%s",(pending.grant_id,))[0][0]
            server.state.mutate(marker, action)
            checked = edit_engine.recover(grant_id=str(pending.grant_id), marker=marker)
            results[f"ledger_{action}_caught"] = {"voice": checked.voice, "false_booked": checked.voice == "BOOKED"}

        # Drill 5: sanitized failure lines; none may say BOOKED.
        failures = []
        for mode in ("rate_limited", "slow", "mismatch"):
            db.clear_demo(); server.state.posts.clear(); server.state.mode = mode
            fail_engine = Engine(db, base, worker_id=f"drill-{mode}")
            out = fail_engine.execute(session_id=str(uuid.uuid4()), tool_call_id="one", start_at=_fresh_time())
            assert out.voice in ("UNKNOWN","NEEDS_REVIEW") and len(server.state.posts) == 1
            failures.append(_report_line(mode, out))
        server.state.mode = "normal"
        results["readback_failures_jsonl"] = failures
        results["post_count_measured_by_receiver"] = len(server.state.posts)

    # Fail closed controls, including stale epoch and velocity.
    db.clear_demo()
    with SyntheticServer("normal") as server:
        stale = Engine(db, server.base_url, worker_id="epoch-test")
        replacement = Engine(db, server.base_url, worker_id="epoch-test")
        stale_out = stale.execute(session_id=str(uuid.uuid4()), tool_call_id="stale", start_at=_fresh_time())
        results["stale_epoch_fail_closed"] = {"voice": stale_out.voice, "reason": stale_out.reason}
        velocity = Engine(db, server.base_url, worker_id="velocity-test")
        capped = velocity.execute(session_id=str(uuid.uuid4()), tool_call_id="cap", start_at=_fresh_time(), velocity_cap=0)
        assert capped.voice == "DENIED" and stale_out.voice == "DENIED"
        results["velocity_fail_closed"] = {"voice": capped.voice, "reason": capped.reason}
        attempts=[]
        start=_fresh_time(2)
        for i in range(3):
            attempts.append(velocity.execute(session_id=str(uuid.uuid4()),tool_call_id=str(i),
                principal=f"principal-{i}",start_at=start+timedelta(hours=i),clinic_velocity_cap=2))
        assert [x.voice for x in attempts] == ["BOOKED","BOOKED","DENIED"]
        assert attempts[-1].reason=="CLINIC_VELOCITY_CAP" and len(server.state.posts)==2
        results["clinic_velocity_fail_closed"]={"receiver_posts":2,"reason":attempts[-1].reason}


    # Drill 4: alter/delete a middle receipt in the actual PostgreSQL table.
    db.clear_demo()
    with SyntheticServer("normal") as server:
        audit = Engine(db,server.base_url,worker_id="tamper-check",signer=ReceiptSigner.generate())
        for i in range(2):
            out=audit.execute(session_id=str(uuid.uuid4()),tool_call_id=str(i),start_at=_fresh_time(3)+timedelta(hours=i))
            assert out.voice == "BOOKED"
        chain_head = db.head()
        cmd=[sys.executable,"-m","foundry_pg_fence_demo","verify-chain",
             "--public-key-hex",audit.signer.public_bytes().hex(),
             "--trusted-head",f"{chain_head[0]}:{chain_head[1].hex()}"]
        env={**os.environ,"FOUNDRY_PG_DSN":db.dsn}
        good=subprocess.run(cmd,env=env,capture_output=True,text=True,timeout=10)
        assert good.returncode == 0, good.stdout + good.stderr
        verified=json.loads(good.stdout)
        assert verified["count"] == 4 and verified["trusted_head_checked"]
        raw=db.call("SELECT canonical_bytes FROM pgf_receipts WHERE seq=2")[0][0]
        db.call("UPDATE pgf_receipts SET canonical_bytes=%s WHERE seq=2",(bytes(raw)+b" ",))
        edited=subprocess.run(cmd,env=env,capture_output=True,text=True,timeout=10)
        assert edited.returncode != 0 and "tamper" in edited.stdout
        db.call("UPDATE pgf_receipts SET canonical_bytes=%s WHERE seq=2",(bytes(raw),))
        db.call("DELETE FROM pgf_receipts WHERE seq=2")
        deleted=subprocess.run(cmd,env=env,capture_output=True,text=True,timeout=10)
        assert deleted.returncode != 0 and "gap/reorder" in deleted.stdout
        results["receipt_chain"]={"verified_original_receipts":verified["count"],
              "edited_middle_detected":True,"deleted_middle_detected":True,
              "trusted_head_checked":True}
    if args.exceptions_jsonl:
        with args.exceptions_jsonl.open("x",encoding="utf-8") as fp:
            fp.write("\n".join(failures)+"\n")
    print(json.dumps({"status": "PASS", "drills": results}, sort_keys=True))
    return 0


def benchmark(args) -> int:
    db = Database(_dsn(args)); db.install(); db.clear_demo()
    n = args.n
    if n < 10:
        raise SystemExit("benchmark n must be at least 10")
    samples: dict[str, list[dict[str, float]]] = {"cold": [], "warm": []}
    warm_blocker = None
    for label in ("cold", "warm"):
        db.clear_demo()
        with SyntheticServer("normal") as server:
            if label == "warm":
                try:
                    pooled = db.open_pool(args.pool_size)
                except RuntimeError as exc:
                    warm_blocker = str(exc)
                    break
                worker = Engine(pooled, server.base_url, worker_id="bench-warm")
                for j in range(5):
                    warmed=worker.execute(session_id=str(uuid.uuid4()),tool_call_id="warmup",start_at=_fresh_time(offset=4)+timedelta(hours=j))
                    if warmed.voice != "BOOKED": raise RuntimeError("warm-up did not book")
                server.state.posts.clear()
            else:
                pooled = None; worker = None
            try:
                for i in range(n):
                    sid = str(uuid.uuid4()); when = _fresh_time(offset=2) + timedelta(minutes=i * 40)
                    if label == "cold":
                        current = Engine(db, server.base_url, worker_id=f"bench-cold-{i}")
                    else:
                        current = worker
                    out = current.execute(session_id=sid, tool_call_id=f"bench-{i}", start_at=when)
                    if out.voice != "BOOKED": raise RuntimeError(f"unconfirmed benchmark action: {out.voice}/{out.reason}")
                    samples[label].append({"elapsed_ms": out.timing.elapsed_ms, "db_ms": out.timing.db_ms,
                                           "local_ms": max(0, out.timing.elapsed_ms-out.timing.upstream_socket_ms-out.timing.waits_ms),
                                           "crypto_ms": out.timing.crypto_ms, "upstream_socket_ms": out.timing.upstream_socket_ms,
                                           "waits_ms": out.timing.waits_ms})
            finally:
                if pooled is not None:
                    pooled.close()
            if server.state.posts.__len__() != n:
                raise RuntimeError(f"receiver measured {len(server.state.posts)} POSTs for n={n}")

    def summary(rows):
        out = {"n": len(rows)}
        if not rows:
            return out
        for key in rows[0]:
            values = sorted(x[key] for x in rows)
            p50 = statistics.quantiles(values, n=100, method="inclusive")[49] if len(values) >= 2 else values[0]
            p95 = statistics.quantiles(values, n=100, method="inclusive")[94] if len(values) >= 2 else values[0]
            out[key] = {"raw_ms": [round(x, 4) for x in values], "p50_ms": round(p50, 4), "p95_ms": round(p95, 4), "measured": True}
        return out
    print(json.dumps({"status": "PASS" if warm_blocker is None else "PARTIAL",
                      "receiver_http_post_count": n if warm_blocker is None else None,
                      "cold_start_separate": summary(samples["cold"]),
                      "warmed_pool_prepared_sql_crypto": summary(samples["warm"]),
                      "warm_blocker": warm_blocker}, sort_keys=True))
    return 0


def child_dispatch(args) -> int:
    db = Database(_dsn(args))
    engine = Engine(db, args.base_url, worker_id=args.worker_id, signer=_configured_signer())
    out = engine.execute(session_id=args.session_id, tool_call_id="child", start_at=datetime.fromisoformat(args.start), recover=False)
    print(json.dumps({"voice_result": out.voice, "posted": out.posted}))
    return 0


def _configured_signer() -> ReceiptSigner:
    seed=os.environ.get("FOUNDRY_PG_SIGNING_SEED")
    if not seed:
        raise SystemExit("configure a private shared synthetic receipt seed in FOUNDRY_PG_SIGNING_SEED")
    return ReceiptSigner.from_seed(bytes.fromhex(seed))


def recover_outbox(args) -> int:
    db=Database(_dsn(args))
    worker=Engine(db,args.base_url,worker_id=args.worker_id,can_dispatch=False,signer=_configured_signer())
    until=time.monotonic()+args.seconds
    while True:
        for result in worker.recover_due(limit=10):
            if result.voice != "BOOKED":
                print(_report_line("outbox", result),flush=True)
        if time.monotonic()>=until: return 0
        time.sleep(min(1.0,max(0,until-time.monotonic())))


def _stripe_marker(label: str) -> str:
    import hashlib
    return "FDR1:" + hashlib.sha256(("foundry-stripe-proof:" + label).encode()).hexdigest()


def _stripe_proof_fixture(db: Database, client: StripeClient, server: SyntheticStripeServer) -> dict:
    """Run bounded local evidence; all returned fields are sanitized counts/booleans."""
    signer = ReceiptSigner.generate()
    principal = "synthetic-authenticated-principal"
    currency = "usd"
    payment_marker = _stripe_marker("one-captured-payment-intent")
    payment_intent = client.create_captured_payment_intent(amount=10000, currency=currency, marker=payment_marker)
    payment_intent_id = payment_intent["id"]
    report: dict[str, object] = {
        "mode": "local_stateful_stripe_shaped_fixture",
        "synthetic_only": True,
        "payment_intent_captured": True,
        "payment_intent_count": 1,
    }

    # Bad comparison: putting tool_call_id in the Stripe key makes two valid
    # partial refunds. This is measured, not used by Foundry.
    before = server.state.refund_post_attempts
    tool_rows = []
    for tool_id, amount in (("tool-a", 200), ("tool-b", 300)):
        tool_rows.append(client.create_refund(
            payment_intent=payment_intent_id, amount=amount, currency=currency,
            marker=_stripe_marker("tool-" + tool_id), idempotency_key="tool-call-key-" + tool_id,
        ).body)
    report["tool_call_id_keys"] = {
        "partial_refunds_landed": len(tool_rows),
        "post_count": server.state.refund_post_attempts - before,
        "two_partial_refunds_fit": len(tool_rows) == 2,
    }

    # Correct comparison: one stable grant-level Stripe-only key. A direct
    # duplicate demonstrates Stripe idempotency; Foundry's own second caller
    # is stopped at the grant fence and does not issue another POST.
    stable = StripeEngine(db, client, worker_id="stripe-stable-proof", signer=signer)
    stable_first = stable.execute(session_id="stable-session", action="stable-refund", tool_call_id="tool-1",
                                  principal=principal, payment_intent_id=payment_intent_id,
                                  currency=currency, amount=400)
    stable_second = stable.execute(session_id="stable-session", action="stable-refund", tool_call_id="tool-2",
                                   principal=principal, payment_intent_id=payment_intent_id,
                                   currency=currency, amount=400)
    stable_spec = stable._spec(action="stable-refund", account_id=client.account_id,
                               payment_intent_id=payment_intent_id, currency=currency,
                               amount=400, principal=principal)
    duplicate = client.create_refund(payment_intent=payment_intent_id, amount=400, currency=currency,
                                     marker=stable_spec.marker, idempotency_key=stable_spec.idempotency_key)
    mismatch_rejected = False
    try:
        client.create_refund(payment_intent=payment_intent_id, amount=401, currency=currency,
                             marker=stable_spec.marker, idempotency_key=stable_spec.idempotency_key)
    except StripeAPIError as exc:
        mismatch_rejected = exc.code == "idempotency_key_reuse"
    stable_drift = stable.execute(session_id="stable-session", action="stable-refund", tool_call_id="tool-drift",
                                  principal=principal, payment_intent_id=payment_intent_id,
                                  currency=currency, amount=401)
    report["stable_grant_key"] = {
        "first_accepted": stable_first.voice == "ACCEPTED",
        "second_replayed": stable_second.replay and stable_second.voice == "ACCEPTED",
        "stripe_idempotent_replay": duplicate.replayed,
        "stripe_idempotency_mismatch_rejected": mismatch_rejected,
        "amount_drift_rejected": stable_drift.voice == "DENIED" and stable_drift.reason == "AMOUNT_DRIFT_REJECTED",
    }

    # Foundry drill: pre-mint one exact grant, let a child claim it, then have
    # 99 other tool IDs contend. The child pauses after validating the accepted
    # API response and before its DB acceptance receipt is recorded.
    foundry = StripeEngine(db, client, worker_id="stripe-foundry-proof", signer=signer)
    foundry_spec = foundry._spec(action="foundry-refund", account_id=client.account_id,
                                 payment_intent_id=payment_intent_id, currency=currency,
                                 amount=700, principal=principal)
    grant_id = foundry_spec.grant_id
    child_cmd = [sys.executable, "-m", "foundry_pg_fence_demo", "stripe-child",
                 "--dsn", db.dsn, "--base-url", server.base_url, "--worker-id", foundry.worker_id,
                 "--worker-epoch", str(foundry.epoch), "--action", "foundry-refund",
                 "--principal", principal, "--payment-intent", payment_intent_id,
                 "--currency", currency, "--amount", "700", "--session-id", "foundry-session"]
    child_env = {**os.environ, "FOUNDRY_STRIPE_TEST_KEY": "sk_test_fixture",
                 "FOUNDRY_STRIPE_ACCOUNT_ID": ACCOUNT_ID, "FOUNDRY_PG_SIGNING_SEED": signer.seed().hex(),
                 "PYTHONPATH": str(Path(__file__).resolve().parents[1])}
    child = subprocess.Popen(child_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=child_env)
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            rows = db.call("SELECT status FROM pgf_stripe_grants WHERE grant_id=%s", (grant_id,))
            status = str(rows[0][0]) if rows else None
            if status == "PENDING_VERIFY":
                break
            if child.poll() is not None:
                raise RuntimeError("Stripe child exited before claiming the grant")
            time.sleep(0.02)
        contenders = []
        with ThreadPoolExecutor(max_workers=24) as executor:
            futures = [executor.submit(foundry.execute, session_id="foundry-session", action="foundry-refund",
                                       tool_call_id=f"tool-{i}", principal=principal,
                                       payment_intent_id=payment_intent_id, currency=currency, amount=700)
                       for i in range(1, 100)]
            contenders = [future.result() for future in futures]
        confirmed_before_kill = False
        while time.monotonic() < deadline:
            rows = client.list_refunds(payment_intent=payment_intent_id)
            if len(exact_succeeded_refunds(rows, account_id=client.account_id, payment_intent=payment_intent_id,
                                           amount=700, currency=currency, marker=foundry_spec.marker)) == 1:
                confirmed_before_kill = True
                break
            time.sleep(0.02)
        if not confirmed_before_kill:
            raise RuntimeError("test API did not confirm the exact accepted refund before kill")
        child.kill()
        child.wait(timeout=3)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=3)
    posts_before_recovery = server.state.refund_post_markers.count(foundry_spec.marker)
    recovery = StripeEngine(db, client, worker_id="stripe-foundry-recovery", can_dispatch=False, signer=signer)
    recover_until = time.monotonic() + 2
    while True:
        recovered = recovery.recover(grant_id=grant_id, account_id=client.account_id,
                                     payment_intent_id=payment_intent_id, currency=currency,
                                     amount=700, principal=principal, marker=foundry_spec.marker)
        if recovered.reason != "RECOVERY_LEASE_DENIED" or time.monotonic() >= recover_until:
            break
        time.sleep(.025)
    posts_after_recovery = server.state.refund_post_markers.count(foundry_spec.marker)
    drift_engine = StripeEngine(db, client, worker_id="stripe-foundry-drift", signer=signer)
    drift = drift_engine.execute(session_id="foundry-session", action="foundry-refund", tool_call_id="drift",
                                 principal=principal, payment_intent_id=payment_intent_id,
                                 currency=currency, amount=701)
    exact_rows = exact_succeeded_refunds(client.list_refunds(payment_intent=payment_intent_id),
                                         account_id=client.account_id, payment_intent=payment_intent_id,
                                         amount=700, currency=currency, marker=foundry_spec.marker)
    report["foundry_100_contenders"] = {
        "contenders": 100,
        "separate_tool_ids": True,
        "replays_or_in_flight": sum(result.replay or result.reason == "GRANT_IN_FLIGHT" for result in contenders),
        "drift_rejected": drift.voice == "DENIED" and drift.reason == "AMOUNT_DRIFT_REJECTED",
        "accept_confirmed_before_hard_kill": confirmed_before_kill,
        "child_killed_before_app_receipt": child.returncode != 0,
        "fresh_recovery": recovered.voice == "ACCEPTED" and recovered.reason == "EXACT_READ_ONLY_REFUND_RECOVERY",
        "recovery_post_count": posts_after_recovery - posts_before_recovery,
        "actual_refunds_for_foundry_marker": len(exact_rows),
        "foundry_refund_post_count": posts_after_recovery,
    }
    verified = verify_rows(db.stripe_receipts(), signer.public_bytes(), trusted_head=db.stripe_head())
    report["signed_ed25519_receipts"] = {"verified": verified["verified"], "count": verified["count"]}
    drill = report["foundry_100_contenders"]
    if (drill["replays_or_in_flight"] != 99 or drill["recovery_post_count"] != 0
            or drill["foundry_refund_post_count"] != 1 or drill["actual_refunds_for_foundry_marker"] != 1
            or not all(drill[k] for k in ("drift_rejected", "accept_confirmed_before_hard_kill",
                                          "child_killed_before_app_receipt", "fresh_recovery"))
            or not verified["verified"]):
        raise RuntimeError("Stripe fixture proof failed: " + json.dumps(report, sort_keys=True))
    report["status"] = "PASS"
    return report


def stripe_proof(args) -> int:
    db = Database(_stripe_dsn(args))
    db.install()
    db.clear_stripe_demo()
    with SyntheticStripeServer() as server:
        client = StripeClient("sk_test_fixture", ACCOUNT_ID, base_url=server.base_url, fixture=True)
        print(json.dumps(_stripe_proof_fixture(db, client, server), sort_keys=True))
    return 0


def stripe_child(args) -> int:
    key = os.environ.get("FOUNDRY_STRIPE_TEST_KEY", "")
    account = os.environ.get("FOUNDRY_STRIPE_ACCOUNT_ID", "")
    if not key or not account:
        raise SystemExit("synthetic Stripe child requires TEST-only environment configuration")
    db = Database(args.dsn)
    signer = ReceiptSigner.from_seed(bytes.fromhex(os.environ["FOUNDRY_PG_SIGNING_SEED"]))
    client = StripeClient(key, account, base_url=args.base_url, fixture=True)
    worker = StripeEngine(db, client, worker_id=args.worker_id, signer=signer, epoch=args.worker_epoch)
    worker.execute(session_id=args.session_id, action=args.action, tool_call_id="child-tool",
                   principal=args.principal, payment_intent_id=args.payment_intent,
                   currency=args.currency, amount=args.amount, pause_after_api_accept=30.0)
    return 0


def verify_chain(args) -> int:
    from cryptography.exceptions import InvalidSignature
    db = Database(_dsn(args))
    try:
        seq,digest=args.trusted_head.split(":",1)
        trusted=(int(seq),bytes.fromhex(digest))
        result=verify_rows(db.receipts(), bytes.fromhex(args.public_key_hex), trusted_head=trusted)
    except (ValueError,InvalidSignature) as exc:
        print(json.dumps({"verified":False,"error":str(exc) or "invalid signature"}))
        return 1
    print(json.dumps(result,sort_keys=True))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("verify", help="run all synthetic failure drills")
    _common(p); p.add_argument("--exceptions-jsonl",type=Path); p.set_defaults(fn=verify)
    p = sub.add_parser("benchmark", help="measure cold and warmed real PostgreSQL runs")
    _common(p); p.add_argument("-n", type=int, default=20); p.add_argument("--pool-size", type=int, default=4); p.set_defaults(fn=benchmark)
    p = sub.add_parser("child-dispatch", help=argparse.SUPPRESS)
    p.add_argument("--dsn", required=True); p.add_argument("--base-url", required=True); p.add_argument("--session-id", required=True); p.add_argument("--worker-id", required=True); p.add_argument("--start", required=True); p.set_defaults(fn=child_dispatch)
    p = sub.add_parser("recover-outbox",help="run a bounded read-only recovery worker")
    _common(p); p.add_argument("--base-url",required=True); p.add_argument("--worker-id",default="recover-cli")
    p.add_argument("--seconds",type=int,choices=range(0,61),default=0); p.set_defaults(fn=recover_outbox)
    p = sub.add_parser("stripe-proof", help="run the local Stripe-shaped fixture proof")
    _common(p)
    p.set_defaults(fn=stripe_proof)
    p = sub.add_parser("stripe-child", help=argparse.SUPPRESS)
    p.add_argument("--dsn", required=True); p.add_argument("--base-url", required=True)
    p.add_argument("--worker-id", required=True); p.add_argument("--worker-epoch", type=int, required=True)
    p.add_argument("--action", required=True); p.add_argument("--principal", required=True)
    p.add_argument("--payment-intent", required=True); p.add_argument("--currency", required=True)
    p.add_argument("--amount", type=int, required=True); p.add_argument("--session-id", required=True)
    p.set_defaults(fn=stripe_child)
    p = sub.add_parser("verify-chain", help="reserved for a persisted trusted public-key workflow")
    _common(p); p.add_argument("--trusted-head",required=True); p.add_argument("--public-key-hex",required=True); p.set_defaults(fn=verify_chain)
    args = parser.parse_args(argv)
    return args.fn(args)
