# Foundry chaos test evidence

Run on December 16, 2026. Base: `f780bbf`. The six test methods exercise the appointment and Stripe refund prototypes against HTTPX ASGI fixtures and a disposable PostgreSQL 16.2 database. Checked PostgreSQL with `fsync=on`, `synchronous_commit=on` and `full_page_writes=on`. Original suite: 49 passed. Chaos suite: 6 passed, 10.174 seconds. The original appointment `verify` and local `stripe-proof` CLI smoke runs also passed.

## 100-call latency

| Adapter | Cold p50 (ms) | Cold p95 (ms) | Warm p50 (ms) | Warm p95 (ms) |
|---|---:|---:|---:|---:|
| Synthetic Open Dental | 309.875 | 370.576 | 307.676 | 361.626 |
| Stripe-shaped fixture | 552.346 | 745.932 | 535.650 | 723.706 |

Each cohort released 100 threaded clients through a barrier, used seeded 0–50 ms arrival jitter and distinct tool call IDs, and measured each invocation after jitter. Timings include PostgreSQL queueing, Python scheduling, and in-process HTTPX ASGI work. Cold runs started with zero pooled connections and an unopened measured HTTPX client; worker registration and Stripe synthetic payment creation were separate setup. Warm runs pre-opened all 12 pool connections and primed the measured HTTP client with a GET. Each adapter and each run had one persisted grant/action, one fixture-observed POST, 79 replays, 20 host-approval mismatches denied without an HTTP call, and no pool timeouts. These are burst latencies, not single-call local overhead or Internet/Stripe latency.

## Findings and fixes

| Drill | Defect or missing behavior | Evidence after fix |
|---|---|---|
| Cold herd | Eager-only pool; the initial lazy version also failed while handling an empty queue. A proposal reaching admission first could otherwise define the intent before grant creation. | Bounded lazy pool, broken-connection eviction and close handling. The harness supplies trusted immutable appointment intent/refund amount from the host, independently of tool arguments. All four cohorts met the counts above. |
| Expired lease | A recovery worker could take ownership before expiry or append without matching the grant's current owner. Stripe's recovery outbox misleadingly recorded POST. | SQL denies early takeover and compares owner/epoch for finalization. The stalled receiver committed first; B later verified via GET only. A could neither finalize with the stale epoch nor release the appointment claims. Stripe outbox now enforces GET; both chains verified. |
| Out-of-band drift | Marker-only matching, or trusting the Stripe response, could miss changes made outside Foundry. | Appointment verifier compares competing intervals on provider/chair. Stripe compares against a persisted preflight set of existing refund IDs. An unmarked conflict written immediately before the Foundry POST yielded NEEDS_REVIEW and a structured exception without false confirmation. Foundry cannot prevent the outside write. |
| 429, 504 and drop | Preflight errors could escape. Retry-After and ambiguous results were not treated consistently; retry data belonged to shared client state. | Preflight 429 creates no grant/claim; valid retry can use the same intent. After fencing, PENDING_VERIFY is the durable verification state. Recovery issues only GETs, with bounded backoff and response-local Retry-After. Unresolved results remain UNKNOWN without releasing claims or permitting another POST. |
| Skew, DST and partial pages | Vendor wall time was compared with the local clock. An incomplete page could look like a unique marker match. | +90-second vendor skew did not falsely stale the snapshot; vendor-relative age plus locally measured request age are used. Ambiguous DST local time was denied before fence; incomplete 100-item pages with a visible marker were UNKNOWN. |
| Lost receipt commit | A lost final database commit could escape the caller without a safe outcome. | Terminated a real PostgreSQL backend after executing finalization SQL but before commit on both adapters. Only the fence receipt survived. Fresh GET-only recovery finalized the original remote ID and verified the Ed25519 chain against its head. Shared offline verifier rejected edited canonical bytes, deleted middle sequence, reordered rows and changed previous hash. |

## Run it

```sh
python -m pip install -e '.[pg-fence,chaos]'
# DSN must name a disposable od_chaos_* database on local PostgreSQL 16.2.
# Use a loopback endpoint or a private /tmp/foundry-* Unix socket.
export FOUNDRY_PG_DSN='host=127.0.0.1 port=55432 dbname=od_chaos_local user=foundry'
python -m unittest discover -s tests -q
python -m unittest discover -s tests/chaos -v
```

The chaos suite installs its schema and clears its prototype tables between methods. Do not point it at any shared, customer or production database. This proves the prototype against synthetic HTTP behavior and a real PostgreSQL transaction failure. ASGI stalls/disconnects are fault simulations, not physical TCP failure measurements. Both adapters use scoped fixture reads. No production write, real-money movement, rollback, cross-system atomicity or production latency was tested. The separate [Open Dental public API probe](od-public-probe-evidence.md) was read-only and does not verify the vendor Note write contract.
