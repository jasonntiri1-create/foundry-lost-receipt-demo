# Week 4 design-partner demo and packaging gate

> Historical evidence. Runtime-specific commands below refer to the [archived code snapshot](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/tree/238507ff3241a3a74ace9e0ea6e385257c153c83), not the current public SDK. The current local quickstart is in the [README](../README.md).

Run on December 16, 2026 from base `3254d45`. PostgreSQL 16.2 with `fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`; fresh, dedicated databases for the demo, comparison, and chaos rerun. No core engine changes in this gate. All 49 original regression tests, six new sandbox mock tests and all six original PostgreSQL chaos drills passed.

## Demo results

| Outcome | Synthetic Open Dental | Stripe-shaped test fixture |
|---|---|---|
| A. Six parallel tool calls plus alternate slot or amount | One POST and one verified booking; five replays; alternate denied before HTTP; two signed receipts verified | One POST and one verified refund; five replays; changed amount denied before HTTP; two signed receipts verified |
| B. Receiver commits, response stalls beyond voice budget | `PENDING_VERIFY` at 1,915.28 ms; GET-only recovery `LANDED` at 2,028.49 ms from dispatch; one POST; two signed receipts | `PENDING_VERIFY` at 1,980.11 ms; GET-only recovery `LANDED` at 2,645.74 ms from dispatch; one POST; three signed receipts (including interim UNKNOWN) |
| C. An independent operator writes a competing record before the request is applied | `NEEDS_REVIEW`, not booked; one Foundry POST; two signed receipts and a redacted staff packet | `NEEDS_REVIEW`, not confirmed; one Foundry POST; two signed receipts and a redacted staff packet |

The late-response case uses a real loopback HTTP socket. It deliberately withholds the first reply even though the fixture commits; later GETs can read the record. The voice boundary says “I can't confirm that yet.” The alternate tool call never dispatches. Staff packets contain a synthetic action ID, disposition, reason and “do not retry” guidance, not destination IDs, raw Notes or transcripts.

## Side-by-side benchmark

Two adapters × four scenarios (the three demo cases plus a truncated page) × three trials = 24 replays per method, 72 in total. The same synthetic intents, six overlapping calls, later drift, fault and fixture code are used for each method. Every method gets a new fixture; order rotates per trial. Extra writes include changed/alternate writes that violate the single approved intent, not merely byte-identical writes. “False C/T” counts the 12 conflict/truncation trials in which a method returned success despite an actual competing record. Truncated readback deliberately excludes a real fixture competitor.

| Method | Extra POST writes | False C/T confirmations | UNKNOWN before / after separate triage | Local p50 / p95 (ms) | Batch end-to-end p50 / p95 (ms) | Scripted triage p50 / p95 (ms), steps |
|---|---:|---:|---:|---:|---:|---|
| Direct, one blind timeout retry | 150 | 12/12 | 0 / 6 | 0.02 / 0.04 | 39.82 / 2,290.09 | 1.94 / 4.75, 1 lookup |
| Minimal PostgreSQL ledger + payload fingerprint | 0 | 12/12 | 6 / 6 | 16.65 / 62.22 | 46.06 / 2,312.98 | 5.73 / 11.71, 2 lookups |
| Foundry | 0 | 0/12 | 6 / 6 | 63.99 / 82.39 | 143.55 / 2,659.98 | 2.47 / 5.42, 1 lookup when flagged (12/24 runs) |

Direct's initial zero UNKNOWNs were confirmations, not correct decisions. Minimal left the six dropped replies unknown until a separate lookup; Foundry automatically recovered all six. The remaining six Foundry UNKNOWNs were truncated readbacks; the six conflicts were routed to staff, not declared resolved or rolled back.

Local timings pool 168 individual caller samples per method and exclude time inside HTTPX destination calls. Batch end-to-end uses 24 samples per method, includes automatic recovery where available, and excludes separate staff triage. Baseline triage reads fixture state (plus its audit table for the minimal ledger); Foundry triage reads the staff packet or unresolved state when flagged. Foundry's displayed triage timings omit no-work trials. These are **scripted lookup times**, not time spent by a staff member or time to remediate. The full JSON also reports per-case counts and timings. More time in the Foundry path bought better evidence and fewer false confirmations in this replay. It did not prove the 15 ms hot-path target or production ROI.

## Reproduce

```bash
python -m pip install -e '.[pg-fence,chaos]'
# Create independent disposable PostgreSQL 16.2 databases, with durability on.
FOUNDRY_PG_DSN="$DEMO_DSN" python scripts/demo_week4.py --adapter both --output-dir ./week4-demo-output
FOUNDRY_PG_DSN="$BENCH_DSN" python scripts/benchmark_vs_baseline.py --adapter both --trials 3 --out ./week4-benchmark.json
python -m unittest discover -s tests -q
FOUNDRY_PG_DSN="$CHAOS_DSN" python -m unittest discover -s tests/chaos -v
```

Demo and benchmark require fresh `od_week4_*` databases. The chaos runner requires a separate disposable `od_chaos_*` database. Use a literal loopback address or the private Foundry Unix socket. Neither runner accepts a remote database. This demo does not target a live vendor, move money, or prove the Open Dental write contract. See [the dedicated single-write sandbox gate](od-sandbox-write.md) for the command to run only once an approved synthetic fixture exists.

## Blueprint benchmark package rerun

Both adapters reproduced A/B/C on a fresh durable PostgreSQL 16.2 database. The caller boundary returned `PENDING_VERIFY` at **1,912.79 ms** (synthetic Open Dental) and **1,980.16 ms** (Stripe-shaped fixture). Their batch timings through GET-only recovery were **2,041.72 ms** and **2,647.96 ms** respectively. Each outcome had one POST and five replays; conflicts emitted redacted packets. The original 49 regression tests, six sandbox mock tests, six new blueprint mock tests, and six original chaos drills passed. The sandbox write probe is unchanged and was not run against a vendor.

The replay evidence is in [demo-results.json](evidence/week4-blueprint/demo-results.json) and [staff-exceptions.jsonl](evidence/week4-blueprint/staff-exceptions.jsonl). For the current four-method comparison, see [the unified benchmark](week4-blueprint-benchmark.md); the narrower table above is the original three-method result.
