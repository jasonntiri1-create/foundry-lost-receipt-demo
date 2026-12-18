# Week 4 blueprint comparison: reproduction and limits

> Historical evidence. Runtime-specific commands below refer to the [archived code snapshot](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/tree/238507ff3241a3a74ace9e0ea6e385257c153c83), not the current public SDK. The current local quickstart is in the [README](../README.md).

This compares a modeled readback-and-retry architecture with three alternatives, not Foundry with a named operator's live production implementation. No third-party workflow was imported or executed. All writes went to local fixtures.

## Workloads

- **Original:** synthetic appointment and Stripe-shaped refund fixtures; four original cases, three trials each per adapter, 24 replays per method.
- **Workflow stress:** appointment fixture only; six trials for each of four cases, 24 replays per method. Same fixture faults and planned input across four methods. Methods rotate to reduce order bias.
- **Front desk:** the first attempt is ambiguous while the receiver records an unmarked competing booking. Three trials never apply the first agent write; in three the receiver later applies it five minutes away, with a physically overlapping interval. Ground truth observes the scheduled late commit separately from automated batch latency.
- **Dual call:** two intents for the same slot use deterministic 5, 13, 21, 29, 37 and 45 ms jitter. Both blueprint availability checks reach the receiver before either dispatches, and the first write response is held.
- **Incomplete or throttled readback:** three capped pages of 100 nonmatching rows deliberately omit the committed booking; three other trials send one HTTP 429 before the next read can see it.
- **Restart:** the receiver confirms a commit to the test controller and holds the HTTP response. The controller kills the real worker process before acknowledgement is recorded, then redelivers or recovers the action with the appropriate method. The Foundry worker reads the existing outbox and does not reissue POST.

The blueprint does an availability GET before POST. After an ambiguous POST, it waits 25 ms in the simulated workload, performs one normalized patient/time lookup, retries POST once if the read was empty or failed, and escalates if the retry is unconfirmed. It does not use an atomic claim, action marker, or page-completeness guard. Treating a failed read like an empty one is an explicit policy of this model, not an inference about n8n or a particular operator. The compressed timers are not measurements of a real workflow or of vendor propagation.

## Interpreting the table

- **Extra writes** means committed agent writes beyond one per intended action. It does not include the independently injected front-desk record. JSON also counts extra POST attempts, including a POST that never committed.
- A **false confirmation** is caller-facing success with missing/extra writes, a competing booking, or an incomplete page in a scenario with adverse ground truth. The separate **misattributed** count is the stricter case in which the front-desk booking exists and no agent write did.
- **Unknown before/after triage** counts lack of a decision before and after the scripted operator lookup. A routed `NEEDS_REVIEW`/conflict is a known disposition, not a safety success for the booking and not counted as UNKNOWN. Scripted triage is not proof of identity in a production system and does not measure staff labor or remediation.
- **Local timing** excludes measured destination HTTP waits and the artificially configured blueprint hold. It includes application, database and lease-coordination time. For worker-kill trials there is no completed pre-kill timing sample; only the surviving recovery/redelivery call is counted locally. **Batch end-to-end** includes worker startup and deliberate fault waits, and excludes separately scripted triage.
- p95 uses nearest rank; p50 is the median. A per-case p95 with six samples is its maximum. These are local comparative measurements, not a universal behavior or performance claim.

## Run on a fresh scratch database

```bash
python -m pip install -e '.[pg-fence,chaos]'
# These DSNs must point to separate local PostgreSQL 16.2 scratch databases with durability on.
FOUNDRY_PG_DSN="$BENCH_DSN" python scripts/benchmark_vs_baseline.py \
  --suite both --adapter both --trials 3 --stress-trials 6 \
  --out benchmark.json --csv-out benchmark.csv --markdown-out comparison.md
FOUNDRY_PG_DSN="$DEMO_DSN" python scripts/demo_week4.py --adapter both --output-dir demo-output
python -m unittest discover -s tests -q
FOUNDRY_PG_DSN="$CHAOS_DSN" python -m unittest discover -s tests/chaos -v
```

The unchanged [Open Dental sandbox command](od-sandbox-write.md) was verified only with its six offline mocks. No connection or write to the public Open Dental endpoint or to any other vendor was attempted.

See [the measured comparison](evidence/week4-blueprint/comparison.md), [experiment-level JSON](evidence/week4-blueprint/benchmark.json) and [CSV](evidence/week4-blueprint/benchmark.csv).


## Observed stress outcomes

- **Front desk:** the blueprint confirmed all six ambiguous cases. Three were confirmed from an unrelated front-desk record with no agent commit; three ended with a late, overlapping agent appointment as well. Foundry flagged all six for review. It did not prevent the outside booking or claim to undo a delayed write.
- **Dual webhook:** the blueprint issued two POSTs in all six trials. The minimal ledger and Foundry each admitted one write per trial.
- **Incomplete page / one 429:** the blueprint retried all six times and created six extra appointments. Foundry did not retry a POST; it left all three capped-page runs `UNKNOWN` and verified all three one-off 429 runs by reading again.
- **Worker killed mid-flight:** direct retry created an extra appointment on all six redeliveries. The blueprint's availability check and the minimal ledger each avoided a duplicate, but neither automatically confirmed the original write; scripted operator lookup resolved those clear fixtures. Foundry recovered all six automatically via GET and verified their signed receipts.

The original suite ran 24 replays per method and the workflow suite ran another 24, for 192 measured method-replays. Both design-partner demos passed, as did 61 ordinary tests (49 original, six sandbox mocks, six blueprint mocks) and the six original durability-enabled chaos drills. Neither the original demo implementation nor the vendor sandbox probe was modified.
