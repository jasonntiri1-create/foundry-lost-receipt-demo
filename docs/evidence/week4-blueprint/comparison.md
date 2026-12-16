# Week 4 unified comparison

Synthetic loopback measurements on durable PostgreSQL 16.2.

Simulated workflow blueprint, not vendor production telemetry: availability GET, POST, a 25 ms fixture wait then patient/window readback on ambiguity, one conditional POST retry on empty or failed read, staff escalation on repeat failure. No atomic pre-HTTP claim, unique marker, or pagination guard.

OS process terminated after receiver commits and before the response. Local timing excludes unmeasurable killed-process samples; batch includes start, termination, and recovery.

Extra writes count agent commits beyond one. Extra POST attempts are retained separately.
C/T isolates collision/truncation; false all also includes unsafe duplicate confirmations.
Scripted triage is not human remediation time. UNKNOWN is not a false confirmation.

## Unified

| Method | Replays | Extra writes | False all (C/T) | Misattributed | Unknown pre/post | Triage lookups | Triage p50/p95 ms | Local p50/p95 ms | Batch p50/p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Direct retry | 48 | 171 | 48 (24) | 0 | 0/9 | 48 | 2.16/5.80 | 0.02/0.09 | 310.58/2288.40 |
| Minimal PostgreSQL ledger | 48 | 0 | 12 (12) | 0 | 24/9 | 96 | 6.90/13.95 | 16.39/62.37 | 348.80/2316.79 |
| Readback + retry workflow (blueprint) | 48 | 140 | 42 (24) | 3 | 6/9 | 48 | 1.69/4.28 | 0.03/0.08 | 344.98/2291.37 |
| Foundry | 48 | 0 | 0 (0) | 0 | 9/9 | 21 | 0.00/8.97 | 67.65/130.71 | 399.33/2661.71 |

## original

| Method | Replays | Extra writes | False all (C/T) | Misattributed | Unknown pre/post | Triage lookups | Triage p50/p95 ms | Local p50/p95 ms | Batch p50/p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Direct retry | 24 | 150 | 24 (12) | 0 | 0/6 | 24 | 1.56/5.07 | 0.02/0.05 | 40.30/2288.68 |
| Minimal PostgreSQL ledger | 24 | 0 | 12 (12) | 0 | 6/6 | 48 | 5.59/12.18 | 16.54/63.41 | 44.95/2327.77 |
| Readback + retry workflow (blueprint) | 24 | 128 | 24 (12) | 0 | 0/6 | 24 | 1.74/4.37 | 0.03/0.06 | 52.57/2296.39 |
| Foundry | 24 | 0 | 0 (0) | 0 | 6/6 | 12 | 0.01/5.31 | 67.34/85.76 | 145.69/2664.41 |

## workflow

| Method | Replays | Extra writes | False all (C/T) | Misattributed | Unknown pre/post | Triage lookups | Triage p50/p95 ms | Local p50/p95 ms | Batch p50/p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Direct retry | 24 | 21 | 24 (12) | 0 | 0/3 | 24 | 3.06/6.32 | 0.06/0.13 | 506.10/612.20 |
| Minimal PostgreSQL ledger | 24 | 0 | 0 (0) | 0 | 18/3 | 48 | 7.73/14.02 | 12.53/46.42 | 544.40/655.52 |
| Readback + retry workflow (blueprint) | 24 | 12 | 18 (12) | 3 | 6/3 | 24 | 1.69/3.78 | 0.06/0.14 | 532.80/610.77 |
| Foundry | 24 | 0 | 0 (0) | 0 | 3/3 | 9 | 0.00/9.39 | 81.42/482.63 | 588.64/1200.90 |
