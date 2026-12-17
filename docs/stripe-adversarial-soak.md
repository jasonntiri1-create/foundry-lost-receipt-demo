# Real Stripe test-mode adversarial gate

Use a fresh loopback PostgreSQL 16.2 database named `od_stripe_*` with
`fsync`, `synchronous_commit`, and `full_page_writes` enabled. Install the
project with its `pg-fence` extra. Use Linux: the test uses SIGKILL and fork.

Inject a restricted **test** credential via `FOUNDRY_STRIPE_TEST_KEY` and
set `FOUNDRY_STRIPE_ACCOUNT_ID` and `FOUNDRY_PG_DSN` through your
approved secret and environment setup. Never commit or paste a key. The
credential needs account and balance read, PaymentIntent read/write, and
refund read/write in the explicitly selected test environment. The runner
rejects live keys, mismatched account, non-test balance, redirects, existing
local schema, and writes outside freshly created test fixtures.

```sh
PYTHONPATH=src python examples/stripe_adversarial_soak.py \
  --confirm-test-only --cohorts 10 --out stripe-test-soak.jsonl
```

Ten cohorts run 100 Foundry calls apiece: one dispatch, 79 same-intent
replays with new call IDs, and 20 changed-amount calls. Each dispatch uses
a freshly captured synthetic Stripe PaymentIntent; the runner withholds the
successful Stripe refund response before the engine sees it, then kills
the worker. Recovery admits only reads and compares the original refund,
filters by the original action marker, and verifies the Ed25519 chain.
No deliberate Stripe overload is generated. Requests are paced; an upstream
failure halts the cohort and does not trigger another refund. **A fresh,
no-mock report is the pass condition.** This tests an induced client-side
response loss, not a Stripe outage or a production SLA.
