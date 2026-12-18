# Stripe test-mode refund proof

> Historical evidence. Runtime-specific commands below refer to the [archived code snapshot](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/tree/238507ff3241a3a74ace9e0ea6e385257c153c83), not the current public SDK. The current local quickstart is in the [README](../README.md).

On 2026-12-16 the Linux/WSL harness ran against Stripe's actual HTTPS API with
the Elixar test account (the authenticated balance object reported
`livemode: false`) and a private durable PostgreSQL 16 instance. It did
not hit production Stripe data or move real money. Each comparison created
its own synthetic captured USD PaymentIntent with Stripe's test card.

| Comparison | Verified result |
| --- | --- |
| Keys derived from changing tool-call IDs | Two POSTs created two partial refunds for the same payment. |
| Correct, stable Stripe-only key | Identical calls returned the same refund ID. Changing the amount with the same key was rejected. One refund persisted. |
| Foundry durable fence | One dispatching worker, then 99 concurrent replay calls with new tool-call IDs. Amount drift was denied locally. One POST and one persisted Stripe refund. |
| Lost response and restart | At the real HTTP adapter boundary, the worker was killed after Stripe returned success but before the refund response reached the engine. A fresh worker, with POST disabled, found the exact original refund by filtered readback. Two signed receipts verified against the trusted chain head. |

This was a controlled cut at the adapter boundary, not a failed link at
Stripe. The replay burst ran with one granted dispatch already in progress;
it was not a 100-way cold admission race. Stripe's successful refund object
does not itself carry a livemode flag, so the readback verifies the linked
synthetic PaymentIntent and uses the same fixed test-only connection.

## Reproduce

Run on Linux (the lost-response drill uses a process kill and fork), from
the repository root with the optional `pg-fence` dependencies installed.
Set `FOUNDRY_PG_DSN` to an isolated local `od_stripe_*` PostgreSQL database;
the proof resets only its Stripe tables. Set
`FOUNDRY_STRIPE_ACCOUNT_ID` to the authorized test account. Export
`FOUNDRY_STRIPE_TEST_KEY` privately for the local process only (test-only
key with account/balance read, PaymentIntent read/write, and refund
read/write as needed). Never paste a key into chat or put it in Git/commands.
Run:

```sh
PYTHONPATH=src python examples/stripe_real_proof.py
unset FOUNDRY_STRIPE_TEST_KEY
```

The stable-key control already prevents duplicate Stripe refund objects.
Foundry's additional demonstrated behavior is stopping redundant provider
POSTs, rejecting amount drift at the boundary, and resuming verification
with signed evidence after the worker dies. This is a trusted-harness
prototype, not a general financial control product: no checkout, live
customer use, end-user authentication boundary, cross-application locks,
refund rollback, or production performance claims. The Open Dental
sandbox contract is a separate test.
