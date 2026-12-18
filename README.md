# Foundry: verify a write after a timeout

A tool changes a record, but its response never comes back. Did the write fail, or did it save and lose the response? Foundry records the attempt and checks the destination before a retry. If the evidence is incomplete, it reports `UNKNOWN`.

## 1. Install

Install the stable demo with Python 3.10+ in a virtual environment:

```sh
python -m pip install https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/releases/download/v0.5.1/foundry_lost_receipt_demo-0.5.1-py3-none-any.whl
```

## 2. Run the bundled incident

```sh
python -m foundry_lost_receipt_demo.quickstart replay
```

No API keys, database server, or live service calls. The bundled replay uses a redacted Matrix incident. At the retry decision, Foundry had no proof and reported `UNKNOWN`. Later evidence showed three deliveries. This is a retrospective replay, not a claim that Foundry prevented those deliveries.

## Try the dropped-response test

The loopback server commits one synthetic approval and drops the HTTP response. The example client checks the saved record without sending another write:

```sh
python -m foundry_lost_receipt_demo.mock_server -- python -m foundry_lost_receipt_demo.example reconcile
```

Expected: `PASS`, one write attempt, one commit. This runs locally; it does not connect to Salesforce or Open Dental.

## Wrap your own tool

Start with [the Python example](examples/wrap_your_tool.py). The wrapper observes by default; retry protection is opt-in and requires a read-only check that can identify the original write. See the [retry protection contract](docs/retry-guard.md) for setup and limits.

## Scope and evidence

This public repository contains the Python wrapper contract, the loopback demo, and published evidence. The production runtime, dispatch fence, recovery workers, and receipt signer are maintained separately.

- [Stripe test-mode recovery results](docs/stripe-recovery-gate.md) and [the historical test diff](https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/pull/8/files)
- [Historical Week 4 benchmark](docs/evidence/week4-blueprint/comparison.md)
- [Open Dental synthetic probe](docs/opendental-contract.md)
- [Older demos and trace tools](docs/older-demos.md)
