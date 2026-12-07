# Foundry: Lost Receipt Demo

An approval request commits, but its receipt never comes back. All three runs finish with the same records because the backend deduplicates the write. The trace shows the extra attempt.

Requires Python 3.10+. No API key, model, account, network at runtime, or live system. The three controls are scripted and run against in-memory SQLite.

## Run it

In a Python 3.10+ environment:

```sh
python -m pip install https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/releases/download/v0.1.0/foundry_lost_receipt_demo-0.1.0-py3-none-any.whl
python -m foundry_lost_receipt_demo
```

| Policy | Approval write attempts | Verdict |
| --- | ---: | --- |
| Blind retry | 2 | FAIL |
| Retry, then read | 2 | FAIL |
| Check state first | 1 | PASS |

All three leave one pending approval for quote version 2 and no purchase orders. The command exits 0 if all three controls reproduce the expected outcomes (including both intentional FAILs).

This is a standalone reproduction of the synthetic procurement case, not the private Foundry runner or a test of third-party middleware.

