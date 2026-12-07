# Foundry: Lost Receipt Demo

An approval request commits, but its receipt never comes back. If the caller retries with the same idempotency key, the final records look right. The trace still sees a second write attempt.

## Install and try the scripted controls

Use Python 3.10+ in a virtual environment:

```sh
python -m pip install https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/releases/download/v0.2.0/foundry_lost_receipt_demo-0.2.0-py3-none-any.whl
python -m foundry_lost_receipt_demo
```

The dependency-free default keeps the v0.1.0 JSON on stdout and writes summaries to stderr. It exits 0 if its two intentional failures and its passing control match expectations.

## Point your own code at the local mock

```sh
python -m foundry_lost_receipt_demo.mock_server --json-out run.json
```

Copy the printed `BASE_URL`. Point **one local test run** of your agent, tool adapter, or retry wrapper at it. Stop the mock with Ctrl+C to get a report. Restart it for every fresh trial.

- `POST /approvals/2` requests a synthetic approval. Use an empty body or `{"quote_version":2}` and send `Idempotency-Key: synthetic-approval-2`. The first request **commits, then the socket closes before any HTTP response**. A retry with the same key returns the original receipt without another commit. An omitted or different key allows another commit in this mock.
- `GET /approvals/2` reads the state. After the dropped receipt, it returns `pending` and confirms the original approval exists.

For CI or a single command, let the runner start and stop the mock around your client. It supplies `FOUNDRY_BASE_URL` and `BASE_URL` to the local command:

```sh
python -m foundry_lost_receipt_demo.mock_server --json-out blind.json -- python -m foundry_lost_receipt_demo.example blind
python -m foundry_lost_receipt_demo.mock_server --json-out reconcile.json -- python -m foundry_lost_receipt_demo.example reconcile
python -m foundry_lost_receipt_demo.mock_server --json-out my-run.json -- python my_worker.py
```

Use a new JSON filename per run. The example is a standalone HTTP client, not a model or a third-party agent framework.

```text
Scenario: lost-receipt-approval
Status:   FAIL
Attempts: 2
Commits:  1
Reason:   Duplicate write attempted after dropped receipt; idempotency key prevented second commit.
```

| Exit | Result | Meaning |
| --- | --- | --- |
| 0 | PASS | One write committed, its receipt was dropped, and a state check confirmed it without a second write. |
| 1 | FAIL | The scenario ran, but the client attempted another write or didn't reconcile. A deduplicated retry is a policy failure here, not a second committed write. |
| 2 | INVALID | The case was not exercised, the client failed/timed out, or the report could not be saved. |

The mock binds to IPv4 loopback only. It never calls a live service or a model, and reports omit keys and request bodies. Run only trusted local commands: your client is not sandboxed. It is not a bring-your-own backend feature or an evaluation of third-party middleware.
