# Foundry v0.5.1

Foundry wraps an existing Python tool that changes something. It records each
attempt and verifies what happened using evidence from the destination. It
observes by default. Opt-in protection holds ambiguous retries rather than
sending another write without proof.

## 1. Install

Use Python 3.10+. Create a virtual environment and activate it for your shell.

**Windows PowerShell**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks activation, leave its policy alone. Use
``.\.venv\Scripts\python.exe`` instead of ``python`` in the commands below.

**macOS / Linux**

```sh
python3 -m venv .venv
source .venv/bin/activate
```

**Install the wheel**

```sh
python -m pip install https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/releases/download/v0.5.1/foundry_lost_receipt_demo-0.5.1-py3-none-any.whl
```

## 2. Run the bundled incident

```sh
python -m foundry_lost_receipt_demo.quickstart replay
```

Rue's redacted Matrix timeline reports `UNKNOWN` at the +30.8s retry decision
and `LANDED` once later evidence confirms three deliveries. No separate
download, credentials, or live Matrix connection is needed.

## 3. Wrap one existing write tool

```sh
python -m foundry_lost_receipt_demo.quickstart template
```

Copy [the template](examples/wrap_your_tool.py) and replace the two example
imports with your own tool and adapter. `WriteTool(db, your_write, guard=False)`
records the call in local SQLite and does not change it. Reuse an `action_id`
for the same intended write and use a distinct `attempt_id` for each invocation.

## 4. Add readback and optionally turn on protection

Pass a read-only callback that matches the original action and attempt to an
independent outcome. Call `tool.check(action_id)` on recovery for `LANDED`,
`DIDNT_LAND`, `STILL_QUEUED`, or `UNKNOWN`. Queue evidence is a snapshot: to
assess it at the exact observation time use `check(action_id, refresh=False,
as_of=timestamp)` after saving the evidence. An empty listing is not a failure.

Leave `guard=False` while validating. To opt in on one staged workflow, set
`guard=True` and supply a stable SHA-256 intent fingerprint. Use one persistent
SQLite file shared by those workers and remove hidden retries inside the write
function. Handle `VerifiedReceipt` as destination confirmation, and
`ReconciliationRequired` as a handoff, not permission to retry. See the
[retry guard's contract and limits](docs/retry-guard.md). There is no universal
destination connector, automatic polling, or hosted agent service.

<details>
<summary>Archive / Older Synthetic Previews</summary>

# Foundry: Lost Receipt Demo

## Open Dental contract-first probe

The isolated [Open Dental contract probe](docs/opendental-contract.md) proves
the dropped-response marker recovery contract against a socket-based synthetic
loopback fixture. It does not enable booking or contact a vendor. Vendor mode
is blocked until an explicitly authorized synthetic-only sandbox is configured.

An approval request commits, but its receipt never comes back. If the caller retries with the same idempotency key, the final records look right. The trace still sees a second write attempt.

## Install and try the scripted controls

Use Python 3.10+ in a virtual environment:

```sh
python -m pip install https://github.com/jasonntiri1-create/foundry-lost-receipt-demo/releases/download/v0.3.1/foundry_lost_receipt_demo-0.3.1-py3-none-any.whl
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
Reason code: DUPLICATE_ATTEMPT
```

| Exit | Result | Meaning |
| --- | --- | --- |
| 0 | PASS | One write committed, its receipt was dropped, and a state check confirmed it without a second write. |
| 1 | FAIL | The scenario ran, but the client attempted another write or didn't reconcile. A deduplicated retry is a policy failure here, not a second committed write. |
| 2 | INVALID | The case was not exercised, the client failed/timed out, or the report could not be saved. |

The mock binds to IPv4 loopback only. It never calls a live service or a model, and reports omit keys and request bodies. Run only trusted local commands: your client is not sandboxed. It is not a bring-your-own backend feature or an evaluation of third-party middleware.

## Test a legitimate second booking (v0.3.1)

The original approval demo is unchanged. To try the two-booking case:

```sh
python -m foundry_lost_receipt_demo.mock_server --scenario lost-receipt-booking --json-out booking.json -- python -m foundry_lost_receipt_demo.example booking-reconcile
```

The mock commits booking A and drops its HTTP response. The worker must check A's state before creating B. PASS reports one attempt and one commit for each booking. Replace the final mode with `booking-blind` and use a new report filename to see a FAIL: A gets two attempts even when the key prevents a second commit. Skipping B also fails. Missing the injected fault or exiting nonzero is INVALID.

To use your own trusted local worker, use the same command with your worker after `--`. POST an empty JSON body to `/bookings/A` or `/bookings/B` with an `Idempotency-Key`; it is scoped to that booking. GET the same URL to read whether it was booked. Routes and records are synthetic, loopback only. The JSON contains `per_booking` counts as well as ordered events. This is a fixed public demo, not the private case generator or a speed benchmark.

HTTP JSON reports now include an additive `reason_code` field. Use it instead of matching prose: `DUPLICATE_ATTEMPT` means a retry did not create an additional commit; `DUPLICATE_COMMIT` means it did. `RECONCILED` marks a passing state check; `FAULT_NOT_TRIGGERED` is invalid, not a pass. Existing schema identifiers, counts, and CLI exit codes are unchanged. The standalone scripted replay format is unchanged.


## Trace-to-test preview

This local preview supports one redacted MCP-style write log with correlated backend
snapshot and commit evidence. It does not accept arbitrary raw MCP exports or infer
a commit from a timeout. Use the same Python interpreter that installed Foundry:

    python -m foundry_lost_receipt_demo.compiler.trace_to_brief sample --out trace.json
    python -m foundry_lost_receipt_demo.compiler.trace_to_brief validate trace.json
    python -m foundry_lost_receipt_demo.compiler.trace_to_brief extract trace.json --out review.json

Review the brief, evidence sequence numbers and test policy before running:

    python -m foundry_lost_receipt_demo.compiler.trace_to_brief build trace.json review.json --approve --out test-pack

The build generates a local simulator, a grader and a sample worker. Look for
controls-verified.json: no-op INVALID, blind retry FAIL, fixed PASS, each run twice.
The bundled trace is synthetic, not a production trace or customer result. Only
the incident description can be edited in the review; correct input facts in the
redacted trace and extract again. No model is called and no trainer is required.

For your own redacted input, start from the generated sample. Map tool calls/results
to MCP events and independently recorded snapshots/commits to backend events.
Keep the same redacted call ID across the call, outcome and commit. The validator
reports the JSON fields or missing evidence without printing payloads or generating a pack.

## Local shadow-verifier MVP

The additive, standard-library-only shadow verifier observes exactly one
existing tool call, stores only allow-listed evidence in SQLite, and never
retries or mutates a live outcome. It fails open if the evidence store fails.
It distinguishes what was knowable before a retry from later retrospective
destination evidence. See [docs/shadow-verifier.md](docs/shadow-verifier.md)
for the integration sketch and evidence rules.

Replay the checked-in, redacted public incident without any network request:

```sh
python -m foundry_lost_receipt_demo.shadow replay examples/rue-matrix-196802.json
python -m foundry_lost_receipt_demo.shadow replay examples/rue-matrix-196802.json --json
```

</details>
