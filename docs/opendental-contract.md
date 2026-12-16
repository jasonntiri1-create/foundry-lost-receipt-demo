# Open Dental contract-first probe

This is a narrow, create-only contract probe. It does not enable or implement
booking, cancellation, retries, alternate-slot selection, PostgreSQL claims,
or the SDK state machine. The only passing evidence mode currently available
is a synthetic IPv4-loopback HTTP fixture.

The probe follows the published appointment contract:

- `GET /patients/{PatNum}` confirms an existing patient.
- `GET /appointments/Slots` checks the exact provider, operatory, date, and
  duration.
- bounded `GET /appointments` reads use `PatNum`, date range, `ClinicNum`, and
  `Offset`; a fresh `GET /appointments/{AptNum}` is required too.
- the single create payload uses `PatNum`, `Op`, `AptDateTime`, `Pattern`,
  exactly one opaque HMAC marker in `Note`, `ProvNum`, `ClinicNum`, and
  `AppointmentTypeNum`.

The vendor references are [API Appointments](https://www.opendental.com/site/apiappointments.html)
and [API Developer Setup](https://www.opendental.com/site/apisetup.html). Do
not use the credential printed in the setup page or the trial API. This
checkout found no explicitly authorized synthetic-only vendor endpoint or
authorization environment names, so vendor execution is `REAL_SANDBOX_BLOCKED`.

## Synthetic probe

The checked-in fixture contains only synthetic IDs (`900001`-`900005`) and a
future date. Run the dropped-response recovery test through the actual module
entry point:

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m foundry_lost_receipt_demo.opendental_contract `
  --mode local `
  --fixture tests/fixtures/opendental_synthetic_fixture.json `
  --state-file "$env:TEMP\foundry-opendental-contract-state.json" `
  --send-create
```

The local fixture commits before closing the socket, sends no response bytes,
counts POSTs and commits, supports bounded date/PatNum reads and `GET` by
`AptNum`, and reports `fault_origin=socket_closed_after_commit`. A passing run
must report `MARKER_ROUND_TRIP`, `post_count=1`, and `commit_count=1`.

Without `--send-create`, the probe performs preflight only. State is created
exclusively before dispatch and is durable. An existing state file refuses a
second POST. `--resume` is read-only and requires a still-running authorized
loopback endpoint via `--base-url`, or the vendor endpoint in vendor mode.
No cancellation is automated.

## Vendor mode

Vendor mode accepts only `https://api.opendental.com` and never follows
redirects or retries a transport or POST. The endpoint and authorization are operator-provided;
authorization is read only from environment variables and is never printed:

```powershell
$env:FOUNDRY_OPENDENTAL_ENDPOINT = 'https://api.opendental.com'
$env:FOUNDRY_OPENDENTAL_AUTHORIZATION = 'ODFHIR <authorized-synthetic-only-value>'
python -m foundry_lost_receipt_demo.opendental_contract `
  --mode vendor `
  --attest-synthetic-only `
  --fixture path\to\operator-supplied-synthetic-fixture.json `
  --state-file path\to\new-state.json
```

That command is preflight-only. Add `--send-create` only after an operator
has separately confirmed the endpoint is an authorized synthetic-only sandbox
and intends one create. The response is deliberately not trusted; recovery
uses bounded readback polls, never a second POST, and exact marker/field matching. Timings separate upstream
network wait, local processing, poll wait, throttle wait, and end-to-end time.
Synthetic timings do not establish a deployed p95 target.

## Verification boundary

The real vendor contract was not exercised, so no PostgreSQL transaction,
`DISPATCH_FENCED` record, signed receipt, production mode, or booking engine
was added. Those changes remain blocked until an authorized synthetic-only
vendor sandbox proves Note round-trip and reliable readback. The existing SDK
core and package defaults are unchanged.

## Recorded Windows run

One synthetic socket-drop run recorded 1 POST, 1 fixture commit, exact
marker recovery and a matching independent AptNum read. A representative run
reported 48.191 ms local processing, 67.809 ms socket wait, and 116.000 ms
end-to-end. This run missed 15 ms; it is not a service p95 benchmark. The
vendor path exited 3 (REAL_SANDBOX_BLOCKED) without sending. The full suite
passed 46/46.
