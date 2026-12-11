# Shadow-verifier MVP

The shadow verifier is a local, read-only observer for exactly one existing
tool invocation. It does not send anything, retry anything, contact a Matrix
homeserver, or mutate an integration. The observer receives two caller-owned
stable identifiers: a logical `action_id` and a distinct `attempt_id`.

```python
from foundry_lost_receipt_demo.shadow import ShadowObserver, ShadowVerifier, SQLiteEvidenceStore

with SQLiteEvidenceStore("shadow.sqlite") as store:
    observe = ShadowObserver(store)
    result = observe.invoke(action_id, attempt_id, existing_tool, **tool_args)
```

Only the call identity, returned/raised outcome, exception type, and explicit
allow-listed evidence are stored. Arguments, return values, exception text,
message bodies, and payloads are not stored. `invoke` calls the original
function once, returns its value unchanged, or re-raises the same exception.
Any evidence-store error is swallowed so it cannot cause a second call or
replace the original outcome.

An independent adapter can add evidence later:

```python
with SQLiteEvidenceStore("shadow.sqlite") as store:
    verifier = ShadowVerifier(store)
    verifier.add_evidence({
        "evidence_id": "local-redacted-queue-fact",
        "action_id": action_id,
        "attempt_id": attempt_id,
        "source": "queue",
        "signal": "owned",
        "reliable": True,
        "observed_as_of": 4.2,
    })
    assessment = verifier.assess(action_id, as_of=4.2)
```

Unreliable queue, inconclusive provider, guessed, and uncorrelated records may
be stored for audit but do not qualify as evidence. `STILL_QUEUED` requires reliable positive queue acceptance/ownership evidence at the decision time. An old queue acknowledgment cannot authorize a hold indefinitely.
`LANDED` requires correlated, reliable destination evidence. Multiple
observations of the same delivery count once, and a later readback can
confirm an earlier unverified observation. Conflicting qualifying evidence
about the same attempt yields `UNKNOWN`. `NOT_LANDED` requires conclusive provider evidence. Timeouts,
error codes, guesses, expired logs, missing logs, and uncorrelated records
remain `UNKNOWN`. A historical `assess(..., as_of=...)` excludes evidence whose
observation timing is unknown or marked retrospective; the latest assessment can include retrospective
evidence. The hint is advisory only: `DO_NOT_RETRY` for known landed or
confirmed queued state, otherwise `UNKNOWN/NEEDS_RECONCILIATION`.

The checked-in case is a redacted reconstruction from the public incident:

```text
python -m foundry_lost_receipt_demo.shadow replay examples/rue-matrix-196802.json
python -m foundry_lost_receipt_demo.shadow replay examples/rue-matrix-196802.json --json
```

The fixture uses local redacted IDs, not claimed Matrix source IDs. Its
`event_time` values are explicitly labelled observed Matrix server timestamps,
not commit times. It reports the original and retry as later-confirmed landed
events and keeps the third event's time unknown. A production connection still
needs one consenting operator to supply attributable queue/destination/provider
evidence through this interface, plus a measured before/after study of
reconciliation time; this MVP does not quantify time saved or claim it would
have prevented the live incident.
