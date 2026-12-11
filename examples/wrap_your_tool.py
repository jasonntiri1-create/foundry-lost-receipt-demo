"""Connect one existing Python write tool; replace the two example imports."""
from hashlib import sha256
from time import time
from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore
from foundry_lost_receipt_demo.tool import WriteTool
from your_app import write_order, find_confirmed_write  # your existing code

# Persist these values in your job record; reuse action_id on every retry.
action_id = "order-123:update:v1"
fingerprint = sha256(b"orders:update:123:ready:v1").hexdigest()

def readback(prior_attempts):
    proof = find_confirmed_write(action_id, prior_attempts)  # read-only, with a timeout
    if proof is not None:  # an empty search is not proof of failure
        observed = time()
        yield dict(action_id=action_id, attempt_id=proof["attempt_id"],
                   evidence_id=f'{proof["evidence_id"]}:{observed}', source="destination",
                   signal="landed", delivery_id=proof["delivery_id"],
                   reliable=True, observed_as_of=observed)

with SQLiteEvidenceStore("foundry.sqlite") as db:
    tool = WriteTool(db, write_order, readback=readback, guard=False)
    # Pass a fresh attempt ID on each invocation; enable guard only after staging.
    tool.invoke(action_id, "attempt-1", intent_fingerprint=fingerprint,
                order_id="123", status="ready")
    print(tool.check(action_id).state)  # also call from the timeout recovery path
