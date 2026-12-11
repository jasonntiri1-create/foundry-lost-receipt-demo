import unittest

from foundry_lost_receipt_demo.shadow import (
    LANDED, NOT_LANDED, STILL_QUEUED, UNKNOWN, SQLiteEvidenceStore, ShadowVerifier,
)


class ShadowDecisionGuardrails(unittest.TestCase):
    def test_old_queue_evidence_does_not_authorize_a_hold(self):
        with SQLiteEvidenceStore() as store:
            verifier = ShadowVerifier(store)
            verifier.add_evidence(dict(
                evidence_id="q", action_id="a", attempt_id="t", source="queue",
                signal="owned", reliable=True, observed_as_of=1,
            ))
            self.assertEqual(verifier.assess("a", as_of=1).state, STILL_QUEUED)
            self.assertEqual(verifier.assess("a", as_of=2).state, UNKNOWN)
            self.assertEqual(verifier.assess("a").state, UNKNOWN)
            verifier.add_evidence(dict(
                evidence_id="n", action_id="a", attempt_id="t", source="provider",
                signal="not_landed", conclusive=True, observed_as_of=2,
            ))
            self.assertEqual(verifier.assess("a", as_of=2).state, NOT_LANDED)
            store.record_invocation_start("a", "t2")
            self.assertEqual(verifier.assess("a").state, UNKNOWN)

    def test_a_retrospective_record_cannot_change_a_past_decision(self):
        with SQLiteEvidenceStore() as store:
            verifier = ShadowVerifier(store)
            verifier.add_evidence(dict(
                evidence_id="d", action_id="a", attempt_id="t", source="destination",
                signal="landed", delivery_id="delivery", reliable=True,
                retrospective=True, observed_as_of=1,
            ))
            self.assertEqual(verifier.assess("a", as_of=2).state, UNKNOWN)
            self.assertEqual(verifier.assess("a").state, LANDED)
