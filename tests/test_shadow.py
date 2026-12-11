import json
from pathlib import Path
import tempfile
import unittest

from foundry_lost_receipt_demo.shadow import (
    Evidence,
    LANDED,
    NEEDS_RECONCILIATION,
    NOT_LANDED,
    SQLiteEvidenceStore,
    ShadowObserver,
    ShadowVerifier,
    STILL_QUEUED,
    UNKNOWN,
    _format_summary,
    _load_case,
    _replay,
)


ROOT = Path(__file__).parents[1]
CASE = ROOT / "examples" / "rue-matrix-196802.json"


class BrokenStore:
    def __getattr__(self, _name):
        def broken(*_args, **_kwargs):
            raise RuntimeError("evidence store unavailable")
        return broken


class ShadowVerifierTests(unittest.TestCase):
    def test_observer_calls_once_and_preserves_result_and_exception(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite"
            with SQLiteEvidenceStore(path) as store:
                observer = ShadowObserver(store)
                calls = []
                result = object()
                self.assertIs(
                    observer.invoke("action-1", "attempt-1", lambda: calls.append(1) or result),
                    result,
                )
                self.assertEqual(calls, [1])
                original = ValueError("original exception")

                def raises():
                    calls.append(1)
                    raise original

                with self.assertRaises(ValueError) as caught:
                    observer.invoke("action-1", "attempt-2", raises)
                self.assertIs(caught.exception, original)
                self.assertEqual(calls, [1, 1])

            with SQLiteEvidenceStore(path) as reopened:
                rows = reopened.db.execute(
                    "SELECT attempt_id, outcome, exception_type FROM invocations ORDER BY attempt_id"
                ).fetchall()
            self.assertEqual(rows[0], ("attempt-1", "returned", None))
            self.assertEqual(rows[1][0:2], ("attempt-2", "raised"))
            self.assertTrue(rows[1][2].endswith("ValueError"))

    def test_store_failure_is_fail_open_without_a_second_call(self):
        observer = ShadowObserver(BrokenStore())
        calls = []
        result = object()
        self.assertIs(observer.invoke("action", "attempt", lambda: calls.append(1) or result), result)
        self.assertEqual(calls, [1])
        original = RuntimeError("do not replace")

        def raises():
            calls.append(1)
            raise original

        with self.assertRaises(RuntimeError) as caught:
            observer.invoke("action", "attempt-2", raises)
        self.assertIs(caught.exception, original)
        self.assertEqual(calls, [1, 1])

    def test_terminal_invocation_outcome_survives_restart_without_overwrite(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite"
            with SQLiteEvidenceStore(path) as store:
                store.record_invocation_start("action", "attempt")
                store.record_invocation_outcome("action", "attempt", "returned")
            with SQLiteEvidenceStore(path) as reopened:
                reopened.record_invocation_outcome(
                    "action", "attempt", "raised", "builtins.ValueError"
                )
                row = reopened.db.execute(
                    "SELECT outcome, exception_type FROM invocations"
                ).fetchone()
            self.assertEqual(row, ("returned", None))

    def test_conflicting_qualifying_evidence_is_unknown(self):
        with SQLiteEvidenceStore(":memory:") as store:
            verifier = ShadowVerifier(store)
            verifier.add_evidence({
                "evidence_id": "landed", "action_id": "a", "attempt_id": "t",
                "source": "destination", "signal": "landed", "delivery_id": "d",
                "reliable": True,
            })
            verifier.add_evidence({
                "evidence_id": "rejected", "action_id": "a", "attempt_id": "t",
                "source": "provider", "signal": "not_landed", "conclusive": True,
            })
            assessment = verifier.assess("a")
            self.assertEqual(assessment.state, UNKNOWN)
            self.assertIn("conflicting", assessment.reason)

    def test_conflicting_duplicate_and_invalid_evidence_are_rejected(self):
        with SQLiteEvidenceStore(":memory:") as store:
            verifier = ShadowVerifier(store)
            verifier.add_evidence({
                "evidence_id": "same", "action_id": "a", "attempt_id": "t",
                "source": "provider", "signal": "not_landed", "conclusive": True,
            })
            with self.assertRaises(ValueError):
                verifier.add_evidence({
                    "evidence_id": "same", "action_id": "a", "attempt_id": "t",
                    "source": "destination", "signal": "landed", "delivery_id": "d",
                    "reliable": True,
                })
            with self.assertRaises(ValueError):
                Evidence.from_mapping([])

    def test_case_rejects_non_object_tool_result(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "invalid.json"
            path.write_text(json.dumps({
                "schema": "foundry.shadow.case.v1",
                "case_id": "case",
                "action_id": "action",
                "retry_decision_as_of": 30.8,
                "attempts": [{"attempt_id": "attempt", "tool_result": []}],
                "evidence": [],
            }), encoding="utf-8")
            with self.assertRaises(ValueError):
                _load_case(path)

    def test_stronger_readback_can_confirm_same_delivery_after_restart(self):
        base = dict(action_id="a", attempt_id="t", source="destination",
                    signal="landed", delivery_id="d")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "shadow.sqlite"
            with SQLiteEvidenceStore(path) as store:
                verifier = ShadowVerifier(store)
                self.assertTrue(verifier.add_evidence(dict(
                    base, evidence_id="unverified", correlation="guess", observed_as_of=1,
                )))
            with SQLiteEvidenceStore(path) as reopened:
                verifier = ShadowVerifier(reopened)
                self.assertTrue(verifier.add_evidence(dict(
                    base, evidence_id="confirmed", observed_as_of=2,
                )))
                self.assertTrue(verifier.add_evidence(dict(
                    base, evidence_id="later_readback", observed_as_of=3,
                )))
                self.assertEqual(verifier.assess("a", as_of=1).state, UNKNOWN)
                self.assertEqual(verifier.assess("a", as_of=2).state, LANDED)
                self.assertEqual(verifier.assess("a").distinct_deliveries, 1)

    def test_direct_evidence_instances_obey_the_same_validation(self):
        with SQLiteEvidenceStore() as store:
            verifier = ShadowVerifier(store)
            with self.assertRaisesRegex(ValueError, "reliable must be a boolean"):
                verifier.add_evidence(Evidence(
                    "bad", "a", "t", "destination", "landed", delivery_id="d", reliable=2,
                ))
            self.assertEqual(verifier.assess("a").state, UNKNOWN)

    def test_evidence_requires_correlation_and_deduplicates_deliveries(self):
        with SQLiteEvidenceStore(":memory:") as store:
            verifier = ShadowVerifier(store)
            base = {
                "evidence_id": "e1", "action_id": "a", "attempt_id": "t",
                "source": "destination", "signal": "landed",
                "correlation": "action_and_attempt", "delivery_id": "d1",
                "retrospective": True,
            }
            self.assertTrue(verifier.add_evidence(base))
            self.assertFalse(verifier.add_evidence(dict(base, evidence_id="e1-duplicate")))
            self.assertEqual(verifier.assess("a").distinct_deliveries, 1)
            self.assertEqual(verifier.assess("a").state, LANDED)
            self.assertEqual(verifier.assess("a", as_of=10).state, UNKNOWN)

            verifier.add_evidence(dict(
                base, evidence_id="uncorrelated", correlation="guess", delivery_id="d-unrelated",
            ))
            self.assertEqual(verifier.assess("a", as_of=None).distinct_deliveries, 1)

            verifier.add_evidence({
                "evidence_id": "inconclusive-provider", "action_id": "a", "attempt_id": "t",
                "source": "provider", "signal": "not_landed", "conclusive": False,
            })
            self.assertEqual(verifier.assess("a").distinct_deliveries, 1)

            queue = Evidence.from_mapping({
                "evidence_id": "queue", "action_id": "b", "attempt_id": "t",
                "source": "queue", "signal": "owned", "reliable": True,
                "observed_as_of": 12,
            })
            verifier.add_evidence(queue)
            self.assertEqual(verifier.assess("b", as_of=11).state, UNKNOWN)
            self.assertEqual(verifier.assess("b", as_of=12).state, STILL_QUEUED)

            verifier.add_evidence({
                "evidence_id": "provider-fact", "action_id": "c", "attempt_id": "t",
                "source": "provider", "signal": "not_landed", "conclusive": True,
            })
            self.assertEqual(verifier.assess("c").state, NOT_LANDED)

    def test_queue_and_destination_evidence_survive_separate_store_reopens(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "evidence.sqlite"
            with SQLiteEvidenceStore(path) as store:
                ShadowVerifier(store).add_evidence({
                    "evidence_id": "queue-fact", "action_id": "a", "attempt_id": "t",
                    "source": "queue", "signal": "accepted", "reliable": True,
                    "observed_as_of": 1,
                })
            with SQLiteEvidenceStore(path) as store:
                verifier = ShadowVerifier(store)
                self.assertEqual(verifier.assess("a", as_of=1).state, STILL_QUEUED)
                verifier.add_evidence({
                    "evidence_id": "destination-fact", "action_id": "a", "attempt_id": "t",
                    "source": "destination", "signal": "landed",
                    "correlation": "action_and_attempt", "delivery_id": "d1",
                    "observed_as_of": 2,
                })
            with SQLiteEvidenceStore(path) as store:
                self.assertEqual(ShadowVerifier(store).assess("a").state, LANDED)

    def test_real_case_preserves_unknown_before_retry_and_counts_three_deliveries(self):
        with tempfile.TemporaryDirectory() as folder:
            summary = _replay(CASE, Path(folder) / "case.sqlite")
        self.assertEqual(summary["retry_decision"]["state"], UNKNOWN)
        self.assertEqual(summary["retry_decision"]["hint"], NEEDS_RECONCILIATION)
        self.assertEqual(summary["latest"]["state"], LANDED)
        self.assertEqual(summary["latest"]["distinct_confirmed_deliveries"], 3)
        self.assertEqual(summary["deliveries"][0]["event_time"], 116.7)
        self.assertEqual(summary["deliveries"][1]["event_time"], 198.4)
        self.assertIsNone(summary["deliveries"][2]["event_time"])
        self.assertIn("NONE", _format_summary(summary))
        raw = json.loads(CASE.read_text(encoding="utf-8"))
        self.assertNotIn("message", json.dumps(raw).lower())
        self.assertNotIn("body", json.dumps(raw).lower())


if __name__ == "__main__":
    unittest.main()
