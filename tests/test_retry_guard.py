from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
import tempfile
from threading import Event
import unittest

from foundry_lost_receipt_demo.retry_guard import ReconciliationRequired, RetryGuard, VerifiedReceipt
from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore

KEY = sha256(b"same immutable intent").hexdigest()
NOW = 10.0


def landed(action="a", attempt="first", delivery="event-1", **overrides):
    record = dict(evidence_id=f"{action}-{delivery}", action_id=action, attempt_id=attempt,
                  source="destination", signal="landed", delivery_id=delivery,
                  reliable=True, observed_as_of=NOW)
    return dict(record, **overrides)


def negative(**overrides):
    record = dict(evidence_id="terminal", action_id="a", attempt_id="first",
                  source="provider", signal="not_landed", reliable=True,
                  conclusive=True, observed_as_of=NOW)
    return dict(record, **overrides)


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.path = Path(self.folder.name) / "guard.sqlite"
        self.calls = 0

    def send(self):
        self.calls += 1
        return "returned normally"

    def timeout(self):
        self.calls += 1
        raise TimeoutError("receipt missing")

    def guard(self, store):
        return RetryGuard(store, clock=lambda: NOW)

    def test_single_live_receipt_after_restart_prevents_retry(self):
        with SQLiteEvidenceStore(self.path) as store:
            with self.assertRaises(TimeoutError):
                self.guard(store).invoke("a", "first", KEY, self.timeout)
        with SQLiteEvidenceStore(self.path) as store:
            result = self.guard(store).invoke("a", "second", KEY, self.send,
                                             readback=lambda attempts: [landed()])
            self.assertEqual(result, VerifiedReceipt("event-1", ("a-event-1",)))
            rows = store.db.execute("SELECT attempt_id FROM invocations").fetchall()
            self.assertEqual(rows, [("first",)])
        self.assertEqual(self.calls, 1)

    def test_no_readback_empty_readback_timeout_and_wrong_attempt_hold(self):
        with SQLiteEvidenceStore(self.path) as store:
            guard = self.guard(store)
            with self.assertRaises(TimeoutError):
                guard.invoke("a", "first", KEY, self.timeout)
            for readback in (None, lambda _: [], lambda _: [landed(attempt="wrong")]):
                with self.assertRaises(ReconciliationRequired) as caught:
                    guard.invoke("a", "second", KEY, self.send, readback=readback)
                self.assertEqual(caught.exception.state, "UNKNOWN")
            def unavailable(_):
                raise TimeoutError("readback unavailable")
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "second", KEY, self.send, readback=unavailable)
        self.assertEqual(self.calls, 1)

    def test_only_reliable_terminal_negative_allows_fresh_attempt(self):
        with SQLiteEvidenceStore(self.path) as store:
            guard = self.guard(store)
            with self.assertRaises(TimeoutError):
                guard.invoke("a", "first", KEY, self.timeout)
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "second", KEY, self.send, readback=lambda _: [
                    negative(evidence_id="weak", reliable=False),
                    negative(evidence_id="historical", retrospective=True),
                ])
            self.assertEqual(guard.invoke("a", "second", KEY, self.send,
                                         readback=lambda _: [negative()]), "returned normally")
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "third", KEY, self.send)
        self.assertEqual(self.calls, 2)

    def test_same_attempt_or_mutated_intent_cannot_dispatch(self):
        with SQLiteEvidenceStore(self.path) as store:
            guard = self.guard(store)
            guard.invoke("a", "first", KEY, self.send)
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "first", KEY, self.send, readback=lambda _: [negative()])
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "second", "a" * 64, self.send)
            # A different valid action can still execute.
            self.assertEqual(guard.invoke("b", "first", KEY, self.send), "returned normally")
        self.assertEqual(self.calls, 2)

    def test_multiple_or_conflicting_proofs_and_current_queue_hold(self):
        for facts in ([landed(), landed(delivery="event-2")],
                      [landed(), negative()],
                      [dict(evidence_id="q", action_id="a", attempt_id="first",
                            source="queue", signal="owned", reliable=True, observed_as_of=NOW)]):
            with self.subTest(facts=facts), SQLiteEvidenceStore() as store:
                guard = self.guard(store)
                guard.invoke("a", "first", KEY, self.send)
                with self.assertRaises(ReconciliationRequired):
                    guard.invoke("a", "second", KEY, self.send, readback=lambda _: facts)
        self.assertEqual(self.calls, 3)

    def test_storage_failure_is_closed_before_dispatch(self):
        with SQLiteEvidenceStore(self.path) as store:
            guard = self.guard(store)
        with self.assertRaises(ReconciliationRequired):
            guard.invoke("a", "first", KEY, self.send)
        self.assertEqual(self.calls, 0)

    def test_retrospective_delivery_prevents_conflicting_negative_from_dispatching(self):
        with SQLiteEvidenceStore(self.path) as store:
            guard = self.guard(store)
            guard.invoke("a", "first", KEY, self.send)
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "second", KEY, self.send, readback=lambda _: [
                    negative(), landed(retrospective=True),
                ])
        self.assertEqual(self.calls, 1)

    def test_conflicting_batch_rolls_back_earlier_new_evidence(self):
        with SQLiteEvidenceStore(self.path) as store:
            guard = self.guard(store)
            guard.invoke("a", "first", KEY, self.send)
            store.add_evidence(negative(evidence_id="existing", reliable=False))
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "second", KEY, self.send, readback=lambda _: [
                    negative(), negative(evidence_id="existing"),
                ])
            with self.assertRaises(ReconciliationRequired):
                guard.invoke("a", "third", KEY, self.send)
            self.assertEqual([f.evidence_id for f in store.evidence_for("a")], ["existing"])
        self.assertEqual(self.calls, 1)

    def test_two_workers_cannot_send_the_same_action(self):
        entered, release = Event(), Event()
        def write():
            entered.set()
            if not release.wait(5):
                raise AssertionError("test timed out")
            return self.send()
        def first():
            with SQLiteEvidenceStore(self.path) as store:
                return self.guard(store).invoke("a", "first", KEY, write)
        with ThreadPoolExecutor(max_workers=1) as pool:
            earlier = pool.submit(first)
            try:
                self.assertTrue(entered.wait(5))
                with SQLiteEvidenceStore(self.path) as store:
                    with self.assertRaises(ReconciliationRequired):
                        self.guard(store).invoke("a", "second", KEY, self.send)
            finally:
                release.set()
            self.assertEqual(earlier.result(timeout=5), "returned normally")
        self.assertEqual(self.calls, 1)
