from concurrent.futures import Future
from time import monotonic
import unittest

from foundry_pg_fence_demo.caller_deadline import wait_for_caller


class CallerDeadlineTests(unittest.TestCase):
    def test_pending_does_not_cancel_or_confirm(self):
        future = Future()
        decision = wait_for_caller(future, deadline=monotonic() + .02, response_reserve=.01)
        self.assertTrue(decision.pending)
        self.assertFalse(future.cancelled())
        future.set_result("BOOKED")
        self.assertTrue(decision.pending)
        self.assertEqual(wait_for_caller(future, deadline=monotonic() + 1).outcome, "BOOKED")

    def test_budget_already_gone_never_reports_success(self):
        future = Future()
        future.set_result("BOOKED")
        self.assertTrue(wait_for_caller(future, deadline=monotonic() - 1).pending)

    def test_worker_timeout_is_not_caller_cutoff(self):
        future = Future()
        future.set_exception(TimeoutError("worker failed"))
        with self.assertRaisesRegex(TimeoutError, "worker failed"):
            wait_for_caller(future, deadline=monotonic() + 1)

    def test_cancelled_worker_cannot_confirm(self):
        future = Future()
        future.cancel()
        self.assertEqual(wait_for_caller(future, deadline=monotonic() + 1).reason,
                         "WORKER_STATE_UNCERTAIN")

    def test_nonfinite_budget_rejected(self):
        with self.assertRaises(ValueError):
            wait_for_caller(Future(), deadline=float("nan"))
