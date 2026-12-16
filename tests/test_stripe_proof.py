import unittest

from foundry_pg_fence_demo.stripe_client import (
    StripeAPIError, StripeClient, StripeSafetyError, exact_succeeded_refunds,
)
from foundry_pg_fence_demo.stripe_engine import StripeEngine
from foundry_pg_fence_demo.stripe_fixture import ACCOUNT_ID, SyntheticStripeServer


class StripePortabilityUnitTests(unittest.TestCase):
    def test_fixture_is_stateful_and_idempotent(self):
        with SyntheticStripeServer() as server:
            client = StripeClient("sk_test_fixture", ACCOUNT_ID, base_url=server.base_url, fixture=True)
            marker = "FDR1:" + "a" * 64
            intent = client.create_captured_payment_intent(amount=1000, currency="usd", marker=marker)
            first = client.create_refund(payment_intent=intent["id"], amount=400, currency="usd",
                                         marker=marker, idempotency_key="stable-key")
            replay = client.create_refund(payment_intent=intent["id"], amount=400, currency="usd",
                                          marker=marker, idempotency_key="stable-key")
            self.assertTrue(replay.replayed)
            self.assertEqual(first.body["id"], replay.body["id"])
            with self.assertRaises(StripeAPIError) as caught:
                client.create_refund(payment_intent=intent["id"], amount=401, currency="usd",
                                     marker=marker, idempotency_key="stable-key")
            self.assertEqual(caught.exception.code, "idempotency_key_reuse")
            rows = client.list_refunds(payment_intent=intent["id"])
            self.assertEqual(len(exact_succeeded_refunds(rows, account_id=ACCOUNT_ID,
                                                         payment_intent=intent["id"], amount=400,
                                                         currency="usd", marker=marker)), 1)

    def test_transport_refuses_live_keys_and_nonfixed_real_endpoint(self):
        with self.assertRaises(StripeSafetyError):
            StripeClient("sk_live_never_used", ACCOUNT_ID)
        with self.assertRaises(StripeSafetyError):
            StripeClient("sk_test_fixture", ACCOUNT_ID, base_url="https://example.invalid")

    def test_grant_key_is_independent_of_tool_call_id_but_amount_is_bound(self):
        class NoDB:
            pass

        # The spec calculation is pure and does not require a database.
        with SyntheticStripeServer() as server:
            client = StripeClient("sk_test_fixture", ACCOUNT_ID, base_url=server.base_url, fixture=True)
            engine = StripeEngine.__new__(StripeEngine)
            engine.client = client
            from foundry_pg_fence_demo.receipt import ReceiptSigner
            engine.signer = ReceiptSigner.generate()
            one = engine._spec(action="refund", account_id=ACCOUNT_ID, payment_intent_id="pi_synthetic",
                               currency="usd", amount=400, principal="principal")
            two = engine._spec(action="refund", account_id=ACCOUNT_ID, payment_intent_id="pi_synthetic",
                               currency="usd", amount=400, principal="principal")
            drift = engine._spec(action="refund", account_id=ACCOUNT_ID, payment_intent_id="pi_synthetic",
                                 currency="usd", amount=401, principal="principal")
            self.assertEqual(one.action_key, two.action_key)
            self.assertEqual(one.idempotency_key, two.idempotency_key)
            self.assertEqual(one.action_key, drift.action_key)
            self.assertEqual(one.marker, drift.marker)
            self.assertNotEqual(one.amount, drift.amount)


if __name__ == "__main__":
    unittest.main()
