"""The readback comparator is deliberately not a production booking client."""
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from blueprint_baseline import write_readback_retry


class BlueprintComparatorTests(unittest.TestCase):
    def fixture(self, reads, writes):
        result = Mock()
        result.request.side_effect = list(reads)
        result.write.side_effect = list(writes)
        return result

    def test_availability_denial_never_writes(self):
        f = self.fixture([(200, {"available": False})], [])
        self.assertEqual(write_readback_retry(f)[0], "DENIED")
        f.write.assert_not_called()

    def test_normal_success_does_not_use_fuzzy_readback(self):
        f = self.fixture([(200, {"available": True})], [(201, {})])
        self.assertEqual(write_readback_retry(f)[0], "VERIFIED")
        self.assertEqual((f.request.call_count, f.write.call_count), (1, 1))

    def test_matching_candidate_can_misattribute(self):
        f = self.fixture([(200, {"available": True}),
                          (200, {"records": [{"subject_match": True, "human": True}]})], [TimeoutError()])
        self.assertEqual(write_readback_retry(f)[0], "VERIFIED")
        self.assertEqual(f.write.call_count, 1)

    def test_capped_unmatched_page_permits_only_one_retry(self):
        f = self.fixture([(200, {"available": True}), (200, {"records": [{"subject_match": False}]*100})],
                         [TimeoutError(), (201, {})])
        self.assertEqual(write_readback_retry(f)[0], "VERIFIED")
        self.assertEqual(f.write.call_count, 2)

    def test_throttle_and_failed_retry_leave_unknown(self):
        f = self.fixture([(200, {"available": True}), (429, {})], [TimeoutError(), TimeoutError()])
        staff = []
        self.assertEqual(write_readback_retry(f, escalate=staff.append)[0], "UNKNOWN")
        self.assertEqual(staff, ["repeat_write_unconfirmed"])
        self.assertEqual(f.write.call_count, 2)

    def test_definitive_rejection_does_not_retry(self):
        f = self.fixture([(200, {"available": True})], [(400, {})])
        self.assertEqual(write_readback_retry(f)[0], "UNKNOWN")
        self.assertEqual(f.write.call_count, 1)
