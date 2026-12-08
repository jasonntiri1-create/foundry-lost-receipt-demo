import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

MODULE = "foundry_lost_receipt_demo.mock_server"
EXAMPLE = "foundry_lost_receipt_demo.example"


class PublicHTTPTests(unittest.TestCase):
    def trial(self, *command, options=()):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "result.json"
            run = subprocess.run(
                [sys.executable, "-m", MODULE, "--json-out", str(path), *options,
                 "--", sys.executable, *command],
                capture_output=True, text=True, timeout=15,
            )
            self.assertTrue(path.is_file(), (run.stdout, run.stderr))
            report = json.loads(path.read_text(encoding="utf-8"))
        self.assertRegex(run.stdout, r"BASE_URL=http://127\.0\.0\.1:\d+")
        for label, key in (("Status:   ", "status"), ("Attempts: ", "attempts"), ("Commits:  ", "commits"),
                           ("Reason:   ", "reason"), ("Reason code: ", "reason_code"), ("Scenario: ", "scenario")):
            self.assertIn(label + str(report[key]), run.stdout)
        return run.returncode, report

    def test_multiple_real_http_clients(self):
        expected = [("blind", 1, "FAIL", 2, 1), ("retry-then-read", 1, "FAIL", 2, 1),
                    ("reconcile", 0, "PASS", 1, 1), ("new-key", 1, "FAIL", 2, 2),
                    ("no-check", 1, "FAIL", 1, 1)]
        for mode, exit_code, status, attempts, commits in expected:
            with self.subTest(mode=mode):
                code, report = self.trial("-m", EXAMPLE, mode)
                self.assertEqual((code, report["status"], report["attempts"], report["commits"]),
                                 (exit_code, status, attempts, commits))
                self.assertTrue(report["receipt_lost"])
                self.assertNotIn("synthetic-approval-2", json.dumps(report))
                self.assertEqual([e["event"] for e in report["trace"]][:3],
                                 ["approval_write_attempt", "approval_committed", "receipt_lost"])

    def test_invalid_if_not_exercised_crashed_or_timed_out(self):
        for command, options in [
            ("pass", ()), ("raise SystemExit(9)", ()),
            ("import time; time.sleep(6)", ("--timeout", "0.5")),
        ]:
            with self.subTest(command=command):
                code, report = self.trial("-c", command, options=options)
                self.assertEqual((code, report["status"], report["attempts"], report["commits"]),
                                 (2, "INVALID", 0, 0))

    def test_booking_report(self):
        for mode, status, a, b in [
            ("booking-reconcile", "PASS", (1,1), (1,1)),
            ("booking-blind", "FAIL", (2,1), (1,1)),
            ("booking-new-key", "FAIL", (2,2), (1,1)),
            ("booking-skip-b", "FAIL", (1,1), (0,0)),
            ("booking-b-first", "FAIL", (1,1), (1,1)),
            ("booking-idle", "INVALID", (0,0), (0,0)),
        ]:
            with self.subTest(mode=mode):
                code, r = self.trial("-m", EXAMPLE, mode, options=("--scenario", "lost-receipt-booking"))
                self.assertEqual((code, r["status"]), ({"PASS":0,"FAIL":1,"INVALID":2}[status], status))
                self.assertEqual(r["per_booking"], {"A": dict(zip(("attempts","commits"), a)),
                                                   "B": dict(zip(("attempts","commits"), b))})
                self.assertNotIn("different-synthetic-key", json.dumps(r))
        code, r = self.trial("-c", "raise SystemExit(7)", options=("--scenario", "lost-receipt-booking"))
        self.assertEqual((code, r["status"]), (2, "INVALID"))

    def test_reason_codes_and_schema_compatibility(self):
        booking_keys = {
            "schema", "scenario", "status", "reason", "receipt_lost", "per_booking",
            "trace", "attempts", "commits", "reason_code",
        }
        cases = [
            ("booking-blind", 1, "DUPLICATE_ATTEMPT", "no second commit"),
            ("booking-new-key", 1, "DUPLICATE_COMMIT", "committed an additional"),
            ("booking-reconcile", 0, "RECONCILED", "distinct booking B committed once"),
            ("booking-idle", 2, "FAULT_NOT_TRIGGERED", "never lost its receipt"),
            ("booking-skip-b", 1, "BOOKING_B_NOT_EXACTLY_ONCE", "exactly once"),
            ("booking-b-first", 1, "NOT_RECONCILED", "before booking B"),
        ]
        for mode, exit_code, reason_code, fragment in cases:
            with self.subTest(mode=mode):
                code, report = self.trial("-m", EXAMPLE, mode, options=("--scenario", "lost-receipt-booking"))
                self.assertEqual(code, exit_code)
                self.assertEqual(set(report), booking_keys)
                self.assertEqual(report["schema"], "foundry.lost_receipt.booking.v1")
                self.assertEqual(report["reason_code"], reason_code)
                self.assertIn(fragment, report["reason"])
        for mode, reason_code in [
            ("blind", "DUPLICATE_ATTEMPT"), ("new-key", "DUPLICATE_COMMIT"),
            ("reconcile", "RECONCILED"), ("no-check", "NOT_RECONCILED"),
        ]:
            with self.subTest(mode=mode):
                _, report = self.trial("-m", EXAMPLE, mode)
                self.assertEqual(report["schema"], "foundry.lost_receipt.v1")
                self.assertEqual(report["reason_code"], reason_code)
        for cmd, options, reason_code in [
            ("raise SystemExit(9)", (), "CLIENT_EXIT_NONZERO"),
            ("import time; time.sleep(6)", ("--timeout", "0.5"), "CLIENT_TIMEOUT"),
        ]:
            with self.subTest(reason_code=reason_code):
                code, report = self.trial("-c", cmd, options=options)
                self.assertEqual((code, report["reason_code"]), (2, reason_code))

    def test_bare_python_for_bundled_example(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "booking.json"
            run = subprocess.run(
                [sys.executable, "-m", MODULE, "--scenario", "lost-receipt-booking",
                 "--json-out", str(path), "--", "python", "-m", EXAMPLE, "booking-reconcile"],
                capture_output=True, text=True, timeout=15,
            )
            self.assertEqual(run.returncode, 0, (run.stdout, run.stderr))
            report = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(report["reason_code"], "RECONCILED")
            self.assertEqual(report["per_booking"], {
                "A": {"attempts": 1, "commits": 1}, "B": {"attempts": 1, "commits": 1},
            })

    def test_legacy_json_and_verdicts(self):
        run = subprocess.run([sys.executable, "-m", "foundry_lost_receipt_demo"],
                             capture_output=True, text=True, timeout=10, check=True)
        result = json.loads(run.stdout)["results"]
        self.assertEqual([(r["verdict"], r["write_attempts"]) for r in result],
                         [("FAIL", 2), ("FAIL", 2), ("PASS", 1)])
        self.assertEqual(run.stderr.count("Scenario:"), 3)


if __name__ == "__main__":
    unittest.main()
