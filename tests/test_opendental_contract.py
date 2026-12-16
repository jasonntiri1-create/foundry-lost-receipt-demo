import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from foundry_lost_receipt_demo.opendental_contract import (
    Fixture, ProbeError, TimedHTTP, fetch_bounded, run_probe, synthetic_server, validate_readback,
)


FIXTURE = Path(__file__).parent / "fixtures" / "opendental_synthetic_fixture.json"
MODULE = "foundry_lost_receipt_demo.opendental_contract"


class OpenDentalContractTests(unittest.TestCase):
    def fixture(self):
        return Fixture.from_json(FIXTURE)

    def run_cli(self, *extra):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "probe-state.json"
            report_path = Path(folder) / "report.json"
            command = [sys.executable, "-m", MODULE, "--mode", "local", "--fixture", str(FIXTURE),
                       "--state-file", str(state), "--json-out", str(report_path), *extra]
            result = subprocess.run(command, capture_output=True, text=True, timeout=15)
            self.assertTrue(report_path.is_file(), (result.stdout, result.stderr))
            state_snapshot = json.loads(state.read_text(encoding="utf-8")) if state.exists() else None
            return result, json.loads(report_path.read_text(encoding="utf-8")), state_snapshot

    def test_dropped_response_round_trips_marker_and_counts_one_post(self):
        result, report, state = self.run_cli("--send-create")
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        self.assertEqual(report["status"], "PASS")
        self.assertEqual(report["reason_code"], "MARKER_ROUND_TRIP")
        self.assertEqual((report["post_count"], report["commit_count"]), (1, 1))
        self.assertEqual(report["fault_origin"], "socket_closed_after_commit")
        self.assertEqual(report["response_disposition"], "DROP_ON_WIRE_OR_TRANSPORT_ERROR")
        self.assertTrue(report["readback"]["single_apt_num_verified"])
        self.assertEqual(state["phase"], "VERIFIED")
        self.assertNotIn("900001", result.stdout)  # sanitized report does not print fixture IDs

    def test_preflight_has_no_post_without_opt_in(self):
        result, report, state = self.run_cli()
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        self.assertEqual(report["reason_code"], "PREFLIGHT_ONLY")
        self.assertEqual(report["response_disposition"], "NOT_SENT")
        self.assertIsNone(state)

    def test_available_response_is_discarded_before_fresh_readback(self):
        result, report, _ = self.run_cli("--send-create", "--fault", "normal")
        self.assertEqual(result.returncode, 0, (result.stdout, result.stderr))
        self.assertEqual(report["response_disposition"], "DISCARDED_AT_CLIENT_BOUNDARY")

    def test_durable_state_refuses_repeat_post(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "probe-state.json"
            first = subprocess.run([sys.executable, "-m", MODULE, "--mode", "local", "--fixture", str(FIXTURE),
                                    "--state-file", str(state), "--send-create"], capture_output=True, text=True, timeout=15)
            self.assertEqual(first.returncode, 0, first.stderr)
            second = subprocess.run([sys.executable, "-m", MODULE, "--mode", "local", "--fixture", str(FIXTURE),
                                     "--state-file", str(state), "--send-create"], capture_output=True, text=True, timeout=15)
            self.assertEqual(second.returncode, 2)
            self.assertEqual(json.loads(second.stdout)["reason_code"], "STATE_EXISTS")

    def test_resume_is_read_only_even_after_verified_state(self):
        fixture = self.fixture()
        with tempfile.TemporaryDirectory() as folder:
            state_path = Path(folder) / "state.json"
            with synthetic_server(fixture, "drop-response") as (base_url, state):
                first = run_probe(mode="local", fixture=fixture, state_path=state_path, send_create=True,
                                  resume=False, base_url=base_url, authorization=None)
                resumed = run_probe(mode="local", fixture=fixture, state_path=state_path, send_create=False,
                                    resume=True, base_url=base_url, authorization=None)
                self.assertEqual((first["status"], resumed["status"], state.post_count, state.commit_count),
                                 ("PASS", "PASS", 1, 1))

    def test_negative_faults_are_not_success(self):
        for fault, reason in (("duplicate", "DUPLICATE_EVIDENCE"), ("incomplete", "READBACK_INCOMPLETE"),
                              ("contradictory", "CONTRADICTORY_EVIDENCE")):
            with self.subTest(fault=fault):
                result, report, _ = self.run_cli("--send-create", "--fault", fault)
                self.assertEqual(result.returncode, 1, (result.stdout, result.stderr))
                self.assertEqual(report["status"], "FAIL")
                self.assertEqual(report["reason_code"], reason)
                self.assertEqual(report["post_count"], 1)
                self.assertGreater(report["timing_ms"]["upstream_net_wait"], 0)

    def test_readback_requires_one_exact_marker_match(self):
        fixture = self.fixture()
        row = {"AptNum": 7, "PatNum": fixture.patient_num, "ClinicNum": fixture.clinic_num,
               "ProvNum": fixture.provider_num, "Op": fixture.chair_num, "AptDateTime": fixture.start,
               "AppointmentTypeNum": fixture.appointment_type_num, "Pattern": "XXXXXX", "Note": "marker", "AptStatus": "Scheduled"}
        self.assertEqual(validate_readback([row], fixture, "marker")["apt_num"], 7)
        for rows, reason in (([row, dict(row, AptNum=8)], "DUPLICATE_EVIDENCE"),
                             ([dict(row, Note="other")], "MARKER_NOT_FOUND"),
                             ([dict(row, Op=fixture.chair_num + 1)], "CONTRADICTORY_EVIDENCE")):
            with self.subTest(reason=reason):
                with self.assertRaises(ProbeError) as caught:
                    validate_readback(rows, fixture, "marker")
                self.assertEqual(caught.exception.reason_code, reason)

    def test_vendor_transport_targets_documented_api_prefix(self):
        with patch("foundry_lost_receipt_demo.opendental_contract.http.client.HTTPSConnection") as https:
            c = https.return_value
            c.getresponse.return_value.status = 200
            c.getresponse.return_value.read.return_value = b"[]"
            TimedHTTP("https://api.opendental.com", "ODFHIR test/test").request("GET", "/appointments")
            self.assertEqual(c.request.call_args.args[:2], ("GET", "/api/v1/appointments"))
            https.assert_called_once_with("api.opendental.com", 443, timeout=3.0)

    def test_pagination_cannot_prove_single_marker_before_end(self):
        class NeverEnds:
            def request(self, *args, **kwargs):
                return 200, [{}], 0.0

        with self.assertRaises(ProbeError) as caught:
            fetch_bounded(NeverEnds(), self.fixture(), "marker")
        self.assertEqual(caught.exception.reason_code, "READBACK_INCOMPLETE")

    def test_vendor_mode_is_blocked_without_authorized_configuration(self):
        with tempfile.TemporaryDirectory() as folder:
            result = subprocess.run([sys.executable, "-m", MODULE, "--mode", "vendor", "--fixture", str(FIXTURE),
                                     "--state-file", str(Path(folder) / "state.json")],
                                    capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 3, (result.stdout, result.stderr))
        self.assertEqual(json.loads(result.stdout)["reason_code"], "REAL_SANDBOX_BLOCKED")


if __name__ == "__main__":
    unittest.main()
