import importlib.util
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "od_sandbox", Path(__file__).resolve().parents[1] / "scripts" / "verify_od_sandbox_write.py")
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class FakeClient:
    def __init__(self, mode):
        self.mode = mode
        self.calls = []

    def call(self, label, path, query=None, payload=None):
        self.calls.append(label)
        if label == "slots":
            if self.mode == "no_slot":
                return []
            return [{"ProvNum": 2, "OpNum": 3, "DateTimeStart": "2027-01-05 09:00:00",
                     "DateTimeEnd": "2027-01-05 11:00:00"}]
        if payload:
            assert ("ClinicNum" in payload) == (self.mode == "supplied_visible")
            self.record = {**payload, "AptNum": 9, "ClinicNum": 0, "AptStatus": "Scheduled"}
            if self.mode == "supplied_visible":
                return self.record
            if self.mode == "marker_changed":
                self.record["Note"] += " "
            return None  # lost write response, receiver already committed
        if label == "patient_day_supplied":
            assert query["ClinicNum"] == 0
            if self.mode == "truncated":
                return [self.record] * 100
        if label == "patient_day_omitted":
            assert "ClinicNum" not in query
        if label == "by_appointment_id":
            return self.record
        return [self.record]


class SandboxWriteTests(unittest.TestCase):
    def run_case(self, mode, verdict, writes):
        client = FakeClient(mode)
        args = SimpleNamespace(patient_num=1, provider_num=2, operatory_num=3, clinic_num=0,
                               create_clinic_mode="supplied" if mode == "supplied_visible" else "omitted")
        with TemporaryDirectory() as d, (Path(d) / "journal").open("w+") as journal:
            result = probe.run(client, args, datetime(2027, 1, 5, 10), "FDR1:test", journal)
            self.assertEqual(result["verdict"], verdict)
            self.assertEqual(client.calls.count("create_once"), writes)
            journal.seek(0)
            self.assertEqual("dispatch_armed_do_not_retry" in journal.read(), bool(writes))
        return result

    def test_guard_requires_attestation_without_network(self):
        from contextlib import redirect_stderr
        from io import StringIO
        args = ["--pat-num", "1", "--prov-num", "2", "--op-num", "3", "--clinic-num", "0",
                "--start-utc", "2030-01-05T15:00:00Z", "--clinic-timezone", "UTC",
                "--create-clinic-mode", "omitted", "--journal", "not-created.jsonl"]
        with patch.object(probe, "Client") as client, redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            probe.main(args)
        client.assert_not_called()
        with patch.dict(probe.os.environ, {"FOUNDRY_OD_SANDBOX_AUTH": "ODFHIR " + probe.PUBLIC}):
            with patch.object(probe, "Client") as client, redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                probe.main(args + ["--confirm-sandbox-write", "--confirm-dedicated-synthetic-sandbox",
                                   "--synthetic-patient"])
            client.assert_not_called()

    def test_lost_response_recovered(self):
        result = self.run_case("loss", "LANDED", 1)
        self.assertTrue(result["marker_exact"])
        self.assertIsNotNone(result["first_observed_ms_since_dispatch_start"])
        self.assertEqual(set(result["first_visible_sample_ms"]),
                         {"patient_day_omitted", "patient_day_supplied", "by_appointment_id"})

    def test_truncated_page_not_verified(self):
        self.run_case("truncated", "UNKNOWN", 1)

    def test_untrimmed_marker_required(self):
        result = self.run_case("marker_changed", "UNKNOWN", 1)
        self.assertFalse(result["marker_exact"])

    def test_supplied_clinic_mode_validates_direct_id_first(self):
        result = self.run_case("supplied_visible", "LANDED", 1)
        self.assertEqual(list(result["first_visible_sample_ms"])[0], "by_appointment_id")

    def test_unavailable_slot_never_dispatched(self):
        self.run_case("no_slot", "NOT_DISPATCHED", 0)
