from hashlib import sha256
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
from time import time
from types import ModuleType
import unittest
from unittest.mock import patch

from foundry_lost_receipt_demo.retry_guard import ReconciliationRequired, VerifiedReceipt
from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore
from foundry_lost_receipt_demo.tool import WriteTool


def proof(attempt="first", action="a", **kwargs):
    row = dict(evidence_id="proof", action_id=action, attempt_id=attempt,
               source="destination", signal="landed", delivery_id="delivery",
               reliable=True, observed_as_of=time())
    row.update(kwargs)
    return row


class SelfServeTests(unittest.TestCase):
    def test_default_does_not_read_back_or_block_tool(self):
        calls = []
        with SQLiteEvidenceStore() as db:
            tool = WriteTool(db, lambda *, value: calls.append(value) or value,
                             readback=lambda prior: [proof(prior[0])])
            self.assertEqual(tool.invoke("a", "first", value=7), 7)
            self.assertEqual(db.evidence_for("a"), [])
            self.assertEqual(tool.check("a").state, "LANDED")
            self.assertEqual(tool.invoke("a", "second", value=8), 8)
            self.assertEqual(calls, [7, 8])

    def test_guard_true_prevents_a_second_write(self):
        calls = []
        def write():
            calls.append(1)
            raise TimeoutError("receipt lost")
        h = sha256(b"intent").hexdigest()
        with SQLiteEvidenceStore() as db:
            with self.assertRaises(TypeError):
                WriteTool(db, write, guard="false")
            tool = WriteTool(db, write, guard=True, readback=lambda prior: [proof(prior[0])])
            with self.assertRaises(TimeoutError):
                tool.invoke("a", "first", intent_fingerprint=h)
            result = tool.invoke("a", "second", intent_fingerprint=h)
            self.assertIsInstance(result, VerifiedReceipt)
            self.assertEqual(result.delivery_id, "delivery")
            self.assertEqual(calls, [1])

    def test_verdict_names_and_unknown_on_readback_failure(self):
        with SQLiteEvidenceStore() as db:
            tool = WriteTool(db, lambda: None)
            tool.invoke("a", "first")
            self.assertEqual(tool.check("a").state, "UNKNOWN")
            now = time()
            db.add_evidence(dict(action_id="a", attempt_id="first", evidence_id="q",
                                 source="queue", signal="owned", reliable=True, observed_as_of=now))
            self.assertEqual(tool.check("a", refresh=False, as_of=now).state, "STILL_QUEUED")
            db.add_evidence(dict(action_id="a", attempt_id="first", evidence_id="no",
                                 source="provider", signal="not_landed", reliable=True,
                                 conclusive=True, observed_as_of=time()))
            self.assertEqual(tool.check("a").state, "DIDNT_LAND")
            def missing(_):
                raise TimeoutError("provider read unavailable")
            self.assertEqual(WriteTool(db, lambda: None, readback=missing).check("a").state, "UNKNOWN")

    def test_cross_action_adapter_cannot_inject_proof(self):
        with SQLiteEvidenceStore() as db:
            tool = WriteTool(db, lambda: None, readback=lambda _: [proof(action="wrong")])
            tool.invoke("a", "first")
            self.assertEqual(tool.check("a").state, "UNKNOWN")
            self.assertEqual(db.evidence_for("wrong"), [])

    def test_installed_replay_and_template(self):
        cwd = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as folder:
            command = [sys.executable, "-m", "foundry_lost_receipt_demo.quickstart"]
            report = subprocess.run(command + ["replay", "--json"], cwd=folder, check=True,
                                    capture_output=True, text=True).stdout
            self.assertIn('"distinct_confirmed_deliveries": 3', report)
            self.assertIn('"state": "UNKNOWN"', report)
            template = subprocess.run(command + ["template"], cwd=folder, check=True,
                                      capture_output=True, text=True).stdout
            self.assertEqual(template, (cwd / "examples/wrap_your_tool.py").read_text(encoding="utf-8"))
            adapter = ModuleType("your_app")
            adapter.write_order = lambda **kwargs: kwargs
            adapter.find_confirmed_write = lambda action, attempts: {
                "attempt_id": attempts[0], "evidence_id": "p", "delivery_id": "d"}
            from contextlib import redirect_stdout
            from os import chdir, getcwd
            import io
            output = io.StringIO()
            old = getcwd()
            try:
                chdir(folder)
                with redirect_stdout(output), patch.dict(sys.modules, {"your_app": adapter}):
                    runpy.run_path(str(cwd / "examples/wrap_your_tool.py"))
            finally:
                chdir(old)
            self.assertEqual(output.getvalue().strip(), "LANDED")


    def test_template_checks_after_timeout_and_preserves_original_exception(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from os import chdir, getcwd

        example = Path(__file__).resolve().parents[1] / "examples/wrap_your_tool.py"
        for has_proof in (False, True):
            with self.subTest(has_proof=has_proof), tempfile.TemporaryDirectory() as folder:
                adapter = ModuleType("your_app")
                original_timeout = TimeoutError("remote response was lost")
                writes = []
                reads = []

                def write(**kwargs):
                    writes.append(kwargs)
                    raise original_timeout

                def readback(action, attempts):
                    reads.append((action, attempts))
                    if has_proof:
                        return {"attempt_id": attempts[0], "evidence_id": "readback",
                                "delivery_id": "destination-1"}
                    return None

                adapter.write_order = write
                adapter.find_confirmed_write = readback
                captured = StringIO()
                previous = getcwd()
                try:
                    chdir(folder)
                    with patch.dict(sys.modules, {"your_app": adapter}), redirect_stdout(captured):
                        with self.assertRaises(TimeoutError) as raised:
                            runpy.run_path(str(example))
                finally:
                    chdir(previous)
                self.assertIs(raised.exception, original_timeout)
                self.assertEqual(len(writes), 1)
                self.assertEqual(reads, [("order-123:update:v1", ("attempt-1",))])
                self.assertEqual(captured.getvalue().strip(), "LANDED" if has_proof else "UNKNOWN")
