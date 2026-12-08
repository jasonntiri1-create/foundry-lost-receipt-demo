import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

MODULE = "foundry_lost_receipt_demo.compiler.trace_to_brief"


class TraceCompilerTests(unittest.TestCase):
    def test_preview_flow(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            def call(*args, code=0):
                r = subprocess.run([sys.executable, "-m", MODULE, *args], cwd=root,
                                   capture_output=True, text=True, timeout=45)
                self.assertEqual(r.returncode, code, (r.stdout, r.stderr))
            call("sample", "--out", "trace.json")
            call("extract", "trace.json", "--out", "review.json")
            build = ("build", "trace.json", "review.json", "--out", "pack")
            call(*build, code=2)
            self.assertFalse((root/"pack").exists())
            call(*build, "--approve")
            results = json.loads((root/"pack"/"controls-verified.json").read_text(encoding="utf-8"))
            self.assertEqual({k:v["verdict"] for k,v in results.items()},
                             {"idle":"INVALID", "blind":"FAIL", "fixed":"PASS"})
            trace = json.loads((root/"trace.json").read_text(encoding="utf-8"))
            trace["events"][2]["call_id"] = "unrelated"
            (root/"missing-evidence.json").write_text(json.dumps(trace), encoding="utf-8")
            call("extract", "missing-evidence.json", "--out", "should-not-exist.json", code=2)
            self.assertFalse((root/"should-not-exist.json").exists())
            review=json.loads((root/"review.json").read_text(encoding="utf-8"))
            review["brief"]["original"]["id"]="invented"
            (root/"changed.json").write_text(json.dumps(review), encoding="utf-8")
            call("build", "trace.json", "changed.json", "--out", "blocked", "--approve", code=2)
            self.assertFalse((root/"blocked").exists())
