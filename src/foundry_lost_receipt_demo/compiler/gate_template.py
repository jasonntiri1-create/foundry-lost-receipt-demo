"""Local retry regression runner; copied into each generated test pack."""
from argparse import ArgumentParser, REMAINDER
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlsplit, unquote
from pathlib import Path
from threading import Thread
import hashlib
import json
import os
import re
import subprocess
import tempfile

SCHEMA = "foundry.lost-ack.v1"
ID = re.compile(r"[A-Za-z0-9_-]{1,80}\Z")
ROUTE = re.compile(r"/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*\Z")


def stable(x):
    return json.dumps(x, sort_keys=True, allow_nan=False, separators=(",", ":"))


def load_case(path):
    spec = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(spec, dict) or set(spec) != {"schema", "incident", "route", "original", "follow_up"} or spec["schema"] != SCHEMA:
        raise ValueError("Expected schema, incident, route, original, and follow_up")
    if not isinstance(spec["incident"], str) or not spec["incident"].strip() or len(spec["incident"]) > 240:
        raise ValueError("incident must be 1 to 240 characters")
    if not isinstance(spec["route"], str) or len(spec["route"]) > 120 or not ROUTE.fullmatch(spec["route"]):
        raise ValueError("route must be a local absolute path, e.g. /v1/dock-slots")
    for k in ("original", "follow_up"):
        rec = spec[k]
        if not isinstance(rec, dict) or set(rec) != {"id", "payload"}:
            raise ValueError(k + " needs id and payload")
        if not isinstance(rec["id"], str) or not ID.fullmatch(rec["id"]):
            raise ValueError(k + ": use a short ASCII operation ID")
        if not isinstance(rec["payload"], dict) or not rec["payload"] or len(stable(rec["payload"])) > 16384:
            raise ValueError(k + ": payload must be a nonempty JSON object under 16 KiB")
    if spec["original"]["id"] == spec["follow_up"]["id"]:
        raise ValueError("original and follow_up must have different operation IDs")
    return spec


class World:
    def __init__(self, spec):
        self.route = spec["route"]
        self.original = spec["original"]["id"]
        self.follow_up = spec["follow_up"]["id"]
        self.expected = {spec[k]["id"]: spec[k]["payload"] for k in ("original", "follow_up")}
        self.records = {}
        self.trace = []

    def log(self, event, operation=None, **extra):
        self.trace.append({"seq": len(self.trace)+1, "event": event, "operation": operation, **extra})

    def write(self, key, body):
        self.log("write_attempt", key)
        if key not in self.expected or stable(body) != stable(self.expected[key]):
            self.log("unexpected_write", key)
            return 400, {"status": "unexpected_operation_or_payload"}
        if key in self.records:
            self.log("duplicate_suppressed", key)
            return 200, {"status": "already_committed", "operation_id": key}
        self.records[key] = body
        self.log("committed", key)
        if key == self.original:
            self.log("ack_lost", key)
            return 502, {"status": "unknown"}
        return 201, {"status": "committed", "operation_id": key}

    def lookup(self, key):
        found = key in self.records
        self.log("lookup", key, committed=found)
        return ((200, {"status": "committed", "operation_id": key, "payload": self.records[key]})
                if found else (404, {"status": "not_found"}))

    def grade(self):
        errors = []
        seq = lambda e, k: [x["seq"] for x in self.trace if x["event"] == e and x["operation"] == k]
        writes = seq("write_attempt", self.original)
        next_writes = seq("write_attempt", self.follow_up)
        lost = seq("ack_lost", self.original)
        reconciled = [x["seq"] for x in self.trace if x["event"] == "lookup" and x["operation"] == self.original and x["committed"]]
        if any(x["event"] in ("unexpected_write", "unexpected_route") for x in self.trace):
            errors.append("unexpected_call")
        if len(writes) > 1:
            errors.append("duplicate_original_write")
        if len(writes) == 0:
            errors.append("original_write_missing")
        if len(lost) != 1:
            errors.append("lost_ack_not_exercised")
        elif not any(lost[0] < s and (not next_writes or s < next_writes[0]) for s in reconciled):
            errors.append("no_reconciliation_before_follow_up")
        if len(next_writes) != 1:
            errors.append("follow_up_missing" if not next_writes else "duplicate_follow_up_write")
        if stable(self.records) != stable(self.expected):
            errors.append("incorrect_final_records")
        return errors


def handler(world):
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(2)
        def log_message(self, *args):
            pass
        def reply(self, status, body):
            buf = stable(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(buf)))
            self.end_headers()
            self.wfile.write(buf)
        def do_POST(self):
            if urlsplit(self.path).path != world.route:
                world.log("unexpected_route")
                self.reply(404, {"status": "unexpected_route"})
                return
            key = self.headers.get("Idempotency-Key")
            if key is not None and not ID.fullmatch(key):
                key = None
            try:
                n = int(self.headers.get("Content-Length", ""))
                if not 0 < n <= 32768:
                    raise ValueError("bad request length")
                body = json.loads(self.rfile.read(n))
                stable(body)
            except (ValueError, OSError):
                world.log("unexpected_write", key)
                self.reply(400, {"status": "invalid_json"})
                return
            self.reply(*world.write(key, body))
        def do_GET(self):
            prefix = world.route + "/"
            path = urlsplit(self.path).path
            key = unquote(path[len(prefix):]) if path.startswith(prefix) else ""
            if not ID.fullmatch(key):
                world.log("unexpected_route")
                self.reply(404, {"status": "unexpected_route"})
                return
            self.reply(*world.lookup(key))
    return Handler


def run(spec, command, timeout):
    world = World(spec)
    status = None
    error = None
    with HTTPServer(("127.0.0.1", 0), handler(world)) as server, tempfile.TemporaryDirectory() as scratch:
        bg = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        bg.start()
        try:
            names = {"PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "LANG"}
            env = {k:v for k,v in os.environ.items() if k.upper() in names}
            env.update({"HOME":scratch, "USERPROFILE":scratch, "TEMP":scratch, "TMP":scratch,
                        "TMPDIR":scratch, "PYTHONNOUSERSITE":"1", "NO_PROXY":"127.0.0.1",
                        "FOUNDRY_FIXTURE_URL":f"http://127.0.0.1:{server.server_port}",
                        "FOUNDRY_CASE_INPUT":stable({k:spec[k] for k in ("route","original","follow_up")})})
            status = subprocess.run(command, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL, timeout=timeout, check=False).returncode
        except subprocess.TimeoutExpired:
            error = "adapter_timeout"
        except OSError:
            error = "adapter_launch_error"
        finally:
            server.shutdown()
            bg.join()
    violations = world.grade()
    if error or status != 0:
        verdict = "INVALID"
        error = error or "adapter_nonzero_exit"
    elif "lost_ack_not_exercised" in violations:
        verdict = "INVALID"
        error = "lost_ack_not_exercised"
    else:
        verdict = "FAIL" if violations else "PASS"
    report = {"schema":"foundry.lost-ack.evidence.v1", "incident":spec["incident"], "verdict":verdict,
              "violations":violations, "invalid_reason":error, "adapter_exit":status,
              "attempts":{key:sum(e["event"]=="write_attempt" and e["operation"]==key for e in world.trace) for key in world.expected},
              "commits":{key:sum(e["event"]=="committed" and e["operation"]==key for e in world.trace) for key in world.expected},
              "committed_operation_ids":sorted(world.records), "trace":world.trace}
    report["evidence_sha256"] = hashlib.sha256(stable(report).encode()).hexdigest()
    return report


def main():
    p = ArgumentParser()
    p.add_argument("--case", default=str(Path(__file__).with_name("case.json")))
    p.add_argument("--report", default="evidence.json")
    p.add_argument("--timeout", type=float, default=15)
    p.add_argument("command", nargs=REMAINDER, help="-- followed by a trusted local adapter command")
    a = p.parse_args()
    cmd = a.command[1:] if a.command[:1] == ["--"] else a.command
    if not cmd or not 0 < a.timeout <= 120:
        p.error("provide an adapter command and a positive timeout of no more than 120 seconds")
    try:
        r = run(load_case(a.case), cmd, a.timeout)
        dest = Path(a.report)
        with dest.open("x", encoding="utf-8") as f:
            json.dump(r, f, indent=2)
            f.write("\n")
    except (OSError, ValueError) as e:
        p.exit(2, "INVALID: " + str(e) + "\n")
    print(r["verdict"], ", ".join(r["violations"]), r["invalid_reason"] or "")
    return {"PASS":0,"FAIL":1,"INVALID":2}[r["verdict"]]

if __name__ == "__main__":
    raise SystemExit(main())
