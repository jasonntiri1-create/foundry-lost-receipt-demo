"""Loopback-only receiver scenarios for the Week 4 blueprint benchmark."""
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from urllib.parse import parse_qs, urlsplit

import httpx

try:
    from .demo_week4 import Destination, Fixture, scenario
except ImportError:
    from demo_week4 import Destination, Fixture, scenario


CASES = ("unattributed", "dual_race", "truncated_or_429", "worker_restart")


class StressDestination(Destination):
    def __init__(self, case, trial):
        super().__init__("appointment", case)
        self.trial = trial
        self.agent_records = []
        self.availability_barrier = threading.Barrier(2)
        self.availability_calls = 0
        self.throttled = False
        self.post_times = []
        self.escalations = []
        self.delayed_agent_done = threading.Event()

    @property
    def truncated(self):
        return self.case == "truncated_or_429" and self.trial <= 3

    @staticmethod
    def adjacent(scope):
        changed = dict(scope)
        for key in ("start_at", "end_at"):
            changed[key] = (datetime.fromisoformat(scope[key]) + timedelta(minutes=5)).isoformat()
        return changed

    def route(self, method, path, query, body):
        if method == "GET" and path == "/availability":
            with self.lock:
                self.events.append((method, path, time.monotonic()))
                self.availability_calls += 1
                rendezvous = self.case == "dual_race" and self.availability_calls <= 2
                available = not self.records
            if rendezvous:
                try:
                    self.availability_barrier.wait(timeout=1.0)
                except threading.BrokenBarrierError:
                    return 503, {"available": False}, 0
            return 200, {"available": available}, 0
        with self.lock:
            self.events.append((method, path, time.monotonic()))
            if method == "GET" and path == "/snapshot":
                return 200, {"revision": len(self.records), "observed_at": time.time()}, 0
            if method == "GET" and path == "/operator":
                humans = sum(bool(r.get("human")) for r in self.records)
                return 200, {"posts": len(self.posts), "records": len(self.records), "competing": bool(humans),
                             "truncated": self.truncated, "agent_commits": len(self.agent_records),
                             "front_desk_commits": humans, "post_times": list(self.post_times),
                             "throttled": self.throttled, "availability_checks": self.availability_calls,
                             "staff_escalations": len(self.escalations),
                             "readbacks": sum(m == "GET" and p in ("/appointments", "/patient-window")
                                              for m, p, _ in self.events)}, 0
            if method == "GET" and path in ("/appointments", "/patient-window"):
                if self.posts and self.case == "truncated_or_429" and not self.truncated and not self.throttled:
                    self.throttled = True
                    return 429, {"error": {"code": "fixture_throttle"}}, 0
                if self.posts and self.truncated:
                    page = [{"AptNum": 1000 + i, "subject_match": False} for i in range(100)]
                    return 200, ({"rows": page, "records": page} if path == "/patient-window" else {"rows": page}), 0
                if path == "/patient-window":
                    return 200, {"records": list(self.records), "rows": list(self.records)}, 0
                candidates = [r for r in self.agent_records if r.get("marker") == query.get("marker")]
                conflicts = [r for r in self.records if r.get("human")]
                return 200, {"rows": candidates, "has_more": False, "other_appointments": conflicts}, 0
            if method == "POST" and path == "/appointments":
                n = len(self.posts) + 1
                self.posts.append(body)
                self.post_times.append(time.monotonic())
                row = dict(body, AptNum=n, human=False, subject_match=True)
                if n == 1 and self.case == "unattributed":
                    human = {"AptNum": 900, "marker": None, "scope": body["scope"],
                             "human": True, "subject_match": True}
                    self.records.append(human)
                    if self.trial > 3:
                        row["scope"] = self.adjacent(body["scope"])

                        def late_commit():
                            with self.lock:
                                self.records.append(row)
                                self.agent_records.append(row)
                            self.delayed_agent_done.set()
                        # The workflow's .50 s response timeout and .025 s
                        # readback delay are earlier than this simulated commit.
                        timer = threading.Timer(.59, late_commit)
                        timer.daemon = True
                        timer.start()
                else:
                    self.records.append(row)
                    self.agent_records.append(row)
                self.committed.set()  # means arrival; committed rows are counted separately
                delay = 0
                if n == 1 and self.case in ("unattributed", "truncated_or_429"):
                    delay = .72
                if n == 1 and self.case == "dual_race":
                    delay = .11
                if n == 1 and self.case == "worker_restart":
                    delay = 2.6  # parent terminates worker after seeing arrival, before reply
                if n == 1 and self.case == "unattributed" and self.trial <= 3:
                    return 504, {"error": {"code": "fixture_agent_write_never_committed"}}, delay
                return 201, row, delay
            return 404, {"error": {"code": "fixture_route_not_found"}}, 0


class StressFixture(Fixture):
    def __init__(self, case, trial):
        if case not in CASES or trial < 1:
            raise ValueError("expected a stress case and a positive trial")
        super().__init__("appointment", "verified")
        self.case, self.trial = case, trial
        self.plan = scenario("appointment", "verified", trial * len(CASES) + CASES.index(case))
        self.state = StressDestination(case, trial)

    def __enter__(self):
        state = self.state

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_request(self):
                target = urlsplit(self.path)
                query = {k: v[0] for k, v in parse_qs(target.query).items()}
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                status, result, delay = state.route(self.command, target.path, query,
                                                    json.loads(raw) if raw else {})
                if delay:
                    time.sleep(delay)
                data = json.dumps(result, separators=(",", ":")).encode()
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    if status == 429:
                        self.send_header("Retry-After", "0")
                    self.end_headers()
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            do_GET = do_POST = handle_request

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": .04},
                                       daemon=True)
        self.thread.start()
        self.client = httpx.Client(base_url=self.url, trust_env=False, follow_redirects=False)
        return self
