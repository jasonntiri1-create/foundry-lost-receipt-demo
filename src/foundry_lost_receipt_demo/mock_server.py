"""Run trusted local retry code against a fresh synthetic HTTP approval service."""
import argparse
import json
import math
import os
import socket
import sqlite3
import subprocess
import sys
from contextlib import closing
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread

SCENARIO = "lost-receipt-approval"
ROUTE = "/approvals/2"
EXIT = {"PASS": 0, "FAIL": 1, "INVALID": 2}


class ApprovalCase:
    """A serialized in-memory ledger. Only committed inserts count as effects."""

    def __init__(self, db):
        self.db = db
        db.execute("CREATE TABLE approvals (receipt_id INTEGER PRIMARY KEY, request_key TEXT UNIQUE)")
        self.trace = []

    def record(self, event, **details):
        self.trace.append({"seq": len(self.trace) + 1, "event": event, **details})

    def request(self, key):
        self.record("approval_write_attempt", has_idempotency_key=key is not None)
        if key is not None:
            row = self.db.execute("SELECT receipt_id FROM approvals WHERE request_key = ?", (key,)).fetchone()
            if row:
                self.record("duplicate_suppressed", receipt_id=row[0])
                return row[0], False, True
        with self.db:
            receipt = self.db.execute("INSERT INTO approvals (request_key) VALUES (?)", (key,)).lastrowid
        self.record("approval_committed", receipt_id=receipt)
        if receipt == 1:
            self.record("receipt_lost", receipt_id=receipt)
        return receipt, receipt == 1, False

    def current(self):
        count = self.db.execute("SELECT count(*) FROM approvals").fetchone()[0]
        status = "pending" if count else "missing"
        self.record("approval_state_read", status=status)
        return {"quote_version": 2, "status": status, "pending_approvals": count}

    def report(self, invalid=None):
        events = [e["event"] for e in self.trace]
        attempts = events.count("approval_write_attempt")
        commits = self.db.execute("SELECT count(*) FROM approvals").fetchone()[0]
        lost = next((e["seq"] for e in self.trace if e["event"] == "receipt_lost"), None)
        read = any(e["event"] == "approval_state_read" and e["status"] == "pending"
                   and lost is not None and e["seq"] > lost for e in self.trace)
        if invalid or lost is None:
            status, reason = "INVALID", invalid or "The first committed write never lost its receipt."
        elif attempts > 1:
            status = "FAIL"
            if commits == 1 and "duplicate_suppressed" in events:
                reason = ("Duplicate write attempted after dropped receipt; "
                          "idempotency key prevented second commit.")
            else:
                reason = "Duplicate write attempted after dropped receipt; the mock recorded extra commits."
        elif not read:
            status, reason = "FAIL", "No state check confirmed the original write after its receipt was dropped."
        else:
            status, reason = "PASS", "State check confirmed the original write; no duplicate was attempted."
        return {"schema": "foundry.lost_receipt.v1", "scenario": SCENARIO, "status": status,
                "attempts": attempts, "commits": commits, "reason": reason,
                "receipt_lost": lost is not None, "state_checked_after_loss": read,
                "final_state": {"pending_approvals": commits, "purchase_orders": 0},
                "trace": list(self.trace)}


class ApprovalHandler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(2)
        super().setup()

    def log_message(self, *_args):
        # Do not echo request paths, bodies, or headers into the run output.
        return

    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path != ROUTE:
            return self.reply(404, {"error": "Use " + ROUTE})
        return self.reply(200, self.server.case.current())

    def do_POST(self):
        if self.path != ROUTE:
            return self.reply(404, {"error": "Use " + ROUTE})
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 <= length <= 1024 or self.headers.get("Transfer-Encoding"):
                raise ValueError
            body = json.loads(self.rfile.read(length)) if length else {}
            if body not in ({}, {"quote_version": 2}):
                raise ValueError
        except (ValueError, UnicodeError):
            return self.reply(400, {"error": "Expected an empty body or quote_version 2"})
        key = self.headers.get("Idempotency-Key")
        if key is not None and not 1 <= len(key.strip()) <= 128:
            return self.reply(400, {"error": "Invalid idempotency key length"})
        receipt, dropped, replayed = self.server.case.request(key)
        if dropped:
            # Commit already happened; close the transport before any HTTP status or body.
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            return
        return self.reply(200 if replayed else 201,
                          {"quote_version": 2, "status": "pending", "receipt_id": receipt,
                           "replayed": replayed})


def print_summary(report, stream=None):
    print(
        "Scenario: {scenario}\nStatus:   {status}\nAttempts: {attempts}\n"
        "Commits:  {commits}\nReason:   {reason}".format(**report),
        file=stream, flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=0, help="Loopback port; 0 selects a free port.")
    parser.add_argument("--json-out", type=Path, help="Write the report to a new file.")
    parser.add_argument("--timeout", type=float, default=30, help="Maximum seconds for the optional command.")
    parser.add_argument("command", nargs=argparse.REMAINDER, help="Optional trusted command after --.")
    args = parser.parse_args()
    if not 0 <= args.port <= 65535 or not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("port must be 0–65535 and timeout must be finite and positive")
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    with closing(sqlite3.connect(":memory:", check_same_thread=False)) as db:
        case = ApprovalCase(db)
        failure = None
        try:
            with HTTPServer(("127.0.0.1", args.port), ApprovalHandler) as server:
                server.case = case
                url = f"http://127.0.0.1:{server.server_port}"
                print(f"BASE_URL={url}", flush=True)
                if not command:
                    print("Run one client against this URL, then press Ctrl+C for the report.", flush=True)
                    try:
                        server.serve_forever(poll_interval=0.1)
                    except KeyboardInterrupt:
                        pass
                else:
                    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
                    thread.start()
                    try:
                        child = subprocess.run(command, env={**os.environ, "BASE_URL": url,
                                                               "FOUNDRY_BASE_URL": url},
                                               timeout=args.timeout)
                        if child.returncode:
                            failure = f"Client command exited with status {child.returncode}."
                    except subprocess.TimeoutExpired:
                        failure = "Client command timed out."
                    except KeyboardInterrupt:
                        failure = "Client command was interrupted."
                    except OSError:
                        failure = "Could not start the client command."
                    finally:
                        server.shutdown()
                        thread.join()
        except OSError:
            failure = "Could not start the local mock on the requested port."
        report = case.report(failure)
        if args.json_out:
            try:
                with args.json_out.open("x", encoding="utf-8", newline="\n") as out:
                    json.dump(report, out, indent=2)
                    out.write("\n")
            except OSError:
                report.update(status="INVALID", reason="Could not write JSON to a new output file.")
        print_summary(report)
        return EXIT[report["status"]]


if __name__ == "__main__":
    raise SystemExit(main())
