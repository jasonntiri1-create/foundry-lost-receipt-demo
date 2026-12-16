#!/usr/bin/env python3
"""One appointment write on a dedicated Open Dental synthetic sandbox.

See https://www.opendental.com/site/apisetup.html and
https://www.opendental.com/site/apiappointments.html.
"""
import argparse
from datetime import datetime, timedelta, timezone
from http.client import HTTPSConnection, HTTPException
import json
import os
from pathlib import Path
import re
import secrets
import time
from urllib.parse import urlencode
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

HOST = "api.opendental.com"
PUBLIC = "NFF6i0KrXrxDkZHt/VzkmZEaUWOjnQX2z"


class Client:
    def __init__(self, key):
        self.key = key
        self.next_start = 0
        self.halted = False
        self.measurements = []
        self.post_started = None

    def call(self, label, path, query=None, payload=None):
        row = {"check": label, "method": "GET" if payload is None else "POST"}
        self.measurements.append(row)
        if self.halted:
            row["skipped"] = "rate limited or redirect"
            return None
        time.sleep(max(0, self.next_start - time.monotonic()))
        conn = HTTPSConnection(HOST, timeout=12)
        started = time.monotonic()
        self.next_start = started + 1.1
        if payload is not None:
            if self.post_started is not None:
                raise RuntimeError("second appointment POST blocked")
            self.post_started = started
        if self.post_started is not None:
            row["starts_ms_after_post"] = round((started-self.post_started)*1000, 3)
        try:
            conn.request(row["method"], "/api/v1/" + path + ("?" + urlencode(query) if query else ""),
                         body=None if payload is None else json.dumps(payload),
                         headers={"Authorization": self.key, "Content-Type": "application/json",
                                  "Accept": "application/json"})
            response = conn.getresponse()
            row["status"] = response.status
            if response.status == 429 or 300 <= response.status < 400:
                self.halted = True
                if response.status == 429:
                    value = response.getheader("Retry-After", "")
                    row["retry_after_seconds"] = int(value) if value.isascii() and value.isdecimal() else None
                return None
            if not 200 <= response.status < 300:
                return None
            raw = response.read(2_000_001)
            if len(raw) > 2_000_000:
                row["error"] = "response_too_large"
                return None
            value = json.loads(raw)
            if isinstance(value, list):
                row["row_count"] = len(value)
                row["page_may_be_truncated"] = len(value) >= 100
            return value
        except (HTTPException, OSError, ValueError) as exc:
            row["error"] = type(exc).__name__
            return None
        finally:
            ended = time.monotonic()
            row["elapsed_ms"] = round((ended - started)*1000, 3)
            if self.post_started is not None:
                row["ends_ms_after_post"] = round((ended-self.post_started)*1000, 3)
            conn.close()


def run(client, args, stamp, marker, journal):
    end = (stamp + timedelta(minutes=20)).isoformat(sep=" ")
    start = stamp.isoformat(sep=" ")
    date = stamp.date().isoformat()
    case = {"date": date, "PatNum": args.patient_num}
    scoped = dict(case, ClinicNum=args.clinic_num)
    slot = client.call("slots", "appointments/Slots", {"date": date, "lengthMinutes": 20,
                       "ProvNum": args.provider_num, "OpNum": args.operatory_num})
    matches = isinstance(slot, list) and any(
        isinstance(row, dict) and row.get("ProvNum") == args.provider_num
        and row.get("OpNum") == args.operatory_num and isinstance(row.get("DateTimeStart"), str)
        and isinstance(row.get("DateTimeEnd"), str) and row["DateTimeStart"] <= start
        and row["DateTimeEnd"] >= end for row in slot
    )
    if not matches or len(slot) >= 100:
        return {"verdict": "NOT_DISPATCHED", "reason": "available fixture slot not observed"}
    payload = {"PatNum": args.patient_num, "ProvNum": args.provider_num, "Op": args.operatory_num,
               "AptDateTime": start, "Pattern": "/XX/", "Note": marker}
    if args.create_clinic_mode == "supplied":
        payload["ClinicNum"] = args.clinic_num
    journal.write(json.dumps({"event": "dispatch_armed_do_not_retry", "marker": marker}) + "\n")
    journal.flush()
    os.fsync(journal.fileno())
    sent_at = time.monotonic()
    response = client.call("create_once", "appointments", payload=payload)
    response_id = response.get("AptNum") if isinstance(response, dict) else None
    result = {"verdict": "UNKNOWN", "create_clinic_mode": args.create_clinic_mode,
              "marker_exact": False, "first_observed_ms_since_dispatch_start": None,
              "reads": {}, "first_visible_sample_ms": {}}

    def check(row):
        return (
            isinstance(row, dict) and type(row.get("AptNum")) is int and row["AptNum"] > 0
            and isinstance(row.get("Note"), str) and row["Note"].encode("utf-8") == marker.encode("ascii")
            and row.get("PatNum") == args.patient_num
            and row.get("ProvNum") == args.provider_num and row.get("Op") == args.operatory_num
            and row.get("AptDateTime") == start and row.get("ClinicNum") == args.clinic_num
            and row.get("AptStatus") == "Scheduled"
        )

    def record_visibility(label):
        sample = round((time.monotonic() - (getattr(client, "post_started", None) or sent_at)) * 1000, 3)
        result["first_visible_sample_ms"][label] = sample
        if result["first_observed_ms_since_dispatch_start"] is None:
            result["first_observed_ms_since_dispatch_start"] = sample

    def observe_list(label, query):
        rows = client.call(label, "appointments", query)
        result["reads"][label] = "unavailable_or_incomplete"
        if not isinstance(rows, list) or len(rows) >= 100:
            return None
        matched = [row for row in rows if isinstance(row, dict) and row.get("Note") == marker]
        if not matched:
            result["reads"][label] = "marker_not_observed"
            return None
        if len(matched) != 1 or not check(matched[0]):
            result["reads"][label] = "multiple_or_mismatched"
            return None
        result["reads"][label] = "exact_marker_and_fixture_observed"
        record_visibility(label)
        return matched[0]["AptNum"]

    def observe_id(apt):
        row = client.call("by_appointment_id", f"appointments/{apt}")
        match = check(row) and row.get("AptNum") == apt
        result["reads"]["by_appointment_id"] = (
            "exact_marker_and_fixture_observed" if match else "unavailable_or_mismatched"
        )
        if match:
            record_visibility("by_appointment_id")
        return row if match else None

    known_id = response_id if type(response_id) is int and response_id > 0 else None
    exact = observe_id(known_id) if known_id is not None else None
    omitted = observe_list("patient_day_omitted", case)
    supplied = observe_list("patient_day_supplied", scoped)
    if known_id is None and (omitted is not None or supplied is not None):
        exact = observe_id(omitted or supplied)
    if not exact or omitted is None or omitted != supplied or exact["AptNum"] != omitted:
        return result
    result["verdict"] = "LANDED"
    result["marker_exact"] = True
    for name in ("DateTStamp", "serverDateTime"):
        try:
            result[name] = datetime.fromisoformat(exact.get(name, "")).isoformat()
        except (TypeError, ValueError):
            result[name] = None
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-sandbox-write", "--allow-synthetic-write", action="store_true")
    parser.add_argument("--confirm-dedicated-synthetic-sandbox", action="store_true")
    parser.add_argument("--synthetic-patient", action="store_true", help="Attest the supplied PatNum is synthetic")
    for full, short in (("patient", "pat"), ("provider", "prov"), ("operatory", "op")):
        parser.add_argument(f"--{short}-num", f"--{full}-num", dest=f"{full}_num", type=int, required=True)
    parser.add_argument("--clinic-num", type=int, required=True)
    parser.add_argument("--start-utc", required=True, help="Explicit ISO 8601 UTC start, e.g. 2030-01-02T15:00:00Z")
    parser.add_argument("--clinic-timezone", required=True, help="Vendor-confirmed IANA zone of the sandbox")
    parser.add_argument("--create-clinic-mode", choices=("omitted", "supplied"), required=True,
                        help="Exactly one create variant; the GETs exercise both filters")
    parser.add_argument("--journal", type=Path, required=True, help="New recovery journal path outside Git")
    parser.add_argument("--report", type=Path, default=Path("od-sandbox-write-evidence.md"),
                        help="New Markdown evidence path with a machine-readable JSON block")
    args = parser.parse_args(argv)
    if not (args.confirm_sandbox_write and args.confirm_dedicated_synthetic_sandbox and args.synthetic_patient):
        parser.error("confirm the write, dedicated sandbox, and synthetic patient explicitly")
    key = os.environ.get("FOUNDRY_OD_SANDBOX_AUTH", "")
    if not re.fullmatch(r"ODFHIR [A-Za-z0-9._~+=-]+/[A-Za-z0-9._~+=-]+", key) or (
        set(PUBLIC.split("/")) & set(key.removeprefix("ODFHIR ").split("/"))
    ):
        parser.error("dedicated sandbox credentials required in FOUNDRY_OD_SANDBOX_AUTH; shared public key refused")
    if min(args.patient_num, args.provider_num, args.operatory_num) < 1 or args.clinic_num < 0:
        parser.error("patient, provider, and operatory IDs must be positive; clinic may be zero")
    try:
        utc = datetime.fromisoformat(args.start_utc.replace("Z", "+00:00"))
        if utc.utcoffset() != timedelta(0) or utc.microsecond or utc <= datetime.now(timezone.utc):
            raise ValueError
        local = utc.astimezone(ZoneInfo(args.clinic_timezone))
        if local.replace(fold=0).utcoffset() != local.replace(fold=1).utcoffset():
            raise ValueError
        stamp = local.replace(tzinfo=None)
    except (ValueError, ZoneInfoNotFoundError):
        parser.error("use a future UTC timestamp at whole-second precision and an unambiguous clinic-local time")
    marker = "FDR1:" + secrets.token_hex(16)
    client = Client(key)
    if args.journal.resolve() == args.report.resolve():
        parser.error("journal and report must be separate new paths")
    try:
        with args.report.open("x", encoding="utf-8") as report:
            report.write("# Open Dental single-write sandbox evidence\n\n")
            report.flush()
            fd = os.open(args.journal, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as journal:
                result = run(client, args, stamp, marker, journal)
                result["schema"] = "foundry.od-sandbox-write.v1"
                result["checked_at_utc"] = datetime.now(timezone.utc).isoformat()
                result["checks"] = client.measurements
                result["timing_scope"] = (
                    "Monotonic POST dispatch start to receipt of first exact sample per endpoint. "
                    "Includes rate pacing and network; not database replication latency."
                )
                result["create_clinic_modes_compared"] = False
                journal.write(json.dumps(result) + "\n")
                journal.flush()
                os.fsync(journal.fileno())
            report.write("Timing includes request pacing. This run uses one create variant.\n\n"
                         "```json\n" + json.dumps(result, indent=2) + "\n```\n")
    except OSError:
        parser.error("evidence I/O failed; consult the journal before taking any action; do not retry an armed write")
    print(json.dumps(result, indent=2))
    return 0 if result["verdict"] == "LANDED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
