#!/usr/bin/env python3
"""Paced Open Dental Remote API contract probe; GET-only unless explicitly opted in.

Official public test DB: https://www.opendental.com/site/apisetup.html
To write once, provide explicit synthetic fixture IDs and appointment time. Do not
use production credentials. This script never changes or deletes existing rows.
"""
import argparse
from datetime import date, datetime, timedelta, timezone
from http.client import HTTPException, HTTPSConnection
import json
import os
import re
import secrets
import time
from urllib.parse import urlencode

HOST = "api.opendental.com"
PUBLIC_AUTH = "ODFHIR NFF6i0KrXrxDkZHt/VzkmZEaUWOjnQX2z"
MAX_BODY = 2_000_000


class Probe:
    def __init__(self, auth):
        self.auth = auth
        self.next_start = 0.0
        self.results = []
        self.count_429 = 0
        self.halted = False

    def call(self, label, path, params=None, payload=None):
        if self.halted:
            self.results.append({"check": label, "skipped": "server throttled; no retry"})
            return None
        time.sleep(max(0, self.next_start - time.monotonic()))
        conn = HTTPSConnection(HOST, timeout=15)
        method = "GET" if payload is None else "POST"
        started = time.monotonic()
        self.next_start = started + 1.1
        record = {"check": label, "method": method}
        self.results.append(record)
        try:
            conn.request(
                method, "/api/v1/" + path + ("?" + urlencode(params) if params else ""),
                body=json.dumps(payload) if payload is not None else None,
                headers={"Authorization": self.auth, "Accept": "application/json",
                         "Content-Type": "application/json"},
            )
            response = conn.getresponse()  # http.client does not follow redirects
            record["status"] = response.status
            record["headers_ms"] = round((time.monotonic() - started) * 1000, 2)
            if response.status == 429:
                self.count_429 += 1
                self.halted = True
                record["retry_after"] = response.getheader("Retry-After")
            raw = response.read(MAX_BODY + 1)
            if len(raw) > MAX_BODY:
                record["error"] = "response exceeds cap"
                return None
            if not 200 <= response.status < 300:
                return None  # never disclose vendor response bodies
            body = json.loads(raw)
            if isinstance(body, list):
                record["row_count"] = len(body)
                if body and isinstance(body[0], dict):
                    for field in ("serverDateTime", "DateTStamp"):
                        val = body[0].get(field)
                        if isinstance(val, str):
                            try:
                                record[field] = datetime.fromisoformat(val).isoformat()
                            except ValueError:
                                record[field] = "invalid timestamp"
            elif isinstance(body, dict):
                record["object_returned"] = True
            return body
        except (HTTPException, OSError, ValueError) as exc:
            record["error"] = type(exc).__name__
            return None
        finally:
            record["elapsed_ms"] = round((time.monotonic() - started) * 1000, 2)
            conn.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--date", type=date.fromisoformat,
                   default=datetime.now(timezone.utc).date() + timedelta(days=1))
    p.add_argument("--clinic-num", type=int, default=0)
    p.add_argument("--allow-synthetic-write", action="store_true")
    p.add_argument("--confirm-synthetic-only", action="store_true",
                   help="attest these credentials and all supplied IDs are strictly nonproduction")
    p.add_argument("--patient-num", type=int)
    p.add_argument("--provider-num", type=int)
    p.add_argument("--operatory-num", type=int)
    p.add_argument("--appointment-time", help="synthetic fixture's local time: YYYY-MM-DD HH:MM:SS")
    a = p.parse_args()
    if a.clinic_num < 0:
        p.error("ClinicNum must be nonnegative")
    stamp = None
    if a.allow_synthetic_write:
        if not a.confirm_synthetic_only or not all(
            n is not None and n > 0 for n in (a.patient_num, a.provider_num, a.operatory_num)
        ) or not a.appointment_time:
            p.error("write requires synthetic-only confirmation, explicit positive IDs and time")
        try:
            parsed = datetime.strptime(a.appointment_time, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            p.error("appointment-time must use YYYY-MM-DD HH:MM:SS")
        if parsed.date() != a.date:
            p.error("appointment-time must fall on --date")
        stamp = parsed.strftime("%Y-%m-%d %H:%M:%S")
    auth = os.environ.get("FOUNDRY_OD_TEST_AUTH", PUBLIC_AUTH)
    if auth != PUBLIC_AUTH and not a.confirm_synthetic_only:
        p.error("environment credentials require --confirm-synthetic-only")
    if not re.fullmatch(r"ODFHIR [A-Za-z0-9._~+=-]+/[A-Za-z0-9._~+=-]+", auth):
        p.error("invalid ODFHIR Authorization format")
    probe = Probe(auth)
    params = {"date": a.date.isoformat()}
    slot_params = dict(params, lengthMinutes=20)
    if a.allow_synthetic_write:
        params["PatNum"] = a.patient_num
        slot_params.update(ProvNum=a.provider_num, OpNum=a.operatory_num)
    slots = probe.call("slots", "appointments/Slots", slot_params)
    omitted = probe.call("appointments_clinic_omitted", "appointments", params)
    supplied = probe.call("appointments_clinic_supplied", "appointments",
                          dict(params, ClinicNum=a.clinic_num))
    marker_result = "not tested (GET-only)"
    if a.allow_synthetic_write:
        marker_result = "not dispatched (preflight incomplete or requested slot not observed)"
        end = (datetime.fromisoformat(stamp) + timedelta(minutes=20)).isoformat(sep=" ")
        matches = [
            row for row in slots if isinstance(row, dict)
            and row.get("ProvNum") == a.provider_num and row.get("OpNum") == a.operatory_num
            and isinstance(row.get("DateTimeStart"), str) and isinstance(row.get("DateTimeEnd"), str)
            and row["DateTimeStart"] <= stamp and row["DateTimeEnd"] >= end
        ] if isinstance(slots, list) else []
        if matches and isinstance(omitted, list) and isinstance(supplied, list) and not probe.halted:
            marker = "FDR1:" + secrets.token_hex(16)
            payload = {"PatNum": a.patient_num, "ProvNum": a.provider_num,
                       "Op": a.operatory_num, "AptDateTime": stamp, "Pattern": "/XX/",
                       "Note": marker}
            if a.clinic_num:
                payload["ClinicNum"] = a.clinic_num
            created = probe.call("synthetic_create_no_retry", "appointments", payload=payload)
            apt = created.get("AptNum") if isinstance(created, dict) else None
            rows = probe.call("synthetic_patient_day_readback", "appointments", params)
            unique = [r for r in rows if isinstance(r, dict) and r.get("Note") == marker] if isinstance(rows, list) else []
            marker_result = "unknown / ambiguous (never retried)"
            if isinstance(rows, list) and len(rows) < 100 and len(unique) == 1:
                discovered = unique[0].get("AptNum")
                if type(discovered) is int and discovered > 0 and (apt is None or discovered == apt):
                    item = probe.call("synthetic_readback_by_id", f"appointments/{discovered}")
                    if isinstance(item, dict) and item.get("AptNum") == discovered and item.get("Note") == marker:
                        marker_result = "exact marker verified via patient/day and AptNum"
    print(json.dumps({"mode": "synthetic_write_requested" if a.allow_synthetic_write else "read_only",
                      "date": params["date"], "clinic_num_supplied": a.clinic_num,
                      "minimum_start_spacing_seconds": 1.1, "observed_429": probe.count_429,
                      "marker_round_trip": marker_result, "checks": probe.results}, indent=2))
    reads_ok = all(isinstance(body, list) for body in (slots, omitted, supplied))
    return 0 if reads_ok and (not a.allow_synthetic_write or marker_result.startswith("exact")) else 1


if __name__ == "__main__":
    raise SystemExit(main())
