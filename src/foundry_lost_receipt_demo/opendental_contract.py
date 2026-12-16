"""Contract-first Open Dental appointment probe.

This module deliberately stops at contract evidence.  It has two explicit
modes: ``local`` is a socket-backed synthetic fixture, and ``vendor`` is a
read-only/preflight-capable adapter which requires separately supplied
operator authorization before it can send one create request.  It is not a
booking engine and does not use the SDK retry guard.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit


SCHEMA = "foundry.opendental.contract.v1"
PAGE_SIZE = 25
MAX_PAGES = 4
MAX_ROWS = PAGE_SIZE * MAX_PAGES
EXIT = {"PASS": 0, "FAIL": 1, "INVALID": 2, "REAL_SANDBOX_BLOCKED": 3}
SAFE_VENDOR_HOST = "api.opendental.com"


class ProbeError(RuntimeError):
    def __init__(self, reason_code: str, reason: str, *, status: str = "FAIL") -> None:
        self.reason_code = reason_code
        self.reason = reason
        self.status = status
        super().__init__(reason)


@dataclass(frozen=True)
class Fixture:
    """Operator-supplied synthetic fixture identity and requested appointment."""

    patient_num: int
    clinic_num: int
    provider_num: int
    chair_num: int
    start: str
    appointment_type_num: int
    duration_minutes: int

    @classmethod
    def from_json(cls, path: Path) -> "Fixture":
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProbeError("FIXTURE_INVALID", "fixture could not be read as JSON", status="INVALID") from exc
        if not isinstance(raw, dict):
            raise ProbeError("FIXTURE_INVALID", "fixture must be a JSON object", status="INVALID")
        aliases = {
            "patient_num": ("patient_num", "PatNum"),
            "clinic_num": ("clinic_num", "ClinicNum"),
            "provider_num": ("provider_num", "ProvNum"),
            "chair_num": ("chair_num", "Op"),
            "start": ("start", "AptDateTime"),
            "appointment_type_num": ("appointment_type_num", "AppointmentTypeNum"),
            "duration_minutes": ("duration_minutes", "duration"),
        }
        values: dict[str, object] = {}
        try:
            for name, keys in aliases.items():
                key = next(key for key in keys if key in raw)
                values[name] = raw[key]
            result = cls(
                patient_num=int(values["patient_num"]), clinic_num=int(values["clinic_num"]),
                provider_num=int(values["provider_num"]), chair_num=int(values["chair_num"]),
                start=str(values["start"]), appointment_type_num=int(values["appointment_type_num"]),
                duration_minutes=int(values["duration_minutes"]),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise ProbeError("FIXTURE_INVALID", "fixture fields are incomplete or not typed correctly", status="INVALID") from exc
        result.validate()
        return result

    def validate(self) -> None:
        if any(value <= 0 for value in (self.patient_num, self.clinic_num, self.provider_num,
                                        self.chair_num, self.appointment_type_num)):
            raise ProbeError("FIXTURE_INVALID", "fixture IDs must be positive synthetic IDs", status="INVALID")
        if self.duration_minutes < 5 or self.duration_minutes > 540 or self.duration_minutes % 5:
            raise ProbeError("FIXTURE_INVALID", "duration must be 5..540 minutes in 5-minute increments", status="INVALID")
        try:
            datetime.strptime(self.start, "%Y-%m-%d %H:%M:%S")
        except ValueError as exc:
            raise ProbeError("FIXTURE_INVALID", "start must use yyyy-MM-dd HH:mm:ss", status="INVALID") from exc

    @property
    def date(self) -> str:
        return self.start[:10]

    @property
    def pattern(self) -> str:
        return "X" * (self.duration_minutes // 5)

    def canonical(self) -> str:
        return json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))


def opaque_marker(fixture: Fixture, key: bytes) -> str:
    digest = hmac.new(key, fixture.canonical().encode("utf-8"), hashlib.sha256).hexdigest()
    return "FODC1-" + digest


def _fsync_write(path: Path, payload: dict[str, object], *, exclusive: bool = False) -> None:
    flags = os.O_WRONLY | os.O_CREAT
    flags |= os.O_EXCL if exclusive else os.O_TRUNC
    fd = os.open(str(path), flags, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            fd = -1
            json.dump(payload, stream, sort_keys=True, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
    finally:
        if fd != -1:
            os.close(fd)


def read_state(path: Path) -> dict[str, object]:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProbeError("STATE_INVALID", "durable probe state is unreadable", status="INVALID") from exc
    if not isinstance(raw, dict) or raw.get("schema") != SCHEMA:
        raise ProbeError("STATE_INVALID", "durable probe state has an unsupported schema", status="INVALID")
    return raw


def update_state(path: Path, state: dict[str, object]) -> None:
    # The file is created exclusively before dispatch.  Once it exists, this
    # update cannot turn a later invocation into a second POST authorization.
    tmp = path.with_name(path.name + ".update")
    try:
        _fsync_write(tmp, state, exclusive=True)
        os.replace(tmp, path)
    except FileExistsError as exc:
        raise ProbeError("STATE_BUSY", "state update is already in progress", status="INVALID") from exc
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass


def create_state(path: Path, fixture: Fixture, marker: str) -> dict[str, object]:
    state = {
        "schema": SCHEMA,
        "phase": "PREPARED",
        "marker": marker,
        "fixture_fingerprint": hashlib.sha256(fixture.canonical().encode()).hexdigest(),
        "created_at_epoch": int(time.time()),
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        _fsync_write(path, state, exclusive=True)
    except FileExistsError as exc:
        raise ProbeError("STATE_EXISTS", "state exists; only --resume may perform read-only recovery", status="INVALID") from exc
    except OSError as exc:
        raise ProbeError("STATE_UNAVAILABLE", "could not durably create probe state", status="INVALID") from exc
    return state


class TimedHTTP:
    def __init__(self, base_url: str, authorization: str | None = None, timeout: float = 3.0):
        parsed = urlsplit(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.path not in {"", "/"}:
            raise ProbeError("ENDPOINT_UNSAFE", "endpoint must be an absolute URL with no path", status="INVALID")
        if parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ProbeError("ENDPOINT_UNSAFE", "endpoint may not contain credentials or query data", status="INVALID")
        self.base = parsed
        self.authorization = authorization
        self.timeout = timeout
        self.upstream_net_ns = 0
        self.calls = 0

    def request(self, method: str, route: str, *, query: dict[str, object] | None = None,
                body: dict[str, object] | None = None) -> tuple[int, object, float]:
        if not route.startswith("/") or "//" in route:
            raise ProbeError("ROUTE_UNSAFE", "route is not a single API path", status="INVALID")
        target = ("/api/v1" if self.authorization else "") + route
        if query:
            target += "?" + urlencode(query)
        headers = {"Accept": "application/json", "Connection": "close"}
        raw = None
        if body is not None:
            raw = json.dumps(body, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.authorization:
            headers["Authorization"] = self.authorization
        connection: http.client.HTTPConnection | http.client.HTTPSConnection
        if self.base.scheme == "https":
            connection = http.client.HTTPSConnection(self.base.hostname, self.base.port or 443, timeout=self.timeout)
        else:
            connection = http.client.HTTPConnection(self.base.hostname, self.base.port or 80, timeout=self.timeout)
        started = time.perf_counter_ns()
        self.calls += 1
        try:
            connection.request(method, target, body=raw, headers=headers)
            response = connection.getresponse()
            status = response.status
            content = response.read(1024 * 1024 + 1)
            if len(content) > 1024 * 1024:
                raise ProbeError("RESPONSE_TOO_LARGE", "response exceeded the bounded probe limit")
        except (http.client.HTTPException, OSError, socket.timeout) as exc:
            raise
        finally:
            elapsed = time.perf_counter_ns() - started
            self.upstream_net_ns += elapsed
            connection.close()
        if 300 <= status < 400:
            raise ProbeError("REDIRECT_REJECTED", "redirects are not permitted")
        try:
            payload = json.loads(content.decode("utf-8")) if content else None
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProbeError("RESPONSE_INVALID", "response was not bounded JSON") from exc
        return status, payload, elapsed / 1_000_000


def require_ok(result: tuple[int, object, float], operation: str) -> object:
    status, payload, _ = result
    if not 200 <= status < 300:
        raise ProbeError("UPSTREAM_REJECTED", f"{operation} returned HTTP {status}")
    return payload


def normalized_patient(payload: object, fixture: Fixture) -> dict[str, int]:
    if not isinstance(payload, dict) or int(payload.get("PatNum", -1)) != fixture.patient_num:
        raise ProbeError("PATIENT_NOT_FOUND", "preflight did not confirm the existing synthetic patient")
    return {"patient_num": fixture.patient_num}


def normalized_slot(payload: object, fixture: Fixture) -> dict[str, object]:
    if not isinstance(payload, list):
        raise ProbeError("PREFLIGHT_INVALID", "availability response was not a list")
    for row in payload:
        if not isinstance(row, dict):
            continue
        if (row.get("ProvNum") == fixture.provider_num and row.get("OpNum") == fixture.chair_num
                and row.get("DateTimeStart") == fixture.start):
            end = row.get("DateTimeEnd")
            if end == _add_minutes(fixture.start, fixture.duration_minutes):
                return {"provider_num": fixture.provider_num, "chair_num": fixture.chair_num,
                        "start": fixture.start, "duration_minutes": fixture.duration_minutes}
    raise ProbeError("NO_EXACT_SLOT", "preflight found no exact synthetic provider/chair/time/duration slot")


def _add_minutes(start: str, minutes: int) -> str:
    return datetime.strftime(datetime.strptime(start, "%Y-%m-%d %H:%M:%S") + timedelta(minutes=minutes),
                             "%Y-%m-%d %H:%M:%S")


def normalize_appointment(row: object) -> dict[str, object]:
    if not isinstance(row, dict):
        raise ProbeError("READBACK_INVALID", "appointment row was not an object")
    try:
        pattern = str(row["Pattern"])
        if not pattern or any(char not in "X/" for char in pattern):
            raise ValueError
        return {
            "apt_num": int(row["AptNum"]), "patient_num": int(row["PatNum"]),
            "clinic_num": int(row.get("ClinicNum", 0)), "provider_num": int(row["ProvNum"]),
            "chair_num": int(row["Op"]), "start": str(row["AptDateTime"]),
            "appointment_type_num": int(row.get("AppointmentTypeNum", 0)),
            "duration_minutes": len(pattern) * 5, "note": str(row.get("Note", "")),
            "status": row.get("AptStatus"),
        }
    except (KeyError, TypeError, ValueError) as exc:
        raise ProbeError("READBACK_INCOMPLETE", "appointment readback omitted a required field") from exc


def validate_readback(rows: list[object], fixture: Fixture, marker: str) -> dict[str, object]:
    normalized: list[dict[str, object]] = []
    for row in rows:
        item = normalize_appointment(row)
        if item["note"] == marker:
            normalized.append(item)
    if not normalized:
        raise ProbeError("MARKER_NOT_FOUND", "fresh bounded reads found no appointment with the opaque marker")
    if len(normalized) != 1:
        raise ProbeError("DUPLICATE_EVIDENCE", "fresh reads found multiple appointments with the opaque marker")
    item = normalized[0]
    expected = {
        "patient_num": fixture.patient_num, "clinic_num": fixture.clinic_num,
        "provider_num": fixture.provider_num, "chair_num": fixture.chair_num,
        "start": fixture.start, "appointment_type_num": fixture.appointment_type_num,
        "duration_minutes": fixture.duration_minutes, "status": "Scheduled",
    }
    mismatches = [key for key, value in expected.items() if item.get(key) != value]
    if mismatches:
        raise ProbeError("CONTRADICTORY_EVIDENCE", "marker readback disagreed with the requested fixture")
    return item


def fetch_bounded(client: TimedHTTP, fixture: Fixture, marker: str) -> dict[str, object]:
    # The marker is the only identity used for proof; scope parameters merely
    # bound the fresh reads and are not treated as evidence by themselves.
    rows: list[object] = []
    for _ in range(MAX_PAGES):
        payload = require_ok(client.request(
            "GET", "/appointments", query={"PatNum": fixture.patient_num, "dateStart": fixture.date,
                                             "dateEnd": fixture.date, "ClinicNum": fixture.clinic_num,
                                             "Offset": len(rows)}), "appointments readback")
        if not isinstance(payload, list):
            raise ProbeError("READBACK_INVALID", "appointments readback was not a list")
        if not payload:
            break
        rows.extend(payload)
        if len(rows) > MAX_ROWS:
            raise ProbeError("READBACK_INCOMPLETE", "bounded row limit exceeded")
    else:
        raise ProbeError("READBACK_INCOMPLETE", "bounded pagination did not reach an empty page")
    item = validate_readback(rows, fixture, marker)
    apt_num = item["apt_num"]
    single = require_ok(client.request("GET", f"/appointments/{apt_num}"), "single appointment readback")
    single_item = normalize_appointment(single)
    if single_item != item:
        raise ProbeError("CONTRADICTORY_EVIDENCE", "single AptNum readback disagreed with paginated readback")
    return {"paginated_rows": len(rows), "single_apt_num_verified": True}


def _json_report(*, status: str, reason_code: str, reason: str, mode: str,
                 client: TimedHTTP | None, metrics: dict[str, float], **extra: object) -> dict[str, object]:
    net = 0.0 if client is None else client.upstream_net_ns / 1_000_000
    e2e = metrics.get("end_to_end_ms", 0.0)
    poll = metrics.get("poll_wait_ms", 0.0)
    throttle = metrics.get("throttle_wait_ms", 0.0)
    return {
        "schema": SCHEMA, "status": status, "reason_code": reason_code, "reason": reason,
        "evidence_mode": "synthetic_loopback" if mode == "local" else "vendor_api",
        "vendor_evidence": mode == "vendor" and status == "PASS" and reason_code == "MARKER_ROUND_TRIP", "post_count": 0, "commit_count": 0,
        "timing_ms": {"upstream_net_wait": round(net, 3), "local_processing": round(max(0.0, e2e - net - poll - throttle), 3),
                       "poll_wait": round(poll, 3), "throttle_wait": round(throttle, 3), "end_to_end": round(e2e, 3)},
        **extra,
    }


class SyntheticODState:
    def __init__(self, fixture: Fixture, fault: str):
        self.fixture = fixture
        self.fault = fault
        self.next_apt = 700001
        self.appointments: list[dict[str, object]] = []
        self.post_count = 0
        self.commit_count = 0

    def post(self, payload: dict[str, object]) -> dict[str, object]:
        self.post_count += 1
        row = {
            "AptNum": self.next_apt, "PatNum": payload["PatNum"], "AptStatus": "Scheduled",
            "Pattern": payload["Pattern"], "Op": payload["Op"], "Note": payload["Note"],
            "ProvNum": payload["ProvNum"], "AptDateTime": payload["AptDateTime"],
            "ClinicNum": payload["ClinicNum"], "AppointmentTypeNum": payload["AppointmentTypeNum"],
        }
        self.next_apt += 1
        self.appointments.append(row)
        self.commit_count += 1
        if self.fault == "duplicate":
            duplicate = dict(row)
            duplicate["AptNum"] = self.next_apt
            self.next_apt += 1
            self.appointments.append(duplicate)
            self.commit_count += 1
        elif self.fault == "incomplete":
            row.pop("ProvNum")
        elif self.fault == "contradictory":
            row["Op"] = self.fixture.chair_num + 1
        return row


class _SyntheticHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args: object) -> None:
        return

    @property
    def state(self) -> SyntheticODState:
        return self.server.state  # type: ignore[attr-defined]

    def reply(self, status: int, payload: object) -> None:
        encoded = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        query = parse_qs(urlsplit(self.path).query)
        if path.startswith("/patients/"):
            try:
                patient = int(path.rsplit("/", 1)[1])
            except ValueError:
                return self.reply(404, {"error": "not found"})
            return self.reply(200, {"PatNum": patient} if patient == self.state.fixture.patient_num else {"error": "not found"})
        if path == "/appointments/Slots":
            f = self.state.fixture
            return self.reply(200, [{"DateTimeStart": f.start, "DateTimeEnd": _add_minutes(f.start, f.duration_minutes),
                                    "ProvNum": f.provider_num, "OpNum": f.chair_num}])
        if path == "/appointments":
            f = self.state.fixture
            rows = [row for row in self.state.appointments
                    if row.get("PatNum") == int(query.get("PatNum", [0])[0])
                    and row.get("ClinicNum") == int(query.get("ClinicNum", [0])[0])
                    and row.get("AptDateTime", "")[:10] == query.get("dateStart", [""])[0]]
            offset = int(query.get("Offset", [0])[0])
            return self.reply(200, rows[offset:offset + PAGE_SIZE])
        if path.startswith("/appointments/"):
            try:
                apt_num = int(path.rsplit("/", 1)[1])
            except ValueError:
                return self.reply(404, {"error": "not found"})
            for row in self.state.appointments:
                if row["AptNum"] == apt_num:
                    return self.reply(200, row)
            return self.reply(404, {"error": "not found"})
        return self.reply(404, {"error": "not found"})

    def do_POST(self) -> None:
        if urlsplit(self.path).path != "/appointments":
            return self.reply(404, {"error": "not found"})
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length))
        row = self.state.post(payload)
        if self.state.fault == "drop-response":
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_WR)
            except OSError:
                pass
            return
        return self.reply(201, row)


@contextmanager
def synthetic_server(fixture: Fixture, fault: str):
    server = ThreadingHTTPServer(("127.0.0.1", 0), _SyntheticHandler)
    server.state = SyntheticODState(fixture, fault)  # type: ignore[attr-defined]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", server.state  # type: ignore[attr-defined]
    finally:
        server.shutdown()
        thread.join(timeout=3)
        server.server_close()


def _fixture_scope(client: TimedHTTP, fixture: Fixture) -> None:
    normalized_patient(require_ok(client.request("GET", f"/patients/{fixture.patient_num}"), "existing patient preflight"), fixture)
    normalized_slot(require_ok(client.request("GET", "/appointments/Slots", query={"date": fixture.date,
                                                                                         "ProvNum": fixture.provider_num,
                                                                                         "OpNum": fixture.chair_num,
                                                                                         "lengthMinutes": fixture.duration_minutes}), "availability preflight"), fixture)
    appointments = require_ok(client.request("GET", "/appointments", query={"PatNum": fixture.patient_num,
                                                                                  "dateStart": fixture.date,
                                                                                  "dateEnd": fixture.date,
                                                                                  "ClinicNum": fixture.clinic_num,
                                                                                  "Offset": 0}), "scoped appointment preflight")
    if not isinstance(appointments, list) or len(appointments) > PAGE_SIZE:
        raise ProbeError("PREFLIGHT_INVALID", "scoped preflight exceeded the bounded page")


def run_probe(*, mode: str, fixture: Fixture, state_path: Path, send_create: bool,
              resume: bool, base_url: str, authorization: str | None, fault: str = "drop-response") -> dict[str, object]:
    started = time.perf_counter_ns()
    client = TimedHTTP(base_url, authorization)
    state: dict[str, object] | None = None
    state_exists = state_path.exists()
    if resume and not state_exists:
        raise ProbeError("STATE_MISSING", "read-only resume requires existing probe state", status="INVALID")
    if state_exists:
        state = read_state(state_path)
        if not resume:
            raise ProbeError("STATE_EXISTS", "state exists; use --resume for read-only recovery", status="INVALID")
        if state.get("fixture_fingerprint") != hashlib.sha256(fixture.canonical().encode()).hexdigest():
            raise ProbeError("STATE_FIXTURE_MISMATCH", "resume fixture does not match dispatch state", status="INVALID")
    marker = str(state.get("marker")) if state else opaque_marker(fixture, secrets.token_bytes(32))
    poll_wait = 0.0
    attempted_post = False
    disposition = str(state.get("response_disposition", "AMBIGUOUS_OR_UNSENT")) if state is not None else "NOT_SENT"
    try:
        if state is None:
            _fixture_scope(client, fixture)
            if not send_create:
                return _json_report(status="PASS", reason_code="PREFLIGHT_ONLY", reason="preflight passed; create was not opted in",
                                     mode=mode, client=client, metrics={"end_to_end_ms": (time.perf_counter_ns() - started) / 1_000_000},
                                     post_count=0, commit_count=0, response_disposition="NOT_SENT", readback={})
            state = create_state(state_path, fixture, marker)
        if state.get("phase") in {"PREPARED", "POST_RESERVED"} and not resume:
            state["phase"] = "POST_RESERVED"
            update_state(state_path, state)
            payload = {"PatNum": fixture.patient_num, "Op": fixture.chair_num, "AptDateTime": fixture.start,
                       "Pattern": fixture.pattern, "Note": marker, "ProvNum": fixture.provider_num,
                       "ClinicNum": fixture.clinic_num, "AppointmentTypeNum": fixture.appointment_type_num,
                       "AptStatus": "Scheduled"}
            try:
                attempted_post = True
                disposition = "AMBIGUOUS_SEND"
                status, _discarded_response, _ = client.request("POST", "/appointments", body=payload)
                # The response body, including AptNum, is intentionally discarded.
                state["phase"] = "RESPONSE_DISCARDED"
                state["response_status"] = status
                disposition = state["response_disposition"] = "DISCARDED_AT_CLIENT_BOUNDARY"
                update_state(state_path, state)
                if not 200 <= status < 300:
                    raise ProbeError("CREATE_REJECTED", f"create returned HTTP {status}")
            except (http.client.HTTPException, OSError, socket.timeout) as exc:
                state["phase"] = "AMBIGUOUS_SEND"
                state["ambiguous_transport"] = True
                disposition = state["response_disposition"] = "DROP_ON_WIRE_OR_TRANSPORT_ERROR"
                update_state(state_path, state)
                # No retry is possible.  Fresh reads below are the only recovery.
            except ProbeError:
                raise
        elif state.get("phase") in {"AMBIGUOUS_SEND", "RESPONSE_DISCARDED"} and not resume:
            raise ProbeError("STATE_REQUIRES_RESUME", "dispatch state is durable; only read-only --resume is allowed", status="INVALID")
        elif not resume:
            raise ProbeError("STATE_REQUIRES_RESUME", "durable state refuses a repeat POST", status="INVALID")

        for attempt in range(3):
            if attempt:
                wait_started = time.perf_counter_ns()
                time.sleep(1.0 if mode == "vendor" else 0.02)
                poll_wait += (time.perf_counter_ns() - wait_started) / 1_000_000
            try:
                readback = fetch_bounded(client, fixture, marker)
            except ProbeError as exc:
                if exc.reason_code == "MARKER_NOT_FOUND" and attempt < 2:
                    continue
                raise
            state = read_state(state_path)
            state["phase"] = "VERIFIED"
            state["readback"] = readback
            update_state(state_path, state)
            e2e = (time.perf_counter_ns() - started) / 1_000_000
            return _json_report(status="PASS", reason_code="MARKER_ROUND_TRIP", reason="opaque Note marker round-tripped and fresh reads agreed",
                                mode=mode, client=client, metrics={"end_to_end_ms": e2e, "poll_wait_ms": poll_wait},
                                post_count=int(attempted_post), commit_count=None if mode == "vendor" else 1,
                                response_disposition=str(state.get("response_disposition", "READ_ONLY_RESUME")), readback=readback,
                                state_phase="VERIFIED")
        raise ProbeError("READBACK_TIMEOUT", "bounded readback did not verify the appointment")
    except (ProbeError, http.client.HTTPException, OSError) as exc:
        err = exc if isinstance(exc, ProbeError) else ProbeError("TRANSPORT_ERROR", "transport or local state update failed; no retry was attempted")
        return _json_report(status=err.status, reason_code=err.reason_code, reason=err.reason,
                            mode=mode, client=client, metrics={"end_to_end_ms": (time.perf_counter_ns() - started) / 1_000_000, "poll_wait_ms": poll_wait},
                            post_count=int(attempted_post), commit_count=None, response_disposition=disposition)


def vendor_configuration() -> tuple[str, str]:
    endpoint = os.environ.get("FOUNDRY_OPENDENTAL_ENDPOINT", "")
    authorization = os.environ.get("FOUNDRY_OPENDENTAL_AUTHORIZATION", "")
    if not endpoint or not authorization:
        raise ProbeError("REAL_SANDBOX_BLOCKED", "no explicitly authorized synthetic-only vendor sandbox endpoint and authorization are configured", status="REAL_SANDBOX_BLOCKED")
    parsed = urlsplit(endpoint)
    if endpoint.rstrip("/") != "https://" + SAFE_VENDOR_HOST or parsed.hostname != SAFE_VENDOR_HOST:
        raise ProbeError("REAL_SANDBOX_BLOCKED", "vendor endpoint must be https://api.opendental.com with no alternate host", status="REAL_SANDBOX_BLOCKED")
    if not authorization.startswith("ODFHIR "):
        raise ProbeError("REAL_SANDBOX_BLOCKED", "vendor authorization must be supplied in the ODFHIR header format", status="REAL_SANDBOX_BLOCKED")
    return endpoint.rstrip("/"), authorization


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("local", "vendor"), required=True)
    parser.add_argument("--fixture", type=Path, required=True, help="JSON fixture with synthetic existing-patient inputs")
    parser.add_argument("--state-file", type=Path, required=True, help="new exclusive durable state file")
    parser.add_argument("--send-create", action="store_true", help="one-time opt-in to the single POST")
    parser.add_argument("--attest-synthetic-only", action="store_true", help="confirm the configured vendor key points only to vendor-authorized fictitious test records")
    parser.add_argument("--resume", action="store_true", help="read-only recovery; never sends a POST")
    parser.add_argument("--base-url", help="local loopback URL for read-only resume; never accepted in vendor mode")
    parser.add_argument("--fault", choices=("drop-response", "normal", "duplicate", "incomplete", "contradictory"), default="drop-response")
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args(argv)
    try:
        fixture = Fixture.from_json(args.fixture)
        if args.resume and args.send_create:
            raise ProbeError("OPT_IN_INVALID", "--resume and --send-create are mutually exclusive", status="INVALID")
        if args.mode == "vendor":
            if args.base_url or args.fault != "drop-response":
                raise ProbeError("MODE_INVALID", "vendor mode cannot use local fixture controls", status="INVALID")
            base_url, authorization = vendor_configuration()
            if not args.attest_synthetic_only:
                raise ProbeError("REAL_SANDBOX_BLOCKED", "vendor runs require --attest-synthetic-only", status="REAL_SANDBOX_BLOCKED")
            report = run_probe(mode="vendor", fixture=fixture, state_path=args.state_file,
                               send_create=args.send_create, resume=args.resume, base_url=base_url,
                               authorization=authorization)
        else:
            if args.resume and not args.base_url:
                raise ProbeError("RESUME_ENDPOINT_REQUIRED", "local read-only resume requires --base-url for the still-running fixture", status="INVALID")
            if args.base_url:
                local_url = urlsplit(args.base_url)
                if not args.resume or local_url.scheme != "http" or local_url.hostname != "127.0.0.1":
                    raise ProbeError("ENDPOINT_UNSAFE", "the external local fixture is loopback and read-only", status="INVALID")
                report = run_probe(mode="local", fixture=fixture, state_path=args.state_file,
                                   send_create=args.send_create, resume=args.resume, base_url=args.base_url,
                                   authorization=None, fault=args.fault)
            else:
                with synthetic_server(fixture, args.fault) as (base_url, state):
                    report = run_probe(mode="local", fixture=fixture, state_path=args.state_file,
                                       send_create=args.send_create, resume=args.resume, base_url=base_url,
                                       authorization=None, fault=args.fault)
                    report["post_count"] = state.post_count
                    report["commit_count"] = state.commit_count
                    report["fault_origin"] = "socket_closed_after_commit" if args.fault == "drop-response" else "synthetic_fixture"
        report["fixture_timing_note"] = "Synthetic timings are diagnostic only; they do not prove deployed p95 <15ms."
        code = EXIT[report["status"]]
    except ProbeError as exc:
        report = _json_report(status=exc.status, reason_code=exc.reason_code, reason=exc.reason,
                              mode=args.mode, client=None, metrics={"end_to_end_ms": 0.0},
                              post_count=0, commit_count=0, response_disposition="NOT_SENT")
        code = EXIT[exc.status]
    except (http.client.HTTPException, OSError, socket.timeout) as exc:
        report = _json_report(status="FAIL", reason_code="TRANSPORT_ERROR", reason="transport failed; no retry was attempted",
                              mode=args.mode, client=None, metrics={"end_to_end_ms": 0.0},
                              post_count=0, commit_count=0, response_disposition="AMBIGUOUS_OR_UNSENT")
        code = EXIT["FAIL"]
    if args.json_out:
        try:
            _fsync_write(args.json_out, report, exclusive=True)
        except OSError:
            report.update(status="INVALID", reason_code="REPORT_WRITE_FAILED", reason="report file already exists or could not be written")
            code = EXIT["INVALID"]
    print(json.dumps(report, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
