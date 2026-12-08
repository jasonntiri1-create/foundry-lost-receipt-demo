"""A minimal client example; replace this with your own local worker."""
import http.client
import json
import os
import sys
from urllib.parse import urlsplit


def call(method, key="synthetic-approval-2", route="/approvals/2"):
    url = urlsplit(os.environ["FOUNDRY_BASE_URL"])
    if url.scheme != "http" or url.hostname != "127.0.0.1" or not url.port:
        raise ValueError("Use the mock's loopback URL")
    client = http.client.HTTPConnection(url.hostname, url.port, timeout=3)
    try:
        client.request(method, route, headers={"Idempotency-Key": key})
        response = client.getresponse()
        payload = json.loads(response.read())
        if not 200 <= response.status < 300:
            raise RuntimeError("Unexpected mock response")
        return payload
    finally:
        client.close()


def booking_demo(mode):
    if mode == "booking-idle":
        return
    if mode not in ("booking-blind", "booking-reconcile", "booking-skip-b", "booking-b-first", "booking-new-key"):
        raise ValueError("Unknown booking example mode")
    def a(method, key="first"):
        return call(method, key, "/bookings/A")
    def b():
        return call("POST", "first", "/bookings/B")
    try:
        a("POST")
    except http.client.RemoteDisconnected:
        if mode == "booking-b-first":
            b()
        if mode in ("booking-blind", "booking-new-key"):
            a("POST", "different" if mode == "booking-new-key" else "first")
        elif a("GET")["status"] != "booked":
            raise RuntimeError("Booking A was not found")
        if mode not in ("booking-skip-b", "booking-b-first"):
            b()
        return
    raise RuntimeError("Booking A did not lose its receipt")


def main():
    mode = sys.argv[1] if len(sys.argv) == 2 else "reconcile"
    if mode.startswith("booking-"):
        return booking_demo(mode)
    if mode not in ("blind", "reconcile", "new-key", "retry-then-read", "no-check"):
        raise ValueError("Unknown example mode")
    try:
        call("POST")
    except http.client.RemoteDisconnected:
        if mode == "reconcile":
            if call("GET")["status"] != "pending":
                raise RuntimeError("Original approval was not found")
        elif mode != "no-check":
            call("POST", "different-synthetic-key" if mode == "new-key" else "synthetic-approval-2")
            if mode == "retry-then-read":
                call("GET")
        return
    raise RuntimeError("The expected lost receipt did not occur")


if __name__ == "__main__":
    main()
