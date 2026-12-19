"""Synthetic host decision and local front-desk consumer. No booking calls."""
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from foundry_lost_receipt_demo.handoff import BookingOutcome, BookingQueue


def main():
    # In production, load both from the host's persistent action mapping.
    tenant, booking = uuid4(), uuid4()
    with TemporaryDirectory() as directory:
        queue = BookingQueue(Path(directory) / "desk.db")
        for _ in range(2):
            result = queue.record(tenant_id=tenant, booking_id=booking,
                                  outcome=BookingOutcome.UNCONFIRMED)
            print(result.status, result.caller_message)
            if result.status == "unavailable":
                return 1

        for event in queue.pending(tenant):
            print(event.event_id, event.created_at)
            # Simulate completed front-desk review before acknowledgment.
            queue.ack(tenant, event.booking_id)
        print("Pending after review:", len(queue.pending(tenant)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
