from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid1, uuid4

import pytest

from foundry_lost_receipt_demo.handoff import BookingOutcome, BookingQueue, QueueUnavailable
from foundry_lost_receipt_demo.retry_guard import ReconciliationRequired, VerifiedReceipt
from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore, UNKNOWN
from foundry_lost_receipt_demo.tool import WriteTool


def record(queue, tenant, booking, outcome=BookingOutcome.UNCONFIRMED):
    return queue.record(tenant_id=tenant, booking_id=booking, outcome=outcome)


def test_concurrent_first_insert_reopen_and_ack(tmp_path):
    path = tmp_path / "desk.db"
    tenant, other, booking = uuid4(), uuid4(), uuid4()
    barrier = Barrier(8)

    def submit(_):
        queue = BookingQueue(path)
        barrier.wait(timeout=10)
        return record(queue, tenant, booking)

    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(submit, range(8)))
    assert sorted(r.status for r in results) == ["created"] + ["duplicate"] * 7
    assert {r.caller_message for r in results} == {"I can't confirm that yet."}
    queue = BookingQueue(path)
    event, = queue.pending(tenant)
    assert event.event_type == "voice.booking.unconfirmed.v1"
    assert event.booking_id == booking and event.created_at
    assert BookingQueue(path).pending(tenant) == [event]
    assert queue.pending(other) == []
    assert not queue.ack(other, booking)
    assert record(queue, other, booking).status == "created"
    assert queue.pending(other)[0].event_id != event.event_id
    assert queue.ack(event.tenant_id, event.booking_id)
    assert not queue.ack(tenant, booking)
    assert record(BookingQueue(path), tenant, booking).status == "duplicate"
    assert queue.pending(tenant) == []
    assert len(queue.pending(other)) == 1
    assert record(queue, tenant, uuid4()).status == "created"


def test_requires_explicit_decision_and_opaque_ids(tmp_path):
    path = tmp_path / "desk.db"
    queue = BookingQueue(path)
    for outcome in (BookingOutcome.LANDED, BookingOutcome.DRIFT, BookingOutcome.REJECTED,
                    None, UNKNOWN, "unconfirmed", VerifiedReceipt("private", ()),
                    ReconciliationRequired(UNKNOWN, "private"), TimeoutError("private")):
        assert record(queue, uuid4(), uuid4(), outcome) is None
    for invalid in ("private@example.org", uuid1(), None):
        with pytest.raises(ValueError, match="^expected an opaque UUIDv4$"):
            record(queue, uuid4(), invalid)
        with pytest.raises(ValueError):
            record(queue, invalid, uuid4())
    assert not path.exists()


def test_unavailable_is_safe_and_recoverable(tmp_path):
    directory = tmp_path / "private"
    queue = BookingQueue(directory / "desk.db")
    tenant, booking = uuid4(), uuid4()
    result = record(queue, tenant, booking)
    assert result.status == "unavailable"
    assert result.caller_message == "I can't confirm that yet."
    for operation in (lambda: queue.pending(tenant), lambda: queue.ack(tenant, booking)):
        with pytest.raises(QueueUnavailable, match="^booking queue unavailable$"):
            operation()
    directory.mkdir()
    assert record(queue, tenant, booking).status == "created"


def test_guard_and_queue_do_not_rebook_or_confirm(tmp_path):
    calls = []

    def write(**request):
        calls.append(request)
        raise TimeoutError("private provider error")

    tenant, booking = uuid4(), uuid4()
    path = tmp_path / "desk.db"
    queue = BookingQueue(path)
    store = SQLiteEvidenceStore()
    try:
        tool = WriteTool(store, write, guard=True, readback=lambda prior: [])
        action = f"{tenant}/{booking}"
        with pytest.raises(TimeoutError):
            tool.invoke(action, "first", intent_fingerprint="a" * 64, name="private")
        assert record(queue, tenant, booking, tool.check(action)) is None
        for fingerprint in ("b", "a"):
            with pytest.raises(ReconciliationRequired) as error:
                tool.invoke(action, fingerprint, intent_fingerprint=fingerprint * 64)
            assert record(queue, tenant, booking, error.value) is None
        assert queue.pending(tenant) == []
        before = tool.check(action, refresh=False, as_of=100)
        for _ in range(2):
            assert record(queue, tenant, booking).caller_message == "I can't confirm that yet."
        assert queue.ack(tenant, booking)
        assert tool.check(action, refresh=False, as_of=100) == before
        assert calls == [{"name": "private"}]
        assert b"private" not in path.read_bytes()
    finally:
        store.close()
