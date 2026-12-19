"""Local front-desk queue for explicit host decisions about voice bookings."""
from contextlib import closing, contextmanager
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
import sqlite3
from typing import Iterator
from uuid import UUID


class BookingOutcome(Enum):
    UNCONFIRMED = "unconfirmed"
    LANDED = "landed"
    DRIFT = "drift"
    REJECTED = "rejected"


class QueueUnavailable(RuntimeError):
    """The queue operation could not be verified."""


def _opaque(value: UUID) -> str:
    if type(value) is not UUID or value.version != 4:
        raise ValueError("expected an opaque UUIDv4")
    return str(value)


@dataclass(frozen=True)
class BookingHandoff:
    tenant_id: UUID
    booking_id: UUID
    created_at: str
    event_type: str = "voice.booking.unconfirmed.v1"

    @property
    def event_id(self) -> str:
        return f"{self.event_type}/{self.tenant_id}/{self.booking_id}"


@dataclass(frozen=True)
class HandoffResult:
    status: str
    caller_message: str = "I can't confirm that yet."


class BookingQueue:
    """Each operation opens a fresh connection to the same local file."""

    def __init__(self, path: str | Path):
        if str(path) in ("", ":memory:"):
            raise ValueError("a persistent database path is required")
        self.path = Path(path).absolute()

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        try:
            with closing(sqlite3.connect(self.path)) as db, db:
                db.execute("""
                    CREATE TABLE IF NOT EXISTS booking_handoffs_v1 (
                        tenant_id TEXT NOT NULL,
                        booking_id TEXT NOT NULL,
                        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                        acknowledged INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (tenant_id, booking_id)
                    )
                """)
                yield db
        except (sqlite3.Error, OSError, ValueError):
            raise QueueUnavailable("booking queue unavailable") from None

    def record(self, *, tenant_id: UUID, booking_id: UUID,
               outcome: BookingOutcome) -> HandoffResult | None:
        """Only a trusted host may assert UNCONFIRMED. Never invokes a tool."""
        if outcome is not BookingOutcome.UNCONFIRMED:
            return None
        key = _opaque(tenant_id), _opaque(booking_id)
        try:
            with self._connection() as db:
                inserted = db.execute("""
                    INSERT INTO booking_handoffs_v1 (tenant_id, booking_id)
                    VALUES (?, ?) ON CONFLICT (tenant_id, booking_id) DO NOTHING
                """, key).rowcount
        except QueueUnavailable:
            return HandoffResult("unavailable")
        return HandoffResult("created" if inserted else "duplicate")

    def pending(self, tenant_id: UUID) -> list[BookingHandoff]:
        tenant = _opaque(tenant_id)
        with self._connection() as db:
            return [
                BookingHandoff(tenant_id, UUID(booking), created)
                for booking, created in db.execute("""
                    SELECT booking_id, created_at FROM booking_handoffs_v1
                    WHERE tenant_id = ? AND acknowledged = 0 ORDER BY rowid
                """, (tenant,))
            ]

    def ack(self, tenant_id: UUID, booking_id: UUID) -> bool:
        """Return True only for the first acknowledgment. Keep the dedupe key."""
        key = _opaque(tenant_id), _opaque(booking_id)
        with self._connection() as db:
            return db.execute("""
                UPDATE booking_handoffs_v1 SET acknowledged = 1
                WHERE tenant_id = ? AND booking_id = ? AND acknowledged = 0
            """, key).rowcount == 1
