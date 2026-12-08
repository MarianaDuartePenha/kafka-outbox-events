"""Fixtures compartilhadas: store em memória, relógio e sleeper controlados."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

import pytest

from outbox_events.domain.models import EventStatus, Order, OutboxEvent
from outbox_events.infrastructure.db import SQLiteStore

NOW = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """Relógio determinístico para os testes."""

    def __init__(self, now: datetime = NOW) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


class RecordingSleeper:
    """Sleeper que só registra os atrasos, sem dormir de verdade."""

    def __init__(self) -> None:
        self.calls: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.calls.append(seconds)


@pytest.fixture
def store() -> Iterator[SQLiteStore]:
    instance = SQLiteStore(":memory:")
    try:
        yield instance
    finally:
        instance.close()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def sleeper() -> RecordingSleeper:
    return RecordingSleeper()


def make_order(order_id: str = "ord_001", amount_cents: int = 4_990) -> Order:
    return Order(
        order_id=order_id,
        customer_email_masked="m***@loja01.example",
        amount_cents=amount_cents,
        created_at=NOW,
    )


def make_event(
    event_id: str = "evt_001",
    *,
    status: EventStatus = EventStatus.PENDING,
    attempts: int = 0,
) -> OutboxEvent:
    return OutboxEvent(
        event_id=event_id,
        event_type="OrderPlaced",
        aggregate_id="ord_001",
        payload={"order_id": "ord_001", "amount_cents": 4_990},
        status=status,
        attempts=attempts,
        last_error=None,
        created_at=NOW,
    )
