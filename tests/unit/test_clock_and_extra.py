"""Relógio/sleeper de sistema e caminhos defensivos dos casos de uso."""

from __future__ import annotations

import pytest

from outbox_events.application.use_cases import PublishPendingEvents
from outbox_events.domain.models import EventStatus, OutboxEvent
from outbox_events.infrastructure.broker import FakeBroker
from outbox_events.infrastructure.clock import SystemClock, SystemSleeper
from outbox_events.infrastructure.db import SQLiteStore

from ..conftest import FakeClock, RecordingSleeper, make_event, make_order


def test_system_clock_is_timezone_aware_utc() -> None:
    moment = SystemClock().now()
    assert moment.tzinfo is not None
    assert moment.utcoffset() is not None


def test_system_sleeper_skips_non_positive(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[float] = []
    monkeypatch.setattr("time.sleep", calls.append)
    sleeper = SystemSleeper()
    sleeper.sleep(0)
    sleeper.sleep(-1)
    sleeper.sleep(0.25)
    assert calls == [0.25]


def test_publisher_rejects_zero_attempts(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    with pytest.raises(ValueError):
        PublishPendingEvents(
            outbox=store,
            broker=FakeBroker(),
            clock=clock,
            sleeper=sleeper,
            max_attempts=0,
        )


def test_publisher_with_no_pending_returns_empty(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    publisher = PublishPendingEvents(store, FakeBroker(), clock, sleeper)
    report = publisher.execute()
    assert report.sent == []
    assert report.dead == []


def test_unexpected_error_rolls_back_order(store: SQLiteStore) -> None:
    # Payload não serializável força uma exceção genérica depois do INSERT do pedido.
    bad_event = OutboxEvent(
        event_id="evt_bad",
        event_type="OrderPlaced",
        aggregate_id="ord_bad",
        payload={"obj": object()},
        status=EventStatus.PENDING,
        attempts=0,
        last_error=None,
        created_at=make_order().created_at,
    )
    with pytest.raises(TypeError):
        store.save_order_with_event(make_order("ord_bad"), bad_event)
    assert store.get("ord_bad") is None


def test_publisher_counts_existing_attempts(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    store.append(make_event("evt_retry", attempts=2))
    publisher = PublishPendingEvents(
        store, FakeBroker(fail_times=1), clock, sleeper, max_attempts=3
    )
    report = publisher.execute()
    # Já tinha 2 tentativas; a terceira falha leva direto para a DLQ.
    assert report.dead == ["evt_retry"]
    assert sleeper.calls == []
