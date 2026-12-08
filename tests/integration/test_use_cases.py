"""Integração dos casos de uso sobre o store SQLite real."""

from __future__ import annotations

import pytest

from outbox_events.application.use_cases import (
    ConsumeEvent,
    CreateOrder,
    PublishPendingEvents,
)
from outbox_events.domain.errors import DuplicateOrderError
from outbox_events.infrastructure.broker import FakeBroker
from outbox_events.infrastructure.db import SQLiteStore

from ..conftest import FakeClock, RecordingSleeper, make_event, make_order

pytestmark = pytest.mark.integration


# --- CreateOrder -----------------------------------------------------------


def test_create_order_writes_order_and_masked_event(store: SQLiteStore, clock: FakeClock) -> None:
    order = CreateOrder(store, clock).execute("ord_001", "Maria@Loja01.Example", 4_990)
    assert order.customer_email_masked == "m***@loja01.example"
    assert store.get("ord_001") is not None

    pending = store.pending(10)
    assert len(pending) == 1
    assert pending[0].event_type == "OrderPlaced"
    assert pending[0].payload["customer_email"] == "m***@loja01.example"
    assert pending[0].payload["order_id"] == "ord_001"


def test_create_order_uses_injected_id_factory(store: SQLiteStore, clock: FakeClock) -> None:
    use_case = CreateOrder(store, clock, event_id_factory=lambda: "evt_fixo")
    use_case.execute("ord_001", "maria@loja01.example", 1_000)
    assert store.pending(10)[0].event_id == "evt_fixo"


def test_create_order_rejects_duplicate(store: SQLiteStore, clock: FakeClock) -> None:
    use_case = CreateOrder(store, clock)
    use_case.execute("ord_001", "maria@loja01.example", 1_000)
    with pytest.raises(DuplicateOrderError):
        use_case.execute("ord_001", "maria@loja01.example", 2_000)
    assert len(store.pending(10)) == 1


def test_create_order_rejects_invalid_email(store: SQLiteStore, clock: FakeClock) -> None:
    with pytest.raises(ValueError):
        CreateOrder(store, clock).execute("ord_001", "sem-arroba", 1_000)


# --- PublishPendingEvents --------------------------------------------------


def _publisher(
    store: SQLiteStore,
    broker: FakeBroker,
    clock: FakeClock,
    sleeper: RecordingSleeper,
    *,
    max_attempts: int = 3,
    batch_size: int = 100,
) -> PublishPendingEvents:
    return PublishPendingEvents(
        outbox=store,
        broker=broker,
        clock=clock,
        sleeper=sleeper,
        max_attempts=max_attempts,
        base_delay_seconds=0.5,
        batch_size=batch_size,
        topic="loja01.orders",
    )


def test_publish_marks_sent(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    store.save_order_with_event(make_order(), make_event())
    broker = FakeBroker()
    report = _publisher(store, broker, clock, sleeper).execute()

    assert report.sent == ["evt_001"]
    assert report.dead == []
    assert store.pending(10) == []
    assert broker.published[0].topic == "loja01.orders"
    assert broker.published[0].key == "ord_001"
    assert sleeper.calls == []


def test_publish_retries_with_exponential_backoff_then_succeeds(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    store.save_order_with_event(make_order(), make_event())
    broker = FakeBroker(fail_times=2)
    report = _publisher(store, broker, clock, sleeper).execute()

    assert report.sent == ["evt_001"]
    assert report.dead == []
    assert sleeper.calls == [0.5, 1.0]
    assert len(broker.published) == 1


def test_publish_moves_to_dlq_after_max_attempts(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    store.save_order_with_event(make_order(), make_event())
    broker = FakeBroker(always_fail=True)
    report = _publisher(store, broker, clock, sleeper, max_attempts=3).execute()

    assert report.dead == ["evt_001"]
    assert report.sent == []
    assert store.pending(10) == []
    dead = store.dead_letters()
    assert [event.event_id for event in dead] == ["evt_001"]
    assert dead[0].attempts == 3
    assert sleeper.calls == [0.5, 1.0]


def test_publish_respects_batch_size(
    store: SQLiteStore, clock: FakeClock, sleeper: RecordingSleeper
) -> None:
    store.save_order_with_event(make_order("ord_001"), make_event("evt_001"))
    store.save_order_with_event(make_order("ord_002"), make_event("evt_002"))
    broker = FakeBroker()
    report = _publisher(store, broker, clock, sleeper, batch_size=1).execute()

    assert report.sent == ["evt_001"]
    assert [event.event_id for event in store.pending(10)] == ["evt_002"]


# --- ConsumeEvent ----------------------------------------------------------


def test_consume_processes_once(store: SQLiteStore, clock: FakeClock) -> None:
    seen: list[dict[str, object]] = []
    consumer = ConsumeEvent(store, store, seen.append, clock)

    first = consumer.execute(make_event())
    duplicate = consumer.execute(make_event())

    assert first.status == "processed"
    assert duplicate.status == "duplicate"
    assert len(seen) == 1


def test_consume_failure_goes_to_dlq(store: SQLiteStore, clock: FakeClock) -> None:
    def handler(_payload: dict[str, object]) -> None:
        raise RuntimeError("contrato inválido")

    result = ConsumeEvent(store, store, handler, clock).execute(make_event())

    assert result.status == "dead"
    assert store.list_letters() == [("evt_001", "contrato inválido")]
    assert store.is_processed("evt_001") is False
