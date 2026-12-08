"""Testes do adaptador SQLite: atomicidade, outbox, idempotência e DLQ."""

from __future__ import annotations

import pytest

from outbox_events.domain.errors import DuplicateOrderError
from outbox_events.domain.models import EventStatus
from outbox_events.infrastructure.db import SQLiteStore

from ..conftest import make_event, make_order

pytestmark = pytest.mark.unit


def test_save_order_with_event_is_atomic(store: SQLiteStore) -> None:
    order = make_order()
    event = make_event()
    store.save_order_with_event(order, event)
    assert store.get("ord_001") == order
    assert [item.event_id for item in store.pending(10)] == ["evt_001"]


def test_duplicate_order_rolls_back_and_leaves_no_event(store: SQLiteStore) -> None:
    store.save_order_with_event(make_order(), make_event("evt_001"))
    with pytest.raises(DuplicateOrderError):
        store.save_order_with_event(make_order(), make_event("evt_002"))
    # O evento da transação que falhou não foi persistido.
    assert [item.event_id for item in store.pending(10)] == ["evt_001"]


def test_order_add_get_and_list(store: SQLiteStore) -> None:
    store.add(make_order("ord_002", 1_000))
    store.add(make_order("ord_001", 2_000))
    assert store.get("ord_002") is not None
    assert store.get("inexistente") is None
    assert {item.order_id for item in store.list_all()} == {"ord_001", "ord_002"}


def test_pending_respects_limit_and_only_pending(store: SQLiteStore) -> None:
    store.append(make_event("evt_001"))
    store.append(make_event("evt_002"))
    store.append(make_event("evt_003", status=EventStatus.SENT))
    assert [item.event_id for item in store.pending(1)] == ["evt_001"]
    assert len(store.pending(10)) == 2


def test_mark_sent_removes_from_pending(store: SQLiteStore) -> None:
    store.append(make_event("evt_001"))
    store.mark_sent("evt_001", store.pending(1)[0].created_at)
    assert store.pending(10) == []
    assert store.dead_letters() == []


def test_mark_failed_pending_then_dead(store: SQLiteStore) -> None:
    store.append(make_event("evt_001"))
    store.mark_failed("evt_001", 1, "boom", dead=False)
    pending = store.pending(10)
    assert pending[0].attempts == 1
    assert pending[0].last_error == "boom"

    store.mark_failed("evt_001", 3, "boom", dead=True)
    assert store.pending(10) == []
    dead = store.dead_letters()
    assert [event.event_id for event in dead] == ["evt_001"]
    assert dead[0].status is EventStatus.DEAD


def test_processed_event_is_idempotent(store: SQLiteStore) -> None:
    assert store.is_processed("evt_001") is False
    store.mark_processed("evt_001", store.pending(0) or make_event().created_at)
    assert store.is_processed("evt_001") is True
    # Inserir de novo não deve estourar nem duplicar.
    store.mark_processed("evt_001", make_event().created_at)
    assert store.is_processed("evt_001") is True


def test_dead_letter_repository(store: SQLiteStore) -> None:
    store.add_letter("evt_001", "falha de contrato", make_event().created_at)
    store.add_letter("evt_002", "timeout", make_event().created_at)
    assert store.list_letters() == [
        ("evt_001", "falha de contrato"),
        ("evt_002", "timeout"),
    ]


def test_queries_are_injection_safe(store: SQLiteStore) -> None:
    store.append(make_event("evt_001"))
    assert store.get("' OR 1=1 --") is None
    assert store.is_processed("' OR 1=1 --") is False


def test_file_backed_store_persists(tmp_path: object) -> None:
    from pathlib import Path

    db_path = Path(str(tmp_path)) / "nested" / "outbox.sqlite"
    first = SQLiteStore(db_path)
    first.save_order_with_event(make_order(), make_event())
    first.close()

    second = SQLiteStore(db_path)
    try:
        assert second.get("ord_001") is not None
        assert len(second.pending(10)) == 1
    finally:
        second.close()
