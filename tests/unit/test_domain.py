"""Testes de domínio: invariantes dos modelos e minimização de PII."""

from __future__ import annotations

from datetime import datetime

import pytest

from outbox_events.domain.errors import OutboxError
from outbox_events.domain.models import EventStatus, Order, OutboxEvent
from outbox_events.domain.privacy import mask_email

from ..conftest import NOW


def test_mask_email_keeps_domain_and_first_letter() -> None:
    assert mask_email("Maria@Loja01.Example") == "m***@loja01.example"


@pytest.mark.parametrize("email", ["", "sem-arroba", "@loja01.example", "maria@"])
def test_mask_email_rejects_invalid(email: str) -> None:
    with pytest.raises(ValueError):
        mask_email(email)


def test_order_is_valid() -> None:
    order = Order("ord_1", "m***@loja01.example", 100, NOW)
    assert order.amount_cents == 100


@pytest.mark.parametrize(
    "factory",
    [
        lambda: Order("", "m***@loja01.example", 100, NOW),
        lambda: Order("o" * 81, "m***@loja01.example", 100, NOW),
        lambda: Order("ord_1", "m***@loja01.example", 0, NOW),
        lambda: Order("ord_1", "m***@loja01.example", 100, datetime(2026, 1, 1)),
    ],
)
def test_order_rejects_invalid(factory: object) -> None:
    with pytest.raises(ValueError):
        factory()  # type: ignore[operator]


def test_event_is_valid() -> None:
    event = OutboxEvent(
        event_id="evt_1",
        event_type="OrderPlaced",
        aggregate_id="ord_1",
        payload={},
        status=EventStatus.PENDING,
        attempts=0,
        last_error=None,
        created_at=NOW,
    )
    assert event.status is EventStatus.PENDING


@pytest.mark.parametrize(
    "factory",
    [
        lambda: OutboxEvent("", "T", "a", {}, EventStatus.PENDING, 0, None, NOW),
        lambda: OutboxEvent("e" * 121, "T", "a", {}, EventStatus.PENDING, 0, None, NOW),
        lambda: OutboxEvent("e", "", "a", {}, EventStatus.PENDING, 0, None, NOW),
        lambda: OutboxEvent("e", "T" * 121, "a", {}, EventStatus.PENDING, 0, None, NOW),
        lambda: OutboxEvent("e", "T", "a", {}, EventStatus.PENDING, -1, None, NOW),
    ],
)
def test_event_rejects_invalid(factory: object) -> None:
    with pytest.raises(ValueError):
        factory()  # type: ignore[operator]


def test_errors_share_base() -> None:
    from outbox_events.domain.errors import DuplicateOrderError, PublishError

    assert issubclass(DuplicateOrderError, OutboxError)
    assert issubclass(PublishError, OutboxError)
