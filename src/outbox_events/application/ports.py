"""Portas da aplicação."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from ..domain.models import Order, OutboxEvent


class OrderRepository(Protocol):
    def add(self, order: Order) -> None: ...

    def get(self, order_id: str) -> Order | None: ...

    def list_all(self) -> list[Order]: ...


class OutboxRepository(Protocol):
    def append(self, event: OutboxEvent) -> None: ...

    def pending(self, limit: int) -> list[OutboxEvent]: ...

    def mark_sent(self, event_id: str, sent_at: datetime) -> None: ...

    def mark_failed(self, event_id: str, attempts: int, error: str, *, dead: bool) -> None: ...

    def dead_letters(self) -> list[OutboxEvent]: ...


class UnitOfWork(Protocol):
    """Grava pedido + evento na mesma transação (outbox transacional)."""

    def save_order_with_event(self, order: Order, event: OutboxEvent) -> None: ...


class ProcessedEventRepository(Protocol):
    def is_processed(self, event_id: str) -> bool: ...

    def mark_processed(self, event_id: str, processed_at: datetime) -> None: ...


class DeadLetterRepository(Protocol):
    def add_letter(self, event_id: str, reason: str, created_at: datetime) -> None: ...

    def list_letters(self) -> list[tuple[str, str]]: ...


class Broker(Protocol):
    def publish(self, topic: str, key: str, payload: dict[str, object]) -> None: ...


class Clock(Protocol):
    def now(self) -> datetime: ...


class Sleeper(Protocol):
    def sleep(self, seconds: float) -> None: ...
