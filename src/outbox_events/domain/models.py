"""Entidades do domínio de pedidos e do outbox transacional."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum


class EventStatus(StrEnum):
    """Ciclo de vida de um evento no outbox."""

    PENDING = "pending"
    SENT = "sent"
    DEAD = "dead"


@dataclass(frozen=True, slots=True)
class Order:
    """Pedido mínimo da loja_01 (sem PII desnecessária)."""

    order_id: str
    customer_email_masked: str
    amount_cents: int
    created_at: datetime

    def __post_init__(self) -> None:
        if not self.order_id or len(self.order_id) > 80:
            raise ValueError("order_id inválido")
        if self.amount_cents <= 0:
            raise ValueError("amount_cents deve ser positivo")
        if self.created_at.tzinfo is None:
            raise ValueError("created_at precisa ter timezone")


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    """Evento gravado na mesma transação do pedido (padrão transactional outbox)."""

    event_id: str
    event_type: str
    aggregate_id: str
    payload: dict[str, object]
    status: EventStatus
    attempts: int
    last_error: str | None
    created_at: datetime
    sent_at: datetime | None = None

    def __post_init__(self) -> None:
        if not self.event_id or len(self.event_id) > 120:
            raise ValueError("event_id inválido")
        if not self.event_type or len(self.event_type) > 120:
            raise ValueError("event_type inválido")
        if self.attempts < 0:
            raise ValueError("attempts não pode ser negativo")
