"""Casos de uso: outbox transacional, publicação com retry e consumo idempotente."""

from __future__ import annotations

import uuid
from collections.abc import Callable
from dataclasses import dataclass, field

from ..domain.errors import DuplicateOrderError
from ..domain.models import EventStatus, Order, OutboxEvent
from ..domain.privacy import mask_email
from .ports import (
    Broker,
    Clock,
    DeadLetterRepository,
    OutboxRepository,
    ProcessedEventRepository,
    Sleeper,
    UnitOfWork,
)

EventHandler = Callable[[dict[str, object]], None]


@dataclass(frozen=True, slots=True)
class PublishReport:
    """Resumo de uma rodada de publicação."""

    sent: list[str] = field(default_factory=list)
    dead: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class ConsumeResult:
    """Resultado do consumo de um evento."""

    event_id: str
    status: str  # "processed" | "duplicate" | "dead"


class CreateOrder:
    """Grava o pedido e o evento ``OrderPlaced`` na mesma transação."""

    def __init__(
        self,
        uow: UnitOfWork,
        clock: Clock,
        *,
        event_id_factory: Callable[[], str] | None = None,
    ) -> None:
        self._uow = uow
        self._clock = clock
        self._event_id_factory = event_id_factory or (lambda: f"evt_{uuid.uuid4().hex}")

    def execute(self, order_id: str, customer_email: str, amount_cents: int) -> Order:
        now = self._clock.now()
        order = Order(
            order_id=order_id,
            customer_email_masked=mask_email(customer_email),
            amount_cents=amount_cents,
            created_at=now,
        )
        event = OutboxEvent(
            event_id=self._event_id_factory(),
            event_type="OrderPlaced",
            aggregate_id=order.order_id,
            payload={
                "order_id": order.order_id,
                "amount_cents": order.amount_cents,
                # PII minimizada: o tópico nunca recebe o e-mail completo.
                "customer_email": order.customer_email_masked,
            },
            status=EventStatus.PENDING,
            attempts=0,
            last_error=None,
            created_at=now,
        )
        try:
            self._uow.save_order_with_event(order, event)
        except DuplicateOrderError:
            raise
        return order


class PublishPendingEvents:
    """Publica eventos pendentes com retry exponencial e DLQ após o limite."""

    def __init__(
        self,
        outbox: OutboxRepository,
        broker: Broker,
        clock: Clock,
        sleeper: Sleeper,
        *,
        max_attempts: int = 3,
        base_delay_seconds: float = 0.5,
        batch_size: int = 100,
        topic: str = "loja01.orders",
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts deve ser >= 1")
        self._outbox = outbox
        self._broker = broker
        self._clock = clock
        self._sleeper = sleeper
        self._max_attempts = max_attempts
        self._base_delay = base_delay_seconds
        self._batch_size = batch_size
        self._topic = topic

    def execute(self) -> PublishReport:
        report = PublishReport()
        for event in self._outbox.pending(self._batch_size):
            attempts = event.attempts
            while attempts < self._max_attempts:
                try:
                    self._broker.publish(self._topic, event.aggregate_id, event.payload)
                except Exception as exc:  # noqa: BLE001 - falha do broker vira retry/DLQ
                    attempts += 1
                    is_dead = attempts >= self._max_attempts
                    self._outbox.mark_failed(event.event_id, attempts, str(exc), dead=is_dead)
                    if is_dead:
                        report.dead.append(event.event_id)
                        break
                    self._sleeper.sleep(self._base_delay * (2 ** (attempts - 1)))
                    continue
                self._outbox.mark_sent(event.event_id, self._clock.now())
                report.sent.append(event.event_id)
                break
        return report


class ConsumeEvent:
    """Consome um evento de forma idempotente; falha vai para a DLQ."""

    def __init__(
        self,
        processed: ProcessedEventRepository,
        dead_letters: DeadLetterRepository,
        handler: EventHandler,
        clock: Clock,
    ) -> None:
        self._processed = processed
        self._dead_letters = dead_letters
        self._handler = handler
        self._clock = clock

    def execute(self, event: OutboxEvent) -> ConsumeResult:
        if self._processed.is_processed(event.event_id):
            return ConsumeResult(event.event_id, "duplicate")
        try:
            self._handler(event.payload)
        except Exception as exc:  # noqa: BLE001 - handler com falha vai para DLQ
            self._dead_letters.add_letter(event.event_id, str(exc), self._clock.now())
            return ConsumeResult(event.event_id, "dead")
        self._processed.mark_processed(event.event_id, self._clock.now())
        return ConsumeResult(event.event_id, "processed")
