"""Composition root do laboratório de outbox transacional da loja_01.

Monta as implementações reais (SQLite, relógio do sistema, broker fake) e expõe
os casos de uso prontos. É o único lugar que conhece todas as camadas.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from .application.ports import Broker
from .application.use_cases import ConsumeEvent, CreateOrder, PublishPendingEvents
from .config import Settings, get_settings
from .infrastructure.broker import FakeBroker
from .infrastructure.clock import SystemClock, SystemSleeper
from .infrastructure.db import SQLiteStore


@dataclass
class Container:
    """Serviços montados para um processo (CLI ou teste de integração)."""

    settings: Settings
    store: SQLiteStore
    create_order: CreateOrder
    publish: PublishPendingEvents
    broker: Broker
    clock: SystemClock

    def consumer(self, handler: Callable[[dict[str, object]], None]) -> ConsumeEvent:
        """Cria um consumidor idempotente com DLQ sobre o mesmo store."""
        return ConsumeEvent(self.store, self.store, handler, self.clock)


def build_container(
    settings: Settings | None = None,
    *,
    broker: Broker | None = None,
) -> Container:
    resolved = settings or get_settings()
    clock = SystemClock()
    store = SQLiteStore(resolved.database_path)
    resolved_broker = broker or FakeBroker()
    return Container(
        settings=resolved,
        store=store,
        create_order=CreateOrder(store, clock),
        publish=PublishPendingEvents(
            outbox=store,
            broker=resolved_broker,
            clock=clock,
            sleeper=SystemSleeper(),
            max_attempts=resolved.max_attempts,
            base_delay_seconds=resolved.base_delay_seconds,
            batch_size=resolved.batch_size,
            topic=resolved.topic,
        ),
        broker=resolved_broker,
        clock=clock,
    )
