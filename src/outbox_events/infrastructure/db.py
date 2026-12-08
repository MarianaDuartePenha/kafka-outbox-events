"""Adaptador SQLite: pedidos, outbox, eventos processados e DLQ.

O método ``save_order_with_event`` usa ``BEGIN IMMEDIATE`` para garantir que
pedido e evento são gravados juntos — a base do padrão transactional outbox.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path

from ..application.ports import (
    DeadLetterRepository,
    OrderRepository,
    OutboxRepository,
    ProcessedEventRepository,
    UnitOfWork,
)
from ..domain.errors import DuplicateOrderError
from ..domain.models import EventStatus, Order, OutboxEvent


class SQLiteStore(
    UnitOfWork,
    OrderRepository,
    OutboxRepository,
    ProcessedEventRepository,
    DeadLetterRepository,
):
    """Um único adaptador cumpre as portas; SQL sempre parametrizado."""

    def __init__(self, database_path: str | Path = ":memory:") -> None:
        if str(database_path) != ":memory:":
            Path(database_path).parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(
            str(database_path), check_same_thread=False, isolation_level=None
        )
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA foreign_keys = ON")
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._create_schema()

    def _create_schema(self) -> None:
        self._connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id TEXT PRIMARY KEY,
                customer_email_masked TEXT NOT NULL,
                amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbox (
                event_id TEXT PRIMARY KEY,
                event_type TEXT NOT NULL,
                aggregate_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at TEXT NOT NULL,
                sent_at TEXT
            );
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id TEXT PRIMARY KEY,
                processed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dead_letters (
                event_id TEXT PRIMARY KEY,
                reason TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            """
        )

    # --- Unit of Work -----------------------------------------------------

    def save_order_with_event(self, order: Order, event: OutboxEvent) -> None:
        self._connection.execute("BEGIN IMMEDIATE")
        try:
            self._connection.execute(
                "INSERT INTO orders "
                "(order_id, customer_email_masked, amount_cents, created_at) "
                "VALUES (?, ?, ?, ?)",
                (
                    order.order_id,
                    order.customer_email_masked,
                    order.amount_cents,
                    order.created_at.isoformat(),
                ),
            )
            self._insert_event(event)
        except sqlite3.IntegrityError as exc:
            self._connection.execute("ROLLBACK")
            raise DuplicateOrderError(f"pedido {order.order_id} já existe") from exc
        except Exception:
            self._connection.execute("ROLLBACK")
            raise
        self._connection.execute("COMMIT")

    def _insert_event(self, event: OutboxEvent) -> None:
        self._connection.execute(
            "INSERT INTO outbox "
            "(event_id, event_type, aggregate_id, payload, status, attempts, "
            "last_error, created_at, sent_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                event.event_id,
                event.event_type,
                event.aggregate_id,
                json.dumps(event.payload, sort_keys=True),
                event.status.value,
                event.attempts,
                event.last_error,
                event.created_at.isoformat(),
                event.sent_at.isoformat() if event.sent_at else None,
            ),
        )

    # --- Orders -----------------------------------------------------------

    def add(self, order: Order) -> None:
        self._connection.execute(
            "INSERT INTO orders "
            "(order_id, customer_email_masked, amount_cents, created_at) "
            "VALUES (?, ?, ?, ?)",
            (
                order.order_id,
                order.customer_email_masked,
                order.amount_cents,
                order.created_at.isoformat(),
            ),
        )

    def get(self, order_id: str) -> Order | None:
        row = self._connection.execute(
            "SELECT * FROM orders WHERE order_id = ?", (order_id,)
        ).fetchone()
        return self._row_to_order(row) if row else None

    def list_all(self) -> list[Order]:
        rows = self._connection.execute(
            "SELECT * FROM orders ORDER BY created_at, order_id"
        ).fetchall()
        return [self._row_to_order(row) for row in rows]

    @staticmethod
    def _row_to_order(row: sqlite3.Row) -> Order:
        return Order(
            order_id=str(row["order_id"]),
            customer_email_masked=str(row["customer_email_masked"]),
            amount_cents=int(row["amount_cents"]),
            created_at=datetime.fromisoformat(str(row["created_at"])),
        )

    # --- Outbox -----------------------------------------------------------

    def append(self, event: OutboxEvent) -> None:
        self._insert_event(event)

    def pending(self, limit: int) -> list[OutboxEvent]:
        rows = self._connection.execute(
            "SELECT * FROM outbox WHERE status = ? ORDER BY created_at, event_id LIMIT ?",
            (EventStatus.PENDING.value, limit),
        ).fetchall()
        return [self._row_to_event(row) for row in rows]

    def mark_sent(self, event_id: str, sent_at: datetime) -> None:
        self._connection.execute(
            "UPDATE outbox SET status = ?, sent_at = ? WHERE event_id = ?",
            (EventStatus.SENT.value, sent_at.isoformat(), event_id),
        )

    def mark_failed(self, event_id: str, attempts: int, error: str, *, dead: bool) -> None:
        status = EventStatus.DEAD if dead else EventStatus.PENDING
        self._connection.execute(
            "UPDATE outbox SET attempts = ?, last_error = ?, status = ? WHERE event_id = ?",
            (attempts, error, status.value, event_id),
        )

    def dead_letters(self) -> list[OutboxEvent]:
        rows = self._connection.execute(
            "SELECT * FROM outbox WHERE status = ? ORDER BY created_at, event_id",
            (EventStatus.DEAD.value,),
        ).fetchall()
        return [self._row_to_event(row) for row in rows]

    @staticmethod
    def _row_to_event(row: sqlite3.Row) -> OutboxEvent:
        return OutboxEvent(
            event_id=str(row["event_id"]),
            event_type=str(row["event_type"]),
            aggregate_id=str(row["aggregate_id"]),
            payload=json.loads(str(row["payload"])),
            status=EventStatus(str(row["status"])),
            attempts=int(row["attempts"]),
            last_error=row["last_error"],
            created_at=datetime.fromisoformat(str(row["created_at"])),
            sent_at=(datetime.fromisoformat(str(row["sent_at"])) if row["sent_at"] else None),
        )

    # --- Consumer idempotency / DLQ --------------------------------------

    def is_processed(self, event_id: str) -> bool:
        row = self._connection.execute(
            "SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        return row is not None

    def mark_processed(self, event_id: str, processed_at: datetime) -> None:
        self._connection.execute(
            "INSERT OR IGNORE INTO processed_events (event_id, processed_at) VALUES (?, ?)",
            (event_id, processed_at.isoformat()),
        )

    def add_letter(self, event_id: str, reason: str, created_at: datetime) -> None:
        self._connection.execute(
            "INSERT OR REPLACE INTO dead_letters (event_id, reason, created_at) VALUES (?, ?, ?)",
            (event_id, reason, created_at.isoformat()),
        )

    def list_letters(self) -> list[tuple[str, str]]:
        rows = self._connection.execute(
            "SELECT event_id, reason FROM dead_letters ORDER BY created_at, event_id"
        ).fetchall()
        return [(str(row["event_id"]), str(row["reason"])) for row in rows]

    def close(self) -> None:
        self._connection.close()
