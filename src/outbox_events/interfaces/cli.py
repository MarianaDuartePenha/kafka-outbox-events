"""CLI de demonstração do outbox: cria pedido, publica e mostra o estado.

Exemplos::

    python -m outbox_events.interfaces.cli create-order \\
        --order-id ord_001 --email maria@loja01.example --amount-cents 4990
    python -m outbox_events.interfaces.cli publish
    python -m outbox_events.interfaces.cli status
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence

from ..config import Settings
from ..domain.errors import DuplicateOrderError
from ..main import Container, build_container


def _create_order(container: Container, args: argparse.Namespace) -> int:
    try:
        order = container.create_order.execute(
            order_id=args.order_id,
            customer_email=args.email,
            amount_cents=args.amount_cents,
        )
    except DuplicateOrderError as exc:
        print(json.dumps({"error": "duplicate_order", "detail": str(exc)}))
        return 2
    except ValueError as exc:
        print(json.dumps({"error": "invalid_input", "detail": str(exc)}))
        return 2
    print(
        json.dumps(
            {
                "order_id": order.order_id,
                "customer_email": order.customer_email_masked,
                "amount_cents": order.amount_cents,
                "created_at": order.created_at.isoformat(),
            }
        )
    )
    return 0


def _publish(container: Container, _args: argparse.Namespace) -> int:
    report = container.publish.execute()
    print(json.dumps({"sent": report.sent, "dead": report.dead}))
    return 0


def _status(container: Container, _args: argparse.Namespace) -> int:
    orders = container.store.list_all()
    pending = container.store.pending(limit=1000)
    dead = container.store.dead_letters()
    print(
        json.dumps(
            {
                "orders": len(orders),
                "outbox_pending": len(pending),
                "outbox_dead": len(dead),
                "dead_event_ids": [event.event_id for event in dead],
            }
        )
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="outbox", description="Outbox transacional da loja_01 (demonstração)."
    )
    sub = parser.add_subparsers(dest="command", required=True)

    create = sub.add_parser("create-order", help="grava pedido + evento na mesma transação")
    create.add_argument("--order-id", required=True)
    create.add_argument("--email", required=True, help="e-mail do cliente (mascarado no evento)")
    create.add_argument("--amount-cents", required=True, type=int)
    create.set_defaults(func=_create_order)

    publish = sub.add_parser("publish", help="publica eventos pendentes com retry")
    publish.set_defaults(func=_publish)

    status = sub.add_parser("status", help="resume pedidos, pendentes e DLQ")
    status.set_defaults(func=_status)
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    settings: Settings | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    container = build_container(settings)
    try:
        return int(args.func(container, args))
    finally:
        container.store.close()


if __name__ == "__main__":
    sys.exit(main())
