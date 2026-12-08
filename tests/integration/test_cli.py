"""Testes da CLI de demonstração (ponta a ponta com banco em arquivo)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from outbox_events.config import Settings
from outbox_events.interfaces.cli import main

pytestmark = pytest.mark.integration


def _settings(tmp_path: Path) -> Settings:
    return Settings(_env_file=None, database_path=str(tmp_path / "outbox.sqlite"))


def test_create_order_prints_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = main(
        [
            "create-order",
            "--order-id",
            "ord_001",
            "--email",
            "maria@loja01.example",
            "--amount-cents",
            "4990",
        ],
        settings=_settings(tmp_path),
    )
    assert code == 0
    body = json.loads(capsys.readouterr().out)
    assert body["order_id"] == "ord_001"
    assert body["customer_email"] == "m***@loja01.example"
    assert body["amount_cents"] == 4_990


def test_duplicate_order_exits_with_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    settings = _settings(tmp_path)
    args = [
        "create-order",
        "--order-id",
        "ord_001",
        "--email",
        "maria@loja01.example",
        "--amount-cents",
        "1000",
    ]
    assert main(args, settings=settings) == 0
    capsys.readouterr()  # descarta a saída do primeiro comando
    assert main(args, settings=settings) == 2
    assert json.loads(capsys.readouterr().out)["error"] == "duplicate_order"


def test_invalid_amount_exits_with_2(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    code = main(
        [
            "create-order",
            "--order-id",
            "ord_001",
            "--email",
            "maria@loja01.example",
            "--amount-cents",
            "0",
        ],
        settings=_settings(tmp_path),
    )
    assert code == 2
    assert json.loads(capsys.readouterr().out)["error"] == "invalid_input"


def test_publish_then_status(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    settings = _settings(tmp_path)
    main(
        [
            "create-order",
            "--order-id",
            "ord_001",
            "--email",
            "maria@loja01.example",
            "--amount-cents",
            "1000",
        ],
        settings=settings,
    )
    capsys.readouterr()

    assert main(["publish"], settings=settings) == 0
    published = json.loads(capsys.readouterr().out)
    assert published["sent"]  # o broker fake aceitou o evento
    assert published["dead"] == []

    assert main(["status"], settings=settings) == 0
    status = json.loads(capsys.readouterr().out)
    assert status == {
        "orders": 1,
        "outbox_pending": 0,
        "outbox_dead": 0,
        "dead_event_ids": [],
    }


def test_parser_requires_command() -> None:
    with pytest.raises(SystemExit):
        main([])
