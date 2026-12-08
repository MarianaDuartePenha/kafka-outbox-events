"""Testes da configuração por ambiente."""

from __future__ import annotations

import pytest

from outbox_events.config import Settings, get_settings


def test_defaults_are_safe() -> None:
    settings = Settings(_env_file=None)
    assert settings.environment == "development"
    assert settings.max_attempts == 3
    assert settings.is_production is False


def test_production_flag() -> None:
    assert Settings(_env_file=None, environment="production").is_production is True


@pytest.mark.parametrize(
    "overrides",
    [
        {"max_attempts": 0},
        {"max_attempts": 11},
        {"batch_size": 0},
        {"base_delay_seconds": -1},
    ],
)
def test_invalid_limits_are_rejected(overrides: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        Settings(_env_file=None, **overrides)  # type: ignore[arg-type]


def test_get_settings_is_cached() -> None:
    assert get_settings() is get_settings()


def test_reads_prefixed_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOJA01_OUTBOX_TOPIC", "loja01.orders.v2")
    monkeypatch.setenv("LOJA01_OUTBOX_MAX_ATTEMPTS", "5")
    get_settings.cache_clear()
    try:
        settings = get_settings()
        assert settings.topic == "loja01.orders.v2"
        assert settings.max_attempts == 5
    finally:
        get_settings.cache_clear()
