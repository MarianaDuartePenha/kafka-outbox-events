"""Relógio e sleeper de sistema (implementações reais das portas)."""

from __future__ import annotations

import time
from datetime import UTC, datetime


class SystemClock:
    """Relógio em UTC com timezone (nunca ``datetime.utcnow()``)."""

    def now(self) -> datetime:
        return datetime.now(UTC)


class SystemSleeper:
    """Espera real entre tentativas de publicação."""

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)
