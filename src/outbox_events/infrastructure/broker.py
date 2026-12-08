"""Broker fake para testes e demonstração: injeta falhas e grava publicações."""

from __future__ import annotations

from dataclasses import dataclass, field

from ..domain.errors import PublishError


@dataclass
class PublishedMessage:
    topic: str
    key: str
    payload: dict[str, object]


@dataclass
class FakeBroker:
    """Simula um broker: ``fail_times`` falhas seguidas ou falha permanente."""

    fail_times: int = 0
    always_fail: bool = False
    published: list[PublishedMessage] = field(default_factory=list)

    def publish(self, topic: str, key: str, payload: dict[str, object]) -> None:
        if self.always_fail or self.fail_times > 0:
            if self.fail_times > 0:
                self.fail_times -= 1
            raise PublishError("broker indisponível")
        self.published.append(PublishedMessage(topic=topic, key=key, payload=payload))
