"""Configuração do laboratório de outbox da loja_01.

Tudo por variável de ambiente com prefixo ``LOJA01_OUTBOX_``. Nada de segredo no
código: o banco de demonstração e limites de retry têm padrões seguros.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Configuração imutável lida do ambiente."""

    model_config = SettingsConfigDict(
        env_prefix="LOJA01_OUTBOX_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    environment: str = "development"
    database_path: str = ":memory:"
    topic: str = "loja01.orders"
    max_attempts: int = Field(default=3, ge=1, le=10)
    base_delay_seconds: float = Field(default=0.5, ge=0.0, le=60.0)
    batch_size: int = Field(default=100, ge=1, le=1000)

    @property
    def is_production(self) -> bool:
        return self.environment == "production"


@lru_cache
def get_settings() -> Settings:
    """Configuração em cache para o processo."""
    return Settings()
