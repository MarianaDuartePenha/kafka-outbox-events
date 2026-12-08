"""Minimização de PII: o evento nunca carrega e-mail completo."""

from __future__ import annotations


def mask_email(email: str) -> str:
    """``maria@loja01.example`` → ``m***@loja01.example``."""
    normalized = email.strip().lower()
    local, separator, domain = normalized.partition("@")
    if not separator or not local or not domain:
        raise ValueError("e-mail inválido")
    visible = local[0]
    return f"{visible}***@{domain}"
