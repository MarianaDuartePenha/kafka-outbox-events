"""Erros de domínio/aplicação do outbox."""


class OutboxError(Exception):
    """Erro base."""


class DuplicateOrderError(OutboxError):
    """Pedido já existe (violação de unicidade)."""


class PublishError(OutboxError):
    """Falha ao publicar no broker."""


class UnknownEventError(OutboxError):
    """Evento inexistente no outbox."""
