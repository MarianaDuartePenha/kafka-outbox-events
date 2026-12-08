# Modelo de Segurança — kafka-outbox-events

## 1. Classificação dos dados

| Campo | Classificação | Controle |
|---|---|---|
| `orders.order_id` | Interno | chave primária |
| `orders.amount_cents` | Interno/financeiro | CHECK `> 0`; nunca logado com PII |
| `orders.customer_email_masked` | Pessoal (mascarado) | `m***@loja01.example`; sem e-mail completo |
| `outbox.payload` | Interno | derivado do pedido; e-mail mascarado |
| `outbox.last_error` | Interno | mensagem do broker; sem payload |
| `dead_letters.reason` | Interno | mensagem da exceção; revisar antes de logar |
| E-mail completo | Pessoal | **nunca** persistido, publicado ou logado |

## 2. Fronteira de confiança

```
Cliente/CLI ──► CreateOrder ──► SQLite (orders + outbox, 1 transação)
                                     │
                                     ▼
                            PublishPendingEvents ──► Broker ──► Consumidor
                                     │                              │
                                  DLQ ◄────────────────────────── falha
```

- A **entrada** (`order_id`, e-mail, valor) é não confiável: validada nos modelos.
- O **broker** é não confiável na leitura: pode reentregar, atrasar ou duplicar.
- O **payload** é a única coisa que cruza serviços; por isso é minimizado.
- O **e-mail completo** nunca cruza a fronteira do processo.

## 3. Controles por arquivo

| Controle | Arquivo |
|---|---|
| Atomicidade pedido + evento | `infrastructure/db.py` (`save_order_with_event`) |
| Rollback em falha | `infrastructure/db.py` |
| Mascaramento de e-mail | `domain/privacy.py` |
| Retry/backoff e DLQ | `application/use_cases.py` (`PublishPendingEvents`) |
| Idempotência do consumidor | `application/use_cases.py` (`ConsumeEvent`) |
| Validação de limites de config | `config.py` |
| SQL parametrizado | `infrastructure/db.py` |
| Container non-root | `Dockerfile` |

## 4. Segredos

Não há segredo de aplicação no laboratório. Em produção:

- Credenciais do broker e do banco vêm do ambiente/secret manager.
- Tópicos com TLS e ACL por serviço (princípio do menor privilégio).
- `.env` no `.gitignore`; `.env.example` só com valores falsos.

## 5. Ameaças residuais

- **Publicação duplicada**: um único publicador é assumido; múltiplas réplicas exigem
  lock (`SKIP LOCKED`) para não enviar o mesmo evento duas vezes. O consumidor
  idempotente absorve a duplicata.
- **Payload sem assinatura**: em produção, assinar o evento e validar no consumidor
  (HMAC/mTLS) para impedir injeção no tópico.
- **Retenção do tópico**: e-mails mascarados ainda são dados pessoais; definir retenção
  e expurgo do tópico e dos logs.
- **DLQ com PII**: a `reason` pode conter trecho de payload; revisar antes de expor.

## 6. Não objetivo

- Não é um cluster Kafka real nem um schema registry.
- Não implementa exactly-once fim a fim (usa at-least-once + idempotência).
- Não processa dados de cartão.
