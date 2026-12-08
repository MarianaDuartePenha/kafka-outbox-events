# kafka-outbox-events — outbox transacional e consumo idempotente da `loja_01`

Laboratório de **mensageria confiável** do e-commerce fictício **`loja_01`**: como
gravar o pedido e o evento na **mesma transação** (transactional outbox), publicar com
**retry exponencial e DLQ**, e consumir de forma **idempotente** mesmo com entrega
"ao menos uma vez".

![CI](https://github.com/MarianaDuartePenha/kafka-outbox-events/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.12-blue)
![Licença](https://img.shields.io/badge/licen%C3%A7a-MIT-green)

## O problema

Publicar no Kafka **dentro** da transação do banco não existe: ou você grava o pedido e
perde o evento, ou publica e perde o pedido quando o commit falha. Além disso, brokers
reeentregam mensagens; um consumidor ingênuo processa o mesmo pagamento duas vezes.
Sem um **outbox** e um **consumidor idempotente**, o resultado é pedido sem evento,
evento sem pedido e cobrança duplicada.

## A solução

O pedido e o evento `OrderPlaced` são gravados na **mesma transação SQLite**
(`BEGIN IMMEDIATE` … `COMMIT`). Um publicador lê os eventos pendentes, envia ao broker
com **backoff exponencial** e, após o limite de tentativas, move para a **dead-letter
queue** sem travar os demais. O consumidor registra `event_id` processado e ignora
duplicatas; falha de contrato vai para a DLQ. Tudo é exercitado por testes reais em
SQLite e um broker fake que injeta falhas.

## Arquitetura

```
src/outbox_events/
  domain/            Order, OutboxEvent, EventStatus, mascaramento de e-mail (puro)
  application/       portas (Broker, UnitOfWork, repositórios) + casos de uso
  infrastructure/    SQLiteStore (UoW + outbox + DLQ), FakeBroker, Clock/Sleeper
  interfaces/cli.py  create-order | publish | status
  main.py            composition root
```

Regra de dependências: `interfaces → application → domain`.
`infrastructure` implementa as portas de `application`; `domain` não importa nada de
fora (nem `sqlite3`, nem `pydantic`).

## Como rodar

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -e ".[dev]"
cp .env.example .env
```

```bash
# grava pedido + evento na mesma transação
outbox create-order --order-id ord_001 --email maria@loja01.example --amount-cents 4990

# publica os pendentes (retry + DLQ)
outbox publish

# resume o estado
outbox status
```

Com Docker:

```bash
docker compose run --rm outbox create-order --order-id ord_001 \
  --email maria@loja01.example --amount-cents 4990
docker compose run --rm outbox publish
docker compose run --rm outbox status
```

## CLI

| Comando | O que faz | Saída |
|---|---|---|
| `create-order` | grava pedido + evento na mesma transação | JSON do pedido (e-mail mascarado) |
| `publish` | publica pendentes com backoff; DLQ após o limite | `{"sent": [...], "dead": [...]}` |
| `status` | conta pedidos, pendentes e DLQ | JSON resumido |

A CLI retorna `0` em sucesso, `2` em entrada inválida ou pedido duplicado. As saídas
são JSON de uma linha, próprias para automação e para o CI.

## Testes

```bash
pytest
```

- **56 testes**, **95,66% de cobertura** (gate de 88%).
- `tests/unit/` cobre domínio, PII, configuração, SQLite (atomicidade, rollback,
  idempotência, DLQ) e relógio/sleeper.
- `tests/integration/` roda os casos de uso sobre SQLite real: retry com backoff
  `[0.5, 1.0]`, DLQ após 3 tentativas, consumidor idempotente, fluxo completo da CLI.

Provas principais:

| Garantia | Teste |
|---|---|
| Pedido e evento atômicos (rollback se o evento falhar) | `test_duplicate_order_rolls_back_and_leaves_no_event`, `test_unexpected_error_rolls_back_order` |
| Retry exponencial até sucesso | `test_publish_retries_with_exponential_backoff_then_succeeds` |
| DLQ após o limite | `test_publish_moves_to_dlq_after_max_attempts` |
| Consumidor idempotente | `test_consume_processes_once` |
| Falha de consumidor vira DLQ | `test_consume_failure_goes_to_dlq` |
| PII mascarada no evento | `test_create_order_writes_order_and_masked_event` |

## Decisões técnicas

- **Transactional outbox**: o evento nasce na mesma transação do pedido; um publicador
  separado garante o envio. Assim não existe pedido sem evento nem evento sem pedido.
- **`BEGIN IMMEDIATE`**: reserva o lock de escrita antes de inserir, evitando corrida
  entre duas transações que gravam o mesmo pedido.
- **Entrega "ao menos uma vez" + consumidor idempotente**: o broker pode reentregar; a
  tabela `processed_events` com `event_id` único torna o consumo seguro.
- **Retry com backoff exponencial e DLQ**: falha transitória não perde o evento e falha
  permanente não bloqueia a fila.
- **PII minimizada**: o evento carrega `m***@loja01.example`, nunca o e-mail completo.
- **SQLite como adaptador didático**: um único `SQLiteStore` implementa UoW, outbox,
  idempotência e DLQ; a mesma interface serve para Kafka/Postgres em produção.

## Segurança

- Sem segredos no código; configuração por `LOJA01_OUTBOX_*`, `.env` no `.gitignore`.
- SQL sempre parametrizado; nenhuma query é montada por concatenação.
- Nenhum dado pessoal em log: e-mail é mascarado já no domínio (`domain/privacy.py`).
- Container Docker multi-stage, **non-root**, imagem slim.
- CI roda `ruff`, `mypy`, `pytest`, `bandit`, `pip-audit` e scan da imagem (Trivy).

- [`SECURITY.md`](SECURITY.md) — STRIDE, controles e limites.
- [`docs/SECURITY_MODEL.md`](docs/SECURITY_MODEL.md) — dados, fronteiras e ameaças.
- [`docs/INCIDENT_RESPONSE.md`](docs/INCIDENT_RESPONSE.md) — exemplo de vazamento de
  e-mail em log de evento, com linha do tempo.

## English summary

Reliable messaging lab for the fictional store `loja_01`. Orders and `OrderPlaced`
events are written atomically with the transactional outbox pattern (`BEGIN IMMEDIATE`),
pending events are published with exponential backoff and moved to a dead-letter queue
after a retry limit, and the consumer deduplicates by `event_id` so at-least-once
delivery never double-processes a payment. E-mail is masked in domain and events, SQL is
parameterized, the container runs non-root, and 56 tests cover atomicity, retry, DLQ and
idempotency (95.66% coverage).
