# Arquitetura — kafka-outbox-events

## Camadas

```
interfaces/cli.py           entrada: create-order | publish | status
application/
  ports.py                  Broker, UnitOfWork, OrderRepository, OutboxRepository,
                            ProcessedEventRepository, DeadLetterRepository, Clock, Sleeper
  use_cases.py              CreateOrder, PublishPendingEvents, ConsumeEvent
domain/
  models.py                 Order, OutboxEvent, EventStatus
  errors.py                 DuplicateOrderError, PublishError, UnknownEventError
  privacy.py                mask_email
infrastructure/
  db.py                     SQLiteStore: UoW + outbox + idempotência + DLQ
  broker.py                 FakeBroker (injeta falhas, grava publicações)
  clock.py                  SystemClock, SystemSleeper
main.py                     composition root
```

Regra: `interfaces → application → domain`. `infrastructure` implementa portas de
`application`. `domain` não importa `sqlite3`, `pydantic` nem nada de infraestrutura.

## Fluxo 1 — criar pedido (outbox transacional)

```
CreateOrder.execute(order_id, email, amount)
  → mask_email(email)                         # PII minimizada
  → Order(...) + OutboxEvent(status=PENDING)
  → UnitOfWork.save_order_with_event(order, event)
       BEGIN IMMEDIATE
       INSERT INTO orders (...)
       INSERT INTO outbox (...)
       COMMIT                                   # os dois ou nenhum
```

Se o pedido já existe (violação de PK), a transação faz `ROLLBACK` e levanta
`DuplicateOrderError`; **nenhum evento órfão** é gravado. Qualquer outra exceção também
faz `ROLLBACK`.

## Fluxo 2 — publicar pendentes (retry + DLQ)

```
PublishPendingEvents.execute()
  for event in outbox.pending(batch_size):
      while attempts < max_attempts:
          try:
              broker.publish(topic, aggregate_id, payload)
              outbox.mark_sent(event_id, now)
              break
          except:
              attempts += 1
              outbox.mark_failed(event_id, attempts, error, dead=attempts>=max)
              if dead: break
              sleeper.sleep(base_delay * 2**(attempts-1))
```

- **Backoff exponencial**: `base_delay × 2^(n-1)` → `0.5, 1.0, 2.0, …`.
- **DLQ**: ao atingir `max_attempts`, o evento vira `DEAD` e sai da fila de pendentes.
- **Lote**: `batch_size` limita quanto trabalho uma rodada pega.

## Fluxo 3 — consumir (idempotência)

```
ConsumeEvent.execute(event)
  if processed.is_processed(event_id): return "duplicate"
  try:
      handler(event.payload)
  except:
      dead_letters.add_letter(event_id, reason)
      return "dead"
  processed.mark_processed(event_id)
  return "processed"
```

O consumidor é seguro para entrega **ao menos uma vez**: a mesma mensagem entregue de
novo vira `"duplicate"` e não executa o handler.

## Modelo de dados

| Tabela | Papel | Chave |
|---|---|---|
| `orders` | pedido persistido | `order_id` |
| `outbox` | eventos a publicar e histórico de envio | `event_id` |
| `processed_events` | deduplicação do consumidor | `event_id` |
| `dead_letters` | falhas de consumo para triagem | `event_id` |

## Por que SQLite no laboratório

O objetivo é provar o **padrão**, não o fornecedor. Um único `SQLiteStore` implementa
todas as portas, então trocar por Kafka/Postgres é substituir o adaptador — os casos de
uso e os testes de comportamento continuam iguais. A transação real (`BEGIN IMMEDIATE`)
é o que dá a garantia de atomicidade; num banco distribuído a mesma ideia vale com
`SELECT ... FOR UPDATE`.
