# Política de Segurança — kafka-outbox-events

## Versões suportadas

| Versão | Suporte |
|--------|---------|
| 1.0.x  | ✅       |

## Como reportar uma vulnerabilidade

- Canal: `security@loja01.example` (fictício, deste portfólio).
- Confirmação de recebimento em até **2 dias úteis**.
- Correção de falha crítica em até **7 dias**; demais em até **30 dias**.
- Disclosure coordenada em **90 dias** ou antes, por acordo.
- Não abra issue pública com detalhe explorável.

## Modelo de ameaças (STRIDE)

| Ameaça | Cenário neste serviço | Controle | Onde está |
|---|---|---|---|
| Spoofing | Evento forjado no tópico como se fosse da `loja_01` | consumidor só aceita evento com `event_id`/`event_type` válidos; produção usa TLS + ACL por tópico | `domain/models.py` |
| Tampering | Alterar `amount_cents` no payload em trânsito | payload é derivado do pedido persistido; produção assina o evento e usa schema registry | `application/use_cases.py` |
| Repudiation | "O evento não foi publicado" | outbox registra `status`, `attempts`, `last_error`, `sent_at` | `infrastructure/db.py` |
| Information disclosure | E-mail completo do cliente no tópico/log | mascaramento no domínio (`m***@loja01.example`) antes de persistir/publicar | `domain/privacy.py` |
| Denial of service | Broker fora do ar bloqueia a fila | retry com backoff + DLQ; lote limitado por `batch_size` | `application/use_cases.py` |
| Elevation of privilege | Consumidor reprocessa evento alheio/duplicado | deduplicação por `event_id`; falha vai para DLQ | `application/use_cases.py` |
| Perda de dados | Pedido gravado sem evento (ou vice-versa) | transactional outbox com `BEGIN IMMEDIATE`/`COMMIT`/`ROLLBACK` | `infrastructure/db.py` |

## Controles implementados

- [x] Escrita atômica de pedido + evento — `infrastructure/db.py`
- [x] Rollback explícito quando a inserção do evento falha — `infrastructure/db.py`
- [x] Retry com backoff exponencial e limite de tentativas — `application/use_cases.py`
- [x] Dead-letter queue após o limite — `application/use_cases.py`
- [x] Consumidor idempotente por `event_id` — `application/use_cases.py`
- [x] Falha de handler vai para DLQ (não derruba o consumidor) — `application/use_cases.py`
- [x] PII mascarada antes de persistir/publicar — `domain/privacy.py`
- [x] SQL parametrizado — `infrastructure/db.py`
- [x] Configuração por ambiente com limites validados — `config.py`
- [x] Container non-root e imagem slim — `Dockerfile`
- [x] `ruff`, `mypy`, `pytest`, `bandit`, `pip-audit` e Trivy no CI — `.github/workflows/ci.yml`

## Dados tratados

| Dado | Classificação | Onde | Retenção |
|---|---|---|---|
| `order_id`, `amount_cents` | Interno/financeiro | tabela `orders`, payload | enquanto o pedido existir |
| `customer_email_masked` | Pessoal (mascarado) | tabela `orders`, payload | junto ao pedido |
| `event_id`, `status`, `attempts` | Interno | tabela `outbox` | após envio, conforme política |
| `dead_letters.reason` | Interno | tabela `dead_letters` | até triagem manual |
| E-mail completo | Pessoal | **nunca** persistido nem publicado | — |

O evento **nunca** carrega o e-mail completo, CPF, endereço ou dados de cartão.

## Limites conhecidos

- SQLite e broker fake são didáticos; produção usa Kafka/Postgres com transação única,
  schema registry, TLS e ACLs por tópico.
- O outbox é lido em um único processo; múltiplos publicadores exigiriam
  `SELECT ... FOR UPDATE SKIP LOCKED` (ou equivalente) para não duplicar envio.
- Sem assinatura/criptografia do payload no laboratório.
- `dead_letters` não tem reprocessamento automático: a promoção é manual após correção.

## Verificação local

```bash
pip install -e ".[dev]"
ruff check src tests
mypy src
bandit -r src -ll
pip-audit
pytest
```
