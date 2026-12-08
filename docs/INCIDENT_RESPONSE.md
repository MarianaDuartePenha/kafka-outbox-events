# Resposta a Incidentes — kafka-outbox-events

Plano para **exposição de dados pessoais em evento/log** do outbox da `loja_01`.

## 1. Classificação

| Severidade | Critério |
|---|---|
| **S1** | E-mail completo, CPF ou dado de cartão exposto em tópico/log acessível, com cópia confirmada |
| **S2** | PII provavelmente exposta (payload suspeito, acesso não confirmado) |
| **S3** | Evento publicado com campo indevido, sem evidência de acesso |
| **S4** | Falha bloqueada por teste/validação, sem dado real |

## 2. Detecção

Sinais:

- Alerta de DLP no log: regex de e-mail completo em `outbox.payload` ou `last_error`.
- Evento com `customer_email` contendo `@` **sem** `***` (mascaramento burlado).
- Crescimento anômalo de `dead_letters` com payload embutido na `reason`.
- Reclamação de cliente citando dado que só trafegaria em evento.

Consulta de auditoria:

```sql
-- eventos cujo payload não usa o padrão mascarado
SELECT event_id, event_type, aggregate_id, created_at
FROM outbox
WHERE payload NOT LIKE '%***@%'
ORDER BY created_at DESC;

-- DLQ com possível e-mail completo na mensagem de erro
SELECT event_id, reason, created_at
FROM dead_letters
WHERE reason LIKE '%@%';
```

Alerta de log (produção):

```
count by (topic) (rate({app="outbox"} |= "customer_email" |~ "[^\\*]@[a-z0-9.-]+"))
```

## 3. Contenção (primeiros 15 minutos)

1. **Pausar o consumidor** e o publicador do tópico afetado (feature flag/consumer
   group) para parar de ampliar a exposição.
2. Restringir acesso ao índice de logs e ao tópico (ACL temporária) e revogar
   credenciais que leram o log.
3. **Não apagar** o tópico nem os índices antes da forense: exportar para storage
   imutável (§5).
4. Se o e-mail completo estiver em produção no payload, marcar os eventos afetados para
   **purga** e reescrever com o valor mascarado (produção: compactação/tombstone).

## 4. Erradicação e recuperação

- Corrigir o caminho que publicou o e-mail completo (chamada sem `mask_email`).
- Centralizar: nenhum payload é montado fora de `CreateOrder`; adicionar validação que
  rejeita payload com `@` não mascarado.
- Teste de regressão: `test_create_order_writes_order_and_masked_event` e um teste que
  falha se o payload contiver e-mail completo.
- Reprocessar a DLQ só depois de corrigir a causa; descartar as entradas com PII após
  exportá-las para a forense.
- Validar que tópicos e logs não têm mais o padrão não mascarado.

## 5. Evidências e forense

- Exportar os eventos e linhas de log afetados para um bucket **imutável** (Object Lock).
- Calcular `sha256sum` de cada arquivo e registrar no checklist de evidências.
- Guardar: nº de eventos afetados, janela temporal, campos expostos, quem tinha acesso
  ao tópico/índice.
- Nunca colar PII em ticket, chat ou e-mail do incidente; referenciar por `event_id`.

## 6. Notificação (LGPD art. 48)

- **Somente e-mail mascarado** (`m***@loja01.example`): risco baixo; registrar decisão
  de não comunicar, com justificativa.
- **E-mail completo + valor/pedido**: avaliar risco de phishing/engenharia social;
  provável comunicação à **ANPD** e aos titulares em até **3 dias úteis** (Resolução
  CD/ANPD nº 15/2024).
- Quem decide: controlador, com orientação do DPO (`dpo@loja01.example`).

## 7. Comunicação

> Assunto: Comunicado de segurança — loja_01
>
> Prezado(a) cliente, em 07/12/2026 identificamos que um campo de e-mail foi gravado de
> forma incorreta em nosso barramento de eventos interno. Corrigimos o código,
> restringimos o acesso, expurgamos os registros afetados e ampliamos os testes de
> mascaramento. Não solicitamos senha, código ou pagamento por e-mail. Dúvidas:
> privacidade@loja01.example. DPO: dpo@loja01.example.

## 8. Pós-incidente

- RCA sem culpa em até 5 dias úteis.
- Ações: validação de payload na borda, teste que proíbe e-mail completo, alerta DLP
  permanente, retenção curta do tópico.
- Métricas: MTTD, MTTR, nº de eventos/registros afetados, recorrência.

## 9. Exemplo narrado (loja_01)

**T+0 — detecção.** O alerta `pii_in_outbox_payload` dispara às 09:12 UTC: 3.180 eventos
`OrderPlaced` nas últimas 6 horas têm `customer_email` no formato `nome.sobrenome@...`,
sem `***`. A consulta `payload NOT LIKE '%***@%'` confirma 3.180 linhas e identifica o
tópico `loja01.orders`.

**T+6min — contenção.** O consumidor do tópico é pausado; o acesso ao índice de logs é
restringido; os eventos afetados são exportados para um bucket com Object Lock. Nada é
apagado antes da cópia.

**T+20min — escopo.** A análise mostra que o vazamento veio de um caminho de importação
que montava o payload manualmente, sem `mask_email`. Campos expostos: e-mail completo e
`order_id`. Não havia CPF, endereço nem dado de cartão. A janela é de 6 horas em um
tópico interno com 4 consumidores autorizados.

**T+45min — erradicação.** O caminho manual é removido; todo payload passa a ser montado
por `CreateOrder`. Um teste novo falha se o payload contiver `@` sem `***`. Os eventos
afetados são reprocessados com o e-mail mascarado e as cópias antigas são expurgadas do
tópico conforme a política.

**T+2h — notificação.** Como o dado era e-mail completo e havia `order_id` associado, o
DPO decide comunicar a ANPD e os titulares em até 3 dias úteis, com o texto do §7. As
evidências (hash dos exports, queries, diff) ficam no registro do incidente.

**T+5 dias — RCA.** Causa raiz: um caminho de importação duplicava a montagem do evento e
não reutilizava o mascaramento do domínio. Ação: payload só pode nascer em `CreateOrder`,
validação de borda rejeita e-mail não mascarado, e o CI roda o teste de PII.
