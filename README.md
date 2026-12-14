# outbox-cdc

Pedidos gravados no **PostgreSQL** chegam ao **ClickHouse** em cerca de 1,5 s, sem dual-write.
O caminho é o padrão *transactional outbox*: **Debezium** lê o WAL e publica no **Redpanda**
(API Kafka). Uma reconciliação contínua prova que os dois lados batem, e testes de caos provam
que continuam batendo quando um componente morre no meio do tráfego.

```mermaid
flowchart LR
    app[app.criar_pedido<br/>app.mudar_status] -->|mesma transação| oltp[(orders<br/>order_items<br/>outbox)]
    oltp -->|WAL / slot lógico| dbz[Debezium<br/>Outbox Event Router]
    dbz -->|orders.events<br/>6 partições, chave order_id| rp[(Redpanda)]
    rp --> kt[olap.kafka_orders<br/>Kafka engine]
    kt --> ev[(orders_events<br/>ReplacingMergeTree)]
    kt --> raw[(orders_raw<br/>ReplacingMergeTree version)]
    kt --> agg[(orders_by_minute<br/>AggregatingMergeTree)]
    oltp -. contagem e soma por janela .-> rec{{reconciliar.py}}
    raw -. FINAL .-> rec
    rec --> runs[(reconciliation_runs)]
```

## Números (medidos, stack local)

| Medida | Resultado |
|---|---|
| Carga de aceite (`make e2e`) | 50.000 pedidos, 145.028 eventos, **divergência 0** em 5 s |
| Latência commit → ClickHouse a ~530 eventos/s (`make latencia`) | p50 0,92 s · **p95 1,55 s** · p99 1,74 s |
| Flush do Kafka engine 7,5 s → 500 ms | p95 de 7,8 s → 1,2 s |
| Evolução de schema com tráfego (coluna `coupon`) | 0 erros de parse, reconciliação ok |

### Caos: SIGKILL com 100 pedidos/s rodando, 120 s fora

| Cenário (`make caos`) | WAL retido (pico) | Volta → reconciliado | Divergência | Duplicatas absorvidas pelo `FINAL` |
|---|---|---|---|---|
| Debezium (`SERVICO=connect`) | 54 MB | 20 s | **0** | 1.207 |
| Broker (`SERVICO=redpanda`) | 70 MB | 41 s | **0** | 4.088 |
| Slot invalidado + reemissão (`chaos/perder_slot.sh`) | n/a | 40 s após reemitir | acusada (4.610 x 0), depois **0** | 17.418 reemitidos |

O caos encontrou três defeitos antes da versão 1.0. Os três foram corrigidos (ADR 0004):

| Defeito | Antes | Depois |
|---|---|---|
| Redpanda em modo dev confirmava antes do fsync | SIGKILL perdeu ~20 mensagens confirmadas por partição; o ClickHouse recebeu `offset_out_of_range` e releu o tópico inteiro (293 mil duplicatas) | `write.caching=false`: nenhuma perda, nenhum `offset_out_of_range` |
| `scheduled.rebalance.max.delay.ms` do Connect (5 min) | pipeline parado por 5 min depois de o broker voltar | 10 s |
| `offset.flush.interval.ms` (60 s) | 50.216 duplicatas depois de matar o Debezium | 5 s: 1.207 |

## Decisões (ADRs)

| ADR | Decisão |
|---|---|
| [0001](docs/adr/0001-outbox-vs-cdc-de-tabela.md) | Outbox em vez de CDC das tabelas: o evento é um contrato, não o formato interno da tabela |
| [0002](docs/adr/0002-at-least-once-com-replacing-merge-tree.md) | At-least-once na entrega; deduplicação no destino por `(order_id, version)` |
| [0003](docs/adr/0003-evolucao-de-schema-com-pipeline-no-ar.md) | Evolução de schema: o destino aceita a coluna antes do produtor emitir |
| [0004](docs/adr/0004-retencao-de-wal-e-durabilidade-do-broker.md) | Teto de 4 GB de WAL no slot, alerta em 1 GB, broker que só confirma depois do fsync |

## Como rodar

Precisa de Docker e Python 3.12.

```bash
pip install -r requirements.txt
make stack                 # compose up --wait, migrações e conector
make trafego TAXA=200      # tráfego contínuo (Ctrl+C para parar)
make reconciliar           # OLTP x OLAP por janela de 1 min
make latencia              # p95 commit -> ClickHouse
make caos SERVICO=redpanda # derruba o broker por 2 min com tráfego e reconcilia
make wal                   # retenção de WAL por slot; sai com 1 acima de 1 GB
```

Consultas analíticas prontas ficam em `olap/clickhouse/consultas/`: funil de status, latência
até o pagamento, receita por minuto e receita por cliente. A operação está no
[runbook](docs/runbook.md): conector fora, broker fora, slot invalidado e reprocessamento a
partir de um instante.

## Estrutura

```
oltp/migrations/      schema, outbox, funções de escrita, publicação, slot, cupom, reemissão
debezium/             configuração do conector (Outbox Event Router)
olap/clickhouse/      Kafka engine, tabelas de destino, MVs e consultas
reconciler/           reconciliação por janela, com histórico em olap.reconciliation_runs
traffic/              gerador de pedidos com transições de status
chaos/                derrubar.sh (SIGKILL com tráfego) e perder_slot.sh (runbook automatizado)
ops/                  monitor de WAL e reprocessamento por instante
tests/                atomicidade no OLTP (pytest), latência e evolução de schema (e2e)
```

A CI (`.github/workflows/e2e.yml`) sobe a stack inteira e roda, nesta ordem: testes, 50 mil
pedidos com reconciliação, latência, evolução de schema e o simulado de slot invalidado.
