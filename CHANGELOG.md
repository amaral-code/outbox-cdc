# Changelog

Formato: [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/). Versões: [SemVer](https://semver.org/lang/pt-BR/).

## [1.0.0] - 2026-12-14
### Adicionado
- Caos com SIGKILL no Debezium e no Redpanda sob tráfego (`chaos/derrubar.sh`).
- Simulado de slot invalidado na CI: perde eventos, a reconciliação acusa, a reemissão fecha.
- `app.reemitir_eventos` (migração 0006) e a coluna `outbox.reemitido_de`.
- Monitor de retenção de WAL com alerta em 1 GB (`ops/vigiar_wal.sh`) e ADR 0004.
- Reprocessamento do OLAP a partir de um instante (`ops/reprocessar.sh`) e runbook.
### Corrigido
- O broker confirmava antes do fsync: um SIGKILL perdia mensagens confirmadas
  (`write.caching=false`).
- O Connect levava 5 min para reatribuir a task depois de o broker voltar (agora 10 s).
- Reenvio depois de matar o Debezium: de 50.216 para 1.207 eventos (offset gravado a cada 5 s).

## [0.4.0] - 2026-12-14
### Adicionado
- Reconciliação por janela (contagem, soma e pagos), com histórico em `olap.reconciliation_runs`.
- Evolução de schema com o pipeline no ar (coluna `coupon`, ADR 0003).
- Medição de latência ponta a ponta e CI e2e.
### Alterado
- Flush do Kafka engine em 500 ms: p95 de 7,8 s para 1,2 s.

## [0.3.0] - 2026-12-14
### Adicionado
- ClickHouse: Kafka engine, `orders_events`, `orders_raw` e `orders_by_minute`.
- Consultas de funil e latência até o pagamento.
- ADR 0002: at-least-once com deduplicação no destino.

## [0.2.0] - 2026-12-14
### Adicionado
- Redpanda e Debezium com o Outbox Event Router; tópico criado com 6 partições.
- Publicação e slot lógico criados nas migrações.
- ADR 0001: outbox em vez de CDC de tabela.

## [0.1.0] - 2026-12-14
### Adicionado
- Schema do OLTP (`orders`, `order_items`), outbox e funções de escrita transacionais.
- Gerador de tráfego e testes de atomicidade.
