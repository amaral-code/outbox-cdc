# 0002: at-least-once na entrega, deduplicação no destino

- Status: aceito
- Data: 2026-12-14

## Contexto
O Debezium confirma a posição no slot depois de publicar no Kafka. Se ele cair entre as duas
coisas, ao voltar publica de novo os eventos desde a última confirmação. O consumidor do
ClickHouse tem o mesmo problema com o commit de offset. A entrega é *at-least-once*.
*Exactly-once* de ponta a ponta exigiria transações Kafka no conector, isolamento
`read_committed` no consumidor e um destino transacional, e ainda assim não cobriria um
reprocessamento manual a partir de um offset antigo (ver o runbook).

## Decisão
Aceitar duplicatas na entrega e torná-las **invisíveis na leitura**:
- todo evento carrega `order_id` e `version`, monótona por pedido, gerada no Postgres na
  mesma transação do estado;
- `olap.orders_events`: `ReplacingMergeTree` com `order by (order_id, version)`. A
  duplicata tem a mesma chave e some no merge;
- `olap.orders_raw`: `ReplacingMergeTree(version)` com `order by order_id`. Guarda a maior
  versão: evento atrasado ou repetido nunca "volta" o status;
- consultas de verdade usam `FINAL`, que deduplica na leitura antes de o merge acontecer.

## Consequências
- `FINAL` custa: o ClickHouse mescla as partes na hora. Com `order by order_id` e partições
  mensais, ele é aceitável no volume do projeto. Para painéis, existe o agregado.
- `olap.orders_by_minute` (`AggregatingMergeTree`) é **aproximado** sob reentrega: `uniq` é
  imune a duplicata, `sum` não. Depois de uma falha, a receita de um minuto pode contar um
  pedido duas vezes até o merge, porque o estado agregado não sabe deduplicar. Ele serve ao
  painel; a reconciliação e qualquer número financeiro usam `orders_raw FINAL`.
- Um evento que chega sem parsear vai para `olap.kafka_errors` com tópico, partição e offset,
  em vez de travar o consumidor ou sumir.
