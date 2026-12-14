# 0001: outbox transacional em vez de CDC direto das tabelas

- Status: aceito
- Data: 2026-12-14

## Contexto
O analytics precisa dos pedidos em tempo quase real. Há três caminhos:
1. **Dual-write**: a aplicação grava no Postgres e publica no Kafka. Se uma das duas
   escritas falha (ou o processo cai entre elas), os sistemas divergem para sempre.
2. **CDC das tabelas** (`app.orders`, `app.order_items`): o Debezium publica o *diff* de
   cada linha. Atômico, mas o tópico passa a expor o schema interno: renomear uma coluna
   quebra o consumidor, e um pedido vira N mensagens (pedido + itens) que o consumidor tem
   de remontar.
3. **Outbox transacional**: a mesma transação que muda o pedido grava um **evento de
   domínio** em `app.outbox`; o Debezium lê só essa tabela do WAL.

## Decisão
Outbox (3), com o *Outbox Event Router* do Debezium:
- a escrita acontece só pelas funções `app.criar_pedido` e `app.mudar_status`, que gravam
  estado e evento juntos. Ou os dois são commitados, ou nenhum (teste
  `test_falha_no_meio_nao_deixa_pedido_nem_evento`);
- o tópico recebe o `payload` (contrato do evento), não a linha da outbox. `aggregate_type`
  escolhe o tópico (`orders.events`) e `aggregate_id` é a chave, então a ordem é garantida
  por pedido;
- a publicação contém só a outbox e só `INSERT`;
- o slot é criado na migração, não pelo conector. O que for gravado entre o deploy do
  schema e a subida do Debezium fica retido no WAL, sem perda.

### Limpeza da outbox
O evento já está no WAL quando o `INSERT` é commitado, então a linha poderia ser apagada na
mesma transação. Foi escolhido **manter e apagar por job** (eventos com mais de 1 dia):
- reprocessar um pedido é um `SELECT` na outbox, sem ler o Kafka;
- a reconciliação pode comparar a outbox com o tópico quando a dúvida é o Debezium;
- o custo é uma tabela que cresce 1 dia de eventos. `DELETE` não é publicado
  (`publish = 'insert'`), então a limpeza não gera evento.

## Consequências
- Toda nova escrita de pedido tem de passar pelas funções. Um `UPDATE` direto em
  `app.orders` não gera evento: o teste `test_invariante_um_evento_por_versao` pega isso.
- O evento é *at-least-once*: o Debezium pode reenviar depois de uma falha. O destino tem
  de deduplicar (ADR 0002).
- O slot retém WAL enquanto o conector estiver parado: precisa de monitoramento e de um teto
  (`max_slot_wal_keep_size`).
