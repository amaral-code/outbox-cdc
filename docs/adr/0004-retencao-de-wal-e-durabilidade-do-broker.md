# 0004: teto de WAL no slot, alerta em 1 GB e broker que só confirma depois do fsync

- Status: aceito
- Data: 2026-12-14

## Contexto
O slot lógico `outbox_slot` impede o Postgres de reciclar WAL que o Debezium ainda não
confirmou. Com o conector fora, o WAL cresce sem limite e, no fim, enche o disco do banco
de produção, por causa de um consumidor analítico.

Medido com `chaos/derrubar.sh connect 120` (100 pedidos/s, ~290 eventos/s): o slot retém
cerca de **0,4 MB/s** (5 MB → 54 MB em 2 min fora).

O cenário `chaos/derrubar.sh redpanda 120` mostrou um segundo buraco. O Redpanda em
`--mode=dev-container` liga o cache de escrita: ele confirma a mensagem antes do fsync.
Com SIGKILL no broker:
- cada partição perdeu cerca de 20 mensagens já confirmadas;
- o Debezium já tinha avançado o slot, então o Postgres não as reenviaria;
- o consumidor do ClickHouse pediu um offset maior que o fim do log, recebeu
  `offset_out_of_range` e, com `auto.offset.reset=earliest`, releu o tópico inteiro
  (293 mil duplicatas).

O dado não se perdeu no OLAP só porque o ClickHouse tinha lido as mensagens antes da queda.
Qualquer consumidor novo as perderia.

## Decisão
1. `max_slot_wal_keep_size = 4GB`. É um teto: passou dele, o Postgres invalida o slot
   (`wal_status = lost`) em vez de encher o disco. No ritmo medido, isso dá cerca de 2h45 de
   conector fora.
2. Alerta quando o slot passa de **1 GB** (`ops/vigiar_wal.sh`, código de saída 1). Isso dá
   cerca de 40 min de aviso, com 2 horas de folga até o teto. O mesmo script dá CRÍTICO se o
   slot já foi invalidado.
3. Tópico com `write.caching=false`: o ack do produtor só sai depois do fsync. Em produção, o
   equivalente é replicação 3, `acks=all` e `min.insync.replicas=2`. Aqui é um broker só, e o
   que se testa é a durabilidade dele.
4. Kafka Connect com `scheduled.rebalance.max.delay.ms=10000`. O padrão de 5 min deixava o
   pipeline parado depois de o broker voltar: o worker único esperava um "colega" que nunca
   viria.
5. `offset.flush.interval.ms=5000`. Depois de um SIGKILL no conector, a rajada de reenvio caiu
   de 50.216 para 1.207 eventos. O ReplacingMergeTree já absorve duplicatas (ADR 0002), mas
   cada uma custa merge e distorce o agregado aproximado.

## Consequências
- Slot invalidado não é perda definitiva: o `app.outbox` guarda os eventos. O runbook recria
  o slot e reemite os eventos desde o último instante confirmado no ClickHouse; o destino
  absorve os repetidos pela `version`. Por isso a limpeza do outbox precisa reter mais tempo
  que o teto do slot cobre (aqui, nenhuma limpeza).
- O fsync antes do ack custa latência: a p95 ponta a ponta (`make latencia`, ~530 eventos/s)
  foi de 1,17 s para 1,55 s. Continua bem dentro do limite de 5 s, e é o preço de não perder
  mensagem confirmada.
- O alerta é por bytes, não por tempo: com tráfego maior, 1 GB chega mais rápido. Sob carga
  alta, quem opera deve baixar o limite (`LIMITE_MB`).
