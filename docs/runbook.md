# Runbook do pipeline outbox → Debezium → Redpanda → ClickHouse

Cada procedimento abaixo foi executado no ambiente local, e a maioria tem um script. O
critério de "resolvido" é sempre o mesmo: `make reconciliar` com **divergentes=0**.

## Sinais

| Sinal | Onde olhar | Normal |
|---|---|---|
| WAL retido pelo slot | `make wal` | menos de 100 MB; alerta acima de 1 GB (ADR 0004) |
| Estado do conector | `curl -s localhost:8083/connectors/outbox/status` | connector e task `RUNNING` |
| Lag do consumidor OLAP | `docker compose exec redpanda rpk group describe clickhouse-olap` | `TOTAL-LAG` perto de 0 |
| Mensagens ruins | `select count() from olap.kafka_errors` | 0 |
| OLTP x OLAP | `make reconciliar` (grava em `olap.reconciliation_runs`) | `divergentes=0` |

## 1. Conector fora ou task em FAILED
**Sintoma:** WAL retido crescendo e status `FAILED`, ou o worker fora do ar.
1. `docker compose up -d --wait connect`. O worker volta e lê o offset salvo.
2. Se a task estiver em `FAILED`:
   `curl -X POST "localhost:8083/connectors/outbox/restart?includeTasks=true&onlyFailed=true"`.
   O Debezium retoma do último LSN confirmado no slot.
3. Espere o WAL retido cair (`make wal`) e rode `make reconciliar ESPERAR=300`.

O que esperar: ele reenvia o que já tinha publicado mas não tinha gravado como offset, até
5 s de eventos. O `FINAL` absorve. Treino: `make caos SERVICO=connect`.

## 2. Broker fora
**Sintoma:** o conector e o ClickHouse logam desconexões, e o WAL retido cresce.
1. Suba o broker (`docker compose up -d --wait redpanda`).
2. O worker do Connect reatribui a task em até 10 s (`scheduled.rebalance.max.delay.ms`). Se
   a task cair em `FAILED` por timeout do produtor, siga o passo 2 do item 1.
3. `make reconciliar ESPERAR=300`.

Confira também `rpk` e os logs do broker: `offset_out_of_range` depois de uma queda quer dizer
mensagem confirmada e perdida. Isso não pode acontecer com `write.caching=false` (ADR 0004).
Se acontecer, siga o item 3 a partir do instante da queda. Treino: `make caos SERVICO=redpanda`.

## 3. Slot invalidado (`wal_status = lost`) ou buraco no tópico
**Sintoma:** `make wal` em CRÍTICO, ou a reconciliação aponta janelas com o OLTP maior que o
OLAP e elas não fecham.
1. Pare o conector: `docker compose stop connect`.
2. Recrie o slot:
   ```sql
   select pg_drop_replication_slot('outbox_slot');
   select pg_create_logical_replication_slot('outbox_slot', 'pgoutput');
   ```
3. Suba o conector (`docker compose up -d --wait connect`). Ele passa a ler do slot novo.
4. Ache o início do buraco: a primeira janela divergente em `olap.reconciliation_runs`, ou o
   instante do alerta. Reemita a partir dele, com folga:
   ```sql
   select app.reemitir_eventos('2026-12-14 06:20:00+00');   -- retorna quantos reemitiu
   ```
   As cópias levam `reemitido_de` apontando para o evento original. O destino as absorve
   pela `version`.
5. `make reconciliar ESPERAR=120`.

Treino automatizado na CI: `./chaos/perder_slot.sh`. Com 60 s de tráfego perdido
(17.418 eventos), a reconciliação acusou 4.610 x 0 pedidos e fechou depois da reemissão.

## 4. Reprocessar o OLAP a partir de um instante
Use quando uma MV teve bug e foi corrigida, ou quando o ClickHouse perdeu partes.
```bash
./ops/reprocessar.sh '2026-12-14 06:00:00'   # UTC
make reconciliar
```
O script desanexa as MVs e a tabela Kafka (o consumidor só sai do grupo assim), faz
`rpk group seek` para o instante e reanexa tudo. A releitura é idempotente nas tabelas
`ReplacingMergeTree`. O `orders_by_minute` soma a receita de novo naquele intervalo: ele é
aproximado por definição (ADR 0002).

## 5. Mudança de schema no evento
Siga a ADR 0003: primeiro o destino aceita a coluna nova, depois o produtor passa a emitir.
O teste `tests/e2e/evolucao_schema.sh` aplica essa ordem com tráfego rodando.
