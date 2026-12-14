-- Consumidor Kafka do ClickHouse. A tabela Kafka não guarda nada: cada SELECT consome.
-- Quem lê dela são as materialized views (MVs) dos próximos arquivos, em blocos.
create database if not exists olap;

create table if not exists olap.kafka_orders
(
    event_type   LowCardinality(String),
    order_id     UUID,
    customer_id  UUID,
    status       LowCardinality(String),
    total_cents  Int64,
    version      UInt32,
    created_at   DateTime64(6, 'UTC'),
    occurred_at  DateTime64(6, 'UTC')
)
engine = Kafka
settings kafka_broker_list = 'redpanda:29092',
         kafka_topic_list = 'orders.events',
         kafka_group_name = 'clickhouse-olap',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream',      -- mensagem ruim vai para _error, não trava o consumo
         kafka_flush_interval_ms = 500,           -- padrão é 7,5 s: dominava a latência ponta a ponta
         kafka_max_block_size = 65536,
         date_time_input_format = 'best_effort';  -- aceita o ISO-8601 com fuso que o Postgres gera

-- Mensagens que não parsearam: ficam guardadas com offset para investigar, em vez de sumir.
create table if not exists olap.kafka_errors
(
    recebido_em  DateTime64(3, 'UTC') default now64(3),
    topic        String,
    partition    UInt32,
    offset       UInt64,
    raw          String,
    error        String
)
engine = MergeTree
order by (recebido_em);

create materialized view if not exists olap.kafka_errors_mv to olap.kafka_errors as
select _topic as topic, _partition as partition, _offset as offset, _raw_message as raw, _error as error
from olap.kafka_orders
where length(_error) > 0;
