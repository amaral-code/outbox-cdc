-- Evolução de schema no OLAP. Antes desta migração o campo "coupon" já chega no tópico e é
-- ignorado (input_format_skip_unknown_fields = 1): nada para. Aqui ele passa a ser guardado.
--
-- Tabela Kafka não aceita ALTER de colunas: as MVs são removidas, a tabela Kafka é recriada
-- com a coluna nova e as MVs voltam. O consumer group é o mesmo, então o consumo continua do
-- último offset confirmado: o que chegar durante a troca fica no tópico e é lido em seguida.
alter table olap.orders_events add column if not exists coupon Nullable(String) after version;
alter table olap.orders_raw    add column if not exists coupon Nullable(String) after version;

drop view if exists olap.orders_events_mv;
drop view if exists olap.orders_raw_mv;
drop view if exists olap.orders_by_minute_mv;
drop view if exists olap.kafka_errors_mv;
drop table if exists olap.kafka_orders;

create table olap.kafka_orders
(
    event_type   LowCardinality(String),
    order_id     UUID,
    customer_id  UUID,
    status       LowCardinality(String),
    total_cents  Int64,
    version      UInt32,
    coupon       Nullable(String),
    created_at   DateTime64(6, 'UTC'),
    occurred_at  DateTime64(6, 'UTC')
)
engine = Kafka
settings kafka_broker_list = 'redpanda:29092',
         kafka_topic_list = 'orders.events',
         kafka_group_name = 'clickhouse-olap',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_handle_error_mode = 'stream',
         kafka_flush_interval_ms = 500,
         kafka_max_block_size = 65536,
         date_time_input_format = 'best_effort';

create materialized view olap.kafka_errors_mv to olap.kafka_errors as
select _topic as topic, _partition as partition, _offset as offset, _raw_message as raw, _error as error
from olap.kafka_orders where length(_error) > 0;

create materialized view olap.orders_events_mv to olap.orders_events as
select event_type, order_id, customer_id, status, total_cents, version, coupon, created_at, occurred_at,
       now64(6) as ingested_at, _partition as kafka_partition, _offset as kafka_offset
from olap.kafka_orders where length(_error) = 0;

create materialized view olap.orders_raw_mv to olap.orders_raw as
select order_id, customer_id, status, total_cents, version, coupon, created_at, occurred_at
from olap.kafka_orders where length(_error) = 0;

create materialized view olap.orders_by_minute_mv to olap.orders_by_minute as
select toStartOfMinute(created_at) as minute, uniqState(order_id) as orders, sumState(total_cents) as revenue
from olap.kafka_orders where length(_error) = 0 and event_type = 'OrderCreated'
group by minute;
