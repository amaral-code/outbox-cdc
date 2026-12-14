-- Log de eventos: uma linha por (pedido, versão). Entrega at-least-once: o mesmo evento pode
-- chegar duas vezes; o ReplacingMergeTree descarta a cópia no merge e FINAL na leitura (ADR 0002).
create table if not exists olap.orders_events
(
    event_type   LowCardinality(String),
    order_id     UUID,
    customer_id  UUID,
    status       LowCardinality(String),
    total_cents  Int64,
    version      UInt32,
    created_at   DateTime64(6, 'UTC'),
    occurred_at  DateTime64(6, 'UTC'),
    ingested_at  DateTime64(6, 'UTC') default now64(6),
    kafka_partition UInt32,
    kafka_offset    UInt64
)
engine = ReplacingMergeTree
partition by toYYYYMM(created_at)
order by (order_id, version);

create materialized view if not exists olap.orders_events_mv to olap.orders_events as
select event_type, order_id, customer_id, status, total_cents, version, created_at, occurred_at,
       now64(6) as ingested_at, _partition as kafka_partition, _offset as kafka_offset
from olap.kafka_orders
where length(_error) = 0;
