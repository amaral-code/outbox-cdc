-- Estado atual por pedido: ReplacingMergeTree(version) guarda a maior versão de cada order_id.
-- Evento atrasado com versão menor nunca "volta" o status; duplicata some no merge.
-- Leitura correta sempre com FINAL (ou argMax por versão).
create table if not exists olap.orders_raw
(
    order_id     UUID,
    customer_id  UUID,
    status       LowCardinality(String),
    total_cents  Int64,
    version      UInt32,
    created_at   DateTime64(6, 'UTC'),
    occurred_at  DateTime64(6, 'UTC')
)
engine = ReplacingMergeTree(version)
order by order_id;

create materialized view if not exists olap.orders_raw_mv to olap.orders_raw as
select order_id, customer_id, status, total_cents, version, created_at, occurred_at
from olap.kafka_orders
where length(_error) = 0;
