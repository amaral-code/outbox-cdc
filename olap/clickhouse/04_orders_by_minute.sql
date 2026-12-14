-- Pedidos e receita por minuto de criação, pré-agregados para o painel.
-- uniq() é imune a duplicata; sum() não: se o Debezium reenviar um OrderCreated depois de uma
-- falha, a receita do minuto conta duas vezes até a reconciliação apontar. Os números exatos
-- vêm de orders_raw FINAL (ADR 0002).
create table if not exists olap.orders_by_minute
(
    minute   DateTime('UTC'),
    orders   AggregateFunction(uniq, UUID),
    revenue  AggregateFunction(sum, Int64)
)
engine = AggregatingMergeTree
order by minute;

create materialized view if not exists olap.orders_by_minute_mv to olap.orders_by_minute as
select toStartOfMinute(created_at) as minute, uniqState(order_id) as orders, sumState(total_cents) as revenue
from olap.kafka_orders
where length(_error) = 0 and event_type = 'OrderCreated'
group by minute;
