-- Tempo entre criado e pago, por hora de criação: p50, p95 e máximo.
select
    toStartOfHour(criado) as hora,
    count()               as pedidos_pagos,
    quantile(0.5)(segundos)  as p50_s,
    quantile(0.95)(segundos) as p95_s,
    max(segundos)            as max_s
from (
    select order_id,
           minIf(occurred_at, event_type = 'OrderCreated') as criado,
           minIf(occurred_at, event_type = 'OrderPaid')    as pago,
           dateDiff('millisecond', criado, pago) / 1000    as segundos
    from olap.orders_events final
    group by order_id
    having countIf(event_type = 'OrderPaid') > 0
)
group by hora
order by hora;
