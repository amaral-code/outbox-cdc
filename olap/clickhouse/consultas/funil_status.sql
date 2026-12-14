-- Funil: quantos pedidos chegaram a cada etapa (pelo log de eventos, não pelo estado atual:
-- um pedido enviado também passou por "pago").
select
    uniqExactIf(order_id, event_type = 'OrderCreated')   as criados,
    uniqExactIf(order_id, event_type = 'OrderPaid')      as pagos,
    uniqExactIf(order_id, event_type = 'OrderShipped')   as enviados,
    uniqExactIf(order_id, event_type = 'OrderCancelled') as cancelados,
    round(pagos / criados, 3)    as taxa_pagamento,
    round(enviados / pagos, 3)   as taxa_envio
from olap.orders_events final;
