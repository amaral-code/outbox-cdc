-- Lado OLAP: a mesma conta sobre o estado atual deduplicado (FINAL).
select toStartOfInterval(created_at, toIntervalSecond({janela_s:UInt32}), 'UTC') as janela,
       count()                                  as pedidos,
       sum(total_cents)                         as total_cents,
       countIf(status in ('paid', 'shipped'))   as pagos
from olap.orders_raw final
where created_at >= {de:DateTime64(6, 'UTC')} and created_at < {ate:DateTime64(6, 'UTC')}
group by janela
order by janela
