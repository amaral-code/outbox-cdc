-- Painel rápido: lê o agregado pré-calculado (uniqMerge/sumMerge), sem tocar no log.
select minute, uniqMerge(orders) as pedidos, sumMerge(revenue) / 100 as receita
from olap.orders_by_minute
group by minute
order by minute desc
limit 60;
