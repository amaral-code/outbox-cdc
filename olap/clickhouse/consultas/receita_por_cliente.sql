-- Receita reconhecida por cliente: pedidos pagos ou enviados no estado atual (FINAL).
select
    customer_id,
    count()                       as pedidos,
    sum(total_cents) / 100        as receita,
    round(avg(total_cents) / 100, 2) as ticket_medio
from olap.orders_raw final
where status in ('paid', 'shipped')
group by customer_id
order by receita desc
limit 20;
