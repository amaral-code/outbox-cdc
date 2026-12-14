-- Lado OLTP: por janela de criação, quantos pedidos, quanto em centavos e quantos com
-- receita reconhecida. %(de)s, %(ate)s e %(janela)s vêm do reconciliador.
select date_bin(%(janela)s::interval, created_at, timestamptz '2000-01-01') as janela,
       count(*)                                           as pedidos,
       sum(total_cents)                                   as total_cents,
       count(*) filter (where status in ('paid', 'shipped')) as pagos
from app.orders
where created_at >= %(de)s and created_at < %(ate)s
group by 1
order by 1;
