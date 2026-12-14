-- migrate:up
-- Evolução de schema com o pipeline no ar (ADR 0003): a coluna nasce nullable (ALTER instantâneo,
-- sem reescrever a tabela) e o evento passa a levar "coupon". Consumidor antigo ignora o campo
-- novo; o ClickHouse só passa a guardá-lo depois da migração dele (olap/clickhouse/05_cupom.sql).
alter table app.orders add column if not exists coupon text;
comment on column app.orders.coupon is 'Cupom usado na compra (opcional). Adicionado com o pipeline rodando.';

create or replace function app.emitir_evento(p_order app.orders, p_event_type text)
returns uuid
language sql
as $$
    insert into app.outbox (aggregate_type, aggregate_id, event_type, payload)
    values ('order', p_order.order_id, p_event_type,
            jsonb_build_object(
                'event_type',  p_event_type,
                'order_id',    p_order.order_id,
                'customer_id', p_order.customer_id,
                'status',      p_order.status,
                'total_cents', p_order.total_cents,
                'version',     p_order.version,
                'coupon',      p_order.coupon,
                'created_at',  p_order.created_at,
                'occurred_at', p_order.updated_at))
    returning event_id;
$$;

-- assinatura nova: sem o DROP, o CREATE OR REPLACE criaria uma sobrecarga ao lado da antiga
drop function if exists app.criar_pedido(uuid, jsonb, uuid);
create or replace function app.criar_pedido(
    p_customer_id uuid, p_itens jsonb, p_order_id uuid default gen_random_uuid(), p_coupon text default null
)
returns uuid
language plpgsql
as $$
declare
    pedido app.orders;
begin
    if jsonb_typeof(p_itens) <> 'array' or jsonb_array_length(p_itens) = 0 then
        raise exception 'pedido sem itens' using errcode = 'check_violation';
    end if;

    insert into app.orders (order_id, customer_id, status, total_cents, coupon)
    select p_order_id, p_customer_id, 'created', sum((i ->> 'quantity')::int * (i ->> 'price_cents')::bigint), p_coupon
    from jsonb_array_elements(p_itens) as i
    returning * into pedido;

    insert into app.order_items (order_id, item_seq, sku, quantity, price_cents)
    select p_order_id, ordinality::int, i ->> 'sku', (i ->> 'quantity')::int, (i ->> 'price_cents')::bigint
    from jsonb_array_elements(p_itens) with ordinality as t (i, ordinality);

    perform app.emitir_evento(pedido, 'OrderCreated');
    return p_order_id;
end;
$$;
comment on function app.criar_pedido(uuid, jsonb, uuid, text) is
    'Cria pedido, itens e o evento OrderCreated numa transação só. Itens: [{"sku","quantity","price_cents"}].';

-- migrate:down
drop function if exists app.criar_pedido(uuid, jsonb, uuid, text);
create or replace function app.criar_pedido(p_customer_id uuid, p_itens jsonb, p_order_id uuid default gen_random_uuid())
returns uuid
language plpgsql
as $$
declare
    pedido app.orders;
begin
    if jsonb_typeof(p_itens) <> 'array' or jsonb_array_length(p_itens) = 0 then
        raise exception 'pedido sem itens' using errcode = 'check_violation';
    end if;
    insert into app.orders (order_id, customer_id, status, total_cents)
    select p_order_id, p_customer_id, 'created', sum((i ->> 'quantity')::int * (i ->> 'price_cents')::bigint)
    from jsonb_array_elements(p_itens) as i
    returning * into pedido;
    insert into app.order_items (order_id, item_seq, sku, quantity, price_cents)
    select p_order_id, ordinality::int, i ->> 'sku', (i ->> 'quantity')::int, (i ->> 'price_cents')::bigint
    from jsonb_array_elements(p_itens) with ordinality as t (i, ordinality);
    perform app.emitir_evento(pedido, 'OrderCreated');
    return p_order_id;
end;
$$;
create or replace function app.emitir_evento(p_order app.orders, p_event_type text)
returns uuid
language sql
as $$
    insert into app.outbox (aggregate_type, aggregate_id, event_type, payload)
    values ('order', p_order.order_id, p_event_type,
            jsonb_build_object('event_type', p_event_type, 'order_id', p_order.order_id,
                               'customer_id', p_order.customer_id, 'status', p_order.status,
                               'total_cents', p_order.total_cents, 'version', p_order.version,
                               'created_at', p_order.created_at, 'occurred_at', p_order.updated_at))
    returning event_id;
$$;
alter table app.orders drop column if exists coupon;
