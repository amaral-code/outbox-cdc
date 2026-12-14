-- migrate:up
create table if not exists app.outbox (
    event_id        uuid        primary key default gen_random_uuid(),
    aggregate_type  text        not null,
    aggregate_id    uuid        not null,
    event_type      text        not null,
    payload         jsonb       not null,
    created_at      timestamptz not null default now()
);
comment on table app.outbox is
    'Transactional outbox: o evento é gravado na mesma transação do estado. O Debezium lê do WAL; a tabela é só o veículo.';
comment on column app.outbox.aggregate_type is 'Vira o tópico (orders.events) no Outbox Event Router do Debezium.';
comment on column app.outbox.aggregate_id is 'Vira a chave da mensagem: eventos do mesmo pedido caem na mesma partição, em ordem.';
comment on column app.outbox.payload is 'Corpo do evento publicado (o tópico recebe isto, não o diff da tabela).';

create index if not exists outbox_created_at_idx on app.outbox (created_at);

-- Grava o evento a partir do estado do pedido JÁ alterado: o payload sempre reflete a linha commitada.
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
                'created_at',  p_order.created_at,
                'occurred_at', p_order.updated_at))
    returning event_id;
$$;
comment on function app.emitir_evento(app.orders, text) is 'Uso interno: só as funções de escrita chamam, dentro da transação delas.';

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
comment on function app.criar_pedido(uuid, jsonb, uuid) is
    'Cria pedido, itens e o evento OrderCreated numa transação só. Itens: [{"sku","quantity","price_cents"}].';

create or replace function app.mudar_status(p_order_id uuid, p_status text)
returns integer
language plpgsql
as $$
declare
    pedido app.orders;
begin
    -- a máquina de estados fica no WHERE: transição inválida não atualiza nada
    update app.orders
       set status = p_status, version = version + 1, updated_at = now()
     where order_id = p_order_id
       and (status, p_status) in (('created', 'paid'), ('paid', 'shipped'),
                                  ('created', 'cancelled'), ('paid', 'cancelled'))
    returning * into pedido;

    if not found then
        raise exception 'transição inválida para o pedido %: -> %', p_order_id, p_status
            using errcode = 'check_violation';
    end if;

    perform app.emitir_evento(pedido, case p_status when 'paid' then 'OrderPaid'
                                                    when 'shipped' then 'OrderShipped'
                                                    else 'OrderCancelled' end);
    return pedido.version;
end;
$$;
comment on function app.mudar_status(uuid, text) is
    'Transição de status com version + 1 e o evento correspondente, na mesma transação.';

-- migrate:down
drop function if exists app.mudar_status(uuid, text);
drop function if exists app.criar_pedido(uuid, jsonb, uuid);
drop function if exists app.emitir_evento(app.orders, text);
drop table if exists app.outbox;
