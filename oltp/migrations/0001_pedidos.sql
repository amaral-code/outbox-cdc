-- migrate:up
create schema if not exists app;
comment on schema app is 'Domínio de pedidos (OLTP).';

create table if not exists app.orders (
    order_id     uuid primary key,
    customer_id  uuid        not null,
    status       text        not null check (status in ('created', 'paid', 'shipped', 'cancelled')),
    total_cents  bigint      not null check (total_cents >= 0),
    version      integer     not null default 1 check (version >= 1),
    created_at   timestamptz not null default now(),
    updated_at   timestamptz not null default now()
);
comment on table app.orders is 'Estado atual de cada pedido. Toda mudança gera um evento na app.outbox na mesma transação.';
comment on column app.orders.version is 'Monótona por pedido: +1 a cada transição. Vira a versão do ReplacingMergeTree no ClickHouse.';
comment on column app.orders.total_cents is 'Total em centavos (inteiro): sem arredondamento de ponto flutuante entre os dois bancos.';

create table if not exists app.order_items (
    order_id     uuid    not null references app.orders (order_id),
    item_seq     integer not null check (item_seq >= 1),
    sku          text    not null,
    quantity     integer not null check (quantity > 0),
    price_cents  bigint  not null check (price_cents >= 0),
    primary key (order_id, item_seq)
);
comment on table app.order_items is 'Itens do pedido. O total do pedido é a soma de quantity * price_cents.';

create index if not exists orders_created_at_idx on app.orders (created_at);

-- migrate:down
drop table if exists app.order_items;
drop table if exists app.orders;
drop schema if exists app;
