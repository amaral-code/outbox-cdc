-- migrate:up
-- Só a outbox é publicada, e só INSERT: a limpeza da outbox (DELETE) não vira evento.
do $$
begin
    if not exists (select 1 from pg_publication where pubname = 'outbox_pub') then
        create publication outbox_pub for table app.outbox with (publish = 'insert');
    end if;
end $$;

-- Heartbeat do Debezium: num banco sem escrita na outbox, o slot não avançaria e o WAL de
-- outras tabelas ficaria retido. O conector grava aqui a cada 10 s e confirma a posição.
create table if not exists app.cdc_heartbeat (
    id  integer primary key,
    ts  timestamptz not null
);
comment on table app.cdc_heartbeat is 'Escrita periódica do Debezium para o slot avançar mesmo sem eventos (heartbeat.action.query).';
alter publication outbox_pub add table app.cdc_heartbeat;

-- migrate:down
drop publication if exists outbox_pub;
drop table if exists app.cdc_heartbeat;
