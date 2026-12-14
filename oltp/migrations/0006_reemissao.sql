-- migrate:up
-- Reemissão a partir do outbox. Usada no runbook quando o slot é invalidado (ADR 0004) ou o
-- tópico perde dados: a outbox guarda todo evento já emitido, então dá para publicar de novo
-- um intervalo sem tocar no estado. O destino absorve as cópias pelo (order_id, version).
alter table app.outbox add column if not exists reemitido_de uuid;
comment on column app.outbox.reemitido_de is 'event_id original quando a linha é uma reemissão; nulo no evento original.';

create or replace function app.reemitir_eventos(p_desde timestamptz, p_ate timestamptz default now())
returns bigint
language sql
as $$
    with copias as (
        insert into app.outbox (aggregate_type, aggregate_id, event_type, payload, reemitido_de)
        select aggregate_type, aggregate_id, event_type, payload, event_id
        from app.outbox
        where created_at >= p_desde and created_at < p_ate
          and reemitido_de is null          -- reemitir de novo não multiplica cópias de cópias
        order by created_at, event_id
        returning 1
    )
    select count(*) from copias;
$$;
comment on function app.reemitir_eventos(timestamptz, timestamptz) is
    'Publica de novo os eventos originais de [p_desde, p_ate). Idempotente no destino; retorna quantos foram reemitidos.';

-- migrate:down
drop function if exists app.reemitir_eventos(timestamptz, timestamptz);
alter table app.outbox drop column if exists reemitido_de;
