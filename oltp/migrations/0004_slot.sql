-- migrate:up
-- O slot nasce com o schema, não quando o Debezium sobe: tudo o que for gravado na outbox a
-- partir daqui fica retido no WAL até ser consumido, mesmo que o conector suba horas depois.
-- (Fica numa migração própria porque criar slot não pode acontecer numa transação que já escreveu.)
select pg_create_logical_replication_slot('outbox_slot', 'pgoutput')
where not exists (select 1 from pg_replication_slots where slot_name = 'outbox_slot');

-- migrate:down
select pg_drop_replication_slot('outbox_slot')
where exists (select 1 from pg_replication_slots where slot_name = 'outbox_slot');
