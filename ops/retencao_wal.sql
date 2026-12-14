-- Quanto WAL cada slot lógico está segurando e quanto falta para o teto (ADR 0004).
-- Slot parado = consumidor fora. O Postgres não recicla WAL que um slot ainda precisa.
--   retido_bytes       distância entre o WAL atual e o que o consumidor confirmou
--   folga_bytes        quanto ainda cabe antes de max_slot_wal_keep_size invalidar o slot
--   wal_status         reserved | extended | unreserved (perto do teto) | lost (slot morto)
select slot_name,
       active,
       wal_status,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)                as retido_bytes,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) as retido,
       safe_wal_size                                                             as folga_bytes,
       pg_size_pretty(safe_wal_size)                                             as folga
from pg_replication_slots
where slot_type = 'logical'
order by retido_bytes desc nulls first;
