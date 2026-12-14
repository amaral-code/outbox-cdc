create table if not exists olap.reconciliation_runs
(
    run_id          UUID,
    executado_em    DateTime64(3, 'UTC'),
    janela          DateTime('UTC'),
    situacao        LowCardinality(String),  -- ok | pendente | divergente
    pg_pedidos      UInt64,
    ch_pedidos      UInt64,
    pg_total_cents  Int64,
    ch_total_cents  Int64,
    pg_pagos        UInt64,
    ch_pagos        UInt64
)
engine = MergeTree
partition by toYYYYMM(executado_em)
order by (executado_em, janela)
ttl toDateTime(executado_em) + interval 90 day
