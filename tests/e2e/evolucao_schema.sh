#!/usr/bin/env bash
# Evolução de schema sem parar o pipeline: tráfego contínuo enquanto (1) o Postgres ganha a
# coluna coupon e (2) o ClickHouse recria o consumidor com ela. No fim: reconciliação sem
# divergência e cupons visíveis no OLAP. Pré-requisito: stack no ar, migrações 0001-0004.
set -euo pipefail
cd "$(dirname "$0")/../.."
tmp=$(mktemp -d)
ch() { docker compose exec -T clickhouse clickhouse-client -u olap --password olap --multiquery "$@"; }

echo "== tráfego sem cupom; migração 0005 do Postgres no meio"
python traffic/gerar.py --taxa 150 --duracao 20 --atraso 2 > "$tmp"/trafego1.log &
sleep 8
python oltp/migrar.py
wait

echo "== tráfego COM cupom; migração 05 do ClickHouse no meio (consumidor recriado)"
python traffic/gerar.py --taxa 150 --duracao 20 --atraso 2 --cupom 0.3 --seed 7 > "$tmp"/trafego2.log &
sleep 8
ch < olap/clickhouse/05_cupom.sql
wait
tail -n 1 "$tmp"/trafego1.log "$tmp"/trafego2.log

echo "== reconciliação"
python reconciler/reconciliar.py --desde 1h --atraso 10 --esperar 90

com_cupom_pg=$(psql "$OLTP_DSN" -XAtc "select count(*) from app.orders where coupon is not null")
com_cupom_ch=$(ch --query "select count() from olap.orders_raw final where coupon is not null")
echo "pedidos com cupom: postgres=$com_cupom_pg clickhouse=$com_cupom_ch"
# o que chegou antes da migração do ClickHouse foi gravado sem o campo: a diferença tem de ser
# só desses pedidos (criados antes da troca do consumidor), nunca o contrário
test "$com_cupom_ch" -gt 0
test "$com_cupom_ch" -le "$com_cupom_pg"
