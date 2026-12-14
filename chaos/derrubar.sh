#!/usr/bin/env bash
# Teste de caos: derruba um serviço do pipeline com tráfego rodando e prova que, depois que
# ele volta, nada se perdeu e nenhuma duplicata aparece na leitura (FINAL).
#   ./chaos/derrubar.sh connect 120     # Debezium fora por 2 min
#   ./chaos/derrubar.sh redpanda 120    # broker fora por 2 min
set -euo pipefail
cd "$(dirname "$0")/.."
servico=${1:?uso: derrubar.sh connect|redpanda|clickhouse [segundos]}
fora=${2:-120}
tmp=$(mktemp -d)
ch() { docker compose exec -T clickhouse clickhouse-client -u olap --password olap --query "$1"; }
inicio=$(date -u +'%Y-%m-%d %H:%M:%S')

echo "== tráfego por $((fora + 40)) s; $servico cai em 15 s e fica $fora s fora"
python traffic/gerar.py --taxa 100 --duracao $((fora + 40)) --atraso 3 > "$tmp/trafego.log" &
trafego=$!
sleep 15
docker compose kill "$servico" > /dev/null 2>&1   # SIGKILL: sem desligamento gracioso
echo "$(date -u +%T) $servico morto (SIGKILL)"
psql "$OLTP_DSN" -XAtc "select pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) from pg_replication_slots where slot_name = 'outbox_slot'"
sleep "$fora"
psql "$OLTP_DSN" -XAtc "select 'WAL retido antes de religar: ' || pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) from pg_replication_slots where slot_name = 'outbox_slot'"
docker compose start "$servico" > /dev/null 2>&1
docker compose up -d --wait > /dev/null 2>&1
echo "$(date -u +%T) $servico de volta"
# um broker que some por mais que o timeout do produtor derruba a task do conector: o
# runbook manda reiniciar a task, e o Debezium retoma do último LSN confirmado no slot
if curl -fs localhost:8083/connectors/outbox/status | grep -q '"state":"FAILED"'; then
    echo "task do conector em FAILED: reiniciando (runbook, passo 2)"
    curl -fsS -X POST "localhost:8083/connectors/outbox/restart?includeTasks=true&onlyFailed=true" > /dev/null
fi
wait "$trafego"
tail -n 1 "$tmp/trafego.log"

echo "== reconciliação (até 5 min para o atraso acumulado escoar)"
python reconciler/reconciliar.py --desde 1h --atraso 30 --esperar 300

# count() desde o início não serve: o merge do ReplacingMergeTree descarta as cópias e a que
# sobra fica com o ingested_at mais novo. O part_log registra cada linha inserida.
ch "system flush logs"
inseridas=$(ch "select sum(rows) from system.part_log where table = 'orders_events' and event_type = 'NewPart' and event_time >= '$inicio'")
novos=$(psql "$OLTP_DSN" -XAtc "select count(*) from app.outbox where created_at >= '$inicio+00'")
echo "linhas inseridas no OLAP: $inseridas | eventos novos no outbox: $novos | duplicatas absorvidas pelo FINAL: $((inseridas - novos))"
docker compose logs --since "${inicio/ /T}Z" redpanda 2>&1 | grep -c offset_out_of_range | sed 's/^/fetches fora do intervalo no broker (mensagem confirmada e perdida): /'
