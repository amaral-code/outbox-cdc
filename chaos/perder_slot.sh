#!/usr/bin/env bash
# Exercício do runbook "slot invalidado": com o conector fora, o tráfego continua; o slot é
# recriado (o que o teto de WAL faria sozinho, ADR 0004) e os eventos do intervalo nunca
# chegam ao Kafka. A reconciliação precisa acusar o buraco, e a reemissão pelo outbox precisa
# fechá-lo sem duplicar nada na leitura.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${OLTP_DSN:?defina OLTP_DSN}"
sql() { psql "$OLTP_DSN" -XAtqc "$1"; }

docker compose kill connect > /dev/null 2>&1
inicio=$(sql "select now()")
echo "$(date -u +%T) conector fora; tráfego por 60 s"
python traffic/gerar.py --taxa 100 --duracao 60 --atraso 3 | tail -n 1

echo "== slot invalidado: drop + create (os eventos acima ficam só no outbox)"
sql "select pg_drop_replication_slot('outbox_slot')"
sql "select pg_create_logical_replication_slot('outbox_slot', 'pgoutput')" > /dev/null
docker compose start connect > /dev/null 2>&1
docker compose up -d --wait connect > /dev/null 2>&1
echo "$(date -u +%T) conector de volta"

echo "== reconciliação antes da reemissão (tem de acusar divergência)"
if python reconciler/reconciliar.py --desde 1h --atraso 30 --esperar 30; then
    echo "FALHA: a reconciliação não viu o buraco"; exit 1
fi

echo "== runbook passo 3: reemitir desde o início da janela perdida"
echo "reemitidos: $(sql "select app.reemitir_eventos('$inicio')")"
python reconciler/reconciliar.py --desde 1h --atraso 30 --esperar 120
