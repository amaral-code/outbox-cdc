#!/usr/bin/env bash
# Relê o tópico a partir de um instante e reconstrói o OLAP daquele ponto em diante.
# Seguro porque o destino deduplica por (order_id, version) (ADR 0002).
#   ./ops/reprocessar.sh '2026-12-14 06:00:00'     # UTC
# O consumidor só sai do grupo com a tabela Kafka desanexada: desanexar apenas as MVs para o
# consumo, mas o membro continua no grupo e o broker recusa o seek.
set -euo pipefail
cd "$(dirname "$0")/.."
desde=${1:?uso: reprocessar.sh 'AAAA-MM-DD HH:MM:SS' (UTC)}
ms=$(( $(date -u -d "$desde" +%s) * 1000 ))
ch() { docker compose exec -T clickhouse clickhouse-client -u olap --password olap --query "$1"; }
rpk() { docker compose exec -T redpanda rpk "$@"; }
mvs="kafka_errors_mv orders_by_minute_mv orders_events_mv orders_raw_mv"

for t in $mvs kafka_orders; do ch "detach table if exists olap.$t"; done
for _ in $(seq 60); do rpk group describe clickhouse-olap | grep -q 'STATE.*Empty' && break; sleep 1; done
rpk group seek clickhouse-olap --to "$ms"
ch "attach table olap.kafka_orders"
for t in $mvs; do ch "attach table olap.$t"; done
echo "consumo retomado a partir de $desde UTC; rode 'make reconciliar' para conferir"
