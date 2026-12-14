#!/usr/bin/env bash
# Alerta de retenção de WAL: sai com 1 se algum slot lógico segura mais que LIMITE (padrão 1 GB)
# ou se o slot foi invalidado (wal_status = lost). Feito para rodar em cron ou como check do
# monitoramento: a saída é uma linha por slot, e o código de saída é o alerta.
#   ./ops/vigiar_wal.sh            # limite de 1 GB
#   LIMITE_MB=200 ./ops/vigiar_wal.sh
set -euo pipefail
cd "$(dirname "$0")/.."
limite=$(( ${LIMITE_MB:-1024} * 1024 * 1024 ))
alerta=0
while IFS='|' read -r slot ativo status retido_bytes retido _folga_bytes folga; do
    estado=ok
    if [[ $status == lost ]]; then
        estado="CRÍTICO: slot invalidado, eventos perdidos (runbook: recriar o slot)"; alerta=1
    elif (( ${retido_bytes:-0} > limite )); then
        estado="ALERTA: acima de $((limite / 1024 / 1024)) MB"; alerta=1
    fi
    echo "$slot ativo=$ativo wal_status=$status retido=$retido folga=${folga:-sem teto} -> $estado"
done < <(psql "${OLTP_DSN:?defina OLTP_DSN}" -XAt -F '|' -f ops/retencao_wal.sql)
exit $alerta
