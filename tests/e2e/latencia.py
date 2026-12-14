"""Latência ponta a ponta: commit no Postgres -> linha visível no ClickHouse.

    python tests/e2e/latencia.py [--taxa 200] [--duracao 60] [--p95-max 5]

Gera tráfego (~3 eventos por pedido: 200 pedidos/s ≈ 500 eventos/s) e mede, para cada evento
da janela, ingested_at (instante em que a MV do ClickHouse gravou) - occurred_at (now() da
transação no Postgres). occurred_at é o INÍCIO da transação, então a medida é conservadora:
inclui o tempo até o commit. Falha se o p95 passar do limite.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import clickhouse_connect

RAIZ = Path(__file__).resolve().parents[2]


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--taxa", type=float, default=200)
    p.add_argument("--duracao", type=float, default=60)
    p.add_argument("--p95-max", type=float, default=5.0)
    a = p.parse_args()

    inicio = datetime.now(UTC)
    subprocess.run([sys.executable, str(RAIZ / "traffic" / "gerar.py"), "--taxa", str(a.taxa),
                    "--duracao", str(a.duracao), "--atraso", "3"], check=True, stdout=subprocess.DEVNULL)
    time.sleep(5)  # deixa o último bloco chegar
    ch = clickhouse_connect.get_client(host=os.environ.get("CH_HOST", "localhost"), username="olap", password="olap")
    n, eps, p50, p95, p99, mx = ch.query(
        """
        select count(), count() / greatest(dateDiff('second', min(occurred_at), max(occurred_at)), 1),
               quantile(0.5)(l), quantile(0.95)(l), quantile(0.99)(l), max(l)
        from (select occurred_at, dateDiff('millisecond', occurred_at, ingested_at) / 1000 as l
              from olap.orders_events where occurred_at >= {inicio:DateTime64(6, 'UTC')})
        """,
        parameters={"inicio": inicio},
    ).result_rows[0]
    print(f"{n:,} eventos a {eps:,.0f} eventos/s | latência p50 {p50:.2f} s  p95 {p95:.2f} s  "
          f"p99 {p99:.2f} s  máx {mx:.2f} s (limite p95: {a.p95_max} s)")
    return 0 if n > 0 and p95 < a.p95_max else 1


if __name__ == "__main__":
    sys.exit(main())
