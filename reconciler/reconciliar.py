"""Reconciliação OLTP x OLAP por janela de tempo.

    python reconciler/reconciliar.py [--desde 2h] [--janela 60] [--atraso 30] [--esperar 120]

Roda a mesma conta (pedidos, soma em centavos, pedidos com receita) nos dois bancos, por
janela de criação do pedido, e grava cada janela em olap.reconciliation_runs:

  ok          os dois lados batem
  pendente    não bate, mas a janela é mais recente que --atraso: o pipeline ainda pode entregar
  divergente  não bate e já passou do atraso aceitável

Com --esperar N, repete até não haver divergência ou até N segundos. Sai com 1 se terminar
com alguma janela divergente (e com 0 se só houver pendentes).
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import clickhouse_connect
import psycopg

SQL = Path(__file__).resolve().parent / "sql"
OLTP_DSN = os.environ.get("OLTP_DSN", "postgresql://app:app@localhost:5434/pedidos")
CH_HOST = os.environ.get("CH_HOST", "localhost")


@dataclass(frozen=True)
class Linha:
    pedidos: int = 0
    total_cents: int = 0
    pagos: int = 0


def duracao(texto: str) -> timedelta:
    unidade = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}[texto[-1]]
    return timedelta(**{unidade: float(texto[:-1])})


def lado_postgres(de: datetime, ate: datetime, janela_s: int) -> dict[datetime, Linha]:
    with psycopg.connect(OLTP_DSN) as conn:
        linhas = conn.execute((SQL / "postgres.sql").read_text(),
                              {"de": de, "ate": ate, "janela": f"{janela_s} seconds"}).fetchall()
    return {j.astimezone(UTC).replace(tzinfo=None): Linha(int(n), int(s), int(p)) for j, n, s, p in linhas}


def lado_clickhouse(ch, de: datetime, ate: datetime, janela_s: int) -> dict[datetime, Linha]:
    r = ch.query((SQL / "clickhouse.sql").read_text(), parameters={"de": de, "ate": ate, "janela_s": janela_s})
    return {j.replace(tzinfo=None): Linha(int(n), int(s), int(p)) for j, n, s, p in r.result_rows}


def reconciliar(ch, de: datetime, ate: datetime, janela_s: int, atraso: timedelta) -> list[tuple]:
    pg, olap = lado_postgres(de, ate, janela_s), lado_clickhouse(ch, de, ate, janela_s)
    agora = datetime.now(UTC).replace(tzinfo=None)
    run_id, linhas = uuid.uuid4(), []
    for janela in sorted(pg.keys() | olap.keys()):
        a, b = pg.get(janela, Linha()), olap.get(janela, Linha())
        if a == b:
            situacao = "ok"
        elif janela + timedelta(seconds=janela_s) + atraso > agora:
            situacao = "pendente"
        else:
            situacao = "divergente"
        linhas.append((run_id, datetime.now(UTC), janela, situacao, a.pedidos, b.pedidos,
                       a.total_cents, b.total_cents, a.pagos, b.pagos))
    if linhas:
        ch.insert("olap.reconciliation_runs", linhas, column_names=[
            "run_id", "executado_em", "janela", "situacao", "pg_pedidos", "ch_pedidos",
            "pg_total_cents", "ch_total_cents", "pg_pagos", "ch_pagos"])
    return linhas


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--desde", default="2h", help="início relativo a agora (30m, 2h, 7d)")
    p.add_argument("--janela", type=int, default=60, help="tamanho da janela em segundos")
    p.add_argument("--atraso", type=float, default=30, help="atraso aceitável do pipeline, em segundos")
    p.add_argument("--esperar", type=float, default=0, help="repete até tudo bater ou N segundos")
    a = p.parse_args()

    ch = clickhouse_connect.get_client(host=CH_HOST, username="olap", password="olap")
    ch.command((SQL / "ddl.sql").read_text())
    limite = time.monotonic() + a.esperar
    while True:
        ate = datetime.now(UTC)
        linhas = reconciliar(ch, ate - duracao(a.desde), ate, a.janela, timedelta(seconds=a.atraso))
        contagem = {s: sum(1 for x in linhas if x[3] == s) for s in ("ok", "pendente", "divergente")}
        tot_pg, tot_ch = sum(x[4] for x in linhas), sum(x[5] for x in linhas)
        print(f"{ate:%H:%M:%S}  janelas ok={contagem['ok']} pendentes={contagem['pendente']} "
              f"divergentes={contagem['divergente']}  pedidos pg={tot_pg:,} ch={tot_ch:,}", flush=True)
        if contagem["divergente"] + contagem["pendente"] == 0 or time.monotonic() >= limite:
            break
        time.sleep(5)
    for x in linhas:
        if x[3] == "divergente":
            print(f"  DIVERGENTE {x[2]:%Y-%m-%d %H:%M}  pedidos {x[4]} x {x[5]}  centavos {x[6]} x {x[7]}  "
                  f"pagos {x[8]} x {x[9]}", file=sys.stderr)
    return 1 if contagem["divergente"] else 0


if __name__ == "__main__":
    sys.exit(main())
