"""Aplica as migrações de oltp/migrations no formato do dbmate (-- migrate:up / -- migrate:down).

    python oltp/migrar.py            # up de tudo que falta
    python oltp/migrar.py up 0004    # up só até a 0004
    python oltp/migrar.py down 1     # desfaz a última

Cada migração roda numa transação e fica registrada em public.schema_migrations, com o
mesmo formato do dbmate: dá para trocar por ele sem migrar nada.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import psycopg

PASTA = Path(__file__).resolve().parent / "migrations"
DSN = os.environ.get("OLTP_DSN", "postgresql://app:app@localhost:5434/pedidos")


def secoes(arquivo: Path) -> tuple[str, str]:
    texto = arquivo.read_text()
    up, _, down = texto.partition("-- migrate:down")
    return up.replace("-- migrate:up", "", 1), down


def main(argv: list[str]) -> int:
    direcao = argv[0] if argv else "up"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("create table if not exists public.schema_migrations (version varchar(128) primary key)")
        feitas = {v for (v,) in conn.execute("select version from public.schema_migrations").fetchall()}
        arquivos = sorted(PASTA.glob("*.sql"))
        if direcao == "up":
            alvo = argv[1] if len(argv) > 1 else "9999"
            for arq in arquivos:
                versao = arq.name.split("_", 1)[0]
                if versao in feitas or versao > alvo:
                    continue
                with conn.transaction():
                    conn.execute(secoes(arq)[0])
                    conn.execute("insert into public.schema_migrations values (%s)", (versao,))
                print(f"up   {arq.name}")
        elif direcao == "down":
            quantas = int(argv[1]) if len(argv) > 1 else 1
            for arq in [a for a in reversed(arquivos) if a.name.split("_", 1)[0] in feitas][:quantas]:
                versao = arq.name.split("_", 1)[0]
                with conn.transaction():
                    conn.execute(secoes(arq)[1])
                    conn.execute("delete from public.schema_migrations where version = %s", (versao,))
                print(f"down {arq.name}")
        else:
            print(__doc__, file=sys.stderr)
            return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
