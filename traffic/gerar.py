"""Gerador de tráfego de pedidos: cria pedidos a uma taxa fixa e avança o ciclo de vida deles.

    python traffic/gerar.py --taxa 200 --pedidos 50000 [--cancelamento 0.1] [--workers 8]

Cada pedido nasce `created`; depois de um atraso aleatório é pago (ou cancelado), e o pago é
enviado (ou cancelado). Toda escrita passa pelas funções do banco (app.criar_pedido e
app.mudar_status), que gravam o evento na outbox na mesma transação.
Com --pedidos N, para de criar depois de N e espera as transições pendentes terminarem.
"""

from __future__ import annotations

import argparse
import heapq
import json
import os
import random
import threading
import time
import uuid
from dataclasses import dataclass, field

import psycopg

DSN = os.environ.get("OLTP_DSN", "postgresql://app:app@localhost:5434/pedidos")


@dataclass(order=True)
class Transicao:
    quando: float
    order_id: uuid.UUID = field(compare=False)
    status: str = field(compare=False)


class Agenda:
    """Fila de transições futuras, compartilhada pelos workers."""

    def __init__(self) -> None:
        self._heap: list[Transicao] = []
        self._lock = threading.Lock()

    def agendar(self, t: Transicao) -> None:
        with self._lock:
            heapq.heappush(self._heap, t)

    def proxima(self) -> Transicao | None:
        with self._lock:
            if self._heap and self._heap[0].quando <= time.monotonic():
                return heapq.heappop(self._heap)
            return None

    def __len__(self) -> int:
        return len(self._heap)


class Gerador:
    def __init__(self, a: argparse.Namespace) -> None:
        self.a = a
        self.agenda = Agenda()
        self.lock = threading.Lock()
        self.criados = 0
        self.eventos = 0
        self.erros = 0
        self.parar_criacao = threading.Event()
        self.inicio = time.monotonic()
        self.clientes = [uuid.UUID(int=random.Random(a.seed).getrandbits(128) + i) for i in range(a.clientes)]

    def _pode_criar(self) -> bool:
        with self.lock:
            if self.parar_criacao.is_set():
                return False
            alvo = (time.monotonic() - self.inicio) * self.a.taxa
            if self.criados < alvo and (self.a.pedidos == 0 or self.criados < self.a.pedidos):
                self.criados += 1
                if self.a.pedidos and self.criados >= self.a.pedidos:
                    self.parar_criacao.set()
                return True
            return False

    def _depois(self, segundos: float) -> float:
        return time.monotonic() + random.uniform(0.2, segundos)

    def criar(self, cur: psycopg.Cursor) -> None:
        itens = [{"sku": f"SKU-{random.randint(1, 5000):05d}", "quantity": random.randint(1, 4),
                  "price_cents": random.randint(500, 50_000)} for _ in range(random.randint(1, 5))]
        cliente = random.choice(self.clientes)
        if self.a.cupom and random.random() < self.a.cupom:  # só depois da migração 0005
            cupom = random.choice(["NATAL10", "FRETEGRATIS", "VOLTA15"])
            order_id = cur.execute("select app.criar_pedido(%s, %s, p_coupon => %s)",
                                   (cliente, json.dumps(itens), cupom)).fetchall()[0][0]
        else:
            order_id = cur.execute("select app.criar_pedido(%s, %s)", (cliente, json.dumps(itens))).fetchall()[0][0]
        if random.random() < self.a.cancelamento:
            self.agenda.agendar(Transicao(self._depois(self.a.atraso), order_id, "cancelled"))
        else:
            self.agenda.agendar(Transicao(self._depois(self.a.atraso), order_id, "paid"))

    def avancar(self, cur: psycopg.Cursor, t: Transicao) -> None:
        cur.execute("select app.mudar_status(%s, %s)", (t.order_id, t.status))
        if t.status == "paid":
            proximo = "cancelled" if random.random() < self.a.cancelamento / 2 else "shipped"
            self.agenda.agendar(Transicao(self._depois(self.a.atraso), t.order_id, proximo))

    def worker(self) -> None:
        with psycopg.connect(DSN, autocommit=True) as conn, conn.cursor() as cur:
            while True:
                try:
                    if (t := self.agenda.proxima()) is not None:
                        self.avancar(cur, t)
                    elif self._pode_criar():
                        self.criar(cur)
                    elif self.parar_criacao.is_set() and len(self.agenda) == 0:
                        return
                    else:
                        time.sleep(0.002)
                        continue
                    with self.lock:
                        self.eventos += 1
                except psycopg.Error as e:
                    with self.lock:
                        self.erros += 1
                    print(f"erro: {e}", flush=True)

    def rodar(self) -> None:
        threads = [threading.Thread(target=self.worker, daemon=True) for _ in range(self.a.workers)]
        for t in threads:
            t.start()
        ultimo = 0
        while any(t.is_alive() for t in threads):
            time.sleep(1)
            if self.a.duracao and time.monotonic() - self.inicio > self.a.duracao:
                self.parar_criacao.set()
            with self.lock:
                eventos, criados = self.eventos, self.criados
            print(f"{time.monotonic() - self.inicio:6.0f}s  pedidos={criados:>8,}  eventos/s={eventos - ultimo:>6,}  "
                  f"pendentes={len(self.agenda):>6,}  erros={self.erros}", flush=True)
            ultimo = eventos
        print(f"fim: {self.criados:,} pedidos, {self.eventos:,} eventos, {self.erros} erros "
              f"em {time.monotonic() - self.inicio:.0f}s", flush=True)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--taxa", type=float, default=100, help="pedidos criados por segundo")
    p.add_argument("--pedidos", type=int, default=0, help="para depois de N pedidos (0 = sem limite)")
    p.add_argument("--duracao", type=float, default=0, help="para de criar depois de N segundos (0 = sem limite)")
    p.add_argument("--cancelamento", type=float, default=0.1, help="fração de pedidos cancelados")
    p.add_argument("--atraso", type=float, default=3.0, help="atraso máximo (s) entre transições de um pedido")
    p.add_argument("--cupom", type=float, default=0, help="fração de pedidos com cupom (exige a migração 0005)")
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--clientes", type=int, default=5000)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    random.seed(a.seed)
    Gerador(a).rodar()


if __name__ == "__main__":
    main()
