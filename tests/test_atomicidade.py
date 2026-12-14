import json
import uuid

import psycopg
import pytest

ITENS = json.dumps([{"sku": "A", "quantity": 2, "price_cents": 1500}, {"sku": "B", "quantity": 1, "price_cents": 990}])


def criar(cur, itens=ITENS):
    return cur.execute("select app.criar_pedido(%s, %s)", (uuid.uuid4(), itens)).fetchall()[0][0]


def eventos(cur, order_id):
    return cur.execute(
        "select event_type, payload from app.outbox where aggregate_id = %s order by (payload->>'version')::int",
        (order_id,),
    ).fetchall()


def test_pedido_itens_e_evento_na_mesma_transacao(cur):
    order_id = criar(cur)
    linha = cur.execute("select total_cents, version from app.orders where order_id = %s", (order_id,)).fetchone()
    assert linha == (3990, 1)
    assert cur.execute("select count(*) from app.order_items where order_id = %s", (order_id,)).fetchone()[0] == 2
    [(tipo, payload)] = eventos(cur, order_id)
    assert tipo == "OrderCreated"
    assert payload["total_cents"] == 3990 and payload["version"] == 1 and payload["status"] == "created"


def test_falha_no_meio_nao_deixa_pedido_nem_evento(cur):
    # o pedido é inserido antes dos itens; o item inválido falha depois: tudo tem de sumir
    order_id = uuid.uuid4()
    cur.execute("savepoint antes")
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute("select app.criar_pedido(%s, %s, %s)",
                    (uuid.uuid4(), json.dumps([{"sku": "A", "quantity": 0, "price_cents": 100}]), order_id))
    cur.execute("rollback to savepoint antes")
    assert cur.execute("select count(*) from app.orders where order_id = %s", (order_id,)).fetchone()[0] == 0
    assert eventos(cur, order_id) == []


def test_transicoes_geram_eventos_com_versao_monotona(cur):
    order_id = criar(cur)
    assert cur.execute("select app.mudar_status(%s, 'paid')", (order_id,)).fetchone()[0] == 2
    assert cur.execute("select app.mudar_status(%s, 'shipped')", (order_id,)).fetchone()[0] == 3
    assert [(t, p["version"], p["status"]) for t, p in eventos(cur, order_id)] == [
        ("OrderCreated", 1, "created"), ("OrderPaid", 2, "paid"), ("OrderShipped", 3, "shipped"),
    ]


def test_transicao_invalida_nao_muda_estado_nem_emite(cur):
    order_id = criar(cur)
    cur.execute("savepoint antes")
    with pytest.raises(psycopg.errors.CheckViolation):
        cur.execute("select app.mudar_status(%s, 'shipped')", (order_id,))  # created -> shipped pula o pagamento
    cur.execute("rollback to savepoint antes")
    assert cur.execute("select status, version from app.orders where order_id = %s", (order_id,)).fetchone() == (
        "created", 1)
    assert len(eventos(cur, order_id)) == 1


def test_invariante_um_evento_por_versao(cur):
    """Para todo pedido no banco: número de eventos na outbox == version (nada sem evento, nada duplicado)."""
    divergentes = cur.execute("""
        select o.order_id, o.version, count(e.event_id)
        from app.orders o left join app.outbox e on e.aggregate_id = o.order_id
        group by o.order_id, o.version
        having count(e.event_id) <> o.version
    """).fetchall()
    assert divergentes == []
