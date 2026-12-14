import os

import psycopg
import pytest

DSN = os.environ.get("OLTP_DSN", "postgresql://app:app@localhost:5434/pedidos")


@pytest.fixture
def cur():
    """Cada teste roda numa transação desfeita no fim: não deixa lixo no banco."""
    with psycopg.connect(DSN) as conn:
        with conn.cursor() as c:
            yield c
        conn.rollback()
