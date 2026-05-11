"""
Testes de integração diretos no PostgreSQL via psycopg.

Requerem o container Postgres rodando: make up
"""

import os

import psycopg
import pytest


@pytest.fixture(scope="module")
def pg_conn():
    """Conexão psycopg3 ao Postgres do docker-compose."""
    conn = psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "mobato"),
        user=os.environ.get("POSTGRES_USER", "mobato_user"),
        password=os.environ.get("POSTGRES_PASSWORD", "mobato_pass"),
    )
    yield conn
    conn.close()


def test_oficinas_tem_200_registros(pg_conn):
    """A tabela mobato.oficinas deve conter exatamente 200 linhas."""
    with pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM mobato.oficinas;")
        (total,) = cur.fetchone()
    assert total == 200, f"Esperado 200 registros, encontrado {total}"
