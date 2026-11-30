"""Connection settings shared by the PostgreSQL trade readers and writers."""

import os

import psycopg


def connect_postgres() -> psycopg.Connection:
    return psycopg.connect(
        host="127.0.0.1",
        port=os.getenv("POSTGRES_PORT", "15432"),
        dbname=os.getenv("POSTGRES_DB", "tradeflow"),
        user=os.getenv("POSTGRES_USER", "tradeflow"),
        password=os.getenv("POSTGRES_PASSWORD", "tradeflow-local"),
        connect_timeout=5,
        options="-c timezone=UTC",
    )
