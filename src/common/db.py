"""PostgreSQL connection from BBI_PG_* env vars (etl_user by default)."""
from __future__ import annotations

import os


def pg_params() -> dict:
    return {"host": os.environ.get("BBI_PG_HOST", "postgres"),
            "port": int(os.environ.get("BBI_PG_PORT", "5432")),
            "dbname": os.environ.get("BBI_PG_DB", "biodiversity_dw"),
            "user": os.environ.get("BBI_PG_USER", "etl_user"),
            "password": os.environ.get("BBI_PG_PASSWORD", "")}


def connect(autocommit: bool = True, application_name: str = "bbi"):
    import psycopg2

    conn = psycopg2.connect(application_name=application_name, **pg_params())
    conn.autocommit = autocommit
    return conn


def sqlalchemy_url() -> str:
    from urllib.parse import quote_plus

    p = pg_params()
    return (f"postgresql+psycopg2://{quote_plus(p['user'])}:{quote_plus(p['password'])}"
            f"@{p['host']}:{p['port']}/{p['dbname']}")
