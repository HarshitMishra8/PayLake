"""PostgreSQL connection helpers (psycopg 3)."""

from __future__ import annotations

import psycopg
from psycopg.rows import dict_row


def connect(dsn: str, *, autocommit: bool = True, application_name: str = "paylake") -> psycopg.Connection:
    """Open a connection in autocommit mode; every multi-statement unit of work is an explicit
    `with conn.transaction():` block, which then issues a real BEGIN/COMMIT.

    Why not psycopg's default (autocommit off)? There, any stray statement silently opens a
    transaction, and every later `conn.transaction()` block becomes a SAVEPOINT inside it that
    commits nothing. Autocommit plus explicit blocks makes each transaction boundary visible in code.
    """
    return psycopg.connect(
        dsn,
        autocommit=autocommit,
        row_factory=dict_row,
        application_name=application_name,
        connect_timeout=10,
    )
