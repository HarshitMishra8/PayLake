"""Forward-only SQL migrations: numbered files applied in order, each in its own transaction.

A PostgreSQL advisory lock serialises concurrent starters (every service runs `migrate` on boot), and
a checksum per applied file catches edits to migrations that have already run.
"""

from __future__ import annotations

import hashlib
import logging
import os
from pathlib import Path

from paylake.db import connect

log = logging.getLogger(__name__)

# Repo checkout: <repo>/sql. Installed package (Docker image): set PAYLAKE_SQL_ROOT.
SQL_ROOT = Path(os.environ.get("PAYLAKE_SQL_ROOT", Path(__file__).resolve().parent.parent / "sql"))
LOCK_KEY = 0x7061796C616B65  # "paylake"


def migrate(dsn: str, target: str) -> list[str]:
    """Apply pending migrations from sql/<target>/ and return the versions applied."""
    directory = SQL_ROOT / target
    files = sorted(directory.glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"no migrations in {directory}")
    applied_now: list[str] = []
    with connect(dsn, autocommit=True, application_name=f"paylake-migrate-{target}") as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
        try:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS public.paylake_schema_migrations (
                       version    text PRIMARY KEY,
                       checksum   text NOT NULL,
                       applied_at timestamptz NOT NULL DEFAULT now())"""
            )
            done = {
                r["version"]: r["checksum"]
                for r in conn.execute("SELECT version, checksum FROM public.paylake_schema_migrations")
            }
            for f in files:
                sql = f.read_text()
                checksum = hashlib.sha256(sql.encode()).hexdigest()
                if f.name in done:
                    if done[f.name] != checksum:
                        raise RuntimeError(f"migration {f.name} changed after it was applied")
                    continue
                with conn.transaction():
                    conn.execute(sql)
                    conn.execute(
                        "INSERT INTO public.paylake_schema_migrations (version, checksum) VALUES (%s, %s)",
                        (f.name, checksum),
                    )
                log.info("applied migration", extra={"target": target, "version": f.name})
                applied_now.append(f.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
    return applied_now
