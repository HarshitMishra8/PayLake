"""Integration fixtures: real PostgreSQL x2 + Kafka (`make infra`), fully isolated per test.

Every test gets two brand-new databases and its own topic prefix and consumer group, so tests can
run against the same servers as a live demo without touching its data.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import replace
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from confluent_kafka.admin import AdminClient

from paylake.config import Settings
from paylake.db import connect
from paylake.generator import Generator, GeneratorConfig
from paylake.ingest import BronzeIngestor
from paylake.kafka_admin import ensure_topics
from paylake.migrate import migrate
from paylake.relay import OutboxRelay
from paylake.transform.runner import Transformer

pytestmark = pytest.mark.integration


def _with_db(dsn: str, name: str) -> str:
    parts = urlsplit(dsn)
    return urlunsplit(parts._replace(path=f"/{name}"))


def _admin(dsn: str, sql: str) -> None:
    with psycopg.connect(_with_db(dsn, "postgres"), autocommit=True) as conn:
        conn.execute(sql)


@pytest.fixture(scope="session")
def base_settings() -> Settings:
    s = Settings.from_env()
    try:
        for dsn in (s.source_dsn, s.warehouse_dsn):
            psycopg.connect(dsn, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"integration infrastructure not running (make infra): {exc}")
    return s


@pytest.fixture
def settings(base_settings: Settings):
    suffix = uuid.uuid4().hex[:10]
    src, wh = f"it_src_{suffix}", f"it_wh_{suffix}"
    _admin(base_settings.source_dsn, f"CREATE DATABASE {src}")
    _admin(base_settings.warehouse_dsn, f"CREATE DATABASE {wh}")
    s = replace(base_settings, source_dsn=_with_db(base_settings.source_dsn, src),
                warehouse_dsn=_with_db(base_settings.warehouse_dsn, wh),
                topic_prefix=f"it.{suffix}.", consumer_group=f"it-{suffix}", max_retries=2)
    migrate(s.source_dsn, "source")
    migrate(s.warehouse_dsn, "warehouse")
    ensure_topics(s.kafka_bootstrap, s.source_topics + [s.dlq_topic], s.topic_partitions)
    yield s
    AdminClient({"bootstrap.servers": s.kafka_bootstrap}).delete_topics(s.source_topics + [s.dlq_topic])
    _admin(base_settings.source_dsn, f"DROP DATABASE IF EXISTS {src} WITH (FORCE)")
    _admin(base_settings.warehouse_dsn, f"DROP DATABASE IF EXISTS {wh} WITH (FORCE)")


class Pipeline:
    """Drives the three services in-process, step by step, so tests control interleavings."""

    def __init__(self, s: Settings):
        self.s = s
        self.relay = OutboxRelay(s)
        self.ingestor = BronzeIngestor(s)
        self.transformer = Transformer(s)

    def relay_all(self) -> int:
        total = 0
        while n := self.relay.run_once():
            total += n
        return total

    def ingest_all(self, expected: int, deadline_s: float = 45) -> int:
        """Consume until `expected` messages have been seen, then confirm the topic is drained."""
        seen, end = 0, time.monotonic() + deadline_s
        while seen < expected and time.monotonic() < end:
            seen += self.ingestor.run_once(timeout=1.0)
        seen += self.ingestor.run_once(timeout=0.5)
        return seen

    def transform_all(self) -> list:
        runs = []
        while (st := self.transformer.run_once()).events_in:
            runs.append(st)
        return runs

    def drain(self) -> list:
        n = self.relay_all()
        self.ingest_all(n)
        return self.transform_all()

    def close(self) -> None:
        self.ingestor.close()


@pytest.fixture
def pipeline(settings: Settings):
    p = Pipeline(settings)
    yield p
    p.close()


@pytest.fixture
def source(settings: Settings):
    with connect(settings.source_dsn) as conn:
        yield conn


@pytest.fixture
def warehouse(settings: Settings):
    with connect(settings.warehouse_dsn, autocommit=True) as conn:
        yield conn


@pytest.fixture
def generate(source):
    def _generate(payments: int, invalid_rate: float = 0.0, seed: int = 7, merchants: int = 6):
        gen = Generator(source, GeneratorConfig(merchants=merchants, customers=50, invalid_rate=invalid_rate,
                                                seed=seed))
        gen.ensure_reference_data()
        return gen.run_burst(payments)
    return _generate


# ------------------------------------------------------------------ assertions shared by tests
def source_truth(source) -> list[tuple]:
    return [tuple(r.values()) for r in source.execute(
        """SELECT status, count(*), sum(amount_minor), sum(refunded_minor)
           FROM payments GROUP BY 1 ORDER BY 1""")]


def gold_truth(warehouse) -> list[tuple]:
    return [tuple(r.values()) for r in warehouse.execute(
        """SELECT status, count(*), sum(amount_minor), sum(refunded_minor)
           FROM gold.payment_facts GROUP BY 1 ORDER BY 1""")]


def gold_snapshot(warehouse) -> dict[str, list[tuple]]:
    """Every gold mart, minus bookkeeping columns, in a stable order."""
    out = {}
    for table, order in (("transaction_volume_hourly", "1, 2"), ("merchant_performance_daily", "1, 2, 3"),
                         ("failure_reasons_daily", "1, 2, 3, 4"), ("failed_transactions", "1"),
                         ("payment_facts", "1")):
        rows = warehouse.execute(f"SELECT * FROM gold.{table} ORDER BY {order}").fetchall()
        out[table] = [tuple(v for k, v in r.items() if k != "refreshed_at") for r in rows]
    return out
