"""End-to-end behaviour against real PostgreSQL and Kafka: correctness, idempotency, recovery."""

from __future__ import annotations

from dataclasses import replace

import pytest
from confluent_kafka import Consumer, KafkaException

from paylake import migrate as migrate_module
from paylake.db import connect
from paylake.ingest import BronzeIngestor
from paylake.migrate import migrate
from paylake.monitor import evaluate
from paylake.relay import OutboxRelay
from paylake.transform import gold
from paylake.transform.runner import Transformer
from tests.integration.conftest import gold_snapshot, gold_truth, source_truth

pytestmark = pytest.mark.integration


# --------------------------------------------------------------------------- end to end
def test_end_to_end_gold_reconciles_with_source(pipeline, generate, source, warehouse):
    stats = generate(150, invalid_rate=0.08)
    assert stats.injected, "seeded run should inject some invalid events"
    pipeline.drain()

    assert gold_truth(warehouse) == source_truth(source)
    hourly = warehouse.execute("SELECT sum(attempts) AS a, sum(succeeded) AS s, sum(failed) AS f "
                               "FROM gold.transaction_volume_hourly").fetchone()
    assert (hourly["a"], hourly["s"] + hourly["f"]) == (150, 150)

    # Every injected event is quarantined, and nothing else is.
    quarantined = {r["event_id"] for r in warehouse.execute("SELECT event_id FROM quarantine.events")}
    assert quarantined == set(stats.injected)
    # Per-check DQ results were recorded for the runs.
    assert warehouse.execute("SELECT count(*) AS n FROM ops.dq_results WHERE rows_failed > 0").fetchone()["n"] > 0


def test_incremental_gold_equals_full_rebuild(pipeline, generate, warehouse, settings):
    generate(120)
    # Many small runs so that gold is built from many incremental deltas.
    pipeline.transformer.s = replace(settings, transform_batch_size=17)
    pipeline.drain()
    incremental = gold_snapshot(warehouse)
    with connect(settings.warehouse_dsn) as conn:
        gold.rebuild_all(conn)
    assert gold_snapshot(warehouse) == incremental


# --------------------------------------------------------------------------- idempotency / replay
def test_outbox_replay_creates_no_duplicates(pipeline, generate, source, warehouse):
    stats = generate(80, invalid_rate=0.1)
    assert stats.injected
    pipeline.drain()

    def state():
        return (gold_snapshot(warehouse),
                warehouse.execute("SELECT count(*) AS n FROM silver.payment_events").fetchone()["n"],
                warehouse.execute("SELECT count(*) AS n FROM quarantine.events").fetchone()["n"])

    before = state()

    # Simulate a relay that crashed after producing but before marking rows published: everything is re-sent.
    with source.transaction():
        replayed = source.execute("UPDATE outbox_events SET published_at = NULL").rowcount
    runs = pipeline.drain()

    # Valid AND invalid events are recognised as duplicates: no new silver rows, no new quarantine rows.
    assert state() == before
    assert sum(r.events_duplicate for r in runs) == replayed
    # Bronze keeps both deliveries (it is the raw record of what arrived).
    assert warehouse.execute("SELECT count(*) AS n FROM bronze.raw_events").fetchone()["n"] == 2 * replayed


def test_kafka_offset_replay_is_a_noop_in_bronze(pipeline, generate, warehouse, settings):
    generate(40)
    n = pipeline.relay_all()
    pipeline.ingest_all(n)
    pipeline.ingestor.close()
    # A brand-new consumer group starts from the earliest offset and re-reads every message.
    fresh = BronzeIngestor(replace(settings, consumer_group=settings.consumer_group + "-replay"))
    try:
        seen = 0
        for _ in range(60):
            seen += fresh.run_once(timeout=1.0)
            if seen >= n:
                break
    finally:
        fresh.close()
    pipeline.ingestor = BronzeIngestor(settings)
    assert seen == n
    assert warehouse.execute("SELECT count(*) AS n FROM bronze.raw_events").fetchone()["n"] == n


# --------------------------------------------------------------------------- failure handling
def test_transformer_crash_rolls_back_everything(pipeline, generate, source, warehouse, monkeypatch):
    generate(60)
    n = pipeline.relay_all()
    pipeline.ingest_all(n)

    def boom(_conn):
        raise RuntimeError("simulated crash after silver, before gold")

    monkeypatch.setattr(gold, "apply_deltas", boom)
    with pytest.raises(RuntimeError):
        pipeline.transformer.run_once()
    counts = warehouse.execute(
        """SELECT (SELECT count(*) FROM silver.payment_events) AS silver,
                  (SELECT count(*) FROM silver.merchants) AS merchants,
                  (SELECT last_bronze_id FROM ops.watermarks) AS wm""").fetchone()
    assert counts == {"silver": 0, "merchants": 0, "wm": 0}

    monkeypatch.undo()
    pipeline.transform_all()
    assert gold_truth(warehouse) == source_truth(source)


def test_relay_failure_leaves_rows_unpublished(settings, generate, source):
    generate(10)

    class BrokenProducer:
        def produce(self, *a, **k):
            pass

        def poll(self, *_):
            return 0

        def flush(self, *_):
            return 3  # three messages "never acknowledged"

    relay = OutboxRelay(settings, producer=BrokenProducer())
    with pytest.raises(KafkaException):
        relay.run_once()
    unpublished = source.execute("SELECT count(*) AS n FROM outbox_events WHERE published_at IS NULL").fetchone()
    total = source.execute("SELECT count(*) AS n FROM outbox_events").fetchone()
    assert unpublished == total


def test_poison_messages_go_to_dlq_and_do_not_block(pipeline, generate, warehouse, settings):
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    for value in (b"\xff\xfe", b"{broken", b"[1]"):
        p.produce(settings.payments_topic, key=b"poison", value=value)
    p.flush(10)
    generate(10)
    n = pipeline.relay_all()
    pipeline.ingest_all(n + 3)
    pipeline.transform_all()

    assert warehouse.execute("SELECT count(*) AS n FROM ops.dead_letters").fetchone()["n"] == 3
    assert warehouse.execute("SELECT count(*) AS n FROM silver.payments").fetchone()["n"] == 10
    c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": settings.consumer_group + "-dlq",
                  "auto.offset.reset": "earliest"})
    c.subscribe([settings.dlq_topic])
    got = []
    for _ in range(30):
        got += [m for m in c.consume(10, timeout=1.0) if not m.error()]
        if len(got) >= 3:
            break
    c.close()
    assert len(got) == 3
    assert all(dict(m.headers())["error"] for m in got)


def test_payment_before_merchant_is_retried_until_resolved(pipeline, settings, source, warehouse):
    """Late-arriving reference data: the payment waits in quarantine, then flows through."""
    from paylake.generator import SourceWriter
    w = SourceWriter(source)
    m = w.register_merchant("Rapid Orbit 001", "gaming", "IN")
    cust = w.create_customers(["IN"])[0]
    p = w.create_payment(m["id"], cust, 10_000, "INR", "UPI")
    w.mark_succeeded(p["id"])
    # Deliver only the payment events first: hold back the merchant event.
    with source.transaction():
        source.execute("UPDATE outbox_events SET published_at = now() WHERE aggregate_type = 'merchant'")
    n = pipeline.relay_all()
    pipeline.ingest_all(n)
    pipeline.transform_all()
    q = warehouse.execute("SELECT reason, retryable FROM quarantine.events").fetchall()
    assert q == [{"reason": "unknown_merchant", "retryable": True}] * 2

    with source.transaction():
        source.execute("UPDATE outbox_events SET published_at = NULL WHERE aggregate_type = 'merchant'")
    n = pipeline.relay_all()
    pipeline.ingest_all(n)
    warehouse.execute("UPDATE quarantine.events SET next_attempt_at = now()")  # skip the backoff wait
    pipeline.transform_all()
    assert warehouse.execute("SELECT count(*) AS n FROM quarantine.events WHERE resolved_at IS NULL").fetchone()["n"] == 0
    assert warehouse.execute("SELECT status FROM silver.payments").fetchone()["status"] == "SUCCEEDED"


# --------------------------------------------------------------------------- incremental cursor
def test_watermark_never_skips_late_committing_bronze_rows(settings, warehouse):
    """Two concurrent bronze writers commit out of id order; no row may be skipped."""
    import json
    sql = """INSERT INTO bronze.raw_events (topic, kafka_partition, kafka_offset, payload)
             VALUES ('t', 0, %s, %s::jsonb) RETURNING bronze_id"""
    slow = connect(settings.warehouse_dsn, autocommit=False)
    fast = connect(settings.warehouse_dsn, autocommit=False)
    slow_id = slow.execute(sql, (1, json.dumps({"x": 1}))).fetchone()["bronze_id"]  # stays open
    fast_id = fast.execute(sql, (2, json.dumps({"x": 2}))).fetchone()["bronze_id"]
    fast.commit()
    assert fast_id > slow_id

    t = Transformer(settings)
    first = t.run_once()
    assert first.events_in == 0, "row 2 must wait while an older transaction is still open"
    slow.commit()
    second = t.run_once()
    assert second.events_in == 2
    slow.close()
    fast.close()


def test_only_one_transformer_runs_at_a_time(settings, warehouse, pipeline, generate):
    generate(5)
    n = pipeline.relay_all()
    pipeline.ingest_all(n)
    holder = connect(settings.warehouse_dsn)
    from paylake.transform.runner import LOCK_KEY
    holder.execute("SELECT pg_advisory_lock(%s)", (LOCK_KEY,))
    try:
        assert Transformer(settings).run_once().events_in == 0
    finally:
        holder.execute("SELECT pg_advisory_unlock(%s)", (LOCK_KEY,))
        holder.close()
    assert pipeline.transformer.run_once().events_in > 0


# --------------------------------------------------------------------------- monitoring / migrations
def test_freshness_lag_detects_stalled_pipeline(pipeline, generate, settings):
    generate(10)
    pipeline.drain()
    assert evaluate(settings).checks[0].value_s == 0  # fully caught up

    generate(5, seed=8)  # new source data, pipeline not run
    strict = replace(settings, freshness_warn_s=0.0001, freshness_critical_s=0.0002)
    report = evaluate(strict)
    lag = report.checks[0]
    assert lag.metric == "freshness_lag_s" and lag.value_s > 0
    assert report.severity == "CRITICAL"
    assert report.backlog["outbox_unpublished"] > 0


def test_migrations_are_idempotent_and_tamper_evident(settings, tmp_path, monkeypatch):
    assert migrate(settings.warehouse_dsn, "warehouse") == []  # already applied by the fixture
    fake_root = tmp_path / "sql"
    (fake_root / "warehouse").mkdir(parents=True)
    for f in (migrate_module.SQL_ROOT / "warehouse").glob("*.sql"):
        (fake_root / "warehouse" / f.name).write_text(f.read_text() + "\n-- edited after release\n")
    monkeypatch.setattr(migrate_module, "SQL_ROOT", fake_root)
    with pytest.raises(RuntimeError, match="changed after it was applied"):
        migrate(settings.warehouse_dsn, "warehouse")
