"""Outbox relay: source `outbox_events` -> Kafka.

One cycle, inside one source-database transaction:

  1. lock up to N unpublished rows, oldest first (FOR UPDATE SKIP LOCKED);
  2. produce them to Kafka, keyed by aggregate id (all events of one payment land on one partition,
     in order), and wait until the broker has acknowledged every one (acks=all);
  3. stamp published_at and commit.

If the process dies between 2 and 3 the rows stay unpublished and are sent again: delivery is
at-least-once, and the warehouse deduplicates by event_id. Selecting by `published_at IS NULL`
(rather than "id greater than the last id sent") means a transaction that commits late with a lower
identity value is never skipped.

The producer is idempotent (enable.idempotence), so librdkafka's own internal retries cannot create
duplicates or reorder messages within a partition; only relay crashes can, and those are handled
downstream.
"""

from __future__ import annotations

import logging
import signal
import time
from datetime import UTC, datetime

from confluent_kafka import KafkaException, Producer

from paylake import contracts
from paylake.config import Settings
from paylake.db import connect
from paylake.kafka_admin import ensure_topics

log = logging.getLogger(__name__)


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,   # implies acks=all, ordered, no internal duplicates
        "acks": "all",
        "linger.ms": 5,               # small batching window: latency vs. throughput
        "compression.type": "lz4",
        "delivery.timeout.ms": 30000,
    })


class OutboxRelay:
    def __init__(self, settings: Settings, producer: Producer | None = None):
        self.s = settings
        self.conn = connect(settings.source_dsn, application_name="paylake-relay")
        self.producer = producer or make_producer(settings.kafka_bootstrap)
        self.published_total = 0
        self._running = True

    def run_once(self) -> int:
        """Publish one batch. Returns the number of events published."""
        with self.conn.transaction():
            rows = self.conn.execute(
                """SELECT id, event_id, aggregate_type, aggregate_id, aggregate_version, event_type,
                          payload, occurred_at
                   FROM outbox_events
                   WHERE published_at IS NULL
                   ORDER BY id
                   LIMIT %s
                   FOR UPDATE SKIP LOCKED""",
                (self.s.relay_batch_size,),
            ).fetchall()
            if not rows:
                return 0
            errors: list[str] = []

            def on_delivery(err, _msg):
                if err is not None:
                    errors.append(str(err))

            published_at = datetime.now(UTC)
            for r in rows:
                envelope = contracts.build_envelope(r, published_at)
                self.producer.produce(
                    self.s.topic_for(r["aggregate_type"]),
                    key=str(r["aggregate_id"]).encode(),
                    value=contracts.encode(envelope),
                    headers={"event_type": r["event_type"], "schema_version": str(contracts.SCHEMA_VERSION)},
                    on_delivery=on_delivery,
                )
                self.producer.poll(0)
            remaining = self.producer.flush(30)
            if remaining or errors:
                # Raising rolls back: nothing is marked published, the whole batch is retried.
                raise KafkaException(f"{remaining} undelivered, errors={errors[:3]}")
            self.conn.execute(
                "UPDATE outbox_events SET published_at = %s WHERE id = ANY(%s)",
                (published_at, [r["id"] for r in rows]),
            )
        self.published_total += len(rows)
        return len(rows)

    def run_forever(self) -> None:
        ensure_topics(self.s.kafka_bootstrap, self.s.source_topics + [self.s.dlq_topic],
                      self.s.topic_partitions)
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "_running", False))
        log.info("relay started", extra={"topics": self.s.source_topics})
        failures = 0
        last_report = time.monotonic()
        while self._running:
            try:
                n = self.run_once()
                failures = 0
            except Exception as exc:  # broker or database trouble: back off and retry the same rows
                failures += 1
                if failures > self.s.max_retries * 4:
                    raise  # give up; the container restart policy brings us back clean
                delay = min(10.0, 0.2 * 2 ** min(failures, 6))
                log.warning("relay cycle failed", extra={"error": repr(exc), "retry_in_s": delay})
                self._reconnect_if_needed()
                time.sleep(delay)
                continue
            if time.monotonic() - last_report >= 10:
                log.info("relay progress", extra={"published_total": self.published_total})
                last_report = time.monotonic()
            if n == 0:  # sleep only when idle; under load, publish batch after batch
                time.sleep(self.s.relay_poll_interval_s)
        self.producer.flush(10)
        log.info("relay stopped", extra={"published_total": self.published_total})

    def _reconnect_if_needed(self) -> None:
        if self.conn.closed or self.conn.broken:
            try:
                self.conn = connect(self.s.source_dsn, application_name="paylake-relay")
            except Exception as exc:
                log.warning("source reconnect failed", extra={"error": repr(exc)})
