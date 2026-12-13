"""Bronze ingestor: Kafka -> bronze.raw_events.

Per poll batch:

  1. decode each message; a value that is not UTF-8 JSON with an object at the top level is a
     *poison message*: it can never succeed, so it goes to the DLQ topic and ops.dead_letters instead
     of blocking the partition;
  2. write the batch (bronze rows + dead-letter rows) in one warehouse transaction, retrying with
     backoff on transient errors;
  3. only then commit the Kafka offsets.

A crash between 2 and 3 replays the batch; the unique (topic, partition, offset) constraint turns
that replay into a no-op. Bronze never interprets the event beyond "is it a JSON object" - all
business validation happens in silver, so bronze is a faithful, replayable record of what arrived.
"""

from __future__ import annotations

import json
import logging
import signal
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from psycopg.types.json import Jsonb

from paylake.config import Settings
from paylake.db import connect
from paylake.kafka_admin import ensure_topics
from paylake.retry import retry

log = logging.getLogger(__name__)


@dataclass
class Decoded:
    msg: Message
    payload: dict[str, Any] | None
    error: str | None


def decode(value: bytes | None) -> tuple[dict[str, Any] | None, str | None]:
    """Return (payload, None) for a JSON object, or (None, reason) for a poison message."""
    if value is None:
        return None, "empty message value (tombstone)"
    try:
        text = value.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, f"not UTF-8: {exc}"
    if "\x00" in text or "\\u0000" in text:
        # PostgreSQL jsonb cannot store NUL; without this check the insert would fail on every
        # retry and block the partition forever.
        return None, "contains a NUL character (not storable as jsonb)"
    try:
        doc = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, f"not JSON: {exc.msg} at char {exc.pos}"
    if not isinstance(doc, dict):
        return None, f"JSON {type(doc).__name__}, expected an object"
    return doc, None


def _ts(msg: Message) -> datetime | None:
    kind, ms = msg.timestamp()
    return datetime.fromtimestamp(ms / 1000, UTC) if kind and ms > 0 else None


class BronzeIngestor:
    def __init__(self, settings: Settings):
        self.s = settings
        self.conn = connect(settings.warehouse_dsn, application_name="paylake-ingestor")
        self.consumer = Consumer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.consumer_group,
            "enable.auto.commit": False,          # we commit after the DB commit, never before
            "auto.offset.reset": "earliest",      # a new group reads the full retained history
            "isolation.level": "read_committed",
            "partition.assignment.strategy": "cooperative-sticky",
            # A SIGKILLed consumer never sends LeaveGroup, so the broker keeps its partitions until
            # session.timeout.ms expires (librdkafka default 45 s: measured as a ~40 s ingestion
            # stall after a restart). Static membership lets the restarted process reclaim them
            # immediately; the shorter timeout bounds the stall when a member really dies.
            "session.timeout.ms": settings.consumer_session_timeout_ms,
            **({"group.instance.id": settings.consumer_instance_id} if settings.consumer_instance_id else {}),
        })
        self.dlq = Producer({"bootstrap.servers": settings.kafka_bootstrap,
                             "enable.idempotence": True, "acks": "all"})
        self.ingested_total = 0
        self.dead_lettered_total = 0
        self._running = True
        self._subscribed = False

    def subscribe(self) -> None:
        if not self._subscribed:
            self.consumer.subscribe(
                self.s.source_topics,
                on_assign=lambda _c, parts: log.info(
                    "partitions assigned", extra={"partitions": [f"{p.topic}[{p.partition}]" for p in parts]}),
                on_revoke=lambda _c, parts: log.info(
                    "partitions revoked", extra={"partitions": [f"{p.topic}[{p.partition}]" for p in parts]}),
            )
            self._subscribed = True

    # ------------------------------------------------------------------ one batch
    def run_once(self, timeout: float | None = None) -> int:
        self.subscribe()
        timeout = self.s.ingest_poll_timeout_s if timeout is None else timeout
        msgs = self.consumer.consume(num_messages=self.s.ingest_batch_size, timeout=timeout)
        batch: list[Decoded] = []
        for m in msgs:
            if m.error():
                if m.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(m.error())
            payload, error = decode(m.value())
            batch.append(Decoded(m, payload, error))
        if not batch:
            self._heartbeat()
            return 0

        retry(lambda: self._write(batch), attempts=self.s.max_retries,
              what="bronze write", base=0.5)

        poison = [d for d in batch if d.error]
        for d in poison:
            m = d.msg
            self.dlq.produce(
                self.s.dlq_topic, key=m.key(), value=m.value(),
                headers={"error": d.error, "source_topic": m.topic(),
                         "source_partition": str(m.partition()), "source_offset": str(m.offset())},
            )
        if poison and self.dlq.flush(30):
            raise KafkaException("DLQ delivery timed out")  # offsets not committed -> replay

        # Commit the next offset to read, per partition, synchronously.
        last: dict[tuple[str, int], int] = {}
        for d in batch:
            key = (d.msg.topic(), d.msg.partition())
            last[key] = max(last.get(key, -1), d.msg.offset())
        self.consumer.commit(
            offsets=[TopicPartition(t, p, o + 1) for (t, p), o in last.items()], asynchronous=False)

        self.ingested_total += len(batch) - len(poison)
        self.dead_lettered_total += len(poison)
        if poison:
            log.warning("dead-lettered messages", extra={"count": len(poison), "first_error": poison[0].error})
        return len(batch)

    def _write(self, batch: list[Decoded]) -> None:
        if self.conn.broken or self.conn.closed:
            self.conn = connect(self.s.warehouse_dsn, application_name="paylake-ingestor")
        good = [d for d in batch if d.payload is not None]
        bad = [d for d in batch if d.payload is None]
        with self.conn.transaction(), self.conn.cursor() as cur:
            if good:
                cur.executemany(
                    """INSERT INTO bronze.raw_events
                           (topic, kafka_partition, kafka_offset, message_key, event_id, payload, kafka_timestamp)
                       VALUES (%s, %s, %s, %s, %s, %s, %s)
                       ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING""",
                    [(d.msg.topic(), d.msg.partition(), d.msg.offset(),
                      d.msg.key().decode("utf-8", "replace") if d.msg.key() else None,
                      str(d.payload.get("event_id"))[:64] if d.payload.get("event_id") is not None else None,
                      Jsonb(d.payload), _ts(d.msg)) for d in good],
                )
            if bad:
                cur.executemany(
                    """INSERT INTO ops.dead_letters (topic, kafka_partition, kafka_offset, message_key, raw_value, error)
                       VALUES (%s, %s, %s, %s, %s, %s)
                       ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING""",
                    [(d.msg.topic(), d.msg.partition(), d.msg.offset(),
                      d.msg.key().decode("utf-8", "replace") if d.msg.key() else None,
                      d.msg.value(), d.error) for d in bad],
                )
            self._heartbeat(cur)

    def _heartbeat(self, cur=None) -> None:
        sql = """INSERT INTO ops.heartbeats (component, beat_at, details)
                 VALUES ('ingestor', clock_timestamp(), %s)
                 ON CONFLICT (component) DO UPDATE SET beat_at = EXCLUDED.beat_at, details = EXCLUDED.details"""
        details = Jsonb({"ingested_total": self.ingested_total, "dead_lettered_total": self.dead_lettered_total})
        if cur is not None:
            cur.execute(sql, (details,))
            return
        try:
            with self.conn.transaction():
                self.conn.execute(sql, (details,))
        except Exception as exc:  # a heartbeat must never take the ingestor down
            log.warning("heartbeat failed", extra={"error": repr(exc)})

    # ------------------------------------------------------------------ loop
    def run_forever(self) -> None:
        ensure_topics(self.s.kafka_bootstrap, self.s.source_topics + [self.s.dlq_topic],
                      self.s.topic_partitions)
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "_running", False))
        self.subscribe()
        log.info("ingestor started", extra={"topics": self.s.source_topics, "group": self.s.consumer_group})
        last_report = time.monotonic()
        try:
            while self._running:
                # Errors that survive `retry` propagate: the process exits WITHOUT committing offsets
                # and the restart policy resumes from the last committed offset.
                self.run_once()
                if time.monotonic() - last_report >= 10:
                    log.info("ingestor progress", extra={"ingested_total": self.ingested_total,
                                                         "dead_lettered_total": self.dead_lettered_total})
                    last_report = time.monotonic()
        finally:
            self.consumer.close()  # leave the group cleanly so partitions rebalance at once
            log.info("ingestor stopped", extra={"ingested_total": self.ingested_total})

    def close(self) -> None:
        self.consumer.close()
        self.conn.close()
