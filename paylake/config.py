"""Runtime configuration, read once from environment variables.

Every setting has a local-development default except credentials, which must come from the
environment (Docker Compose passes them from `.env`). Host-side tools load `.env` themselves so the
CLI, tests and benchmark see the same values as the containers.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote


def load_dotenv(path: str | Path = ".env") -> None:
    """Minimal .env loader: KEY=VALUE lines, '#' comments. Never overrides variables already set."""
    p = Path(path)
    if not p.is_file():
        return
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"missing required environment variable {name} (see .env.example)")
    return value


def _dsn(prefix: str, default_port: str) -> str:
    """Build a libpq URL from PREFIX_USER/PASSWORD/HOST/PORT/NAME, or use PREFIX_URL if given."""
    if url := os.environ.get(f"{prefix}_URL"):
        return url
    user = quote(_env(f"{prefix}_USER"), safe="")
    password = quote(_env(f"{prefix}_PASSWORD"), safe="")
    host = _env(f"{prefix}_HOST", "localhost")
    port = _env(f"{prefix}_PORT", default_port)
    name = _env(f"{prefix}_NAME")
    return f"postgresql://{user}:{password}@{host}:{port}/{name}"


@dataclass(frozen=True)
class Settings:
    source_dsn: str
    warehouse_dsn: str
    kafka_bootstrap: str
    topic_prefix: str
    topic_partitions: int
    consumer_group: str
    consumer_instance_id: str | None
    consumer_session_timeout_ms: int
    relay_batch_size: int
    relay_poll_interval_s: float
    ingest_batch_size: int
    ingest_poll_timeout_s: float
    transform_batch_size: int
    transform_interval_s: float
    quarantine_max_attempts: int
    max_retries: int
    freshness_warn_s: float
    freshness_critical_s: float
    heartbeat_critical_s: float
    monitor_interval_s: float

    @property
    def payments_topic(self) -> str:
        return f"{self.topic_prefix}trueledger.payments.v1"

    @property
    def merchants_topic(self) -> str:
        return f"{self.topic_prefix}trueledger.merchants.v1"

    @property
    def dlq_topic(self) -> str:
        return f"{self.topic_prefix}paylake.dlq.v1"

    @property
    def source_topics(self) -> list[str]:
        return [self.payments_topic, self.merchants_topic]

    def topic_for(self, aggregate_type: str) -> str:
        return {"payment": self.payments_topic, "merchant": self.merchants_topic}[aggregate_type]

    @classmethod
    def from_env(cls) -> Settings:
        load_dotenv()
        return cls(
            source_dsn=_dsn("SOURCE_DB", "5433"),
            warehouse_dsn=_dsn("WAREHOUSE_DB", "5434"),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            topic_prefix=_env("KAFKA_TOPIC_PREFIX", ""),
            topic_partitions=int(_env("KAFKA_TOPIC_PARTITIONS", "3")),
            consumer_group=_env("KAFKA_CONSUMER_GROUP", "paylake-bronze-ingestor"),
            # Static group membership (KIP-345): a restarted consumer with the same instance id takes
            # back its partitions at once instead of waiting for the old member's session to expire.
            # Must be unique per running ingestor; unset = dynamic membership.
            consumer_instance_id=os.environ.get("KAFKA_GROUP_INSTANCE_ID") or None,
            consumer_session_timeout_ms=int(_env("KAFKA_SESSION_TIMEOUT_MS", "10000")),
            relay_batch_size=int(_env("RELAY_BATCH_SIZE", "500")),
            relay_poll_interval_s=float(_env("RELAY_POLL_INTERVAL_SECONDS", "0.1")),
            ingest_batch_size=int(_env("INGEST_BATCH_SIZE", "1000")),
            # consume() returns when the batch is full OR this timeout passes: it bounds the latency
            # added by ingestion batching under light load.
            ingest_poll_timeout_s=float(_env("INGEST_POLL_TIMEOUT_SECONDS", "0.2")),
            transform_batch_size=int(_env("TRANSFORM_BATCH_SIZE", "5000")),
            transform_interval_s=float(_env("TRANSFORM_INTERVAL_SECONDS", "0.2")),
            quarantine_max_attempts=int(_env("QUARANTINE_MAX_ATTEMPTS", "20")),
            max_retries=int(_env("MAX_RETRIES", "5")),
            freshness_warn_s=float(_env("FRESHNESS_SLA_WARN_SECONDS", "30")),
            freshness_critical_s=float(_env("FRESHNESS_SLA_CRITICAL_SECONDS", "120")),
            heartbeat_critical_s=float(_env("HEARTBEAT_CRITICAL_SECONDS", "60")),
            monitor_interval_s=float(_env("MONITOR_INTERVAL_SECONDS", "10")),
        )
