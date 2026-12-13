"""The TrueLedger -> PayLake event contract (v1), in code.

`contracts/payment-events.v1.schema.json` is the language-neutral version of the same contract, and
tests check that both agree. Every Kafka message value is a JSON *envelope*:

    {
      "event_id": "<uuid>",            # unique per event; the deduplication key
      "event_type": "payment.created",
      "schema_version": 1,
      "source": "trueledger",
      "aggregate_type": "payment",
      "aggregate_id": "<uuid>",        # also the Kafka message key -> per-payment ordering
      "aggregate_version": 1,          # increments by one on every change of the aggregate
      "occurred_at": "<RFC 3339>",     # source commit time
      "published_at": "<RFC 3339>",    # set by the relay
      "payload": { ...full state of the aggregate after the change... }
    }

Money is always an integer number of minor units (paise, cents) plus an ISO-4217 currency code.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

SCHEMA_VERSION = 1
SOURCE = "trueledger"

PAYMENT_EVENT_TYPES = {
    "payment.created": {"PENDING"},
    "payment.succeeded": {"SUCCEEDED"},
    "payment.failed": {"FAILED"},
    "payment.refunded": {"PARTIALLY_REFUNDED", "REFUNDED"},
}
MERCHANT_EVENT_TYPES = {"merchant.registered"}
EVENT_TYPES = set(PAYMENT_EVENT_TYPES) | MERCHANT_EVENT_TYPES

STATUSES = {"PENDING", "SUCCEEDED", "FAILED", "PARTIALLY_REFUNDED", "REFUNDED"}
PAYMENT_METHODS = {"CARD", "UPI", "NETBANKING", "WALLET"}
CURRENCIES = {"INR", "USD", "EUR", "GBP", "SGD", "AED"}
SUCCESS_STATUSES = {"SUCCEEDED", "PARTIALLY_REFUNDED", "REFUNDED"}

# Which statuses a payment may move to, directly or after missed intermediate versions.
# Reachability (not single steps) because consumers may see v1 and v3 before v2 arrives.
REACHABLE: dict[str, set[str]] = {
    "PENDING": {"SUCCEEDED", "FAILED", "PARTIALLY_REFUNDED", "REFUNDED"},
    "SUCCEEDED": {"PARTIALLY_REFUNDED", "REFUNDED"},
    "PARTIALLY_REFUNDED": {"PARTIALLY_REFUNDED", "REFUNDED"},
    "FAILED": set(),
    "REFUNDED": set(),
}

# Payment fields that may never change after creation.
IMMUTABLE_PAYMENT_FIELDS = ("merchant_id", "customer_id", "amount_minor", "currency", "payment_method")

ENVELOPE_FIELDS = (
    "event_id", "event_type", "schema_version", "source", "aggregate_type",
    "aggregate_id", "aggregate_version", "occurred_at", "payload",
)
PAYMENT_PAYLOAD_FIELDS = (
    "payment_id", "merchant_id", "customer_id", "amount_minor", "refunded_minor", "currency",
    "payment_method", "status", "failure_code", "version", "created_at", "updated_at",
)
MERCHANT_PAYLOAD_FIELDS = ("merchant_id", "name", "category", "country", "version", "created_at")


def is_transition_allowed(previous: str, new: str) -> bool:
    return new in REACHABLE.get(previous, set())


def _iso(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


def build_envelope(outbox_row: dict[str, Any], published_at: datetime) -> dict[str, Any]:
    """Turn a source outbox row into the wire envelope (used by the relay)."""
    return {
        "event_id": str(outbox_row["event_id"]),
        "event_type": outbox_row["event_type"],
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "aggregate_type": outbox_row["aggregate_type"],
        "aggregate_id": str(outbox_row["aggregate_id"]),
        "aggregate_version": outbox_row["aggregate_version"],
        "occurred_at": _iso(outbox_row["occurred_at"]),
        "published_at": _iso(published_at),
        "payload": outbox_row["payload"],
    }


def encode(envelope: dict[str, Any]) -> bytes:
    return json.dumps(envelope, separators=(",", ":"), default=_iso).encode()
