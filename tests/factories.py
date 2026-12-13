"""Builders for realistic envelopes and bronze frames (no infrastructure needed)."""

from __future__ import annotations

import copy
import uuid
from datetime import UTC, datetime, timedelta

import pandas as pd

T0 = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
MERCHANT = "0190f3a2-0000-7000-8000-000000000001"
CUSTOMER = "0190f3a2-0000-7000-8000-0000000000c1"


def payment_envelope(version: int = 1, status: str = "PENDING", *, payment_id: str | None = None,
                     amount: int = 125_000, refunded: int = 0, failure_code: str | None = None,
                     event_type: str | None = None, minutes: int = 0) -> dict:
    payment_id = payment_id or str(uuid.uuid4())
    event_type = event_type or {
        "PENDING": "payment.created", "SUCCEEDED": "payment.succeeded", "FAILED": "payment.failed",
        "REFUNDED": "payment.refunded", "PARTIALLY_REFUNDED": "payment.refunded"}[status]
    ts = (T0 + timedelta(minutes=minutes)).isoformat()
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "source": "trueledger",
        "aggregate_type": "payment",
        "aggregate_id": payment_id,
        "aggregate_version": version,
        "occurred_at": ts,
        "published_at": ts,
        "payload": {
            "payment_id": payment_id, "merchant_id": MERCHANT, "customer_id": CUSTOMER,
            "amount_minor": amount, "refunded_minor": refunded, "currency": "INR",
            "payment_method": "UPI", "status": status, "failure_code": failure_code,
            "version": version, "created_at": T0.isoformat(), "updated_at": ts,
        },
    }


def merchant_envelope(merchant_id: str = MERCHANT) -> dict:
    return {
        "event_id": str(uuid.uuid4()), "event_type": "merchant.registered", "schema_version": 1,
        "source": "trueledger", "aggregate_type": "merchant", "aggregate_id": merchant_id,
        "aggregate_version": 1, "occurred_at": T0.isoformat(), "published_at": T0.isoformat(),
        "payload": {"merchant_id": merchant_id, "name": "Blue Harbor 001", "category": "grocery",
                    "country": "IN", "version": 1, "created_at": T0.isoformat()},
    }


def bronze_frame(envelopes: list[dict]) -> pd.DataFrame:
    return pd.DataFrame({
        "bronze_id": range(1, len(envelopes) + 1),
        "topic": ["trueledger.payments.v1"] * len(envelopes),
        "payload": [copy.deepcopy(e) for e in envelopes],
        "ingested_at": [T0] * len(envelopes),
        "kafka_timestamp": [T0] * len(envelopes),
    })
