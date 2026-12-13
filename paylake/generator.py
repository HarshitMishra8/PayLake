r"""Synthetic TrueLedger traffic.

`SourceWriter` plays the role of TrueLedger's application service: each business operation updates
the `payments` table and inserts its outbox event in ONE transaction (the transactional outbox
pattern). `Generator` drives realistic payment lifecycles through it:

    created (PENDING) --> SUCCEEDED --(5%)--> PARTIALLY_REFUNDED / REFUNDED
                      \-> FAILED (failure_code depends on method, amount and merchant risk)

`FaultInjector` simulates a buggy upstream publisher by writing invalid events straight into the
outbox (the payments table is untouched), so data-quality checks have something real to catch.
All randomness is seeded: the same seed produces the same payments, amounts and outcomes.
"""

from __future__ import annotations

import hashlib
import heapq
import logging
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

log = logging.getLogger(__name__)

COUNTRY_CURRENCY = {"IN": "INR", "US": "USD", "GB": "GBP", "SG": "SGD", "AE": "AED", "DE": "EUR"}
COUNTRY_WEIGHTS = {"IN": 80, "US": 8, "GB": 4, "SG": 3, "AE": 3, "DE": 2}
CATEGORIES = ["grocery", "electronics", "travel", "food_delivery", "fashion", "utilities", "gaming", "education"]
METHOD_WEIGHTS = {"UPI": 50, "CARD": 30, "NETBANKING": 10, "WALLET": 10}
BASE_FAILURE = {"CARD": 0.08, "UPI": 0.10, "NETBANKING": 0.15, "WALLET": 0.06}
FAILURE_CODES = {
    "CARD": ["CARD_DECLINED", "INSUFFICIENT_FUNDS", "EXPIRED_CARD", "RISK_REJECTED"],
    "UPI": ["UPI_PIN_INVALID", "BANK_TIMEOUT", "INSUFFICIENT_FUNDS"],
    "NETBANKING": ["BANK_TIMEOUT", "AUTH_FAILED"],
    "WALLET": ["INSUFFICIENT_FUNDS", "RISK_REJECTED"],
}
_ADJ = ["Blue", "Silver", "Rapid", "Green", "Golden", "Urban", "Bright", "Coastal", "Prime", "Lotus"]
_NOUN = ["Harbor", "Peak", "Field", "Bridge", "Orbit", "River", "Grove", "Summit", "Market", "Lane"]


def _json_ready(row: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in row.items():
        if isinstance(v, uuid.UUID):
            out[k] = str(v)
        elif isinstance(v, datetime):
            out[k] = v.isoformat()
        else:
            out[k] = v
    return out


def payment_payload(row: dict[str, Any]) -> dict[str, Any]:
    p = _json_ready(row)
    p["payment_id"] = p.pop("id")
    return p


def merchant_payload(row: dict[str, Any]) -> dict[str, Any]:
    p = _json_ready(row)
    p["merchant_id"] = p.pop("id")
    return p


class SourceWriter:
    """TrueLedger-style service layer: state change + outbox row in the same transaction."""

    def __init__(self, conn: psycopg.Connection):
        self.conn = conn

    def _outbox(self, aggregate_type: str, aggregate_id: Any, version: int, event_type: str,
                payload: dict[str, Any]) -> None:
        # Last statement before COMMIT: occurred_at = clock_timestamp() ~ commit time.
        self.conn.execute(
            """INSERT INTO outbox_events (aggregate_type, aggregate_id, aggregate_version, event_type, payload)
               VALUES (%s, %s, %s, %s, %s)""",
            (aggregate_type, aggregate_id, version, event_type, Jsonb(payload)),
        )

    def register_merchant(self, name: str, category: str, country: str) -> dict[str, Any]:
        with self.conn.transaction():
            row = self.conn.execute(
                "INSERT INTO merchants (name, category, country) VALUES (%s, %s, %s) RETURNING *",
                (name, category, country),
            ).fetchone()
            self._outbox("merchant", row["id"], row["version"], "merchant.registered", merchant_payload(row))
        return row

    def create_customers(self, countries: list[str]) -> list[uuid.UUID]:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.executemany("INSERT INTO customers (country) VALUES (%s) RETURNING id",
                            [(c,) for c in countries], returning=True)
            ids = []
            while True:
                ids.append(cur.fetchone()["id"])
                if not cur.nextset():
                    break
        return ids

    def create_payment(self, merchant_id: Any, customer_id: Any, amount_minor: int, currency: str,
                       method: str) -> dict[str, Any]:
        with self.conn.transaction():
            row = self.conn.execute(
                """INSERT INTO payments (merchant_id, customer_id, amount_minor, currency, payment_method,
                                         created_at, updated_at)
                   VALUES (%s, %s, %s, %s, %s, clock_timestamp(), clock_timestamp()) RETURNING *""",
                (merchant_id, customer_id, amount_minor, currency, method),
            ).fetchone()
            self._outbox("payment", row["id"], row["version"], "payment.created", payment_payload(row))
        return row

    def _transition(self, payment_id: Any, event_type: str, set_sql: str, params: tuple,
                    expected: tuple[str, ...]) -> dict[str, Any] | None:
        with self.conn.transaction():
            row = self.conn.execute(
                f"""UPDATE payments SET {set_sql}, version = version + 1, updated_at = clock_timestamp()
                    WHERE id = %s AND status = ANY(%s) RETURNING *""",
                (*params, payment_id, list(expected)),
            ).fetchone()
            if row is None:  # lost a race or invalid transition: nothing changes, nothing is published
                return None
            self._outbox("payment", row["id"], row["version"], event_type, payment_payload(row))
        return row

    def mark_succeeded(self, payment_id: Any) -> dict[str, Any] | None:
        return self._transition(payment_id, "payment.succeeded", "status = 'SUCCEEDED'", (), ("PENDING",))

    def mark_failed(self, payment_id: Any, failure_code: str) -> dict[str, Any] | None:
        return self._transition(payment_id, "payment.failed", "status = 'FAILED', failure_code = %s",
                                (failure_code,), ("PENDING",))

    def refund(self, payment_id: Any, amount_minor: int) -> dict[str, Any] | None:
        return self._transition(
            payment_id, "payment.refunded",
            """refunded_minor = refunded_minor + %s,
               status = CASE WHEN refunded_minor + %s = amount_minor THEN 'REFUNDED'
                             ELSE 'PARTIALLY_REFUNDED' END""",
            (amount_minor, amount_minor), ("SUCCEEDED", "PARTIALLY_REFUNDED"),
        )


@dataclass
class Merchant:
    id: uuid.UUID
    currency: str
    risk: float  # multiplier on the failure probability


def merchant_risk(merchant_id: uuid.UUID) -> float:
    """Deterministic per-merchant risk in [0.5, 2.5): stable across generator restarts."""
    h = int(hashlib.sha256(merchant_id.bytes).hexdigest()[:8], 16) / 0xFFFFFFFF
    return 0.5 + 2.0 * h


@dataclass
class GeneratorConfig:
    rate: float = 50.0              # new payments per second; 0 = as fast as possible
    duration_s: float = 0.0         # 0 = run until stopped (or until `payments` reached)
    payments: int = 0               # stop after this many payments; 0 = no limit
    merchants: int = 40
    customers: int = 2000
    refund_rate: float = 0.05
    invalid_rate: float = 0.0       # probability, per payment, of also injecting one invalid event
    resolve_delay_s: tuple[float, float] = (0.05, 1.0)
    refund_delay_s: tuple[float, float] = (0.5, 3.0)
    seed: int = 42


@dataclass(order=True)
class _Scheduled:
    due: float
    seq: int
    action: str = field(compare=False)
    payment: dict[str, Any] = field(compare=False)


@dataclass
class GeneratorStats:
    payments: int = 0
    events: int = 0
    succeeded: int = 0
    failed: int = 0
    refunds: int = 0
    injected: list[str] = field(default_factory=list)  # event_ids of injected invalid events


class Generator:
    def __init__(self, conn: psycopg.Connection, cfg: GeneratorConfig):
        self.conn = conn
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.writer = SourceWriter(conn)
        self.faults = FaultInjector(conn, random.Random(cfg.seed + 1))
        self.stats = GeneratorStats()
        self.merchants: list[Merchant] = []
        self.customers: list[uuid.UUID] = []
        self._heap: list[_Scheduled] = []
        self._seq = 0

    # ------------------------------------------------------------------ reference data
    def ensure_reference_data(self) -> None:
        existing = self.conn.execute("SELECT id, country FROM merchants ORDER BY id").fetchall()
        countries = list(COUNTRY_WEIGHTS)
        weights = list(COUNTRY_WEIGHTS.values())
        for i in range(len(existing), self.cfg.merchants):
            country = self.rng.choices(countries, weights)[0]
            name = f"{self.rng.choice(_ADJ)} {self.rng.choice(_NOUN)} {i:03d}"
            row = self.writer.register_merchant(name, self.rng.choice(CATEGORIES), country)
            existing.append({"id": row["id"], "country": row["country"]})
            self.stats.events += 1
        self.merchants = [Merchant(r["id"], COUNTRY_CURRENCY[r["country"]], merchant_risk(r["id"]))
                          for r in existing]
        self.customers = [r["id"] for r in self.conn.execute("SELECT id FROM customers ORDER BY id")]
        missing = self.cfg.customers - len(self.customers)
        if missing > 0:
            self.customers += self.writer.create_customers(
                [self.rng.choices(countries, weights)[0] for _ in range(missing)])

    # ------------------------------------------------------------------ lifecycle steps
    def _amount(self, currency: str) -> int:
        # Log-normal ticket size; INR median ~ Rs 600, other currencies ~ 25 units. Integer minor units.
        median_major = 600 if currency == "INR" else 25
        return max(100, int(self.rng.lognormvariate(0, 1.0) * median_major * 100))

    def _create(self) -> dict[str, Any]:
        m = self.rng.choice(self.merchants)
        method = self.rng.choices(list(METHOD_WEIGHTS), list(METHOD_WEIGHTS.values()))[0]
        row = self.writer.create_payment(m.id, self.rng.choice(self.customers),
                                         self._amount(m.currency), m.currency, method)
        row["_risk"] = m.risk
        self.stats.payments += 1
        self.stats.events += 1
        return row

    def _failure_probability(self, p: dict[str, Any]) -> float:
        prob = BASE_FAILURE[p["payment_method"]] * p["_risk"]
        large = 500_000 if p["currency"] == "INR" else 20_000  # Rs 5,000 / 200 units
        if p["amount_minor"] > large:
            prob += 0.08
        return min(prob, 0.9)

    def _resolve(self, p: dict[str, Any]) -> dict[str, Any] | None:
        if self.rng.random() < self._failure_probability(p):
            row = self.writer.mark_failed(p["id"], self.rng.choice(FAILURE_CODES[p["payment_method"]]))
            self.stats.failed += row is not None
            self.stats.events += row is not None
            return None
        row = self.writer.mark_succeeded(p["id"])
        if row is None:
            return None
        self.stats.succeeded += 1
        self.stats.events += 1
        row["_risk"] = p["_risk"]
        return row if self.rng.random() < self.cfg.refund_rate else None

    def _refund(self, p: dict[str, Any]) -> None:
        full = self.rng.random() < 0.6
        amount = p["amount_minor"] if full else max(1, p["amount_minor"] * self.rng.randint(10, 90) // 100)
        if self.writer.refund(p["id"], amount) is not None:
            self.stats.refunds += 1
            self.stats.events += 1

    def _maybe_inject(self) -> None:
        if self.cfg.invalid_rate and self.rng.random() < self.cfg.invalid_rate:
            self.stats.injected.append(self.faults.inject_random())
            self.stats.events += 1

    def _schedule(self, delay: float, action: str, payment: dict[str, Any]) -> None:
        self._seq += 1
        heapq.heappush(self._heap, _Scheduled(time.monotonic() + delay, self._seq, action, payment))

    # ------------------------------------------------------------------ drivers
    def run_burst(self, payments: int) -> GeneratorStats:
        """As fast as possible, each payment's lifecycle back to back (backlog / throughput tests)."""
        for _ in range(payments):
            p = self._create()
            self._maybe_inject()
            refundable = self._resolve(p)
            if refundable is not None:
                self._refund(refundable)
        return self.stats

    def run_paced(self, stop: Any = None) -> GeneratorStats:
        """Open-loop arrivals at `rate` payments/s; resolutions and refunds happen after realistic delays."""
        cfg = self.cfg
        interval = 1.0 / cfg.rate
        start = next_arrival = time.monotonic()
        last_log = start
        while True:
            now = time.monotonic()
            arriving = (not cfg.duration_s or now - start < cfg.duration_s) and \
                       (not cfg.payments or self.stats.payments < cfg.payments) and \
                       not (stop and stop.is_set())
            while arriving and next_arrival <= now:
                p = self._create()
                self._maybe_inject()
                self._schedule(self.rng.uniform(*cfg.resolve_delay_s), "resolve", p)
                next_arrival += interval
                if cfg.payments and self.stats.payments >= cfg.payments:
                    break
            while self._heap and self._heap[0].due <= now:
                item = heapq.heappop(self._heap)
                if item.action == "resolve":
                    refundable = self._resolve(item.payment)
                    if refundable is not None:
                        self._schedule(self.rng.uniform(*cfg.refund_delay_s), "refund", refundable)
                else:
                    self._refund(item.payment)
            if not arriving and not self._heap:
                return self.stats
            if now - last_log >= 10:
                log.info("generator progress", extra=vars(self.stats) | {"injected": len(self.stats.injected)})
                last_log = now
            wake = min(next_arrival if arriving else float("inf"),
                       self._heap[0].due if self._heap else float("inf"))
            time.sleep(max(0.0, min(wake - time.monotonic(), 0.05)))


class FaultInjector:
    """Writes deliberately invalid events into the outbox, bypassing the payments table."""

    KINDS = ("negative_amount", "missing_field", "bad_currency", "amount_as_string",
             "refund_exceeds_amount", "status_mismatch", "unknown_merchant", "invalid_transition")

    def __init__(self, conn: psycopg.Connection, rng: random.Random):
        self.conn = conn
        self.rng = rng

    def _valid_template(self) -> dict[str, Any] | None:
        # UUIDv7 keys are time-ordered: this is the newest payment, found by an index scan.
        row = self.conn.execute("SELECT * FROM payments ORDER BY id DESC LIMIT 1").fetchone()
        return payment_payload(row) if row else None

    def inject(self, kind: str) -> str:
        base = self._valid_template()
        if base is None:
            raise RuntimeError("fault injection needs at least one existing payment")
        fresh_id = str(uuid.uuid4())
        p = dict(base, payment_id=fresh_id, version=1, status="PENDING", failure_code=None,
                 refunded_minor=0)
        event_type, version = "payment.created", 1
        if kind == "negative_amount":
            p["amount_minor"] = -abs(p["amount_minor"])
        elif kind == "missing_field":
            del p["merchant_id"]
        elif kind == "bad_currency":
            p["currency"] = "rupees"
        elif kind == "amount_as_string":
            p["amount_minor"] = f"{p['amount_minor'] / 100:.2f}"
        elif kind == "refund_exceeds_amount":
            event_type = "payment.refunded"
            p.update(status="REFUNDED", refunded_minor=p["amount_minor"] + 1)
        elif kind == "status_mismatch":
            event_type = "payment.succeeded"  # but status still says PENDING
        elif kind == "unknown_merchant":
            p["merchant_id"] = str(uuid.uuid4())
        elif kind == "invalid_transition":
            failed = self.conn.execute(
                "SELECT * FROM payments WHERE status = 'FAILED' ORDER BY id DESC LIMIT 1").fetchone()
            if failed is None:
                return self.inject("negative_amount")
            # A terminal FAILED payment "succeeds" later: FAILED -> SUCCEEDED is impossible.
            p = payment_payload(failed)
            version = p["version"] = failed["version"] + 1
            p.update(status="SUCCEEDED", failure_code=None)
            event_type = "payment.succeeded"
        else:
            raise ValueError(kind)
        with self.conn.transaction():
            row = self.conn.execute(
                """INSERT INTO outbox_events (aggregate_type, aggregate_id, aggregate_version, event_type, payload)
                   VALUES ('payment', %s, %s, %s, %s) RETURNING event_id""",
                (p.get("payment_id", fresh_id), version, event_type, Jsonb(p)),
            ).fetchone()
        return str(row["event_id"])

    def inject_random(self) -> str:
        return self.inject(self.rng.choice(self.KINDS))
