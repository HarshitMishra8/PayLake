"""Contract file <-> code agreement, decoding, retry, config and SLA classification."""

from __future__ import annotations

import json
import os
import random
import uuid
from datetime import UTC, datetime
from pathlib import Path

import jsonschema
import pytest

from paylake import contracts
from paylake.config import Settings, load_dotenv
from paylake.generator import FaultInjector, merchant_payload, merchant_risk, payment_payload
from paylake.ingest import decode
from paylake.monitor import classify
from paylake.retry import backoff_delay, retry
from tests.factories import merchant_envelope, payment_envelope

SCHEMA = json.loads((Path(__file__).parents[2] / "contracts" / "payment-events.v1.schema.json").read_text())
VALIDATOR = jsonschema.Draft202012Validator(SCHEMA, format_checker=jsonschema.FormatChecker())


# --------------------------------------------------------------------------- contract
def test_schema_enums_match_code():
    props = SCHEMA["$defs"]["payment"]["properties"]
    assert set(props["currency"]["enum"]) == contracts.CURRENCIES
    assert set(props["payment_method"]["enum"]) == contracts.PAYMENT_METHODS
    assert set(props["status"]["enum"]) == contracts.STATUSES
    assert set(SCHEMA["properties"]["event_type"]["enum"]) == contracts.EVENT_TYPES
    assert tuple(SCHEMA["$defs"]["payment"]["required"]) == contracts.PAYMENT_PAYLOAD_FIELDS
    assert tuple(SCHEMA["$defs"]["merchant"]["required"]) == contracts.MERCHANT_PAYLOAD_FIELDS


def test_relay_envelope_from_generator_rows_is_schema_valid():
    now = datetime.now(UTC)
    pay_row = {"id": uuid.uuid4(), "merchant_id": uuid.uuid4(), "customer_id": uuid.uuid4(),
               "amount_minor": 50_000, "refunded_minor": 0, "currency": "INR", "payment_method": "CARD",
               "status": "PENDING", "failure_code": None, "version": 1, "created_at": now, "updated_at": now}
    m_row = {"id": uuid.uuid4(), "name": "Prime Lane 007", "category": "travel", "country": "IN",
             "version": 1, "created_at": now}
    for agg, payload, etype in (("payment", payment_payload(pay_row), "payment.created"),
                                ("merchant", merchant_payload(m_row), "merchant.registered")):
        outbox = {"event_id": uuid.uuid4(), "event_type": etype, "aggregate_type": agg,
                  "aggregate_id": payload[f"{agg}_id"], "aggregate_version": 1, "occurred_at": now,
                  "payload": payload}
        env = json.loads(contracts.encode(contracts.build_envelope(outbox, now)))
        VALIDATOR.validate(env)


@pytest.mark.parametrize("envelope", [payment_envelope(), merchant_envelope(),
                                      payment_envelope(1, "FAILED", failure_code="BANK_TIMEOUT")])
def test_test_factories_follow_the_contract(envelope):
    VALIDATOR.validate(envelope)


@pytest.mark.parametrize("kind", ["negative_amount", "missing_field", "bad_currency", "amount_as_string"])
def test_schema_also_rejects_injected_faults(kind):
    """The JSON Schema and the Pandas checks must agree on what is invalid."""
    e = payment_envelope()
    p = e["payload"]
    {"negative_amount": lambda: p.update(amount_minor=-5), "missing_field": lambda: p.pop("merchant_id"),
     "bad_currency": lambda: p.update(currency="rupees"),
     "amount_as_string": lambda: p.update(amount_minor="12.50")}[kind]()
    assert list(VALIDATOR.iter_errors(e))


def test_fault_kinds_are_documented():
    assert len(FaultInjector.KINDS) == len(set(FaultInjector.KINDS)) == 8


@pytest.mark.parametrize(("prev", "new", "ok"), [
    ("PENDING", "SUCCEEDED", True), ("PENDING", "FAILED", True), ("PENDING", "REFUNDED", True),
    ("SUCCEEDED", "PARTIALLY_REFUNDED", True), ("PARTIALLY_REFUNDED", "PARTIALLY_REFUNDED", True),
    ("FAILED", "SUCCEEDED", False), ("REFUNDED", "SUCCEEDED", False), ("SUCCEEDED", "PENDING", False),
    ("SUCCEEDED", "FAILED", False),
])
def test_state_machine(prev, new, ok):
    assert contracts.is_transition_allowed(prev, new) is ok


def test_merchant_risk_is_deterministic_and_bounded():
    m = uuid.UUID("0190f3a2-0000-7000-8000-000000000001")
    assert merchant_risk(m) == merchant_risk(m)
    assert 0.5 <= merchant_risk(m) < 2.5


# --------------------------------------------------------------------------- ingest decode
@pytest.mark.parametrize(("raw", "fragment"), [
    (None, "tombstone"), (b"\xff\xfe", "not UTF-8"), (b"{nope", "not JSON"),
    (b"[1,2]", "expected an object"), (b'{"a": "x\\u0000y"}', "NUL"),
])
def test_decode_rejects_poison(raw, fragment):
    payload, error = decode(raw)
    assert payload is None and fragment in error


def test_decode_accepts_object():
    assert decode(b'{"event_id": "x"}') == ({"event_id": "x"}, None)


# --------------------------------------------------------------------------- retry
def test_retry_eventually_succeeds():
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("transient")
        return "ok"

    assert retry(flaky, attempts=5, sleep=lambda _: None) == "ok"
    assert len(calls) == 3


def test_retry_gives_up_and_reraises():
    def always():
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        retry(always, attempts=3, sleep=lambda _: None)


def test_retry_does_not_catch_unlisted_errors():
    def bug():
        raise KeyError("bug")

    with pytest.raises(KeyError):
        retry(bug, attempts=3, retry_on=(ConnectionError,), sleep=lambda _: None)


def test_backoff_is_capped_and_non_negative():
    rng = random.Random(1)
    delays = [backoff_delay(a, base=0.5, cap=4.0, rng=rng) for a in range(1, 20)]
    assert all(0 <= d <= 4.0 for d in delays)


# --------------------------------------------------------------------------- config
def test_dsn_quotes_special_characters(monkeypatch):
    for prefix in ("SOURCE_DB", "WAREHOUSE_DB"):
        monkeypatch.setenv(f"{prefix}_USER", "u")
        monkeypatch.setenv(f"{prefix}_PASSWORD", "p@ss:w/rd")
        monkeypatch.setenv(f"{prefix}_NAME", "db")
        monkeypatch.delenv(f"{prefix}_URL", raising=False)
    s = Settings.from_env()
    assert "p%40ss%3Aw%2Frd@" in s.source_dsn
    assert s.payments_topic.endswith("trueledger.payments.v1")


def test_missing_credentials_fail_loudly(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # no .env here
    for k in list(os.environ):
        if k.startswith(("SOURCE_DB_", "WAREHOUSE_DB_")):
            monkeypatch.delenv(k)
    with pytest.raises(RuntimeError, match="SOURCE_DB_USER"):
        Settings.from_env()


def test_dotenv_never_overrides_existing(monkeypatch, tmp_path):
    env = tmp_path / ".env"
    env.write_text("# comment\nPAYLAKE_T1=from_file\nPAYLAKE_T2='quoted'\n")
    monkeypatch.setenv("PAYLAKE_T1", "from_env")
    monkeypatch.delenv("PAYLAKE_T2", raising=False)
    load_dotenv(env)
    assert os.environ["PAYLAKE_T1"] == "from_env"
    assert os.environ["PAYLAKE_T2"] == "quoted"


# --------------------------------------------------------------------------- SLA
@pytest.mark.parametrize(("value", "expected"), [(None, "OK"), (0, "OK"), (29.9, "OK"), (30, "WARN"),
                                                 (119, "WARN"), (120, "CRITICAL")])
def test_sla_classification(value, expected):
    assert classify(value, warn=30, critical=120) == expected


def test_static_group_membership_is_opt_in(monkeypatch):
    for prefix in ("SOURCE_DB", "WAREHOUSE_DB"):
        for k, v in (("USER", "u"), ("PASSWORD", "p"), ("NAME", "db")):
            monkeypatch.setenv(f"{prefix}_{k}", v)
    monkeypatch.delenv("KAFKA_GROUP_INSTANCE_ID", raising=False)
    assert Settings.from_env().consumer_instance_id is None
    monkeypatch.setenv("KAFKA_GROUP_INSTANCE_ID", "ingestor-1")
    s = Settings.from_env()
    assert s.consumer_instance_id == "ingestor-1"
    assert s.consumer_session_timeout_ms == 10000
