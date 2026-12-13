"""Silver data-quality checks: each rule rejects what it should and nothing else."""

from __future__ import annotations

import pandas as pd
import pytest

from paylake.transform.validate import (
    Funnel,
    check_against_state,
    check_envelope,
    check_merchant_rows,
    check_payment_rows,
    drop_batch_duplicates,
    flatten,
    type_payments,
)
from tests.factories import bronze_frame, merchant_envelope, payment_envelope


def run_row_checks(envelopes: list[dict]) -> tuple[pd.DataFrame, pd.DataFrame, Funnel]:
    flat = flatten(bronze_frame(envelopes))
    env = Funnel(flat)
    check_envelope(env)
    ok, bad = env.split()
    f = Funnel(ok[ok["aggregate_type"] == "payment"])
    check_payment_rows(f)
    p_ok, p_bad = f.split()
    return p_ok, pd.concat([bad, p_bad]), f


def reason_for(envelope: dict) -> str | None:
    _, bad, _ = run_row_checks([envelope])
    return None if bad.empty else bad["reason"].iloc[0]


# --------------------------------------------------------------------------- happy path
def test_valid_lifecycle_passes_every_row_check():
    pid = "0190f3a2-0000-7000-8000-00000000aaaa"
    events = [payment_envelope(1, "PENDING", payment_id=pid),
              payment_envelope(2, "SUCCEEDED", payment_id=pid, minutes=1),
              payment_envelope(3, "PARTIALLY_REFUNDED", payment_id=pid, refunded=25_000, minutes=2),
              payment_envelope(1, "FAILED", failure_code="BANK_TIMEOUT")]
    ok, bad, funnel = run_row_checks(events)
    assert bad.empty
    assert len(ok) == 4
    assert all(r.rows_failed == 0 for r in funnel.results)


def test_merchant_event_passes():
    flat = flatten(bronze_frame([merchant_envelope()]))
    f = Funnel(flat)
    check_envelope(f)
    check_merchant_rows(f)
    ok, bad = f.split()
    assert bad.empty and len(ok) == 1


# --------------------------------------------------------------------------- envelope
@pytest.mark.parametrize(("mutate", "reason"), [
    (lambda e: e.update(payload="not an object"), "payload_is_object"),
    (lambda e: e.pop("occurred_at"), "envelope_required_fields"),
    (lambda e: e.update(event_id="1234"), "event_id_is_uuid"),
    (lambda e: e.update(event_type="payment.teleported"), "known_event_type"),
    (lambda e: e.update(schema_version=2), "supported_schema_version"),
    (lambda e: e.update(schema_version=True), "supported_schema_version"),
    (lambda e: e.update(source="someone-else"), "known_source"),
    (lambda e: e.update(aggregate_type="merchant"), "aggregate_type_matches_event"),
    (lambda e: e.update(occurred_at="yesterday"), "occurred_at_is_timestamp"),
    (lambda e: e.update(aggregate_version=0), "aggregate_version_is_positive_int"),
])
def test_envelope_rules(mutate, reason):
    e = payment_envelope()
    mutate(e)
    assert reason_for(e) == reason


# --------------------------------------------------------------------------- payment rows
@pytest.mark.parametrize(("mutate", "reason"), [
    (lambda p: p.pop("merchant_id"), "payment_required_fields"),
    (lambda p: p.update(customer_id=None), "payment_required_fields"),
    (lambda p: p.update(amount_minor="1250.00"), "payment_integer_fields"),
    (lambda p: p.update(amount_minor=1250.0), "payment_integer_fields"),
    (lambda p: p.update(refunded_minor=False), "payment_integer_fields"),
    (lambda p: p.update(customer_id="cust-42"), "payment_ids_are_uuid"),
    (lambda p: p.update(currency="rupees"), "currency_supported"),
    (lambda p: p.update(payment_method="CHEQUE"), "payment_method_known"),
    (lambda p: p.update(status="LOST"), "status_known"),
    (lambda p: p.update(updated_at="2020-01-01T00:00:00+00:00"), "payment_timestamps_valid"),
    (lambda p: p.update(amount_minor=-500), "amount_positive"),
    (lambda p: p.update(amount_minor=0), "amount_positive"),
    (lambda p: p.update(refunded_minor=-1), "refund_within_amount"),
    (lambda p: p.update(payment_id="0190f3a2-0000-7000-8000-00000000ffff"), "envelope_matches_payload"),
    (lambda p: p.update(version=7), "envelope_matches_payload"),
])
def test_payment_rules(mutate, reason):
    e = payment_envelope()
    mutate(e["payload"])
    assert reason_for(e) == reason


def test_event_type_must_match_status():
    assert reason_for(payment_envelope(1, "PENDING", event_type="payment.succeeded")) == "event_type_matches_status"


def test_failure_code_required_exactly_when_failed():
    assert reason_for(payment_envelope(1, "FAILED", failure_code=None)) == "failure_code_iff_failed"
    assert reason_for(payment_envelope(2, "SUCCEEDED", failure_code="CARD_DECLINED")) == "failure_code_iff_failed"


@pytest.mark.parametrize(("status", "refunded"), [
    ("REFUNDED", 1_000),             # full refund must equal the amount
    ("PARTIALLY_REFUNDED", 125_000), # partial refund must be strictly less
    ("PARTIALLY_REFUNDED", 0),
    ("SUCCEEDED", 10),               # no refund before a refund event
])
def test_refund_amount_must_match_status(status, refunded):
    assert reason_for(payment_envelope(2, status, refunded=refunded)) == "refund_amount_matches_status"


def test_refund_cannot_exceed_amount():
    assert reason_for(payment_envelope(3, "REFUNDED", refunded=125_001)) == "refund_within_amount"


def test_funnel_reports_counts_per_check():
    good = [payment_envelope() for _ in range(3)]
    bad = payment_envelope()
    bad["payload"]["amount_minor"] = -1
    _, rejected, funnel = run_row_checks(good + [bad])
    results = {r.name: (r.rows_checked, r.rows_failed) for r in funnel.results}
    assert results["amount_positive"] == (4, 1)
    assert results["refund_within_amount"] == (3, 0)  # later checks only see survivors
    assert len(rejected) == 1


# --------------------------------------------------------------------------- types / money
def test_money_stays_integer_even_with_missing_values():
    """A missing value in the column must not turn the other amounts into floats (12 -> 12.0)."""
    broken = payment_envelope()
    broken["payload"].pop("amount_minor")
    ok, bad, _ = run_row_checks([payment_envelope(amount=9_007_199_254_740_993), broken])
    assert bad["reason"].tolist() == ["payment_required_fields"]
    typed = type_payments(ok)
    assert str(typed["amount_minor"].dtype) == "Int64"
    # 2**53 + 1 is not representable as float64: proves no float round-trip happened.
    assert int(typed["amount_minor"].iloc[0]) == 9_007_199_254_740_993


def test_typed_ids_are_lowercased():
    e = payment_envelope()
    e["event_id"] = e["event_id"].upper()
    ok, _, _ = run_row_checks([e])
    assert type_payments(ok)["event_id"].iloc[0] == e["event_id"].lower()


def test_drop_batch_duplicates_keeps_first():
    e = payment_envelope()
    ok, _, _ = run_row_checks([e, e, e])
    deduped, dropped = drop_batch_duplicates(type_payments(ok))
    assert dropped == 2 and len(deduped) == 1
    assert deduped["bronze_id"].iloc[0] == 1


# --------------------------------------------------------------------------- stateful checks
PID = "0190f3a2-0000-7000-8000-00000000bbbb"


def typed(*envelopes: dict) -> pd.DataFrame:
    ok, bad, _ = run_row_checks(list(envelopes))
    assert bad.empty, bad["reason"].tolist()
    return type_payments(ok).reset_index(drop=True)


def stored_state(version: int, status: str, refunded: int = 0, amount: int = 125_000) -> pd.DataFrame:
    from tests.factories import CUSTOMER, MERCHANT
    return pd.DataFrame([{"payment_id": PID, "version": version, "status": status, "refunded_minor": refunded,
                          "merchant_id": MERCHANT, "customer_id": CUSTOMER, "amount_minor": amount,
                          "currency": "INR", "payment_method": "UPI"}])


def test_new_payment_chain_within_one_batch():
    ev = typed(payment_envelope(1, "PENDING", payment_id=PID),
               payment_envelope(2, "SUCCEEDED", payment_id=PID, minutes=1))
    reason, is_current, is_late, _ = check_against_state(ev, pd.DataFrame())
    assert reason.isna().all()
    assert is_current.tolist() == [False, True]  # only the newest version becomes current state
    assert not is_late.any()


def test_terminal_failed_payment_cannot_succeed():
    ev = typed(payment_envelope(3, "SUCCEEDED", payment_id=PID, minutes=2))
    reason, is_current, _, _ = check_against_state(ev, stored_state(2, "FAILED"))
    assert reason.iloc[0] == "status_transition_valid"
    assert not is_current.iloc[0]


def test_invalid_transition_inside_batch_is_caught():
    ev = typed(payment_envelope(1, "PENDING", payment_id=PID),
               payment_envelope(2, "FAILED", payment_id=PID, failure_code="AUTH_FAILED", minutes=1),
               payment_envelope(3, "SUCCEEDED", payment_id=PID, minutes=2))
    reason, _, _, _ = check_against_state(ev, pd.DataFrame())
    assert reason.iloc[:2].isna().all()
    assert reason.iloc[2] == "status_transition_valid"


def test_skipped_intermediate_version_is_allowed():
    """v2 may still be in flight; PENDING -> REFUNDED is reachable, so v3 is accepted."""
    ev = typed(payment_envelope(3, "REFUNDED", payment_id=PID, refunded=125_000, minutes=2))
    reason, is_current, _, _ = check_against_state(ev, stored_state(1, "PENDING"))
    assert reason.isna().all() and is_current.iloc[0]


def test_immutable_amount_change_rejected():
    ev = typed(payment_envelope(2, "SUCCEEDED", payment_id=PID, amount=999, minutes=1))
    reason, _, _, _ = check_against_state(ev, stored_state(1, "PENDING"))
    assert reason.iloc[0] == "immutable_fields_unchanged"


def test_refund_cannot_decrease():
    ev = typed(payment_envelope(4, "PARTIALLY_REFUNDED", payment_id=PID, refunded=10_000, minutes=3))
    reason, _, _, _ = check_against_state(ev, stored_state(3, "PARTIALLY_REFUNDED", refunded=50_000))
    assert reason.iloc[0] == "refund_not_decreasing"


def test_late_event_is_kept_but_never_current():
    ev = typed(payment_envelope(1, "PENDING", payment_id=PID))
    reason, is_current, is_late, _ = check_against_state(ev, stored_state(2, "SUCCEEDED"))
    assert reason.isna().all()
    assert not is_current.iloc[0]
    assert is_late.iloc[0]
