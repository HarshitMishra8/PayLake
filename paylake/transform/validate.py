"""Silver-layer data-quality checks, written as pure functions over Pandas DataFrames.

Checks run as an ordered funnel: each check only sees rows that passed every earlier check, and the
first failure becomes the row's quarantine reason. Each check reports (rows_checked, rows_failed),
which the runner stores in ops.dq_results.

Stage 1 (row-level, no database):    envelope + payload schema, nulls, types, formats, enums,
                                     amounts, and event-type/status consistency.
Stage 2 (stateful, `check_against_state`): transitions, immutable fields and refund monotonicity
                                     against the payment's current silver state and earlier events
                                     of the same batch.
Duplicate detection, version conflicts and referential integrity need database lookups and are
applied by the runner with the helpers at the bottom of this module.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

import pandas as pd

from paylake import contracts

UUID_RE = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
RETRYABLE_REASONS = {"unknown_merchant"}


@dataclass
class CheckResult:
    name: str
    rows_checked: int
    rows_failed: int


@dataclass
class Funnel:
    """Applies checks in order, remembering the first failing check per row."""

    df: pd.DataFrame
    reason: pd.Series = field(init=False)
    results: list[CheckResult] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.reason = pd.Series(None, index=self.df.index, dtype=object)

    def check(self, name: str, passes: Callable[[pd.DataFrame], pd.Series]) -> None:
        alive = self.df[self.reason.isna()]
        if alive.empty:
            self.results.append(CheckResult(name, 0, 0))
            return
        res = passes(alive)
        if not isinstance(res, pd.Series):  # Int64 comparisons return nullable BooleanArrays
            res = pd.Series(res, index=alive.index)
        # NA (e.g. comparing a missing value) counts as a failure, never as a pass.
        ok = res.reindex(alive.index).fillna(False).astype(bool)
        failed = ok.index[~ok]
        self.reason.loc[failed] = name
        self.results.append(CheckResult(name, len(alive), len(failed)))

    def split(self) -> tuple[pd.DataFrame, pd.DataFrame]:
        bad = self.df[self.reason.notna()].copy()
        bad["reason"] = self.reason[self.reason.notna()]
        return self.df[self.reason.isna()].copy(), bad


# ---------------------------------------------------------------------- column helpers
def _col(df: pd.DataFrame, name: str) -> pd.Series:
    return df[name] if name in df.columns else pd.Series(None, index=df.index, dtype=object)


def _is_int(s: pd.Series) -> pd.Series:
    # JSON integers only: bool is an int subclass in Python, and 12.0 / "12" are not integers.
    return s.map(lambda v: type(v) is int)


def _is_str(s: pd.Series) -> pd.Series:
    return s.map(lambda v: isinstance(v, str) and v != "")


def _is_uuid(s: pd.Series) -> pd.Series:
    return _is_str(s) & s.astype(str).str.fullmatch(UUID_RE)


def _ts(s: pd.Series) -> pd.Series:
    """Parse RFC 3339 strings to UTC timestamps; anything else becomes NaT."""
    strings = s.where(s.map(lambda v: isinstance(v, str)))
    return pd.to_datetime(strings, utc=True, errors="coerce", format="ISO8601")


def _int(s: pd.Series) -> pd.Series:
    """Nullable Int64 (never float): safe because callers check _is_int first."""
    return pd.array([v if type(v) is int else None for v in s], dtype="Int64")


# ---------------------------------------------------------------------- flattening
ENVELOPE_COLUMNS = ["event_id", "event_type", "schema_version", "source", "aggregate_type",
                    "aggregate_id", "aggregate_version", "occurred_at", "published_at"]


def flatten(bronze: pd.DataFrame) -> pd.DataFrame:
    """bronze rows (bronze_id, payload, ingested_at, kafka_timestamp, ...) -> one column per field.

    Envelope fields keep their names; payload fields are prefixed with `p_`. Values stay as the raw
    Python objects decoded from JSON, so type checks see exactly what the producer sent.
    """
    records = []
    for env in bronze["payload"]:
        rec = {c: env.get(c) for c in ENVELOPE_COLUMNS}
        body = env.get("payload")
        rec["_payload_is_object"] = isinstance(body, dict)
        if isinstance(body, dict):
            rec.update({f"p_{k}": v for k, v in body.items()})
        records.append(rec)
    # dtype=object stops Pandas from inferring column types: a column of JSON integers with one
    # missing value would otherwise become float64 (12 -> 12.0), silently turning money into floats.
    flat = pd.DataFrame(records, index=bronze.index, dtype=object)
    for c in ENVELOPE_COLUMNS + ["_payload_is_object"]:
        if c not in flat.columns:
            flat[c] = None
    meta = bronze.drop(columns=["payload"])
    return pd.concat([meta, flat], axis=1)


# ---------------------------------------------------------------------- stage 1: envelope
def check_envelope(f: Funnel) -> None:
    f.check("payload_is_object", lambda d: d["_payload_is_object"].astype(bool))
    f.check("envelope_required_fields",
            lambda d: pd.concat([_col(d, c).notna() for c in contracts.ENVELOPE_FIELDS
                                 if c != "payload"], axis=1).all(axis=1))
    f.check("event_id_is_uuid", lambda d: _is_uuid(d["event_id"]))
    f.check("known_event_type", lambda d: d["event_type"].isin(contracts.EVENT_TYPES))
    f.check("supported_schema_version",
            lambda d: _is_int(d["schema_version"]) & (d["schema_version"] == contracts.SCHEMA_VERSION))
    f.check("known_source", lambda d: d["source"] == contracts.SOURCE)
    f.check("aggregate_type_matches_event",
            lambda d: d["aggregate_type"] == d["event_type"].str.split(".").str[0])
    f.check("occurred_at_is_timestamp", lambda d: _ts(d["occurred_at"]).notna())
    f.check("aggregate_version_is_positive_int",
            lambda d: _is_int(d["aggregate_version"]) & (pd.to_numeric(d["aggregate_version"], errors="coerce") > 0))


# ---------------------------------------------------------------------- stage 1: payments
def check_payment_rows(f: Funnel) -> None:
    required = [c for c in contracts.PAYMENT_PAYLOAD_FIELDS if c != "failure_code"]
    f.check("payment_required_fields",
            lambda d: pd.concat([_col(d, f"p_{c}").notna() for c in required], axis=1).all(axis=1))
    f.check("payment_integer_fields",
            lambda d: _is_int(d["p_amount_minor"]) & _is_int(d["p_refunded_minor"]) & _is_int(d["p_version"]))
    f.check("payment_ids_are_uuid",
            lambda d: _is_uuid(d["p_payment_id"]) & _is_uuid(d["p_merchant_id"]) & _is_uuid(d["p_customer_id"]))
    f.check("currency_supported", lambda d: d["p_currency"].isin(contracts.CURRENCIES))
    f.check("payment_method_known", lambda d: d["p_payment_method"].isin(contracts.PAYMENT_METHODS))
    f.check("status_known", lambda d: d["p_status"].isin(contracts.STATUSES))
    f.check("payment_timestamps_valid", lambda d: (
        _ts(d["p_created_at"]).notna() & _ts(d["p_updated_at"]).notna()
        & (_ts(d["p_updated_at"]) >= _ts(d["p_created_at"]))))
    f.check("amount_positive", lambda d: _int(d["p_amount_minor"]) > 0)
    f.check("refund_within_amount", lambda d: (
        (_int(d["p_refunded_minor"]) >= 0) & (_int(d["p_refunded_minor"]) <= _int(d["p_amount_minor"]))))
    f.check("envelope_matches_payload", lambda d: (
        (d["aggregate_id"].astype(str).str.lower() == d["p_payment_id"].astype(str).str.lower())
        & (_int(d["aggregate_version"]) == _int(d["p_version"]))))
    f.check("event_type_matches_status", lambda d: pd.Series(
        [s in contracts.PAYMENT_EVENT_TYPES.get(t, ()) for t, s in zip(d["event_type"], d["p_status"], strict=True)],
        index=d.index))
    f.check("failure_code_iff_failed", lambda d: (
        (d["p_status"] == "FAILED") == (_is_str(_col(d, "p_failure_code")))))
    f.check("refund_amount_matches_status", lambda d: _refund_matches_status(d))


def _refund_matches_status(d: pd.DataFrame) -> pd.Series:
    refunded, amount, status = _int(d["p_refunded_minor"]), _int(d["p_amount_minor"]), d["p_status"]
    return pd.Series(
        ((status == "REFUNDED") & (refunded == amount))
        | ((status == "PARTIALLY_REFUNDED") & (refunded > 0) & (refunded < amount))
        | (status.isin(["PENDING", "SUCCEEDED", "FAILED"]) & (refunded == 0)),
        index=d.index)


# ---------------------------------------------------------------------- stage 1: merchants
def check_merchant_rows(f: Funnel) -> None:
    f.check("merchant_required_fields", lambda d: pd.concat(
        [_col(d, f"p_{c}").notna() for c in contracts.MERCHANT_PAYLOAD_FIELDS], axis=1).all(axis=1))
    f.check("merchant_fields_valid", lambda d: (
        _is_uuid(d["p_merchant_id"]) & _is_str(d["p_name"]) & _is_str(d["p_category"])
        & d["p_country"].astype(str).str.fullmatch(r"[A-Z]{2}") & _is_int(d["p_version"])
        & _ts(d["p_created_at"]).notna()))
    f.check("merchant_envelope_matches_payload", lambda d: (
        (d["aggregate_id"].astype(str).str.lower() == d["p_merchant_id"].astype(str).str.lower())
        & (_int(d["aggregate_version"]) == _int(d["p_version"]))))


# ---------------------------------------------------------------------- typed output
PAYMENT_TYPED_COLUMNS = [
    "event_id", "event_type", "payment_id", "version", "merchant_id", "customer_id", "amount_minor",
    "refunded_minor", "currency", "payment_method", "status", "failure_code", "payment_created_at",
    "payment_updated_at", "occurred_at", "published_at", "kafka_timestamp", "bronze_id", "ingested_at",
]
MERCHANT_TYPED_COLUMNS = ["merchant_id", "name", "category", "country", "version", "created_at", "event_id",
                          "bronze_id"]


def type_payments(df: pd.DataFrame) -> pd.DataFrame:
    """Valid payment rows -> the typed silver shape (money stays Int64, timestamps UTC)."""
    if df.empty:
        return pd.DataFrame(columns=PAYMENT_TYPED_COLUMNS)
    out = pd.DataFrame({
        "event_id": df["event_id"].str.lower(),
        "event_type": df["event_type"],
        "payment_id": df["p_payment_id"].str.lower(),
        "version": _int(df["p_version"]),
        "merchant_id": df["p_merchant_id"].str.lower(),
        "customer_id": df["p_customer_id"].str.lower(),
        "amount_minor": _int(df["p_amount_minor"]),
        "refunded_minor": _int(df["p_refunded_minor"]),
        "currency": df["p_currency"],
        "payment_method": df["p_payment_method"],
        "status": df["p_status"],
        "failure_code": _col(df, "p_failure_code"),
        "payment_created_at": _ts(df["p_created_at"]),
        "payment_updated_at": _ts(df["p_updated_at"]),
        "occurred_at": _ts(df["occurred_at"]),
        "published_at": _ts(df["published_at"]),
        "kafka_timestamp": df["kafka_timestamp"],
        "bronze_id": df["bronze_id"],
        "ingested_at": df["ingested_at"],
    }, index=df.index)
    return out


def type_merchants(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(columns=MERCHANT_TYPED_COLUMNS)
    return pd.DataFrame({
        "merchant_id": df["p_merchant_id"].str.lower(),
        "name": df["p_name"],
        "category": df["p_category"],
        "country": df["p_country"],
        "version": _int(df["p_version"]),
        "created_at": _ts(df["p_created_at"]),
        "event_id": df["event_id"].str.lower(),
        "bronze_id": df["bronze_id"],
    }, index=df.index)


# ---------------------------------------------------------------------- dedup helpers
def drop_batch_duplicates(df: pd.DataFrame, key: str = "event_id") -> tuple[pd.DataFrame, int]:
    """Keep the first copy (lowest bronze_id) of each event_id within the batch."""
    ordered = df.sort_values("bronze_id")
    dup = ordered.duplicated(subset=[key], keep="first")
    return ordered[~dup], int(dup.sum())


# ---------------------------------------------------------------------- stage 2: stateful
def check_against_state(
    events: pd.DataFrame, current: pd.DataFrame
) -> tuple[pd.Series, pd.Series, pd.Series, list[CheckResult]]:
    """Validate typed payment events against the current silver state and earlier batch events.

    `current` has one row per known payment (columns as silver.payments). Returns
    (reason per event or None, is_current per event, is_late per event, check results).
    is_current: the event becomes the payment's stored state (highest version so far).
    is_late:    the event is older than the already-stored state (arrived out of order); it is kept
                in the event history but cannot change current state or gold.

    Each event is compared with its predecessor: the latest-version row for the same payment that
    is older than it, whether that row is the stored current state or an earlier event in this batch.
    """
    reason = pd.Series(None, index=events.index, dtype=object)
    if events.empty:
        empty = pd.Series(False, index=events.index)
        return reason, empty, empty, []
    cols = ["payment_id", "version", "status", "refunded_minor", *contracts.IMMUTABLE_PAYMENT_FIELDS]
    ev = events[cols].copy()
    ev["_event_index"] = events.index
    st = current[cols].copy() if not current.empty else pd.DataFrame(columns=cols)
    st["_event_index"] = -1
    combined = pd.concat([st, ev], ignore_index=True).sort_values(
        ["payment_id", "version", "_event_index"], kind="stable")
    prev = combined.groupby("payment_id", sort=False).shift(1)
    rows = combined["_event_index"] >= 0
    combined, prev = combined[rows], prev[rows]
    has_prev = prev["version"].notna()

    transition_ok = pd.Series(
        [(not hp) or contracts.is_transition_allowed(ps, ns)
         for hp, ps, ns in zip(has_prev, prev["status"], combined["status"], strict=True)],
        index=combined.index)
    immutable_ok = pd.Series(True, index=combined.index)
    for c in contracts.IMMUTABLE_PAYMENT_FIELDS:
        immutable_ok &= ~has_prev | (combined[c].astype(str) == prev[c].astype(str))
    refund_ok = ~has_prev | (combined["refunded_minor"].astype("Int64") >= prev["refunded_minor"].astype("Int64")).fillna(True)

    results = []
    for name, ok in (("immutable_fields_unchanged", immutable_ok),
                     ("status_transition_valid", transition_ok),
                     ("refund_not_decreasing", refund_ok)):
        alive = reason.loc[combined["_event_index"]].isna().to_numpy()
        failed = (~ok.to_numpy()) & alive
        idx = combined["_event_index"].to_numpy()[failed]
        reason.loc[idx] = name
        results.append(CheckResult(name, int(alive.sum()), int(failed.sum())))

    # An event becomes the payment's current state only if it is the highest version seen so far.
    stored = current.set_index("payment_id")["version"] if not current.empty else pd.Series(dtype="Int64")
    stored_version = events["payment_id"].map(stored).astype("Int64").fillna(0)
    ok_events = events[reason.isna()]
    batch_max = ok_events.groupby("payment_id")["version"].transform("max")
    is_current = pd.Series(False, index=events.index)
    is_current.loc[ok_events.index] = (ok_events["version"] == batch_max) & (
        ok_events["version"] > stored_version.loc[ok_events.index])
    is_late = (events["version"] < stored_version).fillna(False).astype(bool) & reason.isna()
    return reason, is_current, is_late, results
