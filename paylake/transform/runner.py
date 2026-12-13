"""Transformer: bronze -> silver -> gold, incrementally, one atomic transaction per batch.

Incremental cursor (why xid8, not bronze_id)
--------------------------------------------
bronze_id comes from an IDENTITY sequence, and sequence values are handed out before commit: with
two concurrent writers, id 11 can commit and become visible before id 10. A "bronze_id > last
watermark" cursor would then move past 10 and skip it forever. Instead every bronze row records the
id of its inserting transaction (ingest_xid), and a batch only takes rows whose transaction id is
below the snapshot's xmin - every transaction below xmin has finished, so that set of rows can no
longer grow. The cursor is (ingest_xid, bronze_id), read in one statement, so the rows and the xmin
come from the same snapshot.

Exactly-once effect
-------------------
Silver inserts, the current-state upsert, gold deltas, quarantine rows, the watermark move and the
run record all commit together. A crash anywhere rolls all of it back and the next run re-reads the
same bronze rows: the result is as if the failed run never happened. Event replays (duplicate
deliveries) are separately neutralised by the event_id primary key and the version guard.

A transaction-scoped advisory lock makes a second transformer instance a harmless no-op.
"""

from __future__ import annotations

import logging
import signal
import time
from dataclasses import asdict, dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from psycopg.types.json import Jsonb

from paylake.config import Settings
from paylake.db import connect
from paylake.transform import gold
from paylake.transform.validate import (
    RETRYABLE_REASONS,
    CheckResult,
    Funnel,
    check_against_state,
    check_envelope,
    check_merchant_rows,
    check_payment_rows,
    drop_batch_duplicates,
    flatten,
    type_merchants,
    type_payments,
)

log = logging.getLogger(__name__)

PIPELINE = "bronze_to_gold"
LOCK_KEY = 0x7472616E73666F72  # "transfor"
RETRY_BATCH = 500

SILVER_EVENT_COLUMNS = [
    "event_id", "event_type", "payment_id", "version", "merchant_id", "customer_id", "amount_minor",
    "refunded_minor", "currency", "payment_method", "status", "failure_code", "payment_created_at",
    "payment_updated_at", "occurred_at", "published_at", "kafka_timestamp", "bronze_id", "ingested_at",
    "run_id", "is_current",
]

FETCH_BRONZE = """
SELECT b.bronze_id, b.topic, b.payload, b.ingested_at, b.kafka_timestamp,
       b.ingest_xid::text AS ingest_xid
FROM bronze.raw_events b,
     (SELECT pg_snapshot_xmin(pg_current_snapshot()) AS xmin) s
WHERE (b.ingest_xid, b.bronze_id) > (%(xid)s::xid8, %(bronze_id)s)
  AND b.ingest_xid < s.xmin
ORDER BY b.ingest_xid, b.bronze_id
LIMIT %(limit)s
"""

FETCH_RETRIES = """
SELECT b.bronze_id, b.topic, b.payload, b.ingested_at, b.kafka_timestamp, q.attempts
FROM quarantine.events q JOIN bronze.raw_events b USING (bronze_id)
WHERE q.retryable AND q.resolved_at IS NULL AND q.next_attempt_at <= clock_timestamp()
ORDER BY q.next_attempt_at
LIMIT %(limit)s
"""

UPSERT_MERCHANTS = """
INSERT INTO silver.merchants (merchant_id, name, category, country, version, created_at, last_event_id)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (merchant_id) DO UPDATE SET
    name = EXCLUDED.name, category = EXCLUDED.category, country = EXCLUDED.country,
    version = EXCLUDED.version, last_event_id = EXCLUDED.last_event_id, loaded_at = clock_timestamp()
WHERE silver.merchants.version < EXCLUDED.version
"""

# Version guard: an event only replaces the stored state if it is strictly newer.
UPSERT_CURRENT_STATE = """
WITH up AS (
    INSERT INTO silver.payments AS p
        (payment_id, merchant_id, customer_id, amount_minor, refunded_minor, currency, payment_method,
         status, failure_code, version, created_at, updated_at, last_event_id)
    SELECT payment_id, merchant_id, customer_id, amount_minor, refunded_minor, currency, payment_method,
           status, failure_code, version, payment_created_at, payment_updated_at, event_id
    FROM silver.payment_events
    WHERE run_id = %(run_id)s AND is_current
    ON CONFLICT (payment_id) DO UPDATE SET
        refunded_minor = EXCLUDED.refunded_minor, status = EXCLUDED.status,
        failure_code = EXCLUDED.failure_code, version = EXCLUDED.version,
        updated_at = EXCLUDED.updated_at, last_event_id = EXCLUDED.last_event_id,
        loaded_at = clock_timestamp()
    WHERE p.version < EXCLUDED.version
    RETURNING p.*
)
INSERT INTO gold_new SELECT * FROM up
"""

UPSERT_QUARANTINE = """
INSERT INTO quarantine.events
    (bronze_id, event_id, event_type, reason, details, payload, retryable, next_attempt_at, run_id)
VALUES (%(bronze_id)s, %(event_id)s, %(event_type)s, %(reason)s, %(details)s, %(payload)s, %(retryable)s,
        CASE WHEN %(retryable)s THEN clock_timestamp() + interval '2 seconds' END, %(run_id)s)
ON CONFLICT (bronze_id) DO UPDATE SET
    reason          = EXCLUDED.reason,
    details         = EXCLUDED.details,
    attempts        = quarantine.events.attempts + 1,
    retryable       = EXCLUDED.retryable AND quarantine.events.attempts + 1 < %(max_attempts)s,
    last_attempt_at = clock_timestamp(),
    -- capped exponential backoff: 4s, 8s, 16s ... 5 min
    next_attempt_at = clock_timestamp()
                      + least(300, 2 * power(2, quarantine.events.attempts)) * interval '1 second',
    run_id          = EXCLUDED.run_id
"""


@dataclass
class RunStats:
    run_id: int | None = None
    events_in: int = 0
    events_valid: int = 0
    events_duplicate: int = 0
    events_stale: int = 0
    events_quarantined: int = 0
    events_recovered: int = 0
    gold_keys: int = 0
    merchants_upserted: int = 0
    checks: list[CheckResult] = field(default_factory=list)
    quarantine_reasons: dict[str, int] = field(default_factory=dict)


def _py(v: Any) -> Any:
    """pandas/numpy scalar -> plain Python value that psycopg can adapt."""
    if v is None or v is pd.NA or v is pd.NaT:
        return None
    if isinstance(v, float) and np.isnan(v):
        return None
    if isinstance(v, np.generic):
        return v.item()
    return v


def _text(v: Any, limit: int = 64) -> str | None:
    """Best-effort string for a quarantine column: the raw value may be any JSON type, or missing."""
    if v is None or v is pd.NA or (isinstance(v, float) and np.isnan(v)):
        return None
    return str(v)[:limit]


def _records(df: pd.DataFrame, columns: list[str]) -> list[tuple]:
    return [tuple(_py(v) for v in row) for row in df[columns].itertuples(index=False, name=None)]


class Transformer:
    def __init__(self, settings: Settings):
        self.s = settings
        self.conn = connect(settings.warehouse_dsn, application_name="paylake-transformer")
        self._running = True

    # ------------------------------------------------------------------ one run
    def run_once(self) -> RunStats:
        conn = self.conn
        stats = RunStats()
        with conn.transaction():
            if not conn.execute("SELECT pg_try_advisory_xact_lock(%s) AS ok", (LOCK_KEY,)).fetchone()["ok"]:
                return stats  # another transformer holds the lock
            gold.ensure_session_tables(conn)
            wm = conn.execute(
                "SELECT last_xid::text AS xid, last_bronze_id FROM ops.watermarks WHERE pipeline = %s FOR UPDATE",
                (PIPELINE,),
            ).fetchone()
            new_rows = conn.execute(FETCH_BRONZE, {"xid": wm["xid"], "bronze_id": wm["last_bronze_id"],
                                                   "limit": self.s.transform_batch_size}).fetchall()
            retry_rows = conn.execute(FETCH_RETRIES, {"limit": RETRY_BATCH}).fetchall()
            if not new_rows and not retry_rows:
                self._heartbeat(stats)
                return stats

            stats.run_id = conn.execute(
                "INSERT INTO ops.pipeline_runs (stage, status) VALUES ('transform', 'RUNNING') RETURNING run_id"
            ).fetchone()["run_id"]
            self._process(stats, new_rows, retry_rows)

            if new_rows:
                last = new_rows[-1]
                conn.execute(
                    """UPDATE ops.watermarks SET last_xid = %s::xid8, last_bronze_id = %s, updated_at = clock_timestamp()
                       WHERE pipeline = %s""",
                    (last["ingest_xid"], last["bronze_id"], PIPELINE),
                )
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO ops.dq_results (run_id, check_name, rows_checked, rows_failed) VALUES (%s, %s, %s, %s)",
                    [(stats.run_id, c.name, c.rows_checked, c.rows_failed) for c in stats.checks if c.rows_checked],
                )
            self._heartbeat(stats)
            # Last statement before COMMIT: finished_at ~ the moment the run's data becomes visible.
            conn.execute(
                """UPDATE ops.pipeline_runs SET status = 'SUCCEEDED', finished_at = clock_timestamp(),
                       events_in = %s, events_valid = %s, events_duplicate = %s, events_stale = %s,
                       events_quarantined = %s, events_recovered = %s, gold_keys = %s, details = %s
                   WHERE run_id = %s""",
                (stats.events_in, stats.events_valid, stats.events_duplicate, stats.events_stale,
                 stats.events_quarantined, stats.events_recovered, stats.gold_keys,
                 Jsonb({"quarantine_reasons": stats.quarantine_reasons,
                        "merchants_upserted": stats.merchants_upserted}),
                 stats.run_id),
            )
        return stats

    def _process(self, stats: RunStats, new_rows: list[dict], retry_rows: list[dict]) -> None:
        conn = self.conn
        rows = [dict(r, retry=False) for r in new_rows] + [dict(r, retry=True) for r in retry_rows]
        bronze = pd.DataFrame(rows).drop_duplicates("bronze_id").reset_index(drop=True)
        stats.events_in = len(bronze)
        retried_ids = set(bronze.loc[bronze["retry"], "bronze_id"])

        flat = flatten(bronze[["bronze_id", "topic", "payload", "ingested_at", "kafka_timestamp"]])
        rejects: list[pd.DataFrame] = []

        env = Funnel(flat)
        check_envelope(env)
        ok, bad = env.split()
        rejects.append(bad)
        stats.checks += env.results

        m_funnel = Funnel(ok[ok["aggregate_type"] == "merchant"])
        check_merchant_rows(m_funnel)
        m_ok, m_bad = m_funnel.split()
        p_funnel = Funnel(ok[ok["aggregate_type"] == "payment"])
        check_payment_rows(p_funnel)
        p_ok, p_bad = p_funnel.split()
        rejects += [m_bad, p_bad]
        stats.checks += m_funnel.results + p_funnel.results

        # ---- merchants (reference data) first, so payments in the same batch can reference them
        merchants, dup = drop_batch_duplicates(type_merchants(m_ok))
        stats.events_duplicate += dup
        if not merchants.empty:
            stored = {r["merchant_id"]: r["version"] for r in conn.execute(
                "SELECT merchant_id::text, version FROM silver.merchants WHERE merchant_id = ANY(%s::uuid[])",
                (list(merchants["merchant_id"]),))}
            newer = merchants["version"].astype(int) > merchants["merchant_id"].map(stored).fillna(0).astype(int)
            stats.events_duplicate += int((~newer).sum())
            merchants = merchants[newer].sort_values("version").drop_duplicates("merchant_id", keep="last")
            with conn.cursor() as cur:
                cur.executemany(UPSERT_MERCHANTS, _records(merchants, [
                    "merchant_id", "name", "category", "country", "version", "created_at", "event_id"]))
            stats.merchants_upserted = len(merchants)
            stats.events_valid += len(merchants)

        # ---- payments
        pay, dup = drop_batch_duplicates(type_payments(p_ok))
        stats.events_duplicate += dup
        if not pay.empty:
            pay = self._payments_into_silver(stats, pay, rejects)

        # ---- quarantine + resolution of retried rows
        reject_df = pd.concat([r for r in rejects if not r.empty], ignore_index=False) if any(
            not r.empty for r in rejects) else pd.DataFrame()
        rejected_ids: set[int] = set()
        if not reject_df.empty:
            reject_df = self._drop_known_rejects(stats, reject_df)
        if not reject_df.empty:
            rejected_ids = set(reject_df["bronze_id"])
            payload_by_id = dict(zip(bronze["bronze_id"], bronze["payload"], strict=True))
            params = []
            for r in reject_df.itertuples(index=False):
                reason = r.reason
                params.append({
                    "bronze_id": int(r.bronze_id),
                    "event_id": _text(r.event_id),
                    "event_type": _text(r.event_type),
                    "reason": reason,
                    "details": _text(getattr(r, "details", None), 500),
                    "payload": Jsonb(payload_by_id[r.bronze_id]),
                    "retryable": reason in RETRYABLE_REASONS,
                    "run_id": stats.run_id,
                    "max_attempts": self.s.quarantine_max_attempts,
                })
                stats.quarantine_reasons[reason] = stats.quarantine_reasons.get(reason, 0) + 1
            with conn.cursor() as cur:
                cur.executemany(UPSERT_QUARANTINE, params)
            # Retried rows that fail again are not new quarantine entries.
            stats.events_quarantined = len(rejected_ids - retried_ids)
        resolved = sorted(retried_ids - rejected_ids)
        if resolved:
            conn.execute(
                "UPDATE quarantine.events SET resolved_at = clock_timestamp() WHERE bronze_id = ANY(%s)",
                (resolved,))
            stats.events_recovered = len(resolved)

    def _drop_known_rejects(self, stats: RunStats, rejects: pd.DataFrame) -> pd.DataFrame:
        """A replayed invalid event (same event_id, new bronze_id) is a duplicate, not a new quarantine row."""
        rejects = rejects.assign(_eid=[_text(v) for v in rejects["event_id"]]).sort_values("bronze_id")
        known = {r["event_id"]: r["bronze_id"] for r in self.conn.execute(
            "SELECT event_id, bronze_id FROM quarantine.events WHERE event_id = ANY(%s)",
            ([e for e in rejects["_eid"].dropna().unique()],))}
        has_id = rejects["_eid"].notna()
        dup_of_stored = has_id & pd.Series(
            [e in known and known[e] != b for e, b in zip(rejects["_eid"], rejects["bronze_id"], strict=True)],
            index=rejects.index)
        dup_in_batch = has_id & rejects.duplicated("_eid", keep="first")
        dup = dup_of_stored | dup_in_batch
        stats.events_duplicate += int(dup.sum())
        return rejects[~dup].drop(columns="_eid")

    def _payments_into_silver(self, stats: RunStats, pay: pd.DataFrame, rejects: list[pd.DataFrame]) -> pd.DataFrame:
        conn = self.conn

        def reject(mask: pd.Series, reason: str, details: pd.Series | str | None = None) -> None:
            nonlocal pay
            stats.checks.append(CheckResult(reason, len(pay), int(mask.sum())))
            if not mask.any():
                return
            bad = pay[mask].copy()
            bad["reason"] = reason
            bad["details"] = details[mask] if isinstance(details, pd.Series) else details
            rejects.append(bad)
            pay = pay[~mask]

        # Duplicate detection against everything already in silver (replays, relay re-sends).
        seen = {r["event_id"] for r in conn.execute(
            "SELECT event_id::text FROM silver.payment_events WHERE event_id = ANY(%s::uuid[])",
            (list(pay["event_id"]),))}
        dup = pay["event_id"].isin(seen)
        stats.events_duplicate += int(dup.sum())
        pay = pay[~dup]
        if pay.empty:
            return pay

        # Same (payment_id, version) under a different event_id: a producer bug, never silently merged.
        conflict = pay.duplicated(["payment_id", "version"], keep="first")
        existing_pairs = {(r["payment_id"], r["version"]) for r in conn.execute(
            """SELECT e.payment_id::text, e.version FROM silver.payment_events e
               JOIN unnest(%s::uuid[], %s::int[]) AS k(payment_id, version) USING (payment_id, version)""",
            (list(pay["payment_id"]), [int(v) for v in pay["version"]]))}
        conflict |= pd.Series([(p, int(v)) in existing_pairs for p, v in zip(pay["payment_id"], pay["version"],
                                                                             strict=True)], index=pay.index)
        reject(conflict, "version_conflict", "another event already holds this payment version")

        # Referential integrity: merchant must exist. Retryable - the merchant event may arrive later.
        if not pay.empty:
            known = {r["merchant_id"] for r in conn.execute(
                "SELECT merchant_id::text FROM silver.merchants WHERE merchant_id = ANY(%s::uuid[])",
                (list(pay["merchant_id"].unique()),))}
            unknown = ~pay["merchant_id"].isin(known)
            reject(unknown, "unknown_merchant", "merchant_id " + pay["merchant_id"] + " not in silver.merchants")
        if pay.empty:
            return pay

        # Transaction consistency against current state + earlier events in this batch.
        current = pd.DataFrame(conn.execute(
            """SELECT payment_id::text, version, status, refunded_minor, merchant_id::text, customer_id::text,
                      amount_minor, currency, payment_method
               FROM silver.payments WHERE payment_id = ANY(%s::uuid[])""",
            (list(pay["payment_id"].unique()),)).fetchall())
        pay = pay.reset_index(drop=True)
        reason, is_current, is_late, results = check_against_state(pay, current)
        stats.checks += results
        for r in reason.dropna().unique():
            bad = pay[reason == r].copy()
            bad["reason"] = r
            bad["details"] = None
            rejects.append(bad)
        pay = pay[reason.isna()].copy()
        pay["is_current"] = is_current[reason.isna()]
        pay["run_id"] = stats.run_id
        stats.events_stale += int(is_late[reason.isna()].sum())
        stats.events_valid += len(pay)
        if pay.empty:
            return pay

        # Bulk load with COPY: the fastest way into PostgreSQL.
        with conn.cursor() as cur:
            with cur.copy(f"COPY silver.payment_events ({', '.join(SILVER_EVENT_COLUMNS)}) FROM STDIN") as cp:
                for row in _records(pay, SILVER_EVENT_COLUMNS):
                    cp.write_row(row)
            # Snapshot the old state of payments about to change, then upsert and capture the new state.
            cur.execute(
                """INSERT INTO gold_old SELECT p.* FROM silver.payments p
                   JOIN silver.payment_events e ON e.payment_id = p.payment_id
                   WHERE e.run_id = %s AND e.is_current""", (stats.run_id,))
            cur.execute(UPSERT_CURRENT_STATE, {"run_id": stats.run_id})
            cur.execute("DELETE FROM gold_old o WHERE NOT EXISTS (SELECT 1 FROM gold_new n WHERE n.payment_id = o.payment_id)")
        stats.gold_keys = gold.apply_deltas(conn)
        return pay

    def _heartbeat(self, stats: RunStats) -> None:
        self.conn.execute(
            """INSERT INTO ops.heartbeats (component, beat_at, details) VALUES ('transformer', clock_timestamp(), %s)
               ON CONFLICT (component) DO UPDATE SET beat_at = EXCLUDED.beat_at, details = EXCLUDED.details""",
            (Jsonb({"last_run_id": stats.run_id, "events_in": stats.events_in}),),
        )

    # ------------------------------------------------------------------ loop
    def _record_failure(self, error: BaseException) -> None:
        try:
            if self.conn.broken or self.conn.closed:
                self.conn = connect(self.s.warehouse_dsn, application_name="paylake-transformer")
            with self.conn.transaction():
                self.conn.execute(
                    """INSERT INTO ops.pipeline_runs (stage, status, finished_at, error)
                       VALUES ('transform', 'FAILED', clock_timestamp(), %s)""", (repr(error)[:2000],))
        except Exception as exc:
            log.warning("could not record failed run", extra={"error": repr(exc)})

    def run_forever(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "_running", False))
        log.info("transformer started", extra={"batch_size": self.s.transform_batch_size})
        failures = 0
        totals = {"events_in": 0, "events_valid": 0, "events_duplicate": 0, "events_quarantined": 0}
        last_report = time.monotonic()
        while self._running:
            try:
                stats = self.run_once()
                failures = 0
            except Exception as exc:
                failures += 1
                log.exception("transform run failed (rolled back)", extra={"consecutive_failures": failures})
                self._record_failure(exc)
                if failures > self.s.max_retries * 4:
                    raise
                time.sleep(min(30.0, 0.5 * 2 ** min(failures, 6)))
                continue
            for k in totals:
                totals[k] += getattr(stats, k)
            if stats.events_in and log.isEnabledFor(logging.DEBUG):
                log.debug("run", extra={k: v for k, v in asdict(stats).items() if k != "checks"})
            if time.monotonic() - last_report >= 10:
                log.info("transformer progress", extra=totals)
                last_report = time.monotonic()
            # Adaptive micro-batching: while there is work, run back to back (the batch grows with
            # load, up to transform_batch_size); sleep only after a run that found nothing.
            if not stats.events_in:
                time.sleep(self.s.transform_interval_s)
        log.info("transformer stopped", extra=totals)
