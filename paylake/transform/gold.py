"""Gold marts, maintained incrementally with additive deltas (pure SQL).

For every payment whose current state changed in a run, the runner has two copies in session
temp tables: `gold_old` (state before the run; empty for new payments) and `gold_new` (after).
Each mart counter is a sum over payments, so

    mart += contribution(new state) - contribution(old state)

is exact, and its cost depends on the batch size, not on how many payments a bucket already
holds (re-aggregating "the current hour" would get slower as the hour fills up). Ratios such as
success_rate and avg_ticket are recomputed from the updated counters in the same statement.

`rebuild_all` runs the same SQL with gold_old empty and gold_new = all of silver.payments, which
gives a from-scratch rebuild. Tests assert that the incremental and rebuilt marts are identical.
"""

from __future__ import annotations

import psycopg

SUCCESS = "('SUCCEEDED', 'PARTIALLY_REFUNDED', 'REFUNDED')"

SESSION_TEMP_TABLES = """
CREATE TEMP TABLE IF NOT EXISTS gold_old (LIKE silver.payments) ON COMMIT DELETE ROWS;
CREATE TEMP TABLE IF NOT EXISTS gold_new (LIKE silver.payments) ON COMMIT DELETE ROWS;
"""

# Signed per-payment contributions: +1 x new state, -1 x old state.
_CONTRIB = """
WITH c AS (
    SELECT 1 AS sign, n.* FROM gold_new n
    UNION ALL
    SELECT -1 AS sign, o.* FROM gold_old o
)
"""

_COUNTERS = f"""
    sum(sign)::bigint                                                         AS attempts,
    sum(sign * (status IN {SUCCESS})::int)::bigint                            AS succeeded,
    sum(sign * (status = 'FAILED')::int)::bigint                              AS failed,
    sum(sign * (CASE WHEN status IN {SUCCESS} THEN amount_minor ELSE 0 END))::bigint AS gross_minor,
    sum(sign * refunded_minor)::bigint                                        AS refunded_minor
"""

VOLUME_HOURLY = _CONTRIB + f"""
, d AS (
    SELECT date_trunc('hour', created_at, 'UTC') AS hour_utc, currency, {_COUNTERS},
           sum(sign * (status = 'PENDING')::int)::bigint  AS pending,
           sum(sign * (refunded_minor > 0)::int)::bigint  AS refunded_payments
    FROM c GROUP BY 1, 2
)
INSERT INTO gold.transaction_volume_hourly AS g
    (hour_utc, currency, attempts, succeeded, failed, pending, refunded_payments,
     gross_minor, refunded_minor, net_minor, success_rate, refreshed_at)
SELECT hour_utc, currency, attempts, succeeded, failed, pending, refunded_payments,
       gross_minor, refunded_minor, gross_minor - refunded_minor,
       round(succeeded::numeric / NULLIF(succeeded + failed, 0), 6), clock_timestamp()
FROM d
ON CONFLICT (hour_utc, currency) DO UPDATE SET
    attempts          = g.attempts + EXCLUDED.attempts,
    succeeded         = g.succeeded + EXCLUDED.succeeded,
    failed            = g.failed + EXCLUDED.failed,
    pending           = g.pending + EXCLUDED.pending,
    refunded_payments = g.refunded_payments + EXCLUDED.refunded_payments,
    gross_minor       = g.gross_minor + EXCLUDED.gross_minor,
    refunded_minor    = g.refunded_minor + EXCLUDED.refunded_minor,
    net_minor         = g.net_minor + EXCLUDED.net_minor,
    success_rate      = round((g.succeeded + EXCLUDED.succeeded)::numeric
                              / NULLIF(g.succeeded + EXCLUDED.succeeded + g.failed + EXCLUDED.failed, 0), 6),
    refreshed_at      = EXCLUDED.refreshed_at
"""

MERCHANT_DAILY = _CONTRIB + f"""
, d AS (
    SELECT (created_at AT TIME ZONE 'UTC')::date AS day, merchant_id, currency, {_COUNTERS}
    FROM c GROUP BY 1, 2, 3
)
INSERT INTO gold.merchant_performance_daily AS g
    (day, merchant_id, currency, merchant_name, merchant_category, attempts, succeeded, failed,
     success_rate, gross_minor, refunded_minor, net_minor, avg_ticket_minor, refreshed_at)
SELECT d.day, d.merchant_id, d.currency, m.name, m.category, d.attempts, d.succeeded, d.failed,
       round(d.succeeded::numeric / NULLIF(d.succeeded + d.failed, 0), 6),
       d.gross_minor, d.refunded_minor, d.gross_minor - d.refunded_minor,
       d.gross_minor / NULLIF(d.succeeded, 0), clock_timestamp()
FROM d JOIN silver.merchants m USING (merchant_id)
ON CONFLICT (day, merchant_id, currency) DO UPDATE SET
    attempts         = g.attempts + EXCLUDED.attempts,
    succeeded        = g.succeeded + EXCLUDED.succeeded,
    failed           = g.failed + EXCLUDED.failed,
    gross_minor      = g.gross_minor + EXCLUDED.gross_minor,
    refunded_minor   = g.refunded_minor + EXCLUDED.refunded_minor,
    net_minor        = g.net_minor + EXCLUDED.net_minor,
    success_rate     = round((g.succeeded + EXCLUDED.succeeded)::numeric
                             / NULLIF(g.succeeded + EXCLUDED.succeeded + g.failed + EXCLUDED.failed, 0), 6),
    avg_ticket_minor = (g.gross_minor + EXCLUDED.gross_minor) / NULLIF(g.succeeded + EXCLUDED.succeeded, 0),
    refreshed_at     = EXCLUDED.refreshed_at
"""

FAILURE_REASONS = _CONTRIB + """
, d AS (
    SELECT (created_at AT TIME ZONE 'UTC')::date AS day, failure_code, payment_method, currency,
           sum(sign)::bigint AS failures, sum(sign * amount_minor)::bigint AS failed_amount_minor
    FROM c WHERE status = 'FAILED' GROUP BY 1, 2, 3, 4
)
INSERT INTO gold.failure_reasons_daily AS g
    (day, failure_code, payment_method, currency, failures, failed_amount_minor, refreshed_at)
SELECT day, failure_code, payment_method, currency, failures, failed_amount_minor, clock_timestamp() FROM d
ON CONFLICT (day, failure_code, payment_method, currency) DO UPDATE SET
    failures            = g.failures + EXCLUDED.failures,
    failed_amount_minor = g.failed_amount_minor + EXCLUDED.failed_amount_minor,
    refreshed_at        = EXCLUDED.refreshed_at
"""

FAILED_TRANSACTIONS = """
DELETE FROM gold.failed_transactions f USING gold_new n
WHERE f.payment_id = n.payment_id AND n.status <> 'FAILED';

INSERT INTO gold.failed_transactions
    (payment_id, merchant_id, merchant_category, customer_id, amount_minor, currency, payment_method,
     failure_code, created_at, failed_at, refreshed_at)
SELECT n.payment_id, n.merchant_id, m.category, n.customer_id, n.amount_minor, n.currency,
       n.payment_method, n.failure_code, n.created_at, n.updated_at, clock_timestamp()
FROM gold_new n JOIN silver.merchants m USING (merchant_id)
WHERE n.status = 'FAILED'
ON CONFLICT (payment_id) DO UPDATE SET
    failure_code = EXCLUDED.failure_code, failed_at = EXCLUDED.failed_at, refreshed_at = EXCLUDED.refreshed_at;
"""

PAYMENT_FACTS = f"""
INSERT INTO gold.payment_facts
    (payment_id, merchant_id, merchant_category, merchant_country, customer_id, amount_minor, currency,
     payment_method, status, outcome, failure_code, refunded_minor, created_at, updated_at,
     hour_of_day_utc, day_of_week_utc, version, refreshed_at)
SELECT n.payment_id, n.merchant_id, m.category, m.country, n.customer_id, n.amount_minor, n.currency,
       n.payment_method, n.status,
       CASE WHEN n.status IN {SUCCESS} THEN 'SUCCESS' WHEN n.status = 'FAILED' THEN 'FAILURE' ELSE 'PENDING' END,
       n.failure_code, n.refunded_minor, n.created_at, n.updated_at,
       extract(hour FROM n.created_at AT TIME ZONE 'UTC')::smallint,
       extract(isodow FROM n.created_at AT TIME ZONE 'UTC')::smallint,
       n.version, clock_timestamp()
FROM gold_new n JOIN silver.merchants m USING (merchant_id)
ON CONFLICT (payment_id) DO UPDATE SET
    status = EXCLUDED.status, outcome = EXCLUDED.outcome, failure_code = EXCLUDED.failure_code,
    refunded_minor = EXCLUDED.refunded_minor, updated_at = EXCLUDED.updated_at,
    version = EXCLUDED.version, refreshed_at = EXCLUDED.refreshed_at
WHERE gold.payment_facts.version < EXCLUDED.version;
"""

MARTS = ("transaction_volume_hourly", "merchant_performance_daily", "failure_reasons_daily",
         "failed_transactions", "payment_facts")


def ensure_session_tables(conn: psycopg.Connection) -> None:
    conn.execute(SESSION_TEMP_TABLES)


def apply_deltas(conn: psycopg.Connection) -> int:
    """Fold gold_old/gold_new into every mart. Call inside the run's transaction."""
    changed = conn.execute("SELECT count(*) AS n FROM gold_new").fetchone()["n"]
    if not changed:
        return 0
    for sql in (VOLUME_HOURLY, MERCHANT_DAILY, FAILURE_REASONS, FAILED_TRANSACTIONS, PAYMENT_FACTS):
        conn.execute(sql)
    return changed


def rebuild_all(conn: psycopg.Connection) -> int:
    """Recompute every mart from silver.payments in one transaction (recovery / audit tool)."""
    with conn.transaction():
        ensure_session_tables(conn)
        conn.execute("TRUNCATE " + ", ".join(f"gold.{m}" for m in MARTS))
        conn.execute("INSERT INTO gold_new SELECT * FROM silver.payments")
        return apply_deltas(conn)
