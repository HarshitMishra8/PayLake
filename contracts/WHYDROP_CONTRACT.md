# Data contract: PayLake → WhyDrop (v1)

WhyDrop (catalogue 28.2) analyses why payments fail and trains models that predict failures.
PayLake provides it with validated, deduplicated, analytics-ready tables in the warehouse's `gold`
schema. WhyDrop never reads TrueLedger's OLTP database, Kafka, bronze, or silver.

| | |
|---|---|
| Interface | PostgreSQL, database `paylake_wh`, schema `gold`, read-only |
| Access | Grant the NOLOGIN role `paylake_reader` (SELECT on `gold` only) to WhyDrop's login role |
| Freshness SLA | Gold trails the source by ≤ `FRESHNESS_SLA_WARN_SECONDS` (default 30 s) in normal operation. `paylake freshness` exits non-zero on breach, so a WhyDrop job can check before it reads. |
| Consistency | Each transformer run commits silver and every gold mart in one transaction: readers never see a half-applied batch, and marts always agree with each other. |
| Money | `BIGINT` minor units + `currency`. Never sum across currencies. |
| Time | `TIMESTAMPTZ`; buckets are UTC and based on the payment's `created_at`. |

## Tables

### `gold.payment_facts`: one row per payment (training / scoring table)
Key `payment_id`. Upserted whenever the payment changes (version-guarded).

| column | meaning |
|---|---|
| `outcome` | **Label.** `SUCCESS` (incl. later refunded), `FAILURE`, or `PENDING` (unresolved: exclude from training) |
| `failure_code` | Reason when `outcome = FAILURE` |
| `amount_minor`, `currency`, `payment_method` | Features known at attempt time |
| `merchant_id`, `merchant_category`, `merchant_country`, `customer_id` | Entity features |
| `hour_of_day_utc`, `day_of_week_utc` (ISO, 1 = Mon) | Time features |
| `created_at`, `updated_at`, `version` | Use `created_at` for time-based train/test splits |
| `status`, `refunded_minor` | Final business state (do **not** use as features: they leak the label) |

### `gold.failed_transactions`: one row per failed payment
Key `payment_id`; `failed_at` = time of the failure event. For drill-down and case analysis.

### `gold.failure_reasons_daily`
Grain `(day, failure_code, payment_method, currency)`: `failures`, `failed_amount_minor`.

### `gold.transaction_volume_hourly`
Grain `(hour_utc, currency)`: `attempts, succeeded, failed, pending, refunded_payments,
gross_minor, refunded_minor, net_minor, success_rate`.
`success_rate = succeeded / (succeeded + failed)`; pending attempts are excluded; NULL when no attempt
in the bucket has resolved yet.

### `gold.merchant_performance_daily`
Grain `(day, merchant_id, currency)`: the same counters + `avg_ticket_minor` (integer division).

### `gold.v_revenue_trend` (view)
Daily per currency, with `net_minor_7d_avg` (trailing 7 calendar days).

## Guarantees and non-guarantees
* No duplicates: every event is applied at most once (`event_id` primary key in silver), so counts
  are exact. Replays and relay re-sends do not change gold (verified by the benchmark).
* Invalid source events are excluded and visible in `quarantine.events` with a reason. WhyDrop must
  not treat quarantined events as failed payments.
* Late events: a payment's row is updated in place when its state changes (for example a refund days
  later). Snapshot `payment_facts` if a model needs point-in-time labels.
* Additive changes (new columns, new tables) may happen at any time; select explicit columns. Breaking
  changes create a new table (`..._v2`) and the old one is kept for one release.
