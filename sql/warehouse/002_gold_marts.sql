-- Gold: analytics-ready marts derived from silver.payments (current state).
-- Grain is chosen per question; every mart is rebuilt only for the keys a run touched.
-- Revenue semantics: gross = captured amount of payments that succeeded (incl. those later refunded),
-- net = gross - refunded. Buckets use the payment's created_at in UTC.

CREATE TABLE gold.transaction_volume_hourly (
    hour_utc           timestamptz NOT NULL,
    currency           char(3)     NOT NULL,
    attempts           bigint      NOT NULL,
    succeeded          bigint      NOT NULL,
    failed             bigint      NOT NULL,
    pending            bigint      NOT NULL,
    refunded_payments  bigint      NOT NULL,
    gross_minor        bigint      NOT NULL,
    refunded_minor     bigint      NOT NULL,
    net_minor          bigint      NOT NULL,
    -- succeeded / (succeeded + failed); NULL while every attempt in the bucket is still pending.
    success_rate       numeric(7, 6),
    refreshed_at       timestamptz NOT NULL,
    PRIMARY KEY (hour_utc, currency)
);

CREATE TABLE gold.merchant_performance_daily (
    day               date         NOT NULL,
    merchant_id       uuid         NOT NULL,
    currency          char(3)      NOT NULL,
    merchant_name     varchar(120) NOT NULL,
    merchant_category varchar(40)  NOT NULL,
    attempts          bigint       NOT NULL,
    succeeded         bigint       NOT NULL,
    failed            bigint       NOT NULL,
    success_rate      numeric(7, 6),
    gross_minor       bigint       NOT NULL,
    refunded_minor    bigint       NOT NULL,
    net_minor         bigint       NOT NULL,
    avg_ticket_minor  bigint,      -- integer division of gross by succeeded: no float money
    refreshed_at      timestamptz  NOT NULL,
    PRIMARY KEY (day, merchant_id, currency)
);

CREATE TABLE gold.failure_reasons_daily (
    day                  date        NOT NULL,
    failure_code         varchar(40) NOT NULL,
    payment_method       varchar(16) NOT NULL,
    currency             char(3)     NOT NULL,
    failures             bigint      NOT NULL,
    failed_amount_minor  bigint      NOT NULL,
    refreshed_at         timestamptz NOT NULL,
    PRIMARY KEY (day, failure_code, payment_method, currency)
);

-- Row-level failed payments: WhyDrop's input for payment-failure analysis.
CREATE TABLE gold.failed_transactions (
    payment_id         uuid         PRIMARY KEY,
    merchant_id        uuid         NOT NULL,
    merchant_category  varchar(40)  NOT NULL,
    customer_id        uuid         NOT NULL,
    amount_minor       bigint       NOT NULL,
    currency           char(3)      NOT NULL,
    payment_method     varchar(16)  NOT NULL,
    failure_code       varchar(40)  NOT NULL,
    created_at         timestamptz  NOT NULL,
    failed_at          timestamptz  NOT NULL,
    refreshed_at       timestamptz  NOT NULL
);
CREATE INDEX ix_failed_transactions_failed_at ON gold.failed_transactions (failed_at);

-- One row per payment with model-ready features: WhyDrop's training/scoring table.
CREATE TABLE gold.payment_facts (
    payment_id          uuid        PRIMARY KEY,
    merchant_id         uuid        NOT NULL,
    merchant_category   varchar(40) NOT NULL,
    merchant_country    char(2)     NOT NULL,
    customer_id         uuid        NOT NULL,
    amount_minor        bigint      NOT NULL,
    currency            char(3)     NOT NULL,
    payment_method      varchar(16) NOT NULL,
    status              varchar(20) NOT NULL,
    outcome             varchar(10) NOT NULL CHECK (outcome IN ('SUCCESS', 'FAILURE', 'PENDING')),
    failure_code        varchar(40),
    refunded_minor      bigint      NOT NULL,
    created_at          timestamptz NOT NULL,
    updated_at          timestamptz NOT NULL,
    hour_of_day_utc     smallint    NOT NULL,
    day_of_week_utc     smallint    NOT NULL,   -- ISO: 1 = Monday
    version             integer     NOT NULL,
    refreshed_at        timestamptz NOT NULL
);
CREATE INDEX ix_payment_facts_created ON gold.payment_facts (created_at);

-- Daily revenue with a trailing 7-day moving average, per currency.
CREATE VIEW gold.v_revenue_trend AS
WITH daily AS (
    SELECT (hour_utc AT TIME ZONE 'UTC')::date AS day,
           currency,
           sum(attempts)::bigint       AS attempts,
           sum(succeeded)::bigint      AS succeeded,
           sum(failed)::bigint         AS failed,
           sum(gross_minor)::bigint    AS gross_minor,
           sum(refunded_minor)::bigint AS refunded_minor,
           sum(net_minor)::bigint      AS net_minor
    FROM gold.transaction_volume_hourly
    GROUP BY 1, 2
)
SELECT day, currency, attempts, succeeded, failed, gross_minor, refunded_minor, net_minor,
       round(succeeded::numeric / NULLIF(succeeded + failed, 0), 6) AS success_rate,
       -- numeric (exact), rounded to whole minor units
       round(avg(net_minor) OVER w)::bigint AS net_minor_7d_avg
FROM daily
WINDOW w AS (PARTITION BY currency ORDER BY day RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW);
