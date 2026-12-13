-- TrueLedger-compatible source schema used when PayLake runs standalone.
-- Conventions follow TrueLedger: UUIDv7 keys, BIGINT minor units for money, TIMESTAMPTZ everywhere.

CREATE TABLE merchants (
    id          uuid         PRIMARY KEY DEFAULT uuidv7(),
    name        varchar(120) NOT NULL,
    category    varchar(40)  NOT NULL,
    country     char(2)      NOT NULL,
    version     integer      NOT NULL DEFAULT 1,
    created_at  timestamptz  NOT NULL DEFAULT now()
);

CREATE TABLE customers (
    id          uuid        PRIMARY KEY DEFAULT uuidv7(),
    country     char(2)     NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE payments (
    id              uuid        PRIMARY KEY DEFAULT uuidv7(),
    merchant_id     uuid        NOT NULL REFERENCES merchants (id),
    customer_id     uuid        NOT NULL REFERENCES customers (id),
    amount_minor    bigint      NOT NULL,
    refunded_minor  bigint      NOT NULL DEFAULT 0,
    currency        char(3)     NOT NULL,
    payment_method  varchar(16) NOT NULL,
    status          varchar(20) NOT NULL DEFAULT 'PENDING',
    failure_code    varchar(40),
    -- Incremented on every change; travels with each event so consumers can order and dedupe.
    version         integer     NOT NULL DEFAULT 1,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT ck_payments_amount   CHECK (amount_minor > 0),
    CONSTRAINT ck_payments_refund   CHECK (refunded_minor BETWEEN 0 AND amount_minor),
    CONSTRAINT ck_payments_currency CHECK (currency ~ '^[A-Z]{3}$'),
    CONSTRAINT ck_payments_method   CHECK (payment_method IN ('CARD', 'UPI', 'NETBANKING', 'WALLET')),
    CONSTRAINT ck_payments_status   CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED',
                                                      'PARTIALLY_REFUNDED', 'REFUNDED')),
    CONSTRAINT ck_payments_failure  CHECK ((status = 'FAILED') = (failure_code IS NOT NULL))
);

CREATE INDEX ix_payments_merchant ON payments (merchant_id);
-- PayLake's freshness monitor reads max(updated_at).
CREATE INDEX ix_payments_updated ON payments (updated_at);

-- Transactional outbox. The application inserts one row in the SAME transaction as the business
-- change, so an event exists if and only if the change committed. The relay publishes rows to Kafka
-- and then stamps published_at; until then the row is retried (at-least-once delivery).
CREATE TABLE outbox_events (
    id                bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id          uuid        NOT NULL DEFAULT uuidv7(),
    aggregate_type    varchar(32) NOT NULL,
    aggregate_id      uuid        NOT NULL,
    aggregate_version integer     NOT NULL,
    event_type        varchar(48) NOT NULL,
    -- Full state snapshot of the aggregate after the change (event-carried state transfer).
    payload           jsonb       NOT NULL,
    -- clock_timestamp(), not now(): the outbox insert is the last statement before COMMIT, so this is
    -- within a millisecond of the commit time. It is the start of the end-to-end latency measurement.
    occurred_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at      timestamptz,

    CONSTRAINT uq_outbox_event_id UNIQUE (event_id)
);

-- The relay's only query: oldest unpublished rows. A partial index stays small however big the table grows.
CREATE INDEX ix_outbox_unpublished ON outbox_events (id) WHERE published_at IS NULL;
