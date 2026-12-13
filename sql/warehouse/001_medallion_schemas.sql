-- PayLake analytical warehouse: bronze (raw), silver (clean), gold (marts), quarantine, ops.

CREATE SCHEMA bronze;
CREATE SCHEMA silver;
CREATE SCHEMA gold;
CREATE SCHEMA quarantine;
CREATE SCHEMA ops;

-- ---------------------------------------------------------------- bronze
-- Every decodable Kafka message, exactly as received. Never updated or deleted.
CREATE TABLE bronze.raw_events (
    bronze_id        bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic            text        NOT NULL,
    kafka_partition  integer     NOT NULL,
    kafka_offset     bigint      NOT NULL,
    message_key      text,
    -- Copied out of the payload for lookups only; NOT trusted until silver validates it.
    event_id         text,
    payload          jsonb       NOT NULL,
    kafka_timestamp  timestamptz,
    ingested_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- Id of the inserting transaction. The transformer's watermark is on this column (see
    -- paylake/transform/runner.py): ids from an IDENTITY column can become visible out of order when
    -- writers run concurrently, transaction ids below the snapshot xmin cannot.
    ingest_xid       xid8        NOT NULL DEFAULT pg_current_xact_id(),

    -- Re-reading the same Kafka offset (consumer restart, offset reset) is a no-op.
    CONSTRAINT uq_bronze_kafka_coordinates UNIQUE (topic, kafka_partition, kafka_offset)
);
CREATE INDEX ix_bronze_watermark ON bronze.raw_events (ingest_xid, bronze_id);

CREATE FUNCTION bronze.reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'bronze.raw_events is append-only (% rejected)', TG_OP;
END $$;
CREATE TRIGGER trg_bronze_immutable BEFORE UPDATE OR DELETE ON bronze.raw_events
    FOR EACH ROW EXECUTE FUNCTION bronze.reject_mutation();

-- ---------------------------------------------------------------- silver
CREATE TABLE silver.merchants (
    merchant_id    uuid         PRIMARY KEY,
    name           varchar(120) NOT NULL,
    category       varchar(40)  NOT NULL,
    country        char(2)      NOT NULL,
    version        integer      NOT NULL,
    created_at     timestamptz  NOT NULL,
    last_event_id  uuid         NOT NULL,
    loaded_at      timestamptz  NOT NULL DEFAULT clock_timestamp()
);

-- One row per unique, valid payment event (the full, replayable history).
CREATE TABLE silver.payment_events (
    event_id            uuid        PRIMARY KEY,
    event_type          varchar(48) NOT NULL,
    payment_id          uuid        NOT NULL,
    version             integer     NOT NULL,
    merchant_id         uuid        NOT NULL REFERENCES silver.merchants (merchant_id),
    customer_id         uuid        NOT NULL,
    amount_minor        bigint      NOT NULL CHECK (amount_minor > 0),
    refunded_minor      bigint      NOT NULL CHECK (refunded_minor >= 0),
    currency            char(3)     NOT NULL,
    payment_method      varchar(16) NOT NULL,
    status              varchar(20) NOT NULL,
    failure_code        varchar(40),
    payment_created_at  timestamptz NOT NULL,
    payment_updated_at  timestamptz NOT NULL,
    occurred_at         timestamptz NOT NULL,   -- source commit time (outbox)
    published_at        timestamptz,            -- relay -> Kafka
    kafka_timestamp     timestamptz,
    bronze_id           bigint      NOT NULL,
    ingested_at         timestamptz NOT NULL,   -- Kafka -> bronze
    run_id              bigint      NOT NULL,   -- transformer run that published it to gold
    is_current          boolean     NOT NULL,   -- false when a newer version had already arrived
    UNIQUE (payment_id, version)
);
CREATE INDEX ix_payment_events_run ON silver.payment_events (run_id);

-- Current state per payment, version-guarded: an older or duplicate event can never overwrite it.
CREATE TABLE silver.payments (
    payment_id      uuid        PRIMARY KEY,
    merchant_id     uuid        NOT NULL REFERENCES silver.merchants (merchant_id),
    customer_id     uuid        NOT NULL,
    amount_minor    bigint      NOT NULL CHECK (amount_minor > 0),
    refunded_minor  bigint      NOT NULL CHECK (refunded_minor >= 0),
    currency        char(3)     NOT NULL,
    payment_method  varchar(16) NOT NULL,
    status          varchar(20) NOT NULL,
    failure_code    varchar(40),
    version         integer     NOT NULL,
    created_at      timestamptz NOT NULL,
    updated_at      timestamptz NOT NULL,
    last_event_id   uuid        NOT NULL,
    loaded_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (refunded_minor <= amount_minor)
);
CREATE INDEX ix_silver_payments_created ON silver.payments (created_at);
CREATE INDEX ix_silver_payments_updated ON silver.payments (updated_at);
CREATE INDEX ix_silver_payments_merchant_created ON silver.payments (merchant_id, created_at);

-- ---------------------------------------------------------------- quarantine
-- Events that failed validation. They never reach silver or gold. `retryable` rows (a payment that
-- arrived before its merchant) are re-checked on later runs until resolved or out of attempts.
CREATE TABLE quarantine.events (
    bronze_id        bigint      PRIMARY KEY,
    event_id         text,
    event_type       text,
    reason           text        NOT NULL,
    details          text,
    payload          jsonb       NOT NULL,
    retryable        boolean     NOT NULL DEFAULT false,
    attempts         integer     NOT NULL DEFAULT 1,
    first_seen_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_attempt_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_attempt_at  timestamptz,
    resolved_at      timestamptz,
    run_id           bigint      NOT NULL
);
CREATE INDEX ix_quarantine_retry ON quarantine.events (next_attempt_at)
    WHERE retryable AND resolved_at IS NULL;
CREATE INDEX ix_quarantine_reason ON quarantine.events (reason);

-- ---------------------------------------------------------------- ops
CREATE TABLE ops.watermarks (
    pipeline         text        PRIMARY KEY,
    last_xid         xid8        NOT NULL DEFAULT '0',
    last_bronze_id   bigint      NOT NULL DEFAULT 0,
    updated_at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO ops.watermarks (pipeline) VALUES ('bronze_to_gold');

CREATE TABLE ops.heartbeats (
    component  text        PRIMARY KEY,
    beat_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    details    jsonb
);

CREATE TABLE ops.pipeline_runs (
    run_id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stage              text        NOT NULL,
    status             text        NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    started_at         timestamptz NOT NULL DEFAULT clock_timestamp(),
    -- For transformer runs: set as the last statement of the run's transaction, i.e. the moment
    -- (within ~1 ms) its silver and gold rows became visible. The end of the latency measurement.
    finished_at        timestamptz,
    events_in          integer     NOT NULL DEFAULT 0,
    events_valid       integer     NOT NULL DEFAULT 0,
    events_duplicate   integer     NOT NULL DEFAULT 0,
    events_stale       integer     NOT NULL DEFAULT 0,
    events_quarantined integer     NOT NULL DEFAULT 0,
    events_recovered   integer     NOT NULL DEFAULT 0,
    gold_keys          integer     NOT NULL DEFAULT 0,
    error              text,
    details            jsonb
);
CREATE INDEX ix_pipeline_runs_stage_started ON ops.pipeline_runs (stage, started_at DESC);

CREATE TABLE ops.dq_results (
    run_id       bigint  NOT NULL REFERENCES ops.pipeline_runs (run_id),
    check_name   text    NOT NULL,
    rows_checked integer NOT NULL,
    rows_failed  integer NOT NULL,
    PRIMARY KEY (run_id, check_name)
);

-- Messages the ingestor could not decode (not UTF-8 / not a JSON object). Also sent to the DLQ topic.
CREATE TABLE ops.dead_letters (
    id               bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic            text        NOT NULL,
    kafka_partition  integer     NOT NULL,
    kafka_offset     bigint      NOT NULL,
    message_key      text,
    raw_value        bytea,
    error            text        NOT NULL,
    received_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_dead_letter_coordinates UNIQUE (topic, kafka_partition, kafka_offset)
);

CREATE TABLE ops.sla_events (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    checked_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    metric       text        NOT NULL,
    value_s      double precision,
    threshold_s  double precision,
    severity     text        NOT NULL CHECK (severity IN ('OK', 'WARN', 'CRITICAL')),
    details      jsonb
);
