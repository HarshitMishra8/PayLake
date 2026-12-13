# PayLake

[![ci](https://github.com/HarshitMishra8/PayLake/actions/workflows/ci.yml/badge.svg)](https://github.com/HarshitMishra8/PayLake/actions/workflows/ci.yml)

**Event-driven payments data platform.** PayLake moves committed payment changes from TrueLedger's
transactional PostgreSQL database, through Apache Kafka, into a separate PostgreSQL warehouse
organised as bronze → silver → gold layers. Along the way it validates every event, quarantines bad
data, and publishes analytics-ready marts about a third of a second after the source commit (measured P50).

Analysts and downstream systems (WhyDrop) query the warehouse, never the payments database. That
keeps analytical load off the transaction path, and they read consistent, deduplicated, validated data.

### Headline result (measured, not estimated)

| | |
|---|---|
| **End-to-end data freshness** (source commit → visible in gold) | **P50 0.33 s · P95 0.50 s** at ~222 events/s |
| Throughput (backlog drain, Kafka → gold) | **8,141 events/s** |
| Invalid events caught by data-quality checks | **81 / 81** (0 false positives) |
| Duplicates prevented on replay | **58,076 / 58,076** (outbox re-send) and **116,172** Kafka re-reads → 0 new rows |
| Recovery after `SIGKILL` under load | caught up **1.1–2.9 s** after restart; gold reconciled every time |

Apple M4 (10 cores, 16 GB), Docker on OrbStack. Methodology and full results are in [Benchmark](#benchmark).

---

## Contents
[Architecture](#architecture) · [Quick start](#quick-start) · [How it works](#how-it-works) ·
[Data quality](#data-quality) · [Failure handling](#failure-handling-and-delivery-guarantees) ·
[Benchmark](#benchmark) · [Integration](#integration-trueledger-and-whydrop) ·
[Configuration](#configuration) · [Testing](#testing-and-ci) · [Layout](#repository-layout) ·
[Design decisions and limitations](#design-decisions-and-limitations)

## Architecture

```mermaid
flowchart LR
    subgraph OLTP["source-db: PostgreSQL 18 (TrueLedger)"]
        P[(payments<br/>merchants<br/>customers)]
        O[(outbox_events)]
        P -. same transaction .- O
    end
    subgraph K["Kafka 4.1 (KRaft, no ZooKeeper)"]
        T1[[trueledger.payments.v1<br/>3 partitions, key = payment_id]]
        T2[[trueledger.merchants.v1]]
        DLQ[[paylake.dlq.v1]]
    end
    subgraph WH["warehouse-db: PostgreSQL 18 (analytics)"]
        B[(bronze.raw_events<br/>append-only)]
        S[(silver.payment_events<br/>silver.payments<br/>silver.merchants)]
        G[(gold marts)]
        Q[(quarantine.events)]
        OPS[(ops: runs, DQ results,<br/>watermarks, SLA events)]
    end
    O -->|relay: poll, produce,<br/>mark published| T1 & T2
    T1 & T2 -->|ingestor: write, then<br/>commit offsets| B
    T1 -. undecodable .-> DLQ
    B -->|transformer: Pandas DQ funnel<br/>one transaction per batch| S
    S -->|SQL deltas, same transaction| G
    B -. failed checks .-> Q
    G --> BI[BI / analysts]
    G --> WD[WhyDrop]
    MON[monitor] -. freshness SLA .-> OPS
```

| Container | Role |
|---|---|
| `source-db` | Stand-in for TrueLedger's database: payments + transactional outbox |
| `warehouse-db` | Analytical database: `bronze`, `silver`, `gold`, `quarantine`, `ops` schemas |
| `kafka` | Single broker, combined broker/controller in KRaft mode, 512 MB heap |
| `relay` | Outbox → Kafka (`paylake relay`) |
| `ingestor` | Kafka → bronze, DLQ for poison messages (`paylake ingest`) |
| `transformer` | bronze → silver → gold, incremental and atomic (`paylake transform`) |
| `monitor` | Independent watchdog for freshness SLA and heartbeats (`paylake monitor`) |
| `generator` | Optional synthetic TrueLedger traffic (`--profile demo`) |

The pipeline services share one Python image (443 MB, multi-stage build). Under 150 payments/s of generated load, all seven containers together used about 1.1 GB of RAM (`docker stats`, sampled three times).

## Quick start

Requirements: Docker with Compose v2, [uv](https://docs.astral.sh/uv/) (for the host-side CLI and tests).

```bash
make up          # creates .env from .env.example, builds, starts everything, waits for health
make demo        # adds synthetic traffic: 50 payments/s with 1% invalid events
make status      # freshness / SLA, latency, row counts per layer, quarantine, recent runs
make logs        # structured JSON logs of the pipeline services
make test        # ruff + unit + integration tests (real Postgres and Kafka)
make bench       # reproducible benchmark on a fresh stack -> benchmarks/results/
make reset       # stop and delete all data
```

Without `make`: `cp .env.example .env && docker compose up -d --build --wait`.

### Recorded walkthrough
A real recording of [`scripts/demo.sh`](scripts/demo.sh) against a fresh stack (2.5 minutes, shown at
1.5× speed): live traffic, gold queries, `SIGKILL` of the transformer (the freshness SLA goes
**WARN**, then back to OK 6 s after restart), poison messages to the DLQ, a full outbox replay that
changes nothing, and gold reconciling with the source.

![PayLake walkthrough](docs/demo.gif)

Play the original in a terminal with `asciinema play docs/demo.cast`, or re-record it with
`asciinema rec -c scripts/demo.sh docs/demo.cast`. A manual version with talking points is in
[docs/DEMO.md](docs/DEMO.md).

## How it works

### 1. Source and transactional outbox
TrueLedger-style service code (`paylake/generator.py::SourceWriter`) changes a payment and inserts the
matching event into `outbox_events` **in the same database transaction**. If the transaction commits,
the event exists; if it rolls back, neither does. This avoids the dual-write problem (update the
database, then publish to Kafka, and crash in between). `occurred_at` is `clock_timestamp()` of the
outbox insert, the last statement before `COMMIT`: it is the start of every latency measurement.

Each event carries the payment's **full state after the change** and a per-payment `version`. With full
state plus version, consumers can deduplicate, reorder, and recover from a missed intermediate event.
PayLake does **not** use database-level change data capture: events exist because the application
writes them.

### 2. Outbox relay → Kafka
In one source transaction the relay locks up to 500 unpublished rows (`FOR UPDATE SKIP LOCKED`),
produces them with an idempotent producer (`enable.idempotence`, `acks=all`), waits for every broker
acknowledgement, and only then sets `published_at`. A crash before that update means the batch is
sent again: **at-least-once** delivery, by design. Rows are selected by `published_at IS NULL`, not by
"id greater than last sent", so a transaction that commits late with a lower id is never skipped.
The message key is the payment id, so one payment's events stay in order on one partition.

### 3. Bronze: raw and immutable
The ingestor writes each batch to `bronze.raw_events` and **then** commits Kafka offsets. Bronze is
unique on `(topic, partition, offset)`, so re-reading offsets after a crash or reset is a no-op. A
trigger rejects every `UPDATE` and `DELETE`. Messages that are not UTF-8 JSON objects (or that contain
NUL, which `jsonb` cannot store) are **poison**: they go to the `paylake.dlq.v1` topic and
`ops.dead_letters` with the error, instead of blocking the partition forever. Transient database errors
are retried with capped exponential backoff and jitter. If the retries run out, the process exits
without committing offsets, and Docker restarts it.

### 4. Silver: validated, deduplicated, typed
The transformer reads new bronze rows incrementally and runs a Pandas **data-quality funnel** (below).
Rows that pass are typed (money stays `Int64`, never float), deduplicated by `event_id`, checked
against the payment's current state, and bulk-loaded with `COPY` into `silver.payment_events`, the full
history. `silver.payments` holds the current state per payment, updated by a **version guard**
(`WHERE stored.version < incoming.version`), so a replayed or late event can never overwrite newer data.

**Incremental cursor.** The watermark is not "bronze_id greater than N". Identity values are assigned
before commit, so with concurrent writers row 11 can become visible before row 10, and an id
watermark would skip row 10 forever. Each bronze row instead records the inserting transaction id
(`xid8`). A batch takes only rows whose transaction id is below the current snapshot's `xmin`: every
transaction below `xmin` has finished, so that set can no longer grow. An integration test
reproduces the out-of-order commit and proves nothing is skipped.

### 5. Gold: analytics-ready marts (SQL)
| Mart | Grain | Used for |
|---|---|---|
| `gold.transaction_volume_hourly` | hour × currency | volumes, success rate, gross / refunded / net revenue |
| `gold.merchant_performance_daily` | day × merchant × currency | merchant success rate, revenue, average ticket |
| `gold.failure_reasons_daily` | day × failure_code × method × currency | failure analysis |
| `gold.failed_transactions` | payment | failed-payment drill-down (WhyDrop) |
| `gold.payment_facts` | payment | ML features + outcome label (WhyDrop) |
| `gold.v_revenue_trend` | day × currency (view) | revenue trend with 7-day moving average |

Marts are maintained with **additive deltas**: for each payment that changed in a batch,
`mart += contribution(new state) − contribution(old state)`. The cost depends on the batch, not on how
many rows a bucket already holds. `paylake rebuild-gold` recomputes everything from silver with the
same SQL, and a test asserts that incremental and rebuilt marts are identical.

**Atomicity.** Silver inserts, the current-state upsert, gold deltas, quarantine rows, the watermark
move and the run record all commit in **one warehouse transaction**. A crash at any point rolls back
the whole batch, and the next run re-reads the same bronze rows. A transaction-scoped advisory lock
makes a second transformer instance a no-op.

### 6. Monitoring and freshness SLA
`paylake monitor` runs as its own container, so it keeps reporting when the transformer is down.
* **`freshness_lag_s`** = source `max(payments.updated_at)` − silver `max(payments.updated_at)`: how many
  seconds of committed source changes are not yet in gold. Both sides are the same column, stamped by
  the source clock, so clock skew between containers cannot distort it.
* Outbox and bronze backlogs, ingestor/transformer heartbeats, and rolling P50/P95 end-to-end latency.
* `FRESHNESS_SLA_WARN_SECONDS` (30) / `FRESHNESS_SLA_CRITICAL_SECONDS` (120) set the severity. Non-OK
  checks go to `ops.sla_events`. `paylake freshness` exits `0/1/2` (OK/WARN/CRITICAL), so cron, CI or a
  downstream job can gate on it.
* Every transformer run is recorded in `ops.pipeline_runs` (counts in / valid / duplicate / stale /
  quarantined / recovered, duration, error), with per-check results in `ops.dq_results`.

## Data quality

Checks run as an ordered funnel. The first failing check becomes the quarantine reason, and every
check's `(rows_checked, rows_failed)` is stored per run.

| Category | Checks |
|---|---|
| Schema / envelope | payload is an object · required envelope fields · `event_id` is a UUID · known `event_type` · supported `schema_version` · known source · aggregate type matches event · `occurred_at` parses · version is a positive integer |
| Nulls and types | required payload fields present · amounts and versions are JSON integers (not `"12.50"`, `12.0` or `true`) · ids are UUIDs · timestamps parse |
| Domain | supported currency · known payment method and status · `amount > 0` · `0 ≤ refunded ≤ amount` · `updated_at ≥ created_at` · envelope matches payload |
| Consistency | event type matches status · `failure_code` iff `FAILED` · refund amount matches status · valid state transition (reachability) · immutable fields unchanged · refunds never decrease |
| Duplicates | same `event_id` within the batch or already in silver → dropped and counted (not an error under at-least-once) · same `(payment_id, version)` under another `event_id` → `version_conflict` |
| Referential integrity | merchant must exist in `silver.merchants`; if not, **retryable** quarantine with backoff (late-arriving reference data), resolved automatically when the merchant arrives |

The generator's fault injector writes eight kinds of invalid events straight into the outbox
(bypassing the payments table, like a buggy publisher). The benchmark checks that **every** injected
event is quarantined and nothing else is.

## Failure handling and delivery guarantees

| Failure | What happens | Result |
|---|---|---|
| Source transaction rolls back | outbox row rolls back with it | no phantom event |
| Relay crashes after producing, before marking | batch is produced again | duplicates in Kafka → absorbed by `event_id` |
| Kafka unavailable | relay transaction rolls back; backoff, retry | events wait in the outbox |
| Ingestor crashes after DB write, before offset commit | messages re-consumed; static group membership hands its partitions straight back on restart | `ON CONFLICT (topic, partition, offset) DO NOTHING` |
| Poison message | DLQ topic + `ops.dead_letters`, offset committed | partition keeps flowing |
| Warehouse unavailable | retry with backoff, then exit without committing offsets | restart resumes from last commit |
| Transformer crashes mid-batch | whole batch transaction rolls back | rerun reproduces it exactly |
| Invalid event | `quarantine.events` with reason + raw payload | never reaches silver or gold |
| Payment before its merchant | retryable quarantine | flows through when the merchant arrives |
| Out-of-order / late event | kept in history, version guard protects current state | gold reflects the newest version |

End to end: **at-least-once delivery + idempotent processing = effectively-once results in gold.**

## Benchmark

Every number below was measured by [`scripts/benchmark.py`](scripts/benchmark.py) in one run on a fresh
stack (`make bench`), at commit `388bf4b`. The raw output is committed:
[`benchmarks/results/20261213T121051Z.json`](benchmarks/results/20261213T121051Z.json) /
[`.md`](benchmarks/results/20261213T121051Z.md).

**Hardware:** Apple M4, 10 cores, 16 GB RAM, macOS 27.2 · Docker 29.8 on OrbStack (VM: 10 CPUs, 7.8 GB).
All seven containers and the load generator share this one machine.

### Methodology
* **Timestamps, not estimates.** Each event carries `occurred_at` (outbox insert, the last statement of
  the source transaction), `published_at` (relay), `ingested_at` (bronze) and its transformer
  `run_id`, whose `finished_at` is the last statement before that run's `COMMIT`.
  **End-to-end latency = `finished_at − occurred_at`**: the time from a committed source transaction to
  that change being queryable in gold. All are server-side timestamps from the same Docker VM clock.
* **Load.** A seeded, open-loop generator (`--seed 2026`) creates payment lifecycles in the source
  database: create, then succeed or fail after 50–1000 ms, and 5% are refunded 0.5–3 s later. 1% of
  payments also produce an injected invalid event (8 kinds).
* **Phases.** A: 60 s steady load. B: relay stopped, 20,000 payments (40,826 events) preloaded, relay
  restarted, time to drain. C: injected faults vs. quarantine, 20 poison messages vs. DLQ.
  D: re-publish the entire outbox, then reset the consumer group to offset 0. E: for each service,
  `SIGKILL` under load, 15 s down, restart. *Caught up* means freshness lag back within 2× the steady-state
  P95 (floor 1 s) and the bronze backlog cleared. After every phase, gold is reconciled against the source
  (count, amount and refund totals per status, plus the hourly attempts total).

### Results

**A. Steady state:** 8,186 payments, 16,799 events, offered **222 events/s**. The target was 200
payments/s; the generator, running on the host through Docker port forwarding, sustained about 136/s,
so the measured offered rate is reported, not the target.

| stage (seconds) | P50 | P95 | P99 | max |
|---|---|---|---|---|
| relay: outbox → Kafka | 0.008 | 0.093 | 0.105 | 2.31 |
| ingest: Kafka → bronze | 0.120 | 0.212 | 0.222 | 1.20 |
| transform: bronze → silver + gold | 0.178 | 0.288 | 0.379 | 2.34 |
| **end to end** | **0.327** | **0.501** | **0.581** | **3.73** |

The monitor's sampled `freshness_lag_s`: P50 0.34 s, max 1.39 s. Gold reconciled with the source.
The max values are single outliers (a few runs paused for up to 2.3 s while every container shared the
CPU). P99 is the better guide to the tail.

**B. Throughput:** 40,826 queued events drained in 5.02 s (first Kafka publish → last gold commit):
**8,141 events/s** end to end. Stage rates: relay 16,946/s, ingest 13,154/s; the transformer is the
bottleneck, as expected for the stage that validates and aggregates. Gold reconciled.

**C. Data quality:** 81 invalid events injected, **81 quarantined (recall 1.0), 0 false positives**.
Record pass rate 99.53%. 20/20 poison messages dead-lettered without blocking the partition.
One injected event was caught as `version_conflict`: two faults were injected into the same
failed payment, so the second claimed a version that was already taken.

**D. Replay / idempotency**

| replay | replayed | new silver rows | new bronze rows | gold unchanged |
|---|---|---|---|---|
| whole outbox re-published | 58,076 events (58,076 duplicates absorbed in 6.2 s) | 0 | 58,076 (bronze records every delivery) | ✅ |
| consumer group reset to offset 0 | 116,172 messages | 0 | 0 | ✅ |

**E. Recovery** (`SIGKILL` under load)

| service killed | outage | catch-up after restart | peak freshness lag | gold reconciles |
|---|---|---|---|---|
| transformer | 24.9 s | 2.9 s | 27.6 s | ✅ |
| ingestor | 15.3 s | 1.1 s | 15.7 s | ✅ |
| relay | 18.3 s | 1.4 s | 18.9 s | ✅ |

Outage = `docker compose kill` → `start` returned (the target was 15 s; the extra time is Docker
itself). Peak lag ≈ outage: nothing was lost and nothing was processed twice.

**What the benchmark caught during development.** The first run measured a **28.3 s** catch-up for the
ingestor. A SIGKILLed Kafka consumer never leaves its group, so the broker held its partitions for the
45 s session timeout. Static group membership (`group.instance.id`) fixed it (the restarted ingestor got
its partitions back 8 ms after startup), bringing catch-up to 1.1 s. The same run showed that the
transformer slept a fixed interval between non-empty runs; adaptive micro-batching removed that.

**Variance.** An earlier run on the same machine (before the ingestor fix, on uncommitted code, so
its output was not kept) measured P50 0.25 s / P95 0.48 s and 5,743 events/s. Expect differences of
roughly ±30% between runs on a laptop. Reproduce with `make bench`; each run
writes its own JSON and Markdown report.

**Automated tests:** 85 unit and 12 integration tests, all passing locally
(`make test`; CI runs the same suites).

## Integration: TrueLedger and WhyDrop

* **TrueLedger → PayLake**: [contracts/TRUELEDGER_CONTRACT.md](contracts/TRUELEDGER_CONTRACT.md) and the
  machine-readable [JSON Schema](contracts/payment-events.v1.schema.json). Covers the envelope, payload
  rules, state machine, the outbox migration and the ledger-to-payment event mapping TrueLedger needs,
  and the versioning policy. Unit tests assert that the schema file and the Python validators agree.
  *Status:* PayLake's simulated source implements the contract. The TrueLedger-side adapter is
  specified, not yet merged into TrueLedger.
* **PayLake → WhyDrop**: [contracts/WHYDROP_CONTRACT.md](contracts/WHYDROP_CONTRACT.md). Gold tables,
  grain, label definition (`payment_facts.outcome`), leakage warnings, freshness SLA, and read-only access
  through the `paylake_reader` role (SELECT on `gold` only).
* **Standalone**: with no TrueLedger, the built-in generator and source database run the whole pipeline.

## Configuration

Everything comes from environment variables. Docker Compose reads `.env` (created from
[.env.example](.env.example)); the host-side CLI, tests and benchmark load the same file. Credentials have
no defaults in code.

| Variable | Default | Meaning |
|---|---|---|
| `SOURCE_DB_*`, `WAREHOUSE_DB_*` | (from `.env`) | `USER`, `PASSWORD`, `NAME`, `HOST`, `PORT`, or a full `*_URL` |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | in-network `kafka:19092` |
| `KAFKA_TOPIC_PARTITIONS` | `3` | partitions for new topics |
| `RELAY_BATCH_SIZE` / `RELAY_POLL_INTERVAL_SECONDS` | `500` / `0.1` | outbox polling |
| `INGEST_BATCH_SIZE` / `INGEST_POLL_TIMEOUT_SECONDS` | `1000` / `0.2` | Kafka batch size and max batching wait |
| `KAFKA_GROUP_INSTANCE_ID` / `KAFKA_SESSION_TIMEOUT_MS` | unset (compose: `ingestor-1`) / `10000` | static group membership for fast restarts |
| `TRANSFORM_BATCH_SIZE` / `TRANSFORM_INTERVAL_SECONDS` | `5000` / `0.2` | rows per transformer run, idle sleep |
| `QUARANTINE_MAX_ATTEMPTS` | `20` | retries for retryable quarantine (exponential backoff, cap 5 min) |
| `FRESHNESS_SLA_WARN_SECONDS` / `_CRITICAL_SECONDS` | `30` / `120` | SLA thresholds |
| `HEARTBEAT_CRITICAL_SECONDS` | `60` | component considered down |

## Testing and CI

* **Unit** (`tests/unit`, no infrastructure, < 1 s): every DQ rule, money staying integer through
  Pandas, the state machine, contract file ↔ code agreement, poison decoding, retry and backoff, config.
* **Integration** (`tests/integration`, real PostgreSQL + Kafka; each test gets fresh databases and
  topics): source-to-gold reconciliation, incremental gold = full rebuild, outbox replay, Kafka offset
  replay, transformer crash rollback, relay failure, DLQ, late-arriving merchant, watermark under
  out-of-order commits, singleton transformer, freshness detection, migration tamper detection.
* **CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)): lint + unit; integration against the
  same Compose services; Docker image build.

## Repository layout
```
paylake/
  config.py  db.py  log.py  retry.py  migrate.py   runtime plumbing
  contracts.py                                     event contract in code (types, state machine, envelope)
  generator.py                                     TrueLedger-style service, synthetic traffic, fault injection
  relay.py  kafka_admin.py                         outbox -> Kafka
  ingest.py                                        Kafka -> bronze, DLQ
  transform/validate.py                            Pandas DQ funnel + stateful checks
  transform/runner.py                              incremental, atomic bronze -> silver -> gold
  transform/gold.py                                delta-maintained marts + full rebuild
  monitor.py  status.py  cli.py                    freshness/SLA, status report, `paylake` CLI
sql/source/  sql/warehouse/                        numbered, checksummed migrations
contracts/                                         JSON Schema + TrueLedger / WhyDrop contracts
scripts/benchmark.py  benchmarks/results/          reproducible benchmark + committed results
scripts/demo.sh  docs/demo.cast  docs/demo.gif     automated walkthrough + its recording
tests/unit/  tests/integration/
docs/SPEC.md  docs/DEMO.md
```

## Design decisions and limitations

### Decisions (and what each one costs)

| Decision | Why | Trade-off accepted |
|---|---|---|
| **Two PostgreSQL containers** (OLTP source, OLAP warehouse) | Real workload isolation: separate buffer pools, connection limits, WAL and CPU scheduling. An analyst's full scan cannot slow a payment insert. | One more container (~150 MB RAM). |
| **Transactional outbox + polling relay**, not CDC | No dual-write gap; events are *domain* events with a designed shape, not row diffs; no Debezium/Kafka Connect/logical-replication slot to operate. | Polling adds ≤100 ms when idle; the application must remember to write events; published outbox rows need pruning (not implemented). |
| **At-least-once + idempotent consumers**, not Kafka transactions | Kafka exactly-once ends at the Kafka boundary and cannot cover a commit to PostgreSQL. The sink has to deduplicate anyway, and once it does, at-least-once is enough. | Duplicates exist in Kafka and bronze; correctness depends on `event_id` and version guards (tested). |
| **Full-state events + per-aggregate version** | Consumers can dedupe, ignore stale versions, and survive a missing intermediate event. | Larger messages than deltas. |
| **JSON + JSON Schema**, not Avro + Schema Registry | No extra registry container; human-readable payloads in bronze. | No broker-side compatibility enforcement. Mitigated by contract tests and quarantine for unknown versions. |
| **Key = payment id, 3 partitions** | Per-payment ordering, which the state machine relies on, plus room to parallelise consumers. | Merchant events (another topic) can arrive after their payments, handled by retryable quarantine. |
| **Raw `jsonb` bronze, append-only** | Faithful replay and audit source; reprocessing never needs Kafka retention. | Storage grows linearly (no retention/partitioning yet). |
| **`xid8` watermark** instead of an id or timestamp watermark | Ids and timestamps both become visible out of commit order under concurrency; transaction ids below `xmin` cannot. | Any long-running write transaction in the warehouse cluster delays processing (deliberately: correctness over latency, and the monitor flags it). |
| **One transaction per batch for silver + gold + watermark** | Crash safety without two-phase commit: a batch is applied entirely or not at all. | Gold refresh is coupled to silver, and batch size bounds transaction length. |
| **Additive gold deltas**, not `REFRESH MATERIALIZED VIEW` | Cost proportional to the batch; even `REFRESH ... CONCURRENTLY` recomputes the whole view. | More SQL to get right, so a full-rebuild path exists and a test proves both agree. |
| **Pandas for row validation, SQL for aggregation** | Pandas gives per-row reasons and typed frames for quarantine; set-based aggregation belongs next to the data. | Fixed Pandas cost per batch (~50-70 ms at 100 events, measured); acceptable at this scale. |
| **Money as `BIGINT` minor units end to end** | No floating-point rounding. Pandas frames are built with `dtype=object`, because type inference turned JSON integers into float64 the moment a column had one missing value (found by the DQ checks during development). | Formatting to major units happens only at presentation. |
| **Quarantine, not drop or crash** | Bad data is visible, explainable (reason + raw payload) and never blocks good data. | Someone has to look at the quarantine (counts are in `paylake status` and `ops.dq_results`). |
| **Autocommit connections + explicit `transaction()` blocks** | With psycopg's default, one stray `SELECT` silently turns every later "transaction" into a savepoint that commits nothing. That bug occurred during development and was caught by an integration test. | None worth noting. |
| **Single transformer (advisory lock), adaptive micro-batches** | No distributed coordination. Runs back to back under load (batches grow up to 5,000 rows) and sleeps only when idle. | Vertical scaling only (see limitations). |

### Limitations (known, deliberate for a laptop-scale project)
* **Kafka is a single broker with replication factor 1.** Losing its volume loses messages the
  ingestor has not consumed yet, because the outbox has already marked them published. Production would
  use 3 brokers, RF = 3, `min.insync.replicas = 2`.
* **One relay and one transformer.** Per-payment ordering assumes a single relay (two relays with
  `SKIP LOCKED` could publish versions of one payment out of order; the version guard keeps silver
  correct, but ordering is no longer guaranteed). Scaling the transformer would mean sharding the work
  by payment-id hash, which is not implemented.
* **No retention jobs.** Published outbox rows, bronze, `ops.pipeline_runs` and `ops.dq_results` grow
  without bound. Production would prune the outbox after N days and partition bronze by month.
* **Stateful-check cascade.** Within one batch, an event is compared with its predecessor even if that
  predecessor was itself quarantined. This is rare and conservative (it can only cause extra quarantine).
* **Gold semantics.** Buckets use the payment's `created_at`, so a refund days later updates the
  payment's original day, not the refund day. Merchant names are denormalised into marts when a row is
  first created (merchants are immutable in the simulator).
* **Clocks.** Stage latencies subtract timestamps written by different containers. They share the Docker
  VM's kernel clock here; across hosts, NTP skew would bias the stage split. `freshness_lag_s` is
  skew-free by construction. "Commit time" is the outbox insert, up to ~1 ms before the actual `COMMIT`.
* **Benchmark scope.** One laptop, every container sharing the same CPUs, and the generator on the host
  (it topped out at ~136 payments/s through port forwarding, below the 200/s target). The numbers
  describe this system on this machine, not horizontal scalability.
* **Static membership.** `ingestor-1` is a fixed instance id: running two ingestors needs two different
  ids, otherwise each fences the other out. Under static membership a stopped ingestor keeps its
  partitions until the 10 s session timeout.
* **Security.** Plaintext Kafka without authentication; the pipeline services connect as database owners.
  Only the read path has a least-privilege role (`paylake_reader`).
* **TrueLedger adapter** is specified in the contract but not yet implemented in TrueLedger.

### Future extensions (not required to run PayLake)
Debezium/logical decoding instead of the polling relay · Avro/Protobuf with a schema registry ·
Apache Iceberg on object storage (MinIO) as a long-term bronze archive · dbt for the gold models ·
Dagster for orchestration and backfills · Great Expectations data docs · Trino for federated queries ·
multi-broker Kafka and sharded transformers.
