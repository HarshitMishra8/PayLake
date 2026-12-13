# PayLake — Technical Specification (v1)

Catalogue 12.1 · Data Engineering · Upstream: TrueLedger · Downstream: WhyDrop (28.2)

## Problem
Analysts query the payments OLTP database directly: extra load on the transaction path, and
ad-hoc reads of half-updated state. PayLake moves committed payment changes into a separate
analytical PostgreSQL warehouse through Kafka, validates them, and publishes analytics-ready tables.

## Must-ship
1. **Source + outbox** — TrueLedger-compatible source DB (`merchants`, `customers`, `payments`,
   `outbox_events`). Every business change and its outbox row are written in one source transaction.
2. **Synthetic generator** — reproducible (seeded) payment lifecycles: created → succeeded/failed →
   (partial) refund, plus opt-in fault injection (malformed / invalid / orphan events).
3. **Outbox relay** — polls unpublished rows, produces to Kafka (idempotent producer, `acks=all`),
   marks rows published only after broker acknowledgement (at-least-once).
4. **Bronze ingestor** — Kafka consumer, manual offset commit *after* the DB commit, raw envelope kept
   immutable, `(topic, partition, offset)` unique, retries with backoff, undecodable messages → DLQ topic + `ops.dead_letters`.
5. **Silver transformer (Pandas)** — incremental by a transaction-id (`xid8`) watermark; schema, null,
   duplicate, referential-integrity and consistency (state machine, refund ≤ amount, version) checks;
   failures → `quarantine.events` (late-arriving merchants are retried); idempotent upserts by `event_id`
   and version-guarded current state.
6. **Gold marts (SQL)** — hourly volume & revenue, success rate, daily merchant performance, failure
   reasons, failed-transaction facts, revenue-trend view. Silver writes, affected Gold partitions and the
   watermark commit in **one warehouse transaction** (crash = clean rollback, rerun = same result).
7. **Ops** — `ops.pipeline_runs`, `ops.dq_results`, per-stage stats, JSON logs, freshness view, SLA monitor
   with configurable thresholds (`paylake freshness` exits non-zero on breach).
8. **Benchmark** — `scripts/benchmark.py`: freshness, P50/P95 latency, throughput, DQ pass rate, replay
   duplicate prevention, recovery after a killed service; writes a JSON + Markdown report.
9. **Tests + CI** — unit (no infra) and integration (Postgres + Kafka) under pytest; GitHub Actions.
10. **Docs** — README with diagram, data contracts, TrueLedger/WhyDrop integration, design decisions & limitations.

## Stretch (only after must-ship works end to end)
DLQ re-drive command · LISTEN/NOTIFY wake-up instead of polling · terminal dashboard ·
Avro/Schema-Registry contracts · per-partition parallel ingestion.

## Architecture
```
 source-db (OLTP)                Kafka (KRaft, 1 broker)            warehouse-db (OLAP)
 payments ──┐ same tx            trueledger.payments.v1 (3 parts)   bronze.raw_events
 outbox_events ─► relay ───────► key = aggregate id ─► ingestor ──► (immutable)
                                 *.dlq ◄── undecodable                 │ transformer (Pandas + SQL)
                                                                       ▼ one transaction
                                              quarantine.events ◄── silver.* ──► gold.* ──► WhyDrop / BI
                                                                    ops.* (runs, DQ, watermarks, SLA)
```
Containers: `source-db`, `warehouse-db`, `kafka`, `relay`, `ingestor`, `transformer` (+ `generator` under the
`demo` profile). The three Python services share one image.

## Warehouse schema (summary)
| Schema | Tables |
|---|---|
| bronze | `raw_events(bronze_id, topic, partition, offset, key, event_id, payload jsonb, kafka_ts, ingested_at, ingest_xid xid8)` |
| silver | `payment_events` (one row per unique valid event), `payments` (current state, version-guarded), `merchants` |
| quarantine | `events(bronze_id, event_id, reason, details, payload, retryable, attempts, resolved_at)` |
| gold | `transaction_volume_hourly`, `merchant_performance_daily`, `failure_reasons_daily`, `failed_transactions`, `payment_facts`, view `v_revenue_trend` |
| ops | `schema_migrations`, `watermarks`, `pipeline_runs`, `dq_results`, `dead_letters`, `sla_events`, view `v_freshness` |

Money is `BIGINT` minor units end to end (Pandas `Int64`, never float).

## Folder structure
```
paylake/            config, db, logging, retry, contracts
  source/           generator + faults        relay/        outbox → Kafka
  ingest/           Kafka → bronze            transform/    validate.py, silver.py, gold.py, runner.py
  monitor/          freshness + SLA           cli.py        `paylake <command>`
sql/source/  sql/warehouse/                   numbered migrations
contracts/          JSON Schema + data contracts (TrueLedger, WhyDrop)
tests/unit  tests/integration                 scripts/benchmark.py
docker-compose.yml  Dockerfile  Makefile  .github/workflows/ci.yml
```

## Milestones
| # | Deliverable | Tests |
|---|---|---|
| M0 | Spec, scaffold, compose (DBs + Kafka KRaft), migrator | migrator idempotent |
| M1 | Source schema, outbox, generator, relay | outbox → Kafka integration |
| M2 | Bronze ingestor, DLQ, retries | replayed offsets are no-ops, poison → DLQ |
| M3 | Silver: validation, quarantine, dedup, version guard | unit DQ checks; replay/out-of-order |
| M4 | Gold marts, atomic batch, crash recovery | totals reconcile with source |
| M5 | Ops: run logs, DQ results, freshness/SLA CLI | SLA breach detection |
| M6 | Benchmark + measured README, CI, integration docs | CI green locally |
