# Data contract: TrueLedger → PayLake (v1)

| | |
|---|---|
| Producer | TrueLedger (Java / Spring Boot double-entry ledger, PostgreSQL 18) |
| Consumer | PayLake ingestion (consumer group `paylake-bronze-ingestor`) |
| Transport | Kafka topics `trueledger.payments.v1`, `trueledger.merchants.v1` (3 partitions each) |
| Message key | `aggregate_id` as UTF-8: all events of one payment are on one partition, in commit order |
| Message value | JSON envelope, machine-readable schema in [`payment-events.v1.schema.json`](payment-events.v1.schema.json) |
| Delivery | At-least-once. Consumers must deduplicate on `event_id` (PayLake does) |
| Status | **Implemented in PayLake's source simulator** (`sql/source`, `paylake/generator.py`). The TrueLedger side below is a specified adapter, not yet merged into the TrueLedger repository. |

## Envelope

| field | type | rule |
|---|---|---|
| `event_id` | UUID string | Unique per event, never reused. UUIDv7 recommended. |
| `event_type` | enum | `payment.created`, `payment.succeeded`, `payment.failed`, `payment.refunded`, `merchant.registered` |
| `schema_version` | int | `1`. PayLake quarantines any other value (`supported_schema_version`). |
| `source` | string | `"trueledger"` |
| `aggregate_type` | enum | `payment` or `merchant`; must match the `event_type` prefix |
| `aggregate_id` | UUID string | Equals `payload.payment_id` / `payload.merchant_id` |
| `aggregate_version` | int ≥ 1 | Increments by one on every change of the aggregate; equals `payload.version` |
| `occurred_at` | RFC 3339 | Commit time of the source transaction (outbox insert, `clock_timestamp()`) |
| `published_at` | RFC 3339 | Set by the relay when it produced the message |
| `payload` | object | Full state of the aggregate **after** the change (event-carried state transfer) |

## Payment payload

| field | type | rule |
|---|---|---|
| `payment_id`, `merchant_id`, `customer_id` | UUID | `merchant_id` must refer to a merchant that has a `merchant.registered` event |
| `amount_minor` | integer > 0 | Minor units (paise, cents). **Never a decimal string or float.** Immutable. |
| `refunded_minor` | integer | `0 ≤ refunded_minor ≤ amount_minor`, never decreases |
| `currency` | ISO 4217 | One of `INR USD EUR GBP SGD AED`. Immutable. |
| `payment_method` | enum | `CARD UPI NETBANKING WALLET`. Immutable. |
| `status` | enum | see state machine; must match `event_type` |
| `failure_code` | string or null | Non-null **iff** `status = FAILED` |
| `version` | int | = envelope `aggregate_version` |
| `created_at`, `updated_at` | RFC 3339 | `updated_at ≥ created_at` |

State machine (PayLake checks reachability, so a consumer that has not yet seen v2 still accepts v3):

```
PENDING ──► SUCCEEDED ──► PARTIALLY_REFUNDED ──► REFUNDED
   └──────► FAILED (terminal)            └──────────┘
event_type: created → PENDING · succeeded → SUCCEEDED · failed → FAILED · refunded → (PARTIALLY_)REFUNDED
```

Every violation is quarantined with a named reason (see `paylake/transform/validate.py`) and never
reaches silver or gold. A payment whose merchant is not yet known is held and retried (late-arriving
reference data), not rejected.

## What TrueLedger has to add

TrueLedger already uses the conventions PayLake needs: UUIDv7 keys, `BIGINT` minor units, `CHAR(3)`
currency, PostgreSQL. It has no outbox and no notion of a failed attempt, so the adapter is:

1. **Outbox table**: a Flyway migration with the same `outbox_events` definition as
   [`sql/source/001_payments_and_outbox.sql`](../sql/source/001_payments_and_outbox.sql), including the
   partial index on unpublished rows.
2. **Write the event in the posting transaction.** In the service method that already runs in one
   `@Transactional` (the posting of `ledger_transactions` and `ledger_entries`), insert the outbox row
   last, so both commit or neither does:
   ```java
   @Transactional
   public Transfer post(TransferCommand cmd) {
       Transfer t = ledger.postTransfer(cmd);                     // existing code
       outbox.append("payment", t.id(), 1, "payment.succeeded",   // new: same transaction
                     PaymentPayload.from(t));
       return t;
   }
   ```
3. **Mapping from ledger to payment events**

   | TrueLedger event | PayLake event |
   |---|---|
   | `TRANSFER` posted into an account owned by a merchant | `payment.succeeded`, version 1 (postings are synchronous: committed = succeeded) |
   | `REVERSAL` of such a transfer | `payment.refunded`, `REFUNDED`, `refunded_minor = amount_minor`, version + 1 |
   | Transfer rejected (e.g. insufficient funds → HTTP 422) | `payment.failed`. Today nothing is persisted on rejection, so TrueLedger must record the attempt (new `payment_attempts` row + outbox row in their own transaction). |
   | Merchant account opened | `merchant.registered` |

4. **Relay**: PayLake's relay (`paylake relay`) works against any database that has the outbox
   table. Point `SOURCE_DB_*` at TrueLedger's database with a role that can only
   `SELECT, UPDATE (published_at)` on `outbox_events`.

## Compatibility and change policy
* Additive changes (a new optional payload field, a new event type that consumers may ignore) keep
  `schema_version = 1`. PayLake ignores unknown payload fields; unknown event types are quarantined
  (visible, not lost) until supported.
* Breaking changes (renaming/removing a field, changing a type or unit) require `schema_version = 2`
  on a new topic (`trueledger.payments.v2`), dual-published during a migration window.
* PayLake does not use database-level change data capture (no logical decoding / Debezium): events
  exist only because the application writes them to the outbox.
