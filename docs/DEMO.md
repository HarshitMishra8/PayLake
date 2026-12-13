# Walkthrough script (about 8 minutes)

An automated, narrated version of steps 1-6 is [`scripts/demo.sh`](../scripts/demo.sh); its recording
is [`demo.cast`](demo.cast) / [`demo.gif`](demo.gif).

A sequence of commands for a live demo or a screen recording. Each step says what to point out.
Prerequisites: Docker (Compose v2), `uv`, ports 5433, 5434 and 9092 free.

## 1. One command up
```bash
make up        # builds the image, starts 2x Postgres, Kafka (KRaft), relay, ingestor, transformer, monitor
docker compose ps
```
Point out: two separate PostgreSQL containers (OLTP source and OLAP warehouse), Kafka without ZooKeeper,
four small Python services from one image.

## 2. Start traffic and watch it flow
```bash
make demo                     # synthetic TrueLedger traffic: 50 payments/s, 1% invalid events
make logs                     # JSON logs; Ctrl-C to stop following
uv run paylake status
```
Point out in `status`: freshness lag ~0 s, P50/P95 end-to-end latency, row counts per layer, the
quarantine reasons (the 1% injected faults), and the hourly revenue with success rate.

## 3. Ask the warehouse business questions (never the OLTP database)
```bash
docker compose exec warehouse-db psql -U paylake -d paylake_wh
```
```sql
-- Success rate and net revenue by hour
SELECT hour_utc, currency, attempts, success_rate, net_minor / 100.0 AS net
FROM gold.transaction_volume_hourly ORDER BY hour_utc DESC, attempts DESC LIMIT 10;

-- Worst merchants today
SELECT merchant_name, merchant_category, attempts, success_rate
FROM gold.merchant_performance_daily WHERE day = current_date AND attempts >= 20
ORDER BY success_rate LIMIT 5;

-- Why payments fail (WhyDrop's input)
SELECT failure_code, payment_method, sum(failures) FROM gold.failure_reasons_daily
GROUP BY 1, 2 ORDER BY 3 DESC;

-- Every quarantined event keeps its reason and raw payload
SELECT reason, count(*) FROM quarantine.events GROUP BY 1 ORDER BY 2 DESC;
```

## 4. Failure: kill the transformer under load
```bash
docker compose kill -s SIGKILL transformer
uv run paylake freshness; echo "exit code $?"   # lag grows -> WARN (1) / CRITICAL (2)
sleep 40; uv run paylake freshness; echo "exit code $?"
docker compose start transformer
sleep 5; uv run paylake status                  # backlog drains, lag back to ~0
```
Point out: the killed run's transaction rolled back; the watermark did not move; the restart re-read
exactly those bronze rows. Gold still reconciles with the source.

## 5. Poison messages and the dead-letter queue
```bash
uv run paylake inject-poison --count 4
docker compose exec warehouse-db psql -U paylake -d paylake_wh -c \
  "SELECT kafka_offset, error FROM ops.dead_letters ORDER BY id DESC LIMIT 4"
```
Point out: undecodable messages do not block the partition; they are in the DLQ topic and table.

## 6. Replay: re-send every event, change nothing
```bash
docker compose exec source-db psql -U trueledger -d trueledger_sim -c \
  "UPDATE outbox_events SET published_at = NULL"   # as if the relay crashed before marking anything
sleep 15; uv run paylake status
```
Point out: bronze doubled (it records every delivery), silver and gold did not change, and the
transformer's duplicate counter went up by exactly the number of replayed events.

## 7. Benchmark and tests
```bash
make test     # ruff + unit + integration (real Postgres and Kafka)
make bench    # full benchmark; deletes and recreates the stack's volumes for a clean baseline
```

## Clean up
```bash
make down     # stop, keep data
make reset    # stop and delete all volumes
```
