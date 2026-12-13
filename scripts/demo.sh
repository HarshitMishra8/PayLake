#!/usr/bin/env bash
# Automated, narrated PayLake walkthrough (~3 minutes) against the live stack.
# Used to record docs/demo.cast:  asciinema rec -c scripts/demo.sh docs/demo.cast
# Prerequisite: `make up` (the script starts the generator itself).
set -euo pipefail
cd "$(dirname "$0")/.."

PL="uv run --quiet python -m paylake.cli"
WH="docker compose exec -T warehouse-db psql -U ${WAREHOUSE_DB_USER:-paylake} -d ${WAREHOUSE_DB_NAME:-paylake_wh} -q"
SRC="docker compose exec -T source-db psql -U ${SOURCE_DB_USER:-trueledger} -d ${SOURCE_DB_NAME:-trueledger_sim} -q"

say()  { printf '\n\033[1;36m# %s\033[0m\n' "$*"; sleep 1.5; }
run()  { printf '\033[1;33m$ %s\033[0m\n' "$*"; eval "$@"; sleep 2; }
fresh() {  # one-line freshness summary; prints the exit code the CLI returned
    $PL freshness > /tmp/paylake-fresh.json && rc=0 || rc=$?
    python3 -c "import json; r=json.load(open('/tmp/paylake-fresh.json')); c=r['checks'];
print(f\"severity={r['severity']} (exit {$rc})  freshness_lag={c[0]['value_s']:.2f}s  \"
      f\"transformer_heartbeat={c[3]['value_s'] or 0:.1f}s  bronze_backlog={r['backlog']['bronze_unprocessed']}\")"
}

say "PayLake: TrueLedger outbox -> Kafka (KRaft) -> PostgreSQL bronze/silver/gold"
run "docker compose ps --format 'table {{.Service}}\t{{.Status}}'"

say "Start synthetic TrueLedger traffic: 60 payments/s with 1% invalid events"
run "DEMO_RATE=60 DEMO_DURATION=150 docker compose --profile demo up -d generator 2>/dev/null"
sleep 12

say "Status: freshness SLA, end-to-end latency, rows per layer, quarantine reasons"
run "$PL status | sed -n '1,30p'"

say "Analysts query the warehouse, never the payments database: hourly success rate and revenue"
run "$WH -c \"SELECT to_char(hour_utc,'HH24:MI') AS hour, currency, attempts, success_rate, round(net_minor/100.0, 2) AS net FROM gold.transaction_volume_hourly ORDER BY hour_utc DESC, attempts DESC LIMIT 5\""

say "Why payments fail (input for WhyDrop)"
run "$WH -c \"SELECT failure_code, payment_method, sum(failures) AS failures FROM gold.failure_reasons_daily GROUP BY 1,2 ORDER BY 3 DESC LIMIT 6\""

say "Failure: SIGKILL the transformer while traffic keeps flowing"
run "docker compose kill -s SIGKILL transformer 2>/dev/null"
sleep 35
say "35 s later: gold is falling behind and the freshness SLA reports it (WARN = exit 1)"
run "fresh"

say "Restart: the killed batch had rolled back; the watermark resumes exactly where it was"
run "docker compose start transformer 2>/dev/null"
sleep 6
run "fresh"

say "Poison messages go to the dead-letter queue instead of blocking the partition"
run "$PL inject-poison --count 3"
sleep 3
run "$WH -c \"SELECT kafka_partition, kafka_offset, left(error, 50) AS error FROM ops.dead_letters ORDER BY id DESC LIMIT 3\""

say "Replay: re-publish EVERY outbox event (as if the relay crashed before marking them sent)"
COUNTS="SELECT (SELECT count(*) FROM bronze.raw_events) AS bronze, (SELECT count(*) FROM silver.payment_events) AS silver, (SELECT sum(attempts) FROM gold.transaction_volume_hourly) AS gold_attempts, (SELECT sum(events_duplicate) FROM ops.pipeline_runs) AS duplicates_absorbed"
docker compose stop generator >/dev/null 2>&1 || true
sleep 6
run "$WH -c \"$COUNTS\""
run "$SRC -c 'UPDATE outbox_events SET published_at = NULL'"
sleep 15
say "Bronze recorded every delivery again; silver and gold did not change; every duplicate was absorbed"
run "$WH -c \"$COUNTS\""

say "Gold reconciles with the source database (counts and amounts per status)"
run "$SRC -c 'SELECT status, count(*), sum(amount_minor) FROM payments GROUP BY 1 ORDER BY 1'"
run "$WH -c 'SELECT status, count(*), sum(amount_minor) FROM gold.payment_facts GROUP BY 1 ORDER BY 1'"
say "Done. Tests: make test   Benchmark: make bench"
