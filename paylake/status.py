"""`paylake status`: a terminal summary of every layer, data quality and recent pipeline runs."""

from __future__ import annotations

from paylake.config import Settings
from paylake.db import connect
from paylake.monitor import evaluate


def _table(rows: list[dict], title: str) -> None:
    print(f"\n{title}")
    if not rows:
        print("  (none)")
        return
    cols = list(rows[0])
    widths = {c: max(len(c), *(len(str(r[c])) for r in rows)) for c in cols}
    print("  " + "  ".join(c.ljust(widths[c]) for c in cols))
    for r in rows:
        print("  " + "  ".join(str(r[c]).ljust(widths[c]) for c in cols))


def print_status(s: Settings) -> None:
    report = evaluate(s)
    print(f"PayLake status @ {report.checked_at}   overall SLA: {report.severity}")
    _table([{"check": c.metric, "value_s": None if c.value_s is None else round(c.value_s, 2),
             "threshold_s": c.threshold_s, "severity": c.severity} for c in report.checks], "Freshness / SLA")
    print(f"\n  backlog: {report.backlog}")
    print(f"  e2e latency (last {report.latency['window_s']}s): events={report.latency['events']} "
          f"p50={report.latency['p50_s']}s p95={report.latency['p95_s']}s max={report.latency['max_s']}s")

    with connect(s.source_dsn, autocommit=True) as src:
        source = src.execute(
            """SELECT (SELECT count(*) FROM payments) AS payments,
                      (SELECT count(*) FROM outbox_events) AS outbox_events""").fetchone()
    with connect(s.warehouse_dsn, autocommit=True) as wh:
        layers = wh.execute(
            """SELECT (SELECT count(*) FROM bronze.raw_events)       AS bronze_events,
                      (SELECT count(*) FROM silver.payment_events)   AS silver_events,
                      (SELECT count(*) FROM silver.payments)         AS silver_payments,
                      (SELECT count(*) FROM gold.payment_facts)      AS gold_payment_facts,
                      (SELECT count(*) FROM quarantine.events WHERE resolved_at IS NULL) AS quarantined_open,
                      (SELECT count(*) FROM ops.dead_letters)        AS dead_letters""").fetchone()
        reasons = wh.execute(
            """SELECT reason, count(*) AS events, count(*) FILTER (WHERE retryable) AS retrying
               FROM quarantine.events WHERE resolved_at IS NULL GROUP BY reason ORDER BY 2 DESC""").fetchall()
        totals = wh.execute(
            """SELECT count(*) AS runs, coalesce(sum(events_in), 0) AS events_in,
                      coalesce(sum(events_valid), 0) AS valid, coalesce(sum(events_duplicate), 0) AS duplicates,
                      coalesce(sum(events_stale), 0) AS stale, coalesce(sum(events_quarantined), 0) AS quarantined,
                      coalesce(sum(events_recovered), 0) AS recovered,
                      count(*) FILTER (WHERE status = 'FAILED') AS failed_runs
               FROM ops.pipeline_runs WHERE stage = 'transform'""").fetchone()
        runs = wh.execute(
            """SELECT run_id, status, to_char(finished_at, 'HH24:MI:SS.MS') AS finished,
                      round(extract(epoch FROM finished_at - started_at) * 1000) AS ms,
                      events_in AS "in", events_valid AS valid, events_duplicate AS dup,
                      events_quarantined AS quar, coalesce(left(error, 40), '') AS error
               FROM ops.pipeline_runs WHERE stage = 'transform' ORDER BY run_id DESC LIMIT 8""").fetchall()
        gold = wh.execute(
            """SELECT day, currency, attempts, succeeded, failed, success_rate,
                      gross_minor, refunded_minor, net_minor
               FROM gold.v_revenue_trend ORDER BY day DESC, attempts DESC LIMIT 6""").fetchall()

    _table([source | layers], "Row counts (source -> warehouse)")
    _table([totals], "Transformer totals (all runs)")
    _table(reasons, "Open quarantine by reason")
    _table(runs, "Recent transformer runs")
    _table(gold, "gold.v_revenue_trend (amounts in minor units)")
