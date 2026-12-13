"""Freshness and SLA monitoring.

Signals
-------
freshness_lag_s     source max(payments.updated_at) - silver max(payments.updated_at).
                    "Gold is missing the last N seconds of committed source changes." Both values are
                    the same column written by the source clock, so container clock skew cannot
                    distort it. 0 means fully caught up. Silver and gold commit together, so this is
                    also gold's lag.
outbox_backlog      unpublished outbox rows and the age of the oldest (relay health).
bronze_backlog      bronze rows past the transformer watermark (transformer health).
heartbeat ages      seconds since the ingestor / transformer last completed a loop.
e2e latency         P50/P95 of (run finished_at - source occurred_at) over recent events.

Severity: freshness_lag_s >= FRESHNESS_SLA_WARN_SECONDS -> WARN, >= ..._CRITICAL_SECONDS -> CRITICAL.
A heartbeat older than HEARTBEAT_CRITICAL_SECONDS is CRITICAL (component down or stuck).
"""

from __future__ import annotations

import logging
import signal
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from psycopg.types.json import Jsonb

from paylake.config import Settings
from paylake.db import connect

log = logging.getLogger(__name__)
SEVERITY_ORDER = {"OK": 0, "WARN": 1, "CRITICAL": 2}


@dataclass
class Check:
    metric: str
    value_s: float | None
    threshold_s: float | None
    severity: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class FreshnessReport:
    checked_at: str
    checks: list[Check]
    backlog: dict[str, Any]
    latency: dict[str, Any]

    @property
    def severity(self) -> str:
        return max((c.severity for c in self.checks), key=SEVERITY_ORDER.__getitem__, default="OK")

    def as_dict(self) -> dict[str, Any]:
        return {"checked_at": self.checked_at, "severity": self.severity,
                "checks": [asdict(c) for c in self.checks], "backlog": self.backlog, "latency": self.latency}


def classify(value: float | None, warn: float, critical: float) -> str:
    if value is None:
        return "OK"
    if value >= critical:
        return "CRITICAL"
    if value >= warn:
        return "WARN"
    return "OK"


def _secs(a: datetime | None, b: datetime | None) -> float | None:
    return None if a is None or b is None else max(0.0, (a - b).total_seconds())


def evaluate(s: Settings, window_s: int = 300) -> FreshnessReport:
    with connect(s.source_dsn, autocommit=True, application_name="paylake-monitor") as src, \
         connect(s.warehouse_dsn, autocommit=True, application_name="paylake-monitor") as wh:
        source = src.execute(
            """SELECT (SELECT max(updated_at) FROM payments) AS max_updated,
                      count(*) AS outbox_backlog, min(occurred_at) AS oldest_unpublished, now() AS now
               FROM outbox_events WHERE published_at IS NULL""").fetchone()
        warehouse = wh.execute(
            """SELECT (SELECT max(updated_at) FROM silver.payments) AS max_updated,
                      now() AS now,
                      -- scalar subqueries (not a join) so the row comparison becomes an index condition
                      (SELECT count(*) FROM bronze.raw_events b
                        WHERE (b.ingest_xid, b.bronze_id) >
                              ((SELECT last_xid FROM ops.watermarks WHERE pipeline = 'bronze_to_gold'),
                               (SELECT last_bronze_id FROM ops.watermarks WHERE pipeline = 'bronze_to_gold'))
                      ) AS bronze_backlog""").fetchone()
        beats = {r["component"]: r["age_s"] for r in wh.execute(
            "SELECT component, extract(epoch FROM now() - beat_at)::float AS age_s FROM ops.heartbeats")}
        lat = wh.execute(
            """SELECT count(*) AS events,
                      percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM r.finished_at - e.occurred_at)) AS p50_s,
                      percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM r.finished_at - e.occurred_at)) AS p95_s,
                      max(extract(epoch FROM r.finished_at - e.occurred_at))::float AS max_s
               FROM silver.payment_events e JOIN ops.pipeline_runs r USING (run_id)
               WHERE r.finished_at > now() - make_interval(secs => %s)""", (window_s,)).fetchone()

    lag = _secs(source["max_updated"], warehouse["max_updated"])
    if source["max_updated"] is not None and warehouse["max_updated"] is None:
        lag = _secs(source["now"], source["max_updated"])  # nothing has reached gold yet
    checks = [Check("freshness_lag_s", lag, s.freshness_warn_s,
                    classify(lag, s.freshness_warn_s, s.freshness_critical_s),
                    {"warn_s": s.freshness_warn_s, "critical_s": s.freshness_critical_s})]
    outbox_age = _secs(source["now"], source["oldest_unpublished"])
    checks.append(Check("outbox_oldest_unpublished_s", outbox_age, s.freshness_critical_s,
                        classify(outbox_age, s.freshness_warn_s, s.freshness_critical_s)))
    for component in ("ingestor", "transformer"):
        age = beats.get(component)
        sev = "CRITICAL" if age is None or age >= s.heartbeat_critical_s else "OK"
        checks.append(Check(f"heartbeat_{component}_s", age, s.heartbeat_critical_s, sev,
                            {} if age is not None else {"error": "no heartbeat recorded"}))
    return FreshnessReport(
        checked_at=warehouse["now"].isoformat(),
        checks=checks,
        backlog={"outbox_unpublished": source["outbox_backlog"], "bronze_unprocessed": warehouse["bronze_backlog"]},
        latency={"window_s": window_s, **{k: (round(v, 3) if isinstance(v, float) else v) for k, v in lat.items()}},
    )


class Monitor:
    """Evaluates the SLA periodically; records every non-OK check and every change of severity."""

    def __init__(self, settings: Settings):
        self.s = settings
        self._last: dict[str, str] = {}
        self._running = True

    def record(self, report: FreshnessReport) -> None:
        rows = [c for c in report.checks if c.severity != "OK" or self._last.get(c.metric, "OK") != "OK"]
        for c in report.checks:
            self._last[c.metric] = c.severity
        if not rows:
            return
        with connect(self.s.warehouse_dsn, application_name="paylake-monitor") as wh, wh.transaction(), \
             wh.cursor() as cur:
            cur.executemany(
                "INSERT INTO ops.sla_events (metric, value_s, threshold_s, severity, details) VALUES (%s, %s, %s, %s, %s)",
                [(c.metric, c.value_s, c.threshold_s, c.severity, Jsonb(c.details)) for c in rows])

    def run_forever(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: setattr(self, "_running", False))
        log.info("monitor started", extra={"warn_s": self.s.freshness_warn_s, "critical_s": self.s.freshness_critical_s})
        while self._running:
            try:
                report = evaluate(self.s)
                self.record(report)
                level = {"OK": logging.INFO, "WARN": logging.WARNING, "CRITICAL": logging.ERROR}[report.severity]
                log.log(level, "freshness check", extra=report.as_dict())
            except Exception as exc:
                log.error("freshness check failed", extra={"error": repr(exc)})
            time.sleep(self.s.monitor_interval_s)
