"""Reproducible PayLake benchmark. Run against the live Docker Compose stack: `make bench`.

Phases (all numbers come from timestamps the pipeline itself records; nothing is estimated):

  A. steady state   seeded generator at --rate payments/s for --duration s, with --invalid-rate faults.
                    Per-event latency = transformer run finished_at - source occurred_at (outbox
                    insert, ~commit time), split into relay / ingest / transform stages.
  B. throughput     relay stopped, --burst-payments generated into the outbox, relay restarted;
                    events / (last gold commit - first Kafka publish) = drain throughput.
  C. data quality   injected faults vs quarantine (recall / false positives), record pass rate,
                    poison messages vs dead letters.
  D. replay         (1) every outbox row re-published, (2) consumer-group offsets reset to earliest;
                    silver/gold must be unchanged; duplicates absorbed are counted.
  E. recovery       for transformer, ingestor and relay in turn: SIGKILL under load, --outage-s down,
                    restart; time to catch up (freshness lag back to 0) and reconciliation afterwards.

Writes benchmarks/results/<UTC timestamp>.json and .md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import platform
import statistics
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from paylake.config import Settings  # noqa: E402
from paylake.db import connect  # noqa: E402
from paylake.generator import Generator, GeneratorConfig  # noqa: E402
from paylake.monitor import evaluate  # noqa: E402


def sh(*args: str, check: bool = True) -> str:
    return subprocess.run(args, cwd=ROOT, check=check, capture_output=True, text=True).stdout.strip()


def compose(*args: str) -> str:
    return sh("docker", "compose", *args)


def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    return round(float(pd.Series(values).quantile(q)), 3)


def summary(values: list[float]) -> dict:
    return {"n": len(values), "p50": pct(values, 0.5), "p95": pct(values, 0.95), "p99": pct(values, 0.99),
            "max": round(max(values), 3) if values else None,
            "mean": round(statistics.fmean(values), 3) if values else None}


class Bench:
    def __init__(self, args: argparse.Namespace):
        self.a = args
        self.s = Settings.from_env()
        self.src = connect(self.s.source_dsn, application_name="paylake-bench")
        self.wh = connect(self.s.warehouse_dsn, application_name="paylake-bench")
        self.results: dict = {}

    # ---------------------------------------------------------------- helpers
    def source_now(self) -> datetime:
        return self.src.execute("SELECT clock_timestamp() AS t").fetchone()["t"]

    def wait_drained(self, timeout: float = 600, settle: float = 1.0) -> float:
        """Block until outbox, Kafka->bronze and bronze->gold backlogs are empty and gold has caught up."""
        start = time.monotonic()
        caught_since = None
        expected_bronze = None
        while time.monotonic() - start < timeout:
            r = evaluate(self.s)
            published = self.src.execute(
                "SELECT count(*) AS n FROM outbox_events WHERE published_at IS NOT NULL").fetchone()["n"]
            bronze = self.wh.execute("SELECT count(*) AS n FROM bronze.raw_events").fetchone()["n"]
            dead = self.wh.execute("SELECT count(*) AS n FROM ops.dead_letters").fetchone()["n"]
            expected_bronze = published
            ok = (r.checks[0].value_s == 0 and r.backlog["outbox_unpublished"] == 0
                  and r.backlog["bronze_unprocessed"] == 0 and bronze + dead - self.poison_sent >= expected_bronze)
            if ok:
                caught_since = caught_since or time.monotonic()
                if time.monotonic() - caught_since >= settle:
                    return time.monotonic() - start
            else:
                caught_since = None
            time.sleep(0.25)
        raise TimeoutError("pipeline did not drain in time")

    poison_sent = 0
    recovery_threshold_s = 1.0

    def generator(self, seed: int, **kw) -> Generator:
        conn = connect(self.s.source_dsn, application_name="paylake-bench-gen")
        g = Generator(conn, GeneratorConfig(seed=seed, merchants=self.a.merchants, customers=2000, **kw))
        g.ensure_reference_data()
        return g

    def reconcile(self) -> dict:
        src = {r["status"]: (r["n"], int(r["amount"]), int(r["refunded"])) for r in self.src.execute(
            "SELECT status, count(*) n, sum(amount_minor) amount, sum(refunded_minor) refunded FROM payments GROUP BY 1")}
        gold = {r["status"]: (r["n"], int(r["amount"]), int(r["refunded"])) for r in self.wh.execute(
            """SELECT status, count(*) n, sum(amount_minor) amount, sum(refunded_minor) refunded
               FROM gold.payment_facts GROUP BY 1""")}
        hourly = self.wh.execute("SELECT coalesce(sum(attempts), 0) AS a FROM gold.transaction_volume_hourly").fetchone()["a"]
        payments = sum(v[0] for v in src.values())
        return {"source_payments": payments, "gold_payments": sum(v[0] for v in gold.values()),
                "gold_hourly_attempts": int(hourly), "status_totals_match": src == gold and hourly == payments}

    def gold_hash(self) -> str:
        h = hashlib.sha256()
        for table, order in (("transaction_volume_hourly", "1, 2"), ("merchant_performance_daily", "1, 2, 3"),
                             ("failure_reasons_daily", "1, 2, 3, 4"), ("failed_transactions", "1"),
                             ("payment_facts", "1")):
            for r in self.wh.execute(f"SELECT * FROM gold.{table} ORDER BY {order}"):
                h.update(repr(tuple(v for k, v in r.items() if k != "refreshed_at")).encode())
        return h.hexdigest()[:16]

    def counts(self) -> dict:
        return self.wh.execute(
            """SELECT (SELECT count(*) FROM bronze.raw_events) AS bronze,
                      (SELECT count(*) FROM silver.payment_events) AS silver_events,
                      (SELECT count(*) FROM silver.payments) AS silver_payments,
                      (SELECT coalesce(sum(events_duplicate), 0) FROM ops.pipeline_runs) AS duplicates""").fetchone()

    def latencies(self, start: datetime, end: datetime) -> dict:
        df = pd.DataFrame(self.wh.execute(
            """SELECT extract(epoch FROM e.published_at - e.occurred_at)::float  AS relay_s,
                      extract(epoch FROM e.ingested_at - e.published_at)::float  AS ingest_s,
                      extract(epoch FROM r.finished_at - e.ingested_at)::float   AS transform_s,
                      extract(epoch FROM r.finished_at - e.occurred_at)::float   AS e2e_s
               FROM silver.payment_events e JOIN ops.pipeline_runs r USING (run_id)
               WHERE e.occurred_at BETWEEN %s AND %s""", (start, end)).fetchall())
        if df.empty:
            return {}
        return {c.removesuffix("_s"): summary(df[c].tolist()) for c in df.columns}

    def sample_freshness(self, stop: threading.Event, out: list[tuple[float, float]]) -> None:
        t0 = time.monotonic()
        while not stop.is_set():
            try:
                out.append((time.monotonic() - t0, evaluate(self.s).checks[0].value_s or 0.0))
            except Exception as exc:  # a failed sample (e.g. during a DB restart) is skipped, not fatal
                log(f"freshness sample failed: {exc!r}")
            time.sleep(0.5)

    # ---------------------------------------------------------------- phases
    def environment(self) -> None:
        info = {"timestamp_utc": datetime.now(UTC).isoformat(timespec="seconds"),
                # "-dirty" marks a run on uncommitted code: such numbers must not be attributed to a commit.
                "git_commit": sh("git", "describe", "--always", "--dirty", check=False),
                "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
                "python": platform.python_version()}
        if platform.system() == "Darwin":
            info["cpu"] = sh("sysctl", "-n", "machdep.cpu.brand_string")
            info["cpu_cores"] = int(sh("sysctl", "-n", "hw.ncpu"))
            info["ram_gb"] = round(int(sh("sysctl", "-n", "hw.memsize")) / 2**30, 1)
            info["macos"] = sh("sw_vers", "-productVersion")
        else:
            info["cpu"] = platform.processor()
        docker = json.loads(sh("docker", "info", "--format", "{{json .}}"))
        info["docker"] = {"server": docker.get("ServerVersion"), "os": docker.get("OperatingSystem"),
                          "vm_cpus": docker.get("NCPU"), "vm_mem_gb": round(docker.get("MemTotal", 0) / 2**30, 1)}
        info["config"] = {k: getattr(self.s, k) for k in (
            "topic_partitions", "relay_batch_size", "relay_poll_interval_s", "ingest_batch_size",
            "ingest_poll_timeout_s", "transform_batch_size", "transform_interval_s")}
        info["args"] = vars(self.a)
        self.results["environment"] = info

    def phase_a_steady(self) -> list[str]:
        log(f"A: steady state, {self.a.rate}/s for {self.a.duration}s (invalid rate {self.a.invalid_rate})")
        start = self.source_now()
        samples: list[tuple[float, float]] = []
        stop = threading.Event()
        sampler = threading.Thread(target=self.sample_freshness, args=(stop, samples), daemon=True)
        sampler.start()
        g = self.generator(self.a.seed, rate=self.a.rate, duration_s=self.a.duration,
                           invalid_rate=self.a.invalid_rate)
        stats = g.run_paced()
        gen_end = self.source_now()
        self.wait_drained()
        stop.set()
        sampler.join()
        end = self.source_now()
        lags = [v for _, v in samples]
        self.recovery_threshold_s = max(1.0, 2 * (pct(lags, 0.95) or 0.0))
        self.results["steady_state"] = {
            "payments": stats.payments, "events": stats.events,
            "offered_events_per_s": round(stats.events / (gen_end - start).total_seconds(), 1),
            "latency_s": self.latencies(start, end),
            "monitor_freshness_lag_s": summary(lags),
            "reconciliation": self.reconcile(),
        }
        return stats.injected

    def phase_b_throughput(self) -> None:
        n = self.a.burst_payments
        log(f"B: throughput, stopping relay and preloading {n} payments into the outbox")
        compose("stop", "relay")
        before = self.src.execute("SELECT coalesce(max(id), 0) AS id FROM outbox_events").fetchone()["id"]
        threads, workers = [], self.a.burst_workers
        for i in range(workers):
            g = self.generator(self.a.seed + 100 + i)
            threads.append(threading.Thread(target=g.run_burst, args=(n // workers,)))
        t = time.monotonic()
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        load_s = time.monotonic() - t
        events = self.src.execute("SELECT count(*) AS n FROM outbox_events WHERE id > %s", (before,)).fetchone()["n"]
        log(f"B: {events} events preloaded in {load_s:.1f}s; starting relay")
        compose("start", "relay")
        self.wait_drained(settle=0.5)
        pub = self.src.execute(
            "SELECT min(published_at) AS first, max(published_at) AS last FROM outbox_events WHERE id > %s",
            (before,)).fetchone()
        ing = self.wh.execute(
            "SELECT min(ingested_at) AS first, max(ingested_at) AS last FROM bronze.raw_events WHERE ingested_at >= %s",
            (pub["first"],)).fetchone()
        last_gold = self.wh.execute(
            "SELECT max(finished_at) AS t FROM ops.pipeline_runs WHERE events_in > 0").fetchone()["t"]
        w = {"first_pub": pub["first"], "last_pub": pub["last"], "first_ing": ing["first"],
             "last_ing": ing["last"], "last_gold": last_gold}
        total = (w["last_gold"] - w["first_pub"]).total_seconds()
        self.results["throughput"] = {
            "events": events, "payments": n, "preload_s": round(load_s, 1),
            "drain_s": round(total, 2),
            "events_per_s": round(events / total, 1),
            "stage_events_per_s": {
                "relay": round(events / max((w["last_pub"] - w["first_pub"]).total_seconds(), 1e-3), 1),
                "ingest": round(events / max((w["last_ing"] - w["first_ing"]).total_seconds(), 1e-3), 1)},
            "reconciliation": self.reconcile(),
        }

    def phase_c_quality(self, injected: list[str]) -> None:
        log("C: data quality")
        q = {r["event_id"]: r["reason"] for r in self.wh.execute("SELECT event_id, reason FROM quarantine.events")}
        caught = [e for e in injected if e in q]
        reasons: dict[str, int] = {}
        for e in caught:
            reasons[q[e]] = reasons.get(q[e], 0) + 1
        totals = self.wh.execute(
            """SELECT sum(events_valid) AS valid, sum(events_quarantined) AS quarantined
               FROM ops.pipeline_runs WHERE status = 'SUCCEEDED'""").fetchone()
        dl_before = self.wh.execute("SELECT count(*) AS n FROM ops.dead_letters").fetchone()["n"]
        sh(sys.executable, "-m", "paylake.cli", "inject-poison", "--count", str(self.a.poison))
        self.poison_sent += self.a.poison
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            dl = self.wh.execute("SELECT count(*) AS n FROM ops.dead_letters").fetchone()["n"] - dl_before
            if dl >= self.a.poison:
                break
            time.sleep(0.25)
        checks = self.wh.execute(
            "SELECT count(DISTINCT check_name) AS checks, sum(rows_failed) AS failed FROM ops.dq_results").fetchone()
        valid, quarantined = int(totals["valid"]), int(totals["quarantined"])
        self.results["data_quality"] = {
            "injected_invalid_events": len(injected),
            "caught_by_quarantine": len(caught),
            "recall": round(len(caught) / len(injected), 4) if injected else None,
            "false_positives": len(set(q) - set(injected)),
            "caught_by_reason": dict(sorted(reasons.items(), key=lambda kv: -kv[1])),
            "record_pass_rate": round(valid / (valid + quarantined), 5),
            "distinct_dq_checks_executed": checks["checks"],
            "poison_messages_sent": self.a.poison, "dead_lettered": dl,
        }

    def phase_d_replay(self) -> None:
        log("D1: outbox replay (re-publish every event)")
        before, h0 = self.counts(), self.gold_hash()
        t = time.monotonic()
        with self.src.transaction():
            replayed = self.src.execute("UPDATE outbox_events SET published_at = NULL").rowcount
        while self.counts()["duplicates"] - before["duplicates"] < replayed:
            if time.monotonic() - t > 600:
                raise TimeoutError("replay not absorbed")
            time.sleep(0.25)
        self.wait_drained(settle=0.5)
        took = time.monotonic() - t
        after, h1 = self.counts(), self.gold_hash()
        outbox = {"events_replayed": replayed, "duplicates_absorbed": after["duplicates"] - before["duplicates"],
                  "new_silver_events": after["silver_events"] - before["silver_events"],
                  "gold_unchanged": h0 == h1, "seconds_to_absorb": round(took, 2),
                  "replay_events_per_s": round(replayed / took, 1)}

        log("D2: Kafka offset reset to earliest (re-consume every message)")
        compose("stop", "ingestor")
        admin = AdminClient({"bootstrap.servers": self.s.kafka_bootstrap})
        md = admin.list_topics(timeout=10)
        tps = [TopicPartition(t, p, 0) for t in self.s.source_topics for p in md.topics[t].partitions]
        admin.alter_consumer_group_offsets([ConsumerGroupTopicPartitions(self.s.consumer_group, tps)])[
            self.s.consumer_group].result(timeout=30)
        bronze_before = self.counts()["bronze"]
        t = time.monotonic()
        compose("start", "ingestor")
        self.wait_consumer_caught_up(admin)
        took = time.monotonic() - t
        self.wait_drained(settle=0.5)
        after2 = self.counts()
        messages = sum(self.high_watermark(tp) for tp in tps)
        self.results["replay"] = {
            "outbox_republish": outbox,
            "kafka_offset_reset": {"messages_reconsumed": messages,
                                   "new_bronze_rows": after2["bronze"] - bronze_before,
                                   "new_silver_events": after2["silver_events"] - after["silver_events"],
                                   "gold_unchanged": self.gold_hash() == h1,
                                   "seconds_to_reconsume": round(took, 2)},
        }

    def high_watermark(self, tp: TopicPartition) -> int:
        c = Consumer({"bootstrap.servers": self.s.kafka_bootstrap, "group.id": "paylake-bench-probe"})
        try:
            return c.get_watermark_offsets(tp, timeout=10)[1]
        finally:
            c.close()

    def wait_consumer_caught_up(self, admin: AdminClient, timeout: float = 600) -> None:
        md = admin.list_topics(timeout=10)
        tps = [TopicPartition(t, p) for t in self.s.source_topics for p in md.topics[t].partitions]
        highs = {(tp.topic, tp.partition): self.high_watermark(tp) for tp in tps}
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(self.s.consumer_group, tps)])
            committed = res[self.s.consumer_group].result(timeout=10).topic_partitions
            if all(c.offset >= highs[(c.topic, c.partition)] for c in committed):
                return
            time.sleep(0.25)
        raise TimeoutError("consumer did not catch up")

    def phase_e_recovery(self) -> None:
        out = {}
        for i, service in enumerate(("transformer", "ingestor", "relay")):
            log(f"E: recovery, SIGKILL {service} under {self.a.rate}/s load for {self.a.outage_s}s")
            stop = threading.Event()
            g = self.generator(self.a.seed + 200 + i, rate=self.a.rate)
            load = threading.Thread(target=g.run_paced, args=(stop,), daemon=True)
            samples: list[tuple[float, float]] = []
            sampler_stop = threading.Event()
            sampler = threading.Thread(target=self.sample_freshness, args=(sampler_stop, samples), daemon=True)
            load.start()
            sampler.start()
            time.sleep(5)
            compose("kill", "-s", "SIGKILL", service)
            killed_at = time.monotonic()
            time.sleep(self.a.outage_s)
            compose("start", service)
            restarted_at = time.monotonic()
            # Recovered = freshness lag back within the steady-state band measured in phase A while the
            # same load continues (a fixed "lag == 0" target is never met under continuous load).
            recovered_at = None
            while time.monotonic() - restarted_at < 300:
                r = evaluate(self.s)
                lag = r.checks[0].value_s or 0.0
                if lag <= self.recovery_threshold_s and r.backlog["bronze_unprocessed"] < self.a.rate * 2:
                    recovered_at = time.monotonic()
                    break
                time.sleep(0.25)
            time.sleep(3)
            stop.set()
            load.join()
            self.wait_drained(settle=0.5)
            sampler_stop.set()
            sampler.join()
            peak = max((v for _, v in samples), default=0.0)
            out[service] = {
                "recovered_when_lag_below_s": round(self.recovery_threshold_s, 2),
                "outage_s": round(restarted_at - killed_at, 2),
                "catch_up_after_restart_s": round(recovered_at - restarted_at, 2) if recovered_at else None,
                "peak_freshness_lag_s": round(peak, 2),
                "reconciliation_after": self.reconcile(),
            }
        self.results["recovery"] = out

    # ---------------------------------------------------------------- report
    def write(self) -> Path:
        out_dir = ROOT / "benchmarks" / "results"
        out_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        path = out_dir / f"{stamp}.json"
        path.write_text(json.dumps(self.results, indent=2, default=str))
        (out_dir / f"{stamp}.md").write_text(render_markdown(self.results))
        return path


def render_markdown(r: dict) -> str:
    env, st, tp, dq = r["environment"], r["steady_state"], r["throughput"], r["data_quality"]
    lat = st["latency_s"]
    rows = "\n".join(f"| {stage} | {v['p50']} | {v['p95']} | {v['p99']} | {v['max']} |"
                     for stage, v in lat.items())
    rec = "\n".join(
        f"| {svc} | {v['outage_s']} | {v['catch_up_after_restart_s']} | {v['peak_freshness_lag_s']} | "
        f"{'yes' if v['reconciliation_after']['status_totals_match'] else 'NO'} |"
        for svc, v in r["recovery"].items())
    o, k = r["replay"]["outbox_republish"], r["replay"]["kafka_offset_reset"]
    return f"""# PayLake benchmark — {env['timestamp_utc']} (commit {env['git_commit']})

**Machine:** {env.get('cpu')} · {env.get('cpu_cores')} cores · {env.get('ram_gb')} GB RAM · macOS {env.get('macos', '-')}
**Docker:** {env['docker']['server']} on {env['docker']['os']} · VM {env['docker']['vm_cpus']} CPUs / {env['docker']['vm_mem_gb']} GB

## A. Steady state — {st['payments']} payments, {st['events']} events, offered {st['offered_events_per_s']} events/s

| stage (seconds) | p50 | p95 | p99 | max |
|---|---|---|---|---|
{rows}

`e2e` = transformer commit (data visible in gold) − source commit (outbox insert).
Monitor-sampled freshness lag: p50 {st['monitor_freshness_lag_s']['p50']} s, max {st['monitor_freshness_lag_s']['max']} s.
Gold reconciles with source: **{st['reconciliation']['status_totals_match']}**.

## B. Throughput — backlog of {tp['events']} events
Drain: **{tp['events_per_s']} events/s** end to end ({tp['drain_s']} s from first Kafka publish to last gold commit).
Relay stage {tp['stage_events_per_s']['relay']} events/s, ingest stage {tp['stage_events_per_s']['ingest']} events/s.
Reconciles: **{tp['reconciliation']['status_totals_match']}**.

## C. Data quality
Injected invalid events: {dq['injected_invalid_events']}, quarantined: {dq['caught_by_quarantine']} (recall {dq['recall']}), false positives: {dq['false_positives']}.
Record pass rate: {dq['record_pass_rate']}. Poison messages: {dq['poison_messages_sent']} sent, {dq['dead_lettered']} dead-lettered.
By reason: {dq['caught_by_reason']}

## D. Replay / idempotency
Outbox re-publish: {o['events_replayed']} events replayed, {o['duplicates_absorbed']} duplicates absorbed, {o['new_silver_events']} new silver rows, gold unchanged: **{o['gold_unchanged']}** ({o['seconds_to_absorb']} s).
Kafka offset reset: {k['messages_reconsumed']} messages re-consumed, {k['new_bronze_rows']} new bronze rows, {k['new_silver_events']} new silver rows, gold unchanged: **{k['gold_unchanged']}**.

## E. Recovery (SIGKILL under load)
| service | outage s | catch-up after restart s | peak freshness lag s | reconciles |
|---|---|---|---|---|
{rec}
"""


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rate", type=float, default=200, help="payments/s in steady-state and recovery phases")
    p.add_argument("--duration", type=float, default=60)
    p.add_argument("--burst-payments", type=int, default=20000)
    p.add_argument("--burst-workers", type=int, default=4)
    p.add_argument("--invalid-rate", type=float, default=0.01)
    p.add_argument("--poison", type=int, default=20)
    p.add_argument("--outage-s", type=float, default=15)
    p.add_argument("--merchants", type=int, default=40)
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument("--fresh", action="store_true",
                   help="DELETE all PayLake volumes and restart the stack first (reproducible baseline)")
    args = p.parse_args()

    if args.fresh:
        log("--fresh: recreating the stack with empty volumes")
        compose("--profile", "demo", "down", "--volumes")
        compose("up", "-d", "--build", "--wait")
        time.sleep(3)
    b = Bench(args)
    b.environment()
    log("warm-up")
    b.generator(args.seed - 1).run_burst(200)
    b.wait_drained()
    injected = b.phase_a_steady()
    b.phase_c_quality(injected)
    b.phase_b_throughput()
    b.phase_d_replay()
    b.phase_e_recovery()
    path = b.write()
    print(render_markdown(b.results))
    log(f"wrote {path} and {path.with_suffix('.md')}")


if __name__ == "__main__":
    main()
