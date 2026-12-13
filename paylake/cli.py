"""`paylake <command>`: entry point for every service and operator task."""

from __future__ import annotations

import argparse
import json
import sys

from paylake.config import Settings
from paylake.log import setup_logging


def _migrate(s: Settings, targets: list[str]) -> None:
    from paylake.migrate import migrate

    for t in targets:
        migrate(s.source_dsn if t == "source" else s.warehouse_dsn, t)


def cmd_migrate(s: Settings, a: argparse.Namespace) -> int:
    _migrate(s, ["source", "warehouse"] if a.target == "all" else [a.target])
    return 0


def cmd_relay(s: Settings, a: argparse.Namespace) -> int:
    from paylake.relay import OutboxRelay

    _migrate(s, ["source"])
    OutboxRelay(s).run_forever()
    return 0


def cmd_ingest(s: Settings, a: argparse.Namespace) -> int:
    from paylake.ingest import BronzeIngestor

    _migrate(s, ["warehouse"])
    BronzeIngestor(s).run_forever()
    return 0


def cmd_transform(s: Settings, a: argparse.Namespace) -> int:
    from paylake.transform.runner import Transformer

    _migrate(s, ["warehouse"])
    Transformer(s).run_forever()
    return 0


def cmd_monitor(s: Settings, a: argparse.Namespace) -> int:
    from paylake.monitor import Monitor

    Monitor(s).run_forever()
    return 0


def cmd_generate(s: Settings, a: argparse.Namespace) -> int:
    from paylake.db import connect
    from paylake.generator import Generator, GeneratorConfig

    _migrate(s, ["source"])
    cfg = GeneratorConfig(rate=a.rate, duration_s=a.duration, payments=a.payments, merchants=a.merchants,
                          customers=a.customers, invalid_rate=a.invalid_rate, seed=a.seed)
    with connect(s.source_dsn, application_name="paylake-generator") as conn:
        gen = Generator(conn, cfg)
        gen.ensure_reference_data()
        stats = gen.run_burst(a.payments) if a.rate == 0 else gen.run_paced()
    print(json.dumps({k: (len(v) if isinstance(v, list) else v) for k, v in vars(stats).items()}))
    return 0


def cmd_inject_poison(s: Settings, a: argparse.Namespace) -> int:
    """Produce undecodable messages straight to Kafka (exercises the DLQ path)."""
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": s.kafka_bootstrap})
    samples = [b"\xff\xfe not utf-8", b"{not json", b"[1, 2, 3]", b'"just a string"']
    for i in range(a.count):
        p.produce(s.payments_topic, key=f"poison-{i}".encode(), value=samples[i % len(samples)])
    p.flush(10)
    print(f"produced {a.count} poison messages to {s.payments_topic}")
    return 0


def cmd_freshness(s: Settings, a: argparse.Namespace) -> int:
    from paylake.monitor import evaluate

    report = evaluate(s)
    print(json.dumps(report.as_dict(), indent=2, default=str))
    return {"OK": 0, "WARN": 1, "CRITICAL": 2}[report.severity]


def cmd_status(s: Settings, a: argparse.Namespace) -> int:
    from paylake.status import print_status

    print_status(s)
    return 0


def cmd_rebuild_gold(s: Settings, a: argparse.Namespace) -> int:
    from paylake.db import connect
    from paylake.transform.gold import rebuild_all

    with connect(s.warehouse_dsn) as conn:
        print(f"rebuilt gold marts from {rebuild_all(conn)} silver payments")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="paylake", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    m = sub.add_parser("migrate", help="apply SQL migrations")
    m.add_argument("--target", choices=["source", "warehouse", "all"], default="all")
    m.set_defaults(fn=cmd_migrate)
    sub.add_parser("relay", help="run the outbox relay (source -> Kafka)").set_defaults(fn=cmd_relay)
    sub.add_parser("ingest", help="run the bronze ingestor (Kafka -> bronze)").set_defaults(fn=cmd_ingest)
    sub.add_parser("transform", help="run the transformer (bronze -> silver -> gold)").set_defaults(fn=cmd_transform)
    sub.add_parser("monitor", help="run the freshness / SLA monitor").set_defaults(fn=cmd_monitor)
    g = sub.add_parser("generate", help="write synthetic TrueLedger payments to the source DB")
    g.add_argument("--rate", type=float, default=50, help="payments per second; 0 = burst mode")
    g.add_argument("--duration", type=float, default=0, help="seconds; 0 = until --payments or Ctrl-C")
    g.add_argument("--payments", type=int, default=0, help="stop after N payments (required for --rate 0)")
    g.add_argument("--merchants", type=int, default=40)
    g.add_argument("--customers", type=int, default=2000)
    g.add_argument("--invalid-rate", type=float, default=0.0, help="probability of injecting an invalid event")
    g.add_argument("--seed", type=int, default=42)
    g.set_defaults(fn=cmd_generate)
    ip = sub.add_parser("inject-poison", help="produce undecodable messages to Kafka (DLQ demo)")
    ip.add_argument("--count", type=int, default=4)
    ip.set_defaults(fn=cmd_inject_poison)
    sub.add_parser("freshness", help="print the SLA report; exit 0 OK, 1 WARN, 2 CRITICAL").set_defaults(
        fn=cmd_freshness)
    sub.add_parser("status", help="layer counts, quarantine, DLQ, recent runs").set_defaults(fn=cmd_status)
    sub.add_parser("rebuild-gold", help="recompute all gold marts from silver").set_defaults(fn=cmd_rebuild_gold)
    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    setup_logging()
    if args.command == "generate" and args.rate == 0 and not args.payments:
        sys.exit("--rate 0 (burst) needs --payments N")
    sys.exit(args.fn(Settings.from_env(), args))


if __name__ == "__main__":
    main()
