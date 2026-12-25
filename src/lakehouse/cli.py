"""Command line: ``lakehouse generate | run | query | maintain``."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

from lakehouse.config import ENVIRONMENTS, ConfigError, load_settings

STAGE_CHOICES = ("all", "bronze", "silver", "gold")


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--env", choices=ENVIRONMENTS, help="settings file (default: local)")
    common.add_argument("--landing", help="landing zone path or abfss:// URI")
    common.add_argument("--root", help="lakehouse path or abfss:// URI")

    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    generate = commands.add_parser("generate", parents=[common], help="write synthetic extracts")
    generate.add_argument("--days", type=int, default=3)
    generate.add_argument("--first-day", type=int, default=1, help="skip writing earlier days")
    generate.add_argument("--start", type=date.fromisoformat, default=date(2025, 1, 6))
    generate.add_argument("--seed", type=int, default=42)
    generate.add_argument("--orders-per-day", type=int, default=150)
    generate.add_argument("--breaking-file", action="store_true", help="add a contract violation")

    run = commands.add_parser("run", parents=[common], help="run the pipeline")
    run.add_argument("--stage", choices=STAGE_CHOICES, default="all")
    run.add_argument("--full-refresh", action="store_true", help="rebuild Gold from Silver")
    run.add_argument("--run-id", help="correlation id, for example the orchestrator's run id")

    query = commands.add_parser("query", parents=[common], help="run a SQL file on the tables")
    query.add_argument("file", type=Path)

    commands.add_parser("maintain", parents=[common], help="compact and vacuum tables")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    try:
        settings = load_settings(args.env, landing=args.landing, root=args.root)
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    if args.command == "generate":
        return _generate(args, settings)

    # Imported late so that --help and generate work without Spark.
    from lakehouse import pipeline, queries
    from lakehouse.spark import get_spark, on_databricks

    spark = get_spark(settings)
    try:
        if args.command == "run":
            stages = pipeline.STAGES if args.stage == "all" else (args.stage,)
            pipeline.run(
                spark, settings, stages=stages, full_refresh=args.full_refresh, run_id=args.run_id
            )
        elif args.command == "query":
            queries.run_file(spark, settings, args.file)
        else:
            pipeline.maintain(spark, settings)
    except Exception:
        logging.getLogger("lakehouse").exception("%s failed", args.command)
        return 1
    finally:
        # The cluster owns the session on Databricks.
        if not on_databricks():
            spark.stop()
    return 0


def _generate(args: argparse.Namespace, settings) -> int:
    from lakehouse.datagen import generate

    injected = generate(
        settings.landing,
        start=args.start,
        days=args.days,
        first_day=args.first_day,
        seed=args.seed,
        orders_per_day=args.orders_per_day,
        breaking_file=args.breaking_file,
    )
    print(f"Wrote days {args.first_day}-{args.days} to {settings.landing}")
    for entity, stats in injected.items():
        print(f"  {entity:12}", ", ".join(f"{k}={v}" for k, v in stats.items()))
    return 0


def entrypoint() -> None:
    """Databricks wheel task entry point: fail the task only on a non-zero result."""
    if code := main():
        raise SystemExit(code)


if __name__ == "__main__":
    sys.exit(main())
