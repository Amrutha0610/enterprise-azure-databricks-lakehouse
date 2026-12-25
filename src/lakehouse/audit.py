"""Run audit: one row per stage and entity, and one row per failed quality rule."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from lakehouse.config import Settings

log = logging.getLogger(__name__)

RUNS_SCHEMA = (
    "run_id string, stage string, entity string, status string, started_at timestamp, "
    "duration_s double, metrics map<string,bigint>, error string"
)
RULES_SCHEMA = "run_id string, entity string, rule string, failed_rows bigint"


class Audit:
    """Collects results in memory and writes them once, even when the run fails."""

    def __init__(self, run_id: str) -> None:
        self.run_id = run_id
        self.stages: list[tuple] = []
        self.rules: list[tuple] = []

    @contextmanager
    def stage(self, stage: str, entity: str) -> Iterator[dict[str, int]]:
        """Time a block of work. The block fills the yielded dict with row counts."""
        metrics: dict[str, int] = {}
        started, clock = datetime.now(timezone.utc), time.perf_counter()
        status, error = "succeeded", None
        try:
            yield metrics
        except Exception as exc:
            status, error = "failed", f"{type(exc).__name__}: {exc}"[:2000]
            raise
        finally:
            seconds = round(time.perf_counter() - clock, 2)
            self.stages.append(
                (self.run_id, stage, entity, status, started, seconds, metrics, error)
            )
            log.info("%s.%s %s in %.1fs %s", stage, entity, status, seconds, metrics)

    def rule_failures(self, entity: str, failures: dict[str, int]) -> None:
        self.rules += [(self.run_id, entity, rule, n) for rule, n in sorted(failures.items())]

    def flush(self, spark: SparkSession, settings: Settings) -> None:
        for name, rows, schema in (
            ("pipeline_runs", self.stages, RUNS_SCHEMA),
            ("rule_failures", self.rules, RULES_SCHEMA),
        ):
            if rows:
                frame = spark.createDataFrame(rows, schema).coalesce(1)
                frame.write.format("delta").mode("append").save(settings.table("ops", name))
        self.stages, self.rules = [], []
