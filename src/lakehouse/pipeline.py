"""Runs the layers in order and records the outcome of every step."""

from __future__ import annotations

import logging
import uuid

from pyspark.sql import SparkSession

from lakehouse import bronze, delta_io, gold, silver
from lakehouse.audit import Audit
from lakehouse.config import Settings
from lakehouse.contracts import CONTRACTS

log = logging.getLogger(__name__)

STAGES = ("bronze", "silver", "gold")


def run(
    spark: SparkSession,
    settings: Settings,
    *,
    stages: tuple[str, ...] = STAGES,
    full_refresh: bool = False,
    run_id: str | None = None,
) -> str:
    """Run the requested stages and return the run id.

    ``full_refresh`` rebuilds Gold from Silver. Every stage is safe to repeat after a failure.
    """
    audit = Audit(run_id or uuid.uuid4().hex[:12])
    log.info("Run %s: %s on %s", audit.run_id, ", ".join(stages), settings.root)
    try:
        if "bronze" in stages:
            for entity, contract in CONTRACTS.items():
                with audit.stage("bronze", entity) as metrics:
                    metrics.update(bronze.ingest(spark, settings, contract, audit.run_id))
        if "silver" in stages:
            for entity, contract in CONTRACTS.items():
                with audit.stage("silver", entity) as metrics:
                    metrics.update(silver.process(spark, settings, contract, audit))
        if "gold" in stages:
            with audit.stage("gold", "all") as metrics:
                metrics.update(gold.build(spark, settings, full=full_refresh))
    finally:
        audit.flush(spark, settings)
    return audit.run_id


# Columns that queries filter on most, used to co-locate rows when files are compacted.
ZORDER = {
    "silver/customers": "customer_id",
    "silver/products": "product_id",
    "silver/orders": "order_date",
    "silver/order_items": "order_id",
    "gold/daily_sales": "order_date",
    "gold/product_performance": "order_date",
    "gold/customer_value": "customer_id",
}


def maintain(spark: SparkSession, settings: Settings) -> list[str]:
    """Compact small files and remove files no longer referenced. Run daily or weekly."""
    done = []
    for name, column in ZORDER.items():
        path = f"{settings.root}/{name}"
        if not delta_io.table_exists(spark, path):
            continue
        table = delta_io.DeltaTable.forPath(spark, path)
        table.optimize().executeZOrderBy(column)
        table.vacuum(settings.vacuum_retention_hours)
        done.append(name)
        log.info("Optimised %s by %s", name, column)
    return done
