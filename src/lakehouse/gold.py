"""Gold: analytical tables, refreshed only where Silver changed.

A change in any Silver table is traced to the orders it touches. Daily tables are rebuilt for
those orders' dates and customer totals for those orders' customers.
"""

from __future__ import annotations

import logging
from decimal import Decimal
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.contracts import CONTRACTS

log = logging.getLogger(__name__)

CONSUMER = "gold"
MARTS = ("daily_sales", "product_performance", "customer_value")
MONEY = "decimal(18,2)"


class ReconciliationError(RuntimeError):
    """Gold revenue does not match Silver revenue."""


def _or_unknown(column: str) -> Column:
    return F.coalesce(F.col(column), F.lit("UNKNOWN"))


def build(spark: SparkSession, settings: Settings, *, full: bool = False) -> dict[str, int]:
    """Refresh all marts, reconcile them with Silver, then advance the watermarks."""
    watermarks = delta_io.Watermarks(spark, settings)
    paths = {entity: settings.table("silver", entity) for entity in CONTRACTS}
    done = watermarks.get(CONSUMER)
    latest = {path: delta_io.current_version(spark, path) for path in paths.values()}
    since = {path: done.get(path, delta_io.NEVER_PROCESSED) for path in latest}
    if not full and since == latest:
        return {"dates": 0, "customers": 0}

    silver = {entity: delta_io.read(spark, path) for entity, path in paths.items()}
    marts_exist = all(delta_io.table_exists(spark, settings.table("gold", m)) for m in MARTS)
    metrics = None
    if not full and marts_exist and delta_io.NEVER_PROCESSED not in since.values():
        changes = {
            entity: delta_io.read_changes(spark, path, since[path], latest[path])
            for entity, path in paths.items()
        }
        metrics = _refresh_changed(spark, settings, silver, changes)
    if metrics is None:
        metrics = _refresh_all(spark, settings, silver)

    reconcile(spark, settings, silver)
    watermarks.set(CONSUMER, latest)
    return metrics


def sales_lines(silver: dict[str, DataFrame], orders: DataFrame | None = None) -> DataFrame:
    """One row per sold item, with the customer's attributes as they were at order time."""
    orders = silver["orders"] if orders is None else orders
    orders = orders.where("NOT is_deleted AND status <> 'cancelled'").select(
        "order_id", "order_date", "order_ts", "customer_id"
    )
    items = silver["order_items"].where("NOT is_deleted").select(
        "order_id", "product_id", "quantity",
        (F.col("quantity") * F.col("unit_price")).cast(MONEY).alias("gross_revenue"),
        F.round(F.col("quantity") * F.col("unit_price") * F.col("discount_pct"), 2)
        .cast(MONEY).alias("discount_amount"),
    )  # fmt: skip
    products = silver["products"].select("product_id", "product_name", "category")
    customers = silver["customers"].select(
        F.col("customer_id").alias("_customer_id"), "country", "valid_from", "valid_to"
    )
    as_of = (
        (F.col("customer_id") == F.col("_customer_id"))
        & (F.col("order_ts") >= F.col("valid_from"))
        & (F.col("valid_to").isNull() | (F.col("order_ts") < F.col("valid_to")))
    )
    return (
        orders.join(items, "order_id")
        .join(F.broadcast(products), "product_id", "left")
        .join(customers, as_of, "left")
        .select(
            "order_id", "order_date", "customer_id", "product_id", "quantity",
            "gross_revenue", "discount_amount",
            (F.col("gross_revenue") - F.col("discount_amount")).cast(MONEY).alias("net_revenue"),
            _or_unknown("country").alias("country"),
            _or_unknown("category").alias("category"),
            _or_unknown("product_name").alias("product_name"),
        )
    )  # fmt: skip


def daily_sales(lines: DataFrame) -> DataFrame:
    """Sales per day, country and category. ``orders`` is distinct, so do not sum it."""
    return lines.groupBy("order_date", "country", "category").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("gross_revenue").cast(MONEY).alias("gross_revenue"),
        F.sum("discount_amount").cast(MONEY).alias("discount_amount"),
        F.sum("net_revenue").cast(MONEY).alias("net_revenue"),
    )


def product_performance(lines: DataFrame) -> DataFrame:
    """Sales per day and product, labelled with the product's current name and category."""
    return lines.groupBy("order_date", "product_id", "product_name", "category").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("net_revenue").cast(MONEY).alias("net_revenue"),
    )


def customer_value(lines: DataFrame, customers: DataFrame) -> DataFrame:
    """Lifetime totals per customer, with the customer's current country and segment."""
    current = customers.where("is_current AND NOT is_deleted").select(
        "customer_id", F.col("country").alias("_country"), "segment"
    )
    totals = lines.groupBy("customer_id").agg(
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("net_revenue").cast(MONEY).alias("net_revenue"),
    )
    return totals.join(current, "customer_id", "left").select(
        "customer_id",
        _or_unknown("_country").alias("country"),
        _or_unknown("segment").alias("segment"),
        "first_order_date", "last_order_date", "orders", "units", "net_revenue",
        F.round(F.col("net_revenue") / F.col("orders"), 2).cast(MONEY).alias("avg_order_value"),
    )  # fmt: skip


def affected_orders(
    silver: dict[str, DataFrame], changes: dict[str, DataFrame | None]
) -> DataFrame | None:
    """Trace Silver changes to (order_date, customer_id) pairs whose totals may have moved.

    Change feeds include the row before an update, so an order that moved to another date or
    customer refreshes both the old and the new one.
    """
    places = ("order_date", "customer_id")
    orders, items = silver["orders"], silver["order_items"]
    found = []
    if changes["orders"] is not None:
        found.append(changes["orders"].select(*places))
    if changes["order_items"] is not None:
        ids = changes["order_items"].select("order_id").distinct()
        found.append(orders.join(ids, "order_id", "left_semi").select(*places))
    if changes["products"] is not None:
        products = changes["products"].select("product_id").distinct()
        ids = items.join(products, "product_id", "left_semi").select("order_id").distinct()
        found.append(orders.join(ids, "order_id", "left_semi").select(*places))
    if changes["customers"] is not None:
        ids = changes["customers"].select("customer_id").distinct()
        found.append(orders.join(ids, "customer_id", "left_semi").select(*places))
    if not found:
        return None
    return reduce(DataFrame.unionByName, found).where("order_date IS NOT NULL").distinct()


def _refresh_all(
    spark: SparkSession, settings: Settings, silver: dict[str, DataFrame]
) -> dict[str, int]:
    lines = sales_lines(silver).persist()
    try:
        for name, frame in (
            ("daily_sales", daily_sales(lines)),
            ("product_performance", product_performance(lines)),
            ("customer_value", customer_value(lines, silver["customers"])),
        ):
            writer = frame.coalesce(1).write.format("delta").mode("overwrite")
            writer.option("overwriteSchema", "true").save(settings.table("gold", name))
        counts = lines.agg(F.countDistinct("order_date"), F.countDistinct("customer_id")).first()
        return {"dates": counts[0], "customers": counts[1], "full_refresh": 1}
    finally:
        lines.unpersist()


def _refresh_changed(
    spark: SparkSession,
    settings: Settings,
    silver: dict[str, DataFrame],
    changes: dict[str, DataFrame | None],
) -> dict[str, int] | None:
    """Refresh affected dates and customers. None means a full refresh is the better choice."""
    affected = affected_orders(silver, changes)
    if affected is None:
        return {"dates": 0, "customers": 0}
    affected = affected.persist()
    try:
        dates = [r[0] for r in affected.select("order_date").distinct().collect()]
        if len(dates) > settings.max_incremental_dates:
            log.info("%d dates changed; rebuilding everything", len(dates))
            return None
        if not dates:
            return {"dates": 0, "customers": 0}

        on_dates = silver["orders"].where(F.col("order_date").isin(dates))
        lines = sales_lines(silver, on_dates).persist()
        # replaceWhere swaps these dates in one transaction, including dates left with no sales.
        predicate = "order_date IN ({})".format(", ".join(f"DATE'{d}'" for d in sorted(dates)))
        for name, frame in (
            ("daily_sales", daily_sales(lines)),
            ("product_performance", product_performance(lines)),
        ):
            writer = frame.coalesce(1).write.format("delta").mode("overwrite")
            writer.option("replaceWhere", predicate).save(settings.table("gold", name))
        lines.unpersist()

        customers = affected.select("customer_id").distinct()
        _merge_customers(spark, settings, silver, customers)
        return {"dates": len(dates), "customers": customers.count()}
    finally:
        affected.unpersist()


def _merge_customers(
    spark: SparkSession, settings: Settings, silver: dict[str, DataFrame], customers: DataFrame
) -> None:
    """Recompute the given customers and remove those with no remaining sales."""
    orders = silver["orders"].join(customers, "customer_id", "left_semi")
    totals = customer_value(sales_lines(silver, orders), silver["customers"])
    source = customers.join(totals, "customer_id", "left")
    (
        DeltaTable.forPath(spark, settings.table("gold", "customer_value"))
        .alias("t")
        .merge(source.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedDelete(condition="s.orders IS NULL")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll(condition="s.orders IS NOT NULL")
        .execute()
    )


def reconcile(spark: SparkSession, settings: Settings, silver: dict[str, DataFrame]) -> Decimal:
    """Check that every mart adds up to the revenue computed from Silver without dimension joins.

    This catches rows lost or multiplied by the joins in ``sales_lines``.
    """
    orders = silver["orders"].where("NOT is_deleted AND status <> 'cancelled'")
    line = F.col("quantity") * F.col("unit_price")
    net = line - F.round(line * F.col("discount_pct"), 2)
    sold = silver["order_items"].where("NOT is_deleted").join(orders, "order_id", "left_semi")
    expected = sold.agg(F.sum(net).cast(MONEY)).first()[0] or Decimal(0)
    for mart in MARTS:
        gold = delta_io.read(spark, settings.table("gold", mart))
        actual = gold.agg(F.sum("net_revenue").cast(MONEY)).first()[0] or Decimal(0)
        if actual != expected:
            raise ReconciliationError(f"gold.{mart} has {actual}, but Silver has {expected}")
    return expected
