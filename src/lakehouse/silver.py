"""Silver: validated, deduplicated current state (SCD1) or full history (SCD2) per entity.

``change_seq``, the position in the source log, decides which event wins. Arrival order never
does, so late and repeated events are harmless.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F  # noqa: N812

from lakehouse import delta_io, quality
from lakehouse.audit import Audit
from lakehouse.config import Settings
from lakehouse.contracts import Contract

# Start of the first known version, so facts dated before it still find a customer.
BEGINNING_OF_TIME = "1900-01-01 00:00:00"


def process(
    spark: SparkSession, settings: Settings, contract: Contract, audit: Audit
) -> dict[str, int]:
    """Move new Bronze rows for one entity into Silver."""
    source = settings.table("bronze", contract.entity)
    target = settings.table("silver", contract.entity)
    consumer = f"silver.{contract.entity}"
    watermarks = delta_io.Watermarks(spark, settings)

    ensure_silver(spark, target, contract)
    since = watermarks.get(consumer).get(source, delta_io.NEVER_PROCESSED)
    until = delta_io.current_version(spark, source)
    changes = delta_io.read_changes(spark, source, since, until)
    if changes is None:
        return {"rows": 0, "quarantined": 0}

    validated = quality.validate(remaining_inserts(changes), contract).persist()
    try:
        total, invalid, failures = quality.summarise(validated)
        if invalid:
            audit.rule_failures(contract.entity, failures)
            quality.quarantine(spark, settings, contract, validated, audit.run_id)
        quality.enforce_gate(settings, contract.entity, total, invalid)

        events = conform(validated.where(F.size(quality.ERRORS) == 0), contract)
        if total > invalid:
            merge = merge_history if contract.history else merge_current
            merge(spark, target, events, contract.key)
    finally:
        validated.unpersist()
    watermarks.set(consumer, {source: until})
    return {"rows": total, "quarantined": invalid}


def remaining_inserts(changes: DataFrame) -> DataFrame:
    """New Bronze rows, without those an operator has since deleted to remove a bad batch."""
    identity = ["_record_id", "_run_id"]
    deleted = changes.where("_change_type = 'delete'").select(*identity)
    return changes.where("_change_type = 'insert'").join(deleted, identity, "left_anti")


def conform(valid: DataFrame, contract: Contract) -> DataFrame:
    """Add derived columns, drop private ones, and keep one row per (key, change_seq)."""
    for name, expression in contract.derived:
        valid = valid.withColumn(name, F.expr(expression))
    drop = [*contract.private, "op", "_payload", quality.ERRORS, "_run_id", "_ingested_at"]
    # Ordering by record id makes the choice repeatable if one sequence has two payloads.
    window = Window.partitionBy(contract.key, "change_seq").orderBy("_record_id")
    return (
        valid.withColumn("_rank", F.row_number().over(window))
        .where("_rank = 1")
        .drop("_rank", "_record_id", *drop)
    )


def ensure_silver(spark: SparkSession, target: str, contract: Contract) -> None:
    """Create the table from the contract, or add columns the contract has gained."""
    raw = ", ".join(f"`{c.name}` string" for c in contract.all_columns)
    lineage = "_source_file string, _run_id string, _ingested_at timestamp, _record_id string"
    empty = spark.createDataFrame([], f"{raw}, {lineage}")
    frame = conform(quality.validate(empty, contract), contract)
    if contract.history:
        frame = with_validity(frame, contract.key)
    delta_io.ensure_table(spark, target, frame.schema)


def merge_current(spark: SparkSession, target: str, events: DataFrame, key: str) -> None:
    """SCD Type 1: keep the newest event per key.

    Deletes leave a tombstone. Without it, an older event arriving after the delete would bring
    the row back.
    """
    window = Window.partitionBy(key).orderBy(F.col("change_seq").desc())
    latest = events.withColumn("_rank", F.row_number().over(window)).where("_rank = 1")
    newer = "s.change_seq > t.change_seq"
    tombstone = ("change_seq", "updated_at", "is_deleted", "_source_file")
    (
        delta_io.DeltaTable.forPath(spark, target)
        .alias("t")
        .merge(latest.drop("_rank").alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdate(
            condition=f"{newer} AND s.is_deleted", set={c: f"s.{c}" for c in tombstone}
        )
        .whenMatchedUpdateAll(condition=newer)
        .whenNotMatchedInsertAll()
        .execute()
    )


def with_validity(events: DataFrame, key: str) -> DataFrame:
    """Derive each version's validity interval from its neighbours in source order."""
    window = Window.partitionBy(key).orderBy("change_seq")
    return (
        events.withColumn("_previous", F.lag("change_seq").over(window))
        .withColumn("valid_to", F.lead("updated_at").over(window))
        .withColumn(
            "valid_from",
            F.when(F.col("_previous").isNull(), F.lit(BEGINNING_OF_TIME).cast("timestamp"))
            .otherwise(F.col("updated_at")),
        )
        .withColumn("is_current", F.col("valid_to").isNull())
        .drop("_previous")
    )  # fmt: skip


def merge_history(spark: SparkSession, target: str, events: DataFrame, key: str) -> None:
    """SCD Type 2: one row per change, with intervals rebuilt for the affected keys only.

    Rebuilding from all known versions of a key is what lets a late event slot into the middle of
    history instead of being appended at the end.
    """
    validity = ("valid_from", "valid_to", "is_current")
    known = delta_io.read(spark, target).drop(*validity)
    history = known.join(events.select(key).distinct(), key, "left_semi")
    unseen = events.join(history.select(key, "change_seq"), [key, "change_seq"], "left_anti")
    rebuilt = with_validity(history.unionByName(unseen, allowMissingColumns=True), key)
    changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in validity)
    (
        delta_io.DeltaTable.forPath(spark, target)
        .alias("t")
        .merge(rebuilt.alias("s"), f"t.{key} = s.{key} AND t.change_seq = s.change_seq")
        .whenMatchedUpdate(condition=changed, set={c: f"s.{c}" for c in validity})
        .whenNotMatchedInsertAll()
        .execute()
    )
