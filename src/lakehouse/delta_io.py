"""Small Delta Lake helpers shared by all layers: table creation, change reads and watermarks."""

from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import StructType

from lakehouse.config import Settings

NEVER_PROCESSED = -1


def table_exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def read(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def ensure_table(spark: SparkSession, path: str, schema: StructType) -> DeltaTable:
    """Create the table if needed, and add columns that ``schema`` has but the table lacks."""
    if not table_exists(spark, path):
        DeltaTable.createIfNotExists(spark).location(path).addColumns(schema).execute()
        return DeltaTable.forPath(spark, path)
    table = DeltaTable.forPath(spark, path)
    existing = set(table.toDF().columns)
    missing = [f for f in schema.fields if f.name not in existing]
    if missing:
        columns = ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in missing)
        spark.sql(f"ALTER TABLE delta.`{path}` ADD COLUMNS ({columns})")
        table = DeltaTable.forPath(spark, path)
    return table


def current_version(spark: SparkSession, path: str) -> int:
    return DeltaTable.forPath(spark, path).history(1).select("version").first()[0]


def read_changes(spark: SparkSession, path: str, since: int, until: int) -> DataFrame | None:
    """Rows changed after version ``since`` up to ``until``; None when there is nothing new.

    The first read uses the table snapshot instead of its change feed, so a rebuild still works
    after VACUUM has removed old change files.
    """
    if until <= since:
        return None
    if since == NEVER_PROCESSED:
        snapshot = spark.read.format("delta").option("versionAsOf", until).load(path)
        return snapshot.withColumn("_change_type", F.lit("insert"))
    changes = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", since + 1)
        .option("endingVersion", until)
        .load(path)
    )
    return changes.drop("_commit_version", "_commit_timestamp")


class Watermarks:
    """Remembers the last source table version each consumer has fully processed.

    A watermark moves only after the consumer's write succeeds. A crash in between means the same
    changes are processed again, which is safe because every write is idempotent.
    """

    SCHEMA = "consumer string, source string, version bigint, updated_at timestamp"

    def __init__(self, spark: SparkSession, settings: Settings) -> None:
        self.spark = spark
        self.path = settings.table("ops", "watermarks")
        schema = spark.createDataFrame([], self.SCHEMA).schema
        self.table = ensure_table(spark, self.path, schema)

    def get(self, consumer: str) -> dict[str, int]:
        rows = self.table.toDF().where(F.col("consumer") == consumer).collect()
        return {row["source"]: row["version"] for row in rows}

    def set(self, consumer: str, versions: dict[str, int]) -> None:
        rows = [(consumer, source, version) for source, version in versions.items()]
        updates = self.spark.createDataFrame(
            rows, "consumer string, source string, version bigint"
        ).withColumn("updated_at", F.current_timestamp())
        (
            self.table.alias("t")
            .merge(updates.alias("s"), "t.consumer = s.consumer AND t.source = s.source")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
