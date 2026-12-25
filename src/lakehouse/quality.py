"""Row-level validation against a contract, quarantine, and the batch quality gate."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812

from lakehouse import delta_io
from lakehouse.bronze import CORRUPT, LINEAGE
from lakehouse.config import Settings
from lakehouse.contracts import Contract

ERRORS = "_errors"
QUARANTINE_SCHEMA = (
    "record_id string, entity string, errors array<string>, payload string, "
    "source_file string, run_id string, quarantined_at timestamp"
)


class QualityGateError(RuntimeError):
    """Too much of a batch is invalid, which points to a broken feed rather than bad rows."""


def validate(bronze: DataFrame, contract: Contract) -> DataFrame:
    """Type the raw strings and add ``_errors``: the reasons a row is unacceptable, or empty.

    ``try_cast`` turns an unparseable value into NULL, and comparing with the raw value tells
    "missing" apart from "invalid".
    """
    names = [c.name for c in contract.all_columns]
    for name in names:
        if name not in bronze.columns:
            bronze = bronze.withColumn(name, F.lit(None).cast("string"))
    payload_columns = [c for c in bronze.columns if not c.startswith("_")]

    typed = bronze.select(
        *[F.expr(f"try_cast(nullif(trim(`{c.name}`), '') AS {c.type})").alias(c.name)
          for c in contract.all_columns],
        F.struct(*[F.expr(f"nullif(trim(`{n}`), '')").alias(n) for n in names]).alias("_raw"),
        F.coalesce(F.col(CORRUPT) if CORRUPT in bronze.columns else F.lit(None),
                   F.to_json(F.struct(*[f"`{c}`" for c in payload_columns]))).alias("_payload"),
        (F.col(CORRUPT).isNotNull() if CORRUPT in bronze.columns else F.lit(False))
        .alias("_is_corrupt"),
        *[c for c in LINEAGE if c in bronze.columns],
    )  # fmt: skip

    typed = typed.withColumn("is_deleted", F.coalesce(F.col("op") == "D", F.lit(False)))
    live = ~F.col("is_deleted")
    checks = [F.when(~F.coalesce(F.col("op").isin("I", "U", "D"), F.lit(False)), "known_op")]
    for column in contract.all_columns:
        raw, value = F.col(f"_raw.{column.name}"), F.col(column.name)
        checks.append(F.when(raw.isNotNull() & value.isNull(), f"invalid_{column.name}"))
        if not column.nullable:
            applies = F.lit(True) if column.name in contract.always_present else live
            checks.append(F.when(applies & raw.isNull(), f"missing_{column.name}"))
    for rule in contract.rules:
        failed = ~F.coalesce(F.expr(rule.predicate), F.lit(False))
        checks.append(F.when(live & failed, rule.name))

    errors = F.when(F.col("_is_corrupt"), F.array(F.lit("malformed_record"))).otherwise(
        F.array_compact(F.array(*checks))
    )
    return typed.withColumn(ERRORS, errors).drop("_raw", "_is_corrupt")


def summarise(validated: DataFrame) -> tuple[int, int, dict[str, int]]:
    """Return (total rows, invalid rows, failures per rule)."""
    totals = validated.agg(
        F.count("*").alias("n"),
        F.coalesce(F.sum((F.size(ERRORS) > 0).cast("int")), F.lit(0)).alias("bad"),
    ).first()
    if not totals["bad"]:
        return totals["n"], 0, {}
    failures = validated.select(F.explode(ERRORS).alias("rule")).groupBy("rule").count().collect()
    return totals["n"], totals["bad"], {row["rule"]: row["count"] for row in failures}


def quarantine(
    spark: SparkSession, settings: Settings, contract: Contract, validated: DataFrame, run_id: str
) -> None:
    """Keep invalid rows with their reasons. Re-running a batch does not add them twice."""
    invalid = (
        validated.where(F.size(ERRORS) > 0)
        .dropDuplicates(["_record_id"])
        .select(
            F.col("_record_id").alias("record_id"),
            F.lit(contract.entity).alias("entity"),
            F.col(ERRORS).alias("errors"),
            F.col("_payload").alias("payload"),
            F.col("_source_file").alias("source_file"),
            F.lit(run_id).alias("run_id"),
            F.current_timestamp().alias("quarantined_at"),
        )
    )
    schema = spark.createDataFrame([], QUARANTINE_SCHEMA).schema
    table = delta_io.ensure_table(spark, settings.table("ops", "quarantine"), schema)
    (
        table.alias("t")
        .merge(invalid.alias("s"), "t.record_id = s.record_id")
        .whenNotMatchedInsertAll()
        .execute()
    )


def enforce_gate(settings: Settings, entity: str, total: int, invalid: int) -> None:
    """Stop before Silver changes if the invalid share is above the limit."""
    if total >= settings.gate_min_rows and invalid / total > settings.max_quarantine_ratio:
        raise QualityGateError(
            f"{entity}: {invalid} of {total} rows are invalid, above the "
            f"{settings.max_quarantine_ratio:.0%} limit. Silver was not changed."
        )
