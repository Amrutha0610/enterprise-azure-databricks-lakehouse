"""Bronze: append new landing files exactly as received, as strings, with lineage columns.

A file is loaded at most once. The list of loaded files is read from the Bronze table itself, so
the data and the record of having loaded it are committed in the same Delta transaction.
"""

from __future__ import annotations

import logging
from functools import reduce

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.contracts import Contract

log = logging.getLogger(__name__)

CORRUPT = "_corrupt_record"
LINEAGE = ("_source_file", "_run_id", "_ingested_at", "_record_id")
REJECTED_SCHEMA = "entity string, source_file string, reason string, run_id string"


class SchemaContractError(ValueError):
    """A file breaks the contract in a way that cannot be handled row by row."""


def check_file_schema(schema: StructType, contract: Contract) -> list[str]:
    """Validate a file's schema and return its unexpected (additive) columns.

    Raises SchemaContractError when required columns are missing or a scalar became nested.
    """
    present = {f.name: f.dataType for f in schema.fields}
    missing = sorted(contract.required_names - present.keys())
    if missing:
        raise SchemaContractError(f"missing required columns: {', '.join(missing)}")
    nested = sorted(n for n, t in present.items() if not isinstance(t, StringType))
    if nested:
        raise SchemaContractError(f"expected scalar values in: {', '.join(nested)}")
    known = {c.name for c in contract.all_columns} | {CORRUPT}
    return sorted(present.keys() - known)


def ingest(
    spark: SparkSession, settings: Settings, contract: Contract, run_id: str
) -> dict[str, int]:
    """Load every new, valid file for one entity. Invalid files are recorded and skipped."""
    target = settings.table("bronze", contract.entity)
    _ensure_bronze(spark, target, contract)
    new_files = _new_files(spark, settings, contract, target)

    accepted, rejected = [], []
    for source_file, path in new_files:
        frame = _read_file(spark, path, contract.file_format)
        try:
            extra = check_file_schema(frame.schema, contract)
        except SchemaContractError as exc:
            log.error("Rejected %s: %s", source_file, exc)
            rejected.append((contract.entity, source_file, str(exc), run_id))
            continue
        if extra:
            log.warning("Schema drift in %s: new columns %s", source_file, extra)
        accepted.append(_with_lineage(frame, source_file, run_id))

    if rejected:
        _record_rejections(spark, settings, rejected)
    rows = 0
    if accepted:
        batch = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), accepted)
        batch.write.format("delta").mode("append").option("mergeSchema", "true").save(target)
        rows = delta_io.read(spark, target).where(F.col("_run_id") == run_id).count()
    return {"files": len(accepted), "files_rejected": len(rejected), "rows": rows}


def _ensure_bronze(spark: SparkSession, target: str, contract: Contract) -> None:
    names = [c.name for c in contract.all_columns] + [CORRUPT]
    fields = [StructField(name, StringType()) for name in names]
    lineage = spark.createDataFrame(
        [], "_source_file string, _run_id string, _ingested_at timestamp, _record_id string"
    ).schema
    delta_io.ensure_table(spark, target, StructType(fields + lineage.fields))


def _new_files(
    spark: SparkSession, settings: Settings, contract: Contract, target: str
) -> list[tuple[str, str]]:
    """List (name relative to landing, full path) of files not yet in Bronze, in name order.

    The binaryFile source lists local and ADLS paths alike. Only the path is selected, so file
    contents are not read.
    """
    folder = f"{settings.landing}/{contract.entity}"
    try:
        listing = (
            spark.read.format("binaryFile")
            .option("recursiveFileLookup", "true")
            .option("pathGlobFilter", f"*.{contract.file_format}")
            .load(folder)
            .select("path")
        )
    except AnalysisException as exc:
        if exc.getErrorClass() != "PATH_NOT_FOUND":
            raise
        log.warning("No landing folder for %s", contract.entity)
        return []
    marker = f"/{contract.entity}/"
    files = {
        f"{contract.entity}/{row['path'].rsplit(marker, 1)[1]}": row["path"]
        for row in listing.collect()
    }
    loaded = delta_io.read(spark, target).select("_source_file").distinct().collect()
    for row in loaded:
        files.pop(row["_source_file"], None)
    return sorted(files.items())


def _read_file(spark: SparkSession, path: str, file_format: str) -> DataFrame:
    """Read one file with every value as a string, so no information is lost to type inference."""
    if file_format == "csv":
        return spark.read.option("header", "true").csv(path)
    return spark.read.option("primitivesAsString", "true").json(path)


def _with_lineage(frame: DataFrame, source_file: str, run_id: str) -> DataFrame:
    payload = F.to_json(F.struct(*[F.col(f"`{c}`") for c in frame.columns]))
    return (
        frame.withColumn("_record_id", F.sha2(F.concat_ws("|", F.lit(source_file), payload), 256))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def _record_rejections(spark: SparkSession, settings: Settings, rejected: list[tuple]) -> None:
    """Store each rejection once, although a rejected file is checked again on every run."""
    rows = spark.createDataFrame(rejected, REJECTED_SCHEMA)
    table = delta_io.ensure_table(spark, settings.table("ops", "rejected_files"), rows.schema)
    (
        table.alias("t")
        .merge(rows.alias("s"), "t.source_file = s.source_file AND t.reason = s.reason")
        .whenNotMatchedInsertAll()
        .execute()
    )
