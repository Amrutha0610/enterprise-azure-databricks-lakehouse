"""Run a SQL file against the lakehouse, with each table exposed as ``<layer>_<table>``."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from lakehouse import delta_io
from lakehouse.config import Settings
from lakehouse.contracts import CONTRACTS
from lakehouse.gold import MARTS

TABLES = {
    "bronze": tuple(CONTRACTS),
    "silver": tuple(CONTRACTS),
    "gold": MARTS,
    "ops": ("pipeline_runs", "rule_failures", "quarantine", "rejected_files", "watermarks"),
}


def register_views(spark: SparkSession, settings: Settings) -> None:
    for layer, names in TABLES.items():
        for name in names:
            path = settings.table(layer, name)
            if delta_io.table_exists(spark, path):
                delta_io.read(spark, path).createOrReplaceTempView(f"{layer}_{name}")


def split_statements(text: str) -> list[tuple[str, str]]:
    """Split a SQL file into (title, statement). The title is the comment above a statement.

    Statements end with a semicolon at the end of a line.
    """
    statements, title, body = [], "", []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("--") and not body:
            title = f"{title} {stripped[2:].strip()}".strip()
        elif stripped:
            body.append(line.rstrip().removesuffix(";"))
            if stripped.endswith(";"):
                statements.append((title, "\n".join(body)))
                title, body = "", []
    if body:
        statements.append((title, "\n".join(body)))
    return statements


def run_file(spark: SparkSession, settings: Settings, file: Path) -> list[DataFrame]:
    register_views(spark, settings)
    results = []
    for title, statement in split_statements(file.read_text(encoding="utf-8")):
        print(f"\n{title}" if title else "")
        frame = spark.sql(statement)
        frame.show(20, truncate=False)
        results.append(frame)
    return results
