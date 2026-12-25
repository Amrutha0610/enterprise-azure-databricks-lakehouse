"""End-to-end run over three generated days, checked against results computed without Spark."""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pytest

from lakehouse import delta_io, gold, pipeline, queries
from lakehouse.contracts import CONTRACTS
from lakehouse.datagen import generate
from tests.conftest import make_settings

pytestmark = pytest.mark.spark

SIZE = {"customers": 60, "products": 12, "orders_per_day": 40}
DAYS = 3


def read_landing(landing: Path) -> dict[str, dict[str, dict]]:
    """Latest valid event per key, using only the standard library."""
    state: dict[str, dict[str, dict]] = {}
    for entity, contract in CONTRACTS.items():
        latest: dict[str, dict] = {}
        for path in sorted((landing / entity).rglob("*.*")):
            if "breaking" in path.name:
                continue
            for row in _rows(path):
                key = row[contract.key]
                if key.startswith("X"):  # deliberately invalid
                    continue
                if key not in latest or int(row["change_seq"]) > int(latest[key]["change_seq"]):
                    latest[key] = row
        state[entity] = latest
    return state


def _rows(path: Path):
    with path.open(encoding="utf-8", newline="") as handle:
        if path.suffix == ".csv":
            yield from csv.DictReader(handle)
            return
        for line in handle:
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def expected_revenue(landing: Path) -> dict[str, Decimal]:
    """Net revenue per order date."""
    state = read_landing(landing)
    totals: dict[str, Decimal] = defaultdict(Decimal)
    for item in state["order_items"].values():
        order = state["orders"].get(item.get("order_id"))
        if item["op"] == "D" or order is None or order["status"] == "cancelled":
            continue
        gross = item["quantity"] * Decimal(item["unit_price"])
        discount = (gross * Decimal(item["discount_pct"])).quantize(Decimal("0.01"), ROUND_HALF_UP)
        totals[order["order_ts"][:10]] += gross - discount
    return dict(totals)


def snapshot(spark, settings) -> dict[str, list]:
    """Full contents of every Gold table, sorted for comparison."""
    result = {}
    for mart in gold.MARTS:
        frame = delta_io.read(spark, settings.table("gold", mart))
        result[mart] = sorted(tuple(r) for r in frame.select(*sorted(frame.columns)).collect())
    return result


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    """Run the pipeline once per day, as a scheduler would."""
    settings = make_settings(tmp_path_factory.mktemp("lake"))
    injected = {}
    for day in range(1, DAYS + 1):
        new = generate(settings.landing, days=day, first_day=day, breaking_file=True, **SIZE)
        for entity, stats in new.items():
            injected[entity] = injected.get(entity, 0) + stats["invalid"]
        pipeline.run(spark, settings, run_id=f"day{day}")
    return settings, injected


def test_gold_matches_revenue_computed_from_raw_files(spark, lake):
    settings, _ = lake
    frame = delta_io.read(spark, settings.table("gold", "daily_sales"))
    actual = frame.groupBy("order_date").agg({"net_revenue": "sum"}).collect()
    assert {str(r[0]): r[1] for r in actual} == expected_revenue(Path(settings.landing))


def test_every_injected_defect_is_quarantined(spark, lake):
    settings, injected = lake
    counts = delta_io.read(spark, settings.table("ops", "quarantine")).groupBy("entity").count()
    assert {r["entity"]: r["count"] for r in counts.collect()} == injected


def test_breaking_file_was_rejected_without_stopping_the_run(spark, lake):
    settings, _ = lake
    rejected = delta_io.read(spark, settings.table("ops", "rejected_files")).collect()
    assert len(rejected) == 1
    assert rejected[0]["source_file"].endswith("products_breaking.csv")
    runs = delta_io.read(spark, settings.table("ops", "pipeline_runs"))
    assert runs.where("status <> 'succeeded'").count() == 0


def test_later_days_were_incremental(spark, lake):
    settings, _ = lake
    runs = delta_io.read(spark, settings.table("ops", "pipeline_runs"))
    metrics = {r["run_id"]: r["metrics"] for r in runs.where("stage = 'gold'").collect()}
    assert "full_refresh" in metrics["day1"]
    assert "full_refresh" not in metrics["day2"]
    assert "full_refresh" not in metrics["day3"]


def test_undeclared_column_stays_in_bronze(spark, lake):
    settings, _ = lake
    assert "sales_channel" in delta_io.read(spark, settings.table("bronze", "orders")).columns
    assert "sales_channel" not in delta_io.read(spark, settings.table("silver", "orders")).columns


@pytest.mark.parametrize("name", ["analytics.sql", "operations.sql"])
def test_example_queries_return_rows(spark, lake, name):
    settings, _ = lake
    results = queries.run_file(spark, settings, Path(__file__).parents[2] / "sql" / name)
    assert len(results) == 4
    assert all(not frame.isEmpty() for frame in results)


def test_rerun_with_no_new_files_changes_nothing(spark, lake):
    settings, _ = lake
    paths = [settings.table(la, t) for la in ("bronze", "silver") for t in CONTRACTS]
    paths += [settings.table("gold", mart) for mart in gold.MARTS]
    before = {path: delta_io.current_version(spark, path) for path in paths}
    pipeline.run(spark, settings, run_id="rerun")
    assert {path: delta_io.current_version(spark, path) for path in paths} == before


def test_replay_after_lost_watermarks_gives_the_same_result(spark, lake):
    """Simulates a crash between writing a table and saving its watermark."""
    settings, _ = lake
    before = snapshot(spark, settings)
    delta_io.DeltaTable.forPath(spark, settings.table("ops", "watermarks")).delete()
    pipeline.run(spark, settings, stages=("silver", "gold"), run_id="replay")
    assert snapshot(spark, settings) == before


def test_incremental_gold_equals_a_full_rebuild(spark, lake):
    settings, _ = lake
    # Leave Gold behind Silver by one day, catch up incrementally, then rebuild from scratch.
    generate(settings.landing, days=DAYS + 1, first_day=DAYS + 1, **SIZE)
    pipeline.run(spark, settings, run_id="day4")
    incremental = snapshot(spark, settings)
    pipeline.run(spark, settings, stages=("gold",), full_refresh=True, run_id="rebuild")
    assert snapshot(spark, settings) == incremental
    runs = delta_io.read(spark, settings.table("ops", "pipeline_runs"))
    day4 = runs.where("run_id = 'day4' AND stage = 'gold'").first()["metrics"]
    assert "full_refresh" not in day4


def test_maintenance_keeps_results_and_incremental_loading(spark, lake):
    settings, _ = lake
    before = snapshot(spark, settings)
    assert len(pipeline.maintain(spark, settings)) == len(pipeline.ZORDER)
    assert snapshot(spark, settings) == before
    pipeline.run(spark, settings, run_id="after_maintenance")
    assert snapshot(spark, settings) == before


def test_failed_reconciliation_is_reported_and_recorded(spark, lake):
    """Runs last: it damages Gold on purpose."""
    settings, _ = lake
    path = settings.table("gold", "daily_sales")
    delta_io.DeltaTable.forPath(spark, path).delete("order_date = DATE'2025-01-06'")
    silver_tables = {e: delta_io.read(spark, settings.table("silver", e)) for e in CONTRACTS}
    with pytest.raises(gold.ReconciliationError, match="daily_sales"):
        gold.reconcile(spark, settings, silver_tables)
