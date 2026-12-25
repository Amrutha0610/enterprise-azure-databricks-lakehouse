"""Behaviour of single layers on small hand-written inputs."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest

from lakehouse import bronze, delta_io, quality, silver
from lakehouse.audit import Audit
from lakehouse.contracts import CUSTOMERS, ORDERS, PRODUCTS, Column

pytestmark = pytest.mark.spark


def order(key: str, seq: int, status: str = "placed", **extra) -> dict:
    return {
        "op": "I", "change_seq": seq, "updated_at": "2025-01-06 10:00:00", "order_id": key,
        "customer_id": "C1", "order_ts": "2025-01-06 09:00:00", "status": status, **extra,
    }  # fmt: skip


def customer(seq: int, day: int, country: str, op: str = "U") -> dict:
    return {
        "op": op, "change_seq": seq, "updated_at": f"2025-01-{day:02d} 00:00:00",
        "customer_id": "C1", "full_name": "Ann", "email": "Ann@Example.com",
        "country": country, "segment": "consumer",
    }  # fmt: skip


def land(settings, entity: str, name: str, rows: list[dict]) -> Path:
    path = Path(settings.landing) / entity / "2025-01-06" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    return path


def load(spark, settings, contract, run_id="r1") -> dict[str, int]:
    bronze.ingest(spark, settings, contract, run_id)
    return silver.process(spark, settings, contract, Audit(run_id))


def rows_of(spark, settings, contract, *columns) -> list[tuple]:
    frame = delta_io.read(spark, settings.table("silver", contract.entity))
    return sorted(tuple(r) for r in frame.select(*columns).collect())


def test_bronze_loads_each_file_once(spark, settings):
    land(settings, "orders", "a.json", [order("O1", 1)])
    assert bronze.ingest(spark, settings, ORDERS, "r1") == {
        "files": 1, "files_rejected": 0, "rows": 1,
    }  # fmt: skip
    assert bronze.ingest(spark, settings, ORDERS, "r2")["files"] == 0
    land(settings, "orders", "b.json", [order("O2", 2)])
    assert bronze.ingest(spark, settings, ORDERS, "r3")["rows"] == 1


def test_bronze_accepts_new_columns_and_rejects_missing_ones(spark, settings):
    land(settings, "orders", "a.json", [order("O1", 1)])
    land(settings, "orders", "b.json", [order("O2", 2, coupon="NEW10")])
    broken = order("O3", 3)
    del broken["status"]
    land(settings, "orders", "c.json", [broken])
    result = bronze.ingest(spark, settings, ORDERS, "r1")
    assert (result["files"], result["files_rejected"]) == (2, 1)

    table = delta_io.read(spark, settings.table("bronze", "orders"))
    coupons = sorted((r["order_id"], r["coupon"]) for r in table.collect())
    assert coupons == [("O1", None), ("O2", "NEW10")]
    # The rejection is reported on every run but stored once.
    bronze.ingest(spark, settings, ORDERS, "r2")
    rejected = delta_io.read(spark, settings.table("ops", "rejected_files")).collect()
    assert [r["reason"] for r in rejected] == ["missing required columns: status"]


def test_bronze_without_a_landing_folder_is_not_an_error(spark, settings):
    assert bronze.ingest(spark, settings, PRODUCTS, "r1")["files"] == 0


def test_invalid_rows_are_quarantined_with_reasons(spark, settings):
    land(settings, "orders", "a.json", [
        order("O1", 1),
        order("O2", 2, status="lost"),
        order("O3", 3, order_ts="yesterday"),
        order("O4", 4, customer_id=" "),
        order("O5", 5, op="?"),
    ])  # fmt: skip
    assert load(spark, settings, ORDERS) == {"rows": 5, "quarantined": 4}
    assert rows_of(spark, settings, ORDERS, "order_id") == [("O1",)]
    table = delta_io.read(spark, settings.table("ops", "quarantine")).collect()
    reasons = {json.loads(r["payload"])["order_id"]: set(r["errors"]) for r in table}
    assert reasons["O2"] == {"known_status"}
    assert "invalid_order_ts" in reasons["O3"]
    assert reasons["O4"] == {"missing_customer_id"}
    assert reasons["O5"] == {"known_op"}


def test_quality_gate_blocks_silver_and_the_batch_can_be_retried(spark, settings):
    strict = dataclasses.replace(settings, gate_min_rows=2, max_quarantine_ratio=0.1)
    land(settings, "orders", "a.json", [order("O1", 1), order("O2", 2, status="lost")])
    for _ in range(2):
        with pytest.raises(quality.QualityGateError, match="1 of 2 rows"):
            load(spark, strict, ORDERS)
        assert rows_of(spark, settings, ORDERS, "order_id") == []
    # Two failed attempts must not duplicate the quarantined row, and nothing is lost.
    assert delta_io.read(spark, settings.table("ops", "quarantine")).count() == 1
    assert load(spark, settings, ORDERS)["rows"] == 2
    assert rows_of(spark, settings, ORDERS, "order_id") == [("O1",)]


def test_bad_batch_can_be_removed_and_replaced(spark, settings):
    """The recovery procedure in docs/runbook.md."""
    strict = dataclasses.replace(settings, gate_min_rows=2, max_quarantine_ratio=0.1)
    land(settings, "orders", "good.json", [order("O1", 1)])
    load(spark, strict, ORDERS)
    land(settings, "orders", "bad.json", [order("O2", 2), order("O3", 3, status="lost")])
    with pytest.raises(quality.QualityGateError):
        load(spark, strict, ORDERS, "r2")

    table = delta_io.DeltaTable.forPath(spark, settings.table("bronze", "orders"))
    table.delete("_source_file = 'orders/2025-01-06/bad.json'")
    land(settings, "orders", "bad.json", [order("O2", 2), order("O3", 3)])
    assert load(spark, strict, ORDERS, "r3") == {"rows": 2, "quarantined": 0}
    assert rows_of(spark, settings, ORDERS, "order_id") == [("O1",), ("O2",), ("O3",)]


def test_current_state_ignores_duplicates_and_late_events(spark, settings):
    land(settings, "orders", "a.json", [
        order("O1", 1), order("O1", 5, "delivered"), order("O1", 5, "delivered"),
    ])  # fmt: skip
    load(spark, settings, ORDERS)
    land(settings, "orders", "b.json", [order("O1", 3, "shipped")])
    load(spark, settings, ORDERS, "r2")
    assert rows_of(spark, settings, ORDERS, "order_id", "status", "change_seq") == [
        ("O1", "delivered", 5)
    ]


def test_late_event_does_not_revive_a_deleted_row(spark, settings):
    delete = {"op": "D", "change_seq": 9, "updated_at": "2025-01-07 10:00:00", "order_id": "O1"}
    land(settings, "orders", "a.json", [order("O1", 1), order("O2", 2)])
    load(spark, settings, ORDERS)
    land(settings, "orders", "b.json", [delete, order("O2", 4, "shipped")])
    load(spark, settings, ORDERS, "r2")
    land(settings, "orders", "c.json", [order("O1", 3, "shipped")])
    load(spark, settings, ORDERS, "r3")
    # The tombstone keeps the last known attributes so Gold can find the affected date.
    assert rows_of(spark, settings, ORDERS, "order_id", "status", "is_deleted") == [
        ("O1", "placed", True), ("O2", "shipped", False),
    ]  # fmt: skip


@pytest.mark.parametrize("arrival", [(0, 1, 2, 3), (3, 0, 2, 1)], ids=["in_order", "shuffled"])
def test_history_is_the_same_whatever_the_arrival_order(spark, settings, arrival):
    # The third change returns to the first country: collapsing equal versions would be wrong.
    changes = [customer(1, 1, "US", "I"), customer(2, 5, "GB"), customer(3, 9, "US"),
               customer(4, 12, "DE")]  # fmt: skip
    for position, index in enumerate(arrival):
        land(settings, "customers", f"{position}.json", [changes[index]])
        load(spark, settings, CUSTOMERS, f"r{position}")
    columns = ("change_seq", "country", "cast(valid_from as string)", "cast(valid_to as string)",
               "is_current")  # fmt: skip
    frame = delta_io.read(spark, settings.table("silver", "customers")).selectExpr(*columns)
    assert sorted(tuple(r) for r in frame.collect()) == [
        (1, "US", "1900-01-01 00:00:00", "2025-01-05 00:00:00", False),
        (2, "GB", "2025-01-05 00:00:00", "2025-01-09 00:00:00", False),
        (3, "US", "2025-01-09 00:00:00", "2025-01-12 00:00:00", False),
        (4, "DE", "2025-01-12 00:00:00", None, True),
    ]


def test_silver_holds_no_clear_text_personal_data(spark, settings):
    land(settings, "customers", "a.json", [customer(1, 1, "US", "I")])
    load(spark, settings, CUSTOMERS)
    columns = delta_io.read(spark, settings.table("silver", "customers")).columns
    assert "email_hash" in columns
    assert not {"email", "full_name", "_payload"} & set(columns)


def test_silver_gains_a_column_when_the_contract_does(spark, settings):
    land(settings, "orders", "a.json", [order("O1", 1)])
    load(spark, settings, ORDERS)
    extra = Column("sales_channel", "string", nullable=True, optional=True)
    evolved = dataclasses.replace(ORDERS, columns=(*ORDERS.columns, extra))
    land(settings, "orders", "b.json", [order("O2", 2, sales_channel="web")])
    load(spark, settings, evolved, "r2")
    assert rows_of(spark, settings, ORDERS, "order_id", "sales_channel") == [
        ("O1", None), ("O2", "web"),
    ]  # fmt: skip
