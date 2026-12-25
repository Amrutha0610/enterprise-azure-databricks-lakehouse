"""Fast tests that need no Spark session."""

from __future__ import annotations

import json
from datetime import date

import pytest

from lakehouse.config import ConfigError, load_settings
from lakehouse.contracts import CONTRACTS
from lakehouse.datagen import generate
from lakehouse.queries import split_statements


def test_arguments_override_environment_variables(monkeypatch, tmp_path):
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path / "from_env"))
    assert load_settings("local").root.endswith("from_env")
    assert load_settings("local", root=str(tmp_path / "arg")).root.endswith("arg")


def test_azure_requires_explicit_locations(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_ROOT", raising=False)
    monkeypatch.delenv("LAKEHOUSE_LANDING", raising=False)
    with pytest.raises(ConfigError, match="landing"):
        load_settings("azure")


def test_cloud_uris_are_not_treated_as_local_paths():
    uri = "abfss://lake@account.dfs.core.windows.net/retail"
    settings = load_settings("azure", landing=uri + "/landing/", root=uri + "/tables")
    assert settings.landing == uri + "/landing"
    assert settings.table("gold", "daily_sales") == uri + "/tables/gold/daily_sales"


def test_same_landing_and_root_is_rejected(tmp_path):
    with pytest.raises(ConfigError, match="different"):
        load_settings("local", landing=str(tmp_path), root=str(tmp_path))


def test_unknown_environment_is_rejected():
    with pytest.raises(ConfigError, match="Unknown environment"):
        load_settings("production")


def test_every_contract_key_is_a_required_column():
    for contract in CONTRACTS.values():
        assert contract.key in contract.required_names
        assert contract.key in contract.always_present


def _files(folder):
    return {p.relative_to(folder).as_posix(): p.read_text() for p in folder.rglob("*.*")}


def test_generator_is_deterministic(tmp_path):
    for name in ("a", "b"):
        generate(tmp_path / name, days=2, customers=20, products=5, orders_per_day=10)
    assert _files(tmp_path / "a") == _files(tmp_path / "b")


def test_generator_can_extend_an_existing_landing_zone(tmp_path):
    size = {"customers": 20, "products": 5, "orders_per_day": 10}
    generate(tmp_path / "once", days=3, **size)
    generate(tmp_path / "daily", days=2, **size)
    generate(tmp_path / "daily", days=3, first_day=3, **size)
    assert _files(tmp_path / "once") == _files(tmp_path / "daily")


def test_generator_injects_the_defects_it_reports(tmp_path):
    injected = generate(tmp_path, days=3, customers=50, products=10, orders_per_day=60)
    assert injected["orders"]["late"] > 0
    assert injected["orders"]["duplicates"] > 0
    lines = (tmp_path / "orders/2025-01-08/orders_20250108.json").read_text().splitlines()
    unreadable = 0
    for line in lines:
        try:
            json.loads(line)
        except json.JSONDecodeError:
            unreadable += 1
    assert unreadable == 1
    assert any('"sales_channel"' in line for line in lines)


def test_generator_uses_the_requested_start_date(tmp_path):
    generate(tmp_path, start=date(2025, 6, 1), days=1, customers=5, products=3, orders_per_day=2)
    assert (tmp_path / "orders/2025-06-01").is_dir()


def test_split_statements_pairs_titles_with_sql():
    text = "-- First\n-- query\nSELECT 1;\n\n-- Second\nSELECT 2\nFROM t;\n"
    assert split_statements(text) == [("First query", "SELECT 1"), ("Second", "SELECT 2\nFROM t")]
