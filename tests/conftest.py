from __future__ import annotations

from pathlib import Path

import pytest

from lakehouse.config import Settings, load_settings


def make_settings(base: Path) -> Settings:
    return load_settings("local", landing=str(base / "landing"), root=str(base / "lake"))


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return make_settings(tmp_path)


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from lakehouse.spark import get_spark

    session = get_spark(make_settings(tmp_path_factory.mktemp("session")))
    yield session
    session.stop()
