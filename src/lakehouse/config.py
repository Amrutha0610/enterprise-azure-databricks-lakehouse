"""Settings: packaged YAML per environment, overridden by environment variables, then arguments."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from importlib import resources

import yaml

ENVIRONMENTS = ("local", "azure")


class ConfigError(ValueError):
    """Raised when settings are missing or inconsistent."""


@dataclass(frozen=True)
class Settings:
    env: str
    landing: str
    root: str
    max_quarantine_ratio: float
    gate_min_rows: int
    max_incremental_dates: int
    vacuum_retention_hours: int
    spark: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not 0 <= self.max_quarantine_ratio <= 1:
            raise ConfigError("max_quarantine_ratio must be between 0 and 1")
        if self.landing == self.root:
            raise ConfigError("landing and root must be different locations")

    def table(self, layer: str, name: str) -> str:
        """Storage path of a Delta table, for example ``<root>/silver/orders``."""
        return f"{self.root}/{layer}/{name}"


def load_settings(
    env: str | None = None, *, landing: str | None = None, root: str | None = None
) -> Settings:
    """Load settings for ``env``. Precedence: arguments, environment variables, YAML."""
    env = env or os.getenv("LAKEHOUSE_ENV", "local")
    if env not in ENVIRONMENTS:
        raise ConfigError(f"Unknown environment {env!r}; expected one of {ENVIRONMENTS}")
    text = resources.files("lakehouse").joinpath(f"conf/{env}.yml").read_text(encoding="utf-8")
    values = yaml.safe_load(text)

    values["landing"] = landing or os.getenv("LAKEHOUSE_LANDING") or values["landing"]
    values["root"] = root or os.getenv("LAKEHOUSE_ROOT") or values["root"]
    for key in ("landing", "root"):
        if not values[key]:
            raise ConfigError(f"{key!r} is not set: pass --{key} or LAKEHOUSE_{key.upper()}")
        values[key] = _normalise(values[key])

    spark = {k: str(v) for k, v in values.pop("spark", {}).items()}
    if memory := os.getenv("LAKEHOUSE_DRIVER_MEMORY"):
        spark["spark.driver.memory"] = memory
    return Settings(env=env, spark=spark, **values)


def _normalise(path: str) -> str:
    """Make local paths absolute; leave cloud URIs such as ``abfss://`` untouched."""
    return path.rstrip("/") if "://" in path else os.path.abspath(path)
