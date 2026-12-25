"""Data contracts: what each source sends, how it is typed, and which rows are acceptable.

Adding a column or a rule here is all that is needed for Silver to pick it up.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = False
    # Optional columns may be absent from a file. A missing non-optional column rejects the file.
    optional: bool = False


@dataclass(frozen=True)
class Rule:
    """A SQL predicate over typed columns. Rows where it is not TRUE are quarantined."""

    name: str
    predicate: str


@dataclass(frozen=True)
class Contract:
    entity: str
    file_format: str
    key: str
    columns: tuple[Column, ...]
    rules: tuple[Rule, ...] = ()
    # Silver-only columns computed from typed columns, as (name, SQL expression).
    derived: tuple[tuple[str, str], ...] = ()
    # Columns that must not reach Silver in clear text.
    private: tuple[str, ...] = ()
    # True keeps full history (SCD Type 2); False keeps the latest state (SCD Type 1).
    history: bool = False

    @property
    def all_columns(self) -> tuple[Column, ...]:
        return CDC_COLUMNS + self.columns

    @property
    def required_names(self) -> frozenset[str]:
        return frozenset(c.name for c in self.all_columns if not c.optional)

    @property
    def always_present(self) -> frozenset[str]:
        """Columns that must hold a value even on delete events."""
        return frozenset({self.key, *(c.name for c in CDC_COLUMNS)})


# Every source row is a change event: operation, position in the source log, and commit time.
CDC_COLUMNS = (
    Column("op", "string"),
    Column("change_seq", "bigint"),
    Column("updated_at", "timestamp"),
)

CUSTOMERS = Contract(
    entity="customers",
    file_format="json",
    key="customer_id",
    columns=(
        Column("customer_id", "string"),
        Column("full_name", "string"),
        Column("email", "string", nullable=True),
        Column("country", "string"),
        Column("segment", "string"),
        Column("loyalty_tier", "string", nullable=True, optional=True),
    ),
    rules=(
        Rule("email_format", "email IS NULL OR email RLIKE '^[^@ ]+@[^@ ]+[.][^@ ]+$'"),
        Rule("country_code", "country RLIKE '^[A-Z]{2}$'"),
        Rule("known_segment", "segment IN ('consumer', 'small_business', 'enterprise')"),
    ),
    derived=(("email_hash", "sha2(lower(email), 256)"),),
    private=("email", "full_name"),
    history=True,
)

PRODUCTS = Contract(
    entity="products",
    file_format="csv",
    key="product_id",
    columns=(
        Column("product_id", "string"),
        Column("product_name", "string"),
        Column("category", "string"),
        Column("list_price", "decimal(12,2)"),
    ),
    rules=(Rule("positive_price", "list_price > 0"),),
)

ORDERS = Contract(
    entity="orders",
    file_format="json",
    key="order_id",
    columns=(
        Column("order_id", "string"),
        Column("customer_id", "string"),
        Column("order_ts", "timestamp"),
        Column("status", "string"),
    ),
    rules=(
        Rule("known_status", "status IN ('placed', 'shipped', 'delivered', 'cancelled')"),
        Rule("not_updated_before_order", "updated_at >= order_ts"),
    ),
    derived=(("order_date", "to_date(order_ts)"),),
)

ORDER_ITEMS = Contract(
    entity="order_items",
    file_format="json",
    key="order_item_id",
    columns=(
        Column("order_item_id", "string"),
        Column("order_id", "string"),
        Column("product_id", "string"),
        Column("quantity", "int"),
        Column("unit_price", "decimal(12,2)"),
        Column("discount_pct", "decimal(5,4)"),
    ),
    rules=(
        Rule("positive_quantity", "quantity > 0"),
        Rule("non_negative_price", "unit_price >= 0"),
        Rule("discount_range", "discount_pct BETWEEN 0 AND 1"),
    ),
)

CONTRACTS: dict[str, Contract] = {c.entity: c for c in (CUSTOMERS, PRODUCTS, ORDERS, ORDER_ITEMS)}
