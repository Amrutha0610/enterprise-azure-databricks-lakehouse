"""Synthetic CDC extracts for a fictional retailer, with realistic defects injected on purpose.

The same seed always produces the same files. Each day contains new and changed rows plus:

* exact duplicates,
* late events: held back a day, so they arrive after newer changes to the same key,
* invalid rows, whose keys start with ``X`` so tests can recognise them,
* one malformed JSON line per day,
* from day 3, new columns (``loyalty_tier`` is in the contract, ``sales_channel`` is not),
* optionally on day 3, a products file missing a required column (a breaking change).
"""

from __future__ import annotations

import csv
import json
import random
from collections import Counter
from datetime import date, datetime, time, timedelta
from pathlib import Path

COUNTRIES = ("US", "GB", "DE", "IN", "CA", "AU")
SEGMENTS = ("consumer", "small_business", "enterprise")
CATEGORIES = ("Electronics", "Home", "Apparel", "Sports", "Books")
LATE_RATE = 0.04
DUPLICATE_RATE = 0.02
EVOLUTION_DAY = 3


class SourceSimulator:
    """Keeps the state of the source systems and emits change events day by day."""

    def __init__(self, seed: int, customers: int, products: int, orders_per_day: int) -> None:
        self.rng = random.Random(seed)
        self.n_customers = customers
        self.n_products = products
        self.orders_per_day = orders_per_day
        self.seq = 0
        self.customers: dict[str, dict] = {}
        self.products: dict[str, dict] = {}
        self.orders: dict[str, dict] = {}
        self.items: dict[str, dict] = {}
        self.events: dict[str, list[dict]] = {}

    def _emit(self, entity: str, op: str, at: datetime, row: dict) -> None:
        self.seq += 1
        event = {"op": op, "change_seq": self.seq, "updated_at": at.isoformat(sep=" "), **row}
        self.events[entity].append(event)

    def _moment(self, day: date, first_hour: int = 1, last_hour: int = 22) -> datetime:
        seconds = self.rng.randrange(first_hour * 3600, last_hour * 3600)
        return datetime.combine(day, time()) + timedelta(seconds=seconds)

    def run_day(self, day: date, number: int) -> dict[str, list[dict]]:
        """Return the change events committed on ``day`` (the ``number``-th day, from 1)."""
        self.events = {"customers": [], "products": [], "orders": [], "order_items": []}
        start = datetime.combine(day, time())
        if number == 1:
            self._create_master_data(start)
        else:
            self._change_master_data(day)
            self._progress_orders(day)
        self._create_orders(day, number)
        if number >= EVOLUTION_DAY:
            for event in self.events["customers"]:
                event["loyalty_tier"] = self.rng.choice(("bronze", "silver", "gold"))
            for event in self.events["orders"]:
                event["sales_channel"] = self.rng.choice(("web", "store", "app"))
        return self.events

    def _create_master_data(self, at: datetime) -> None:
        for i in range(1, self.n_customers + 1):
            key = f"C{i:05d}"
            self.customers[key] = {
                "customer_id": key,
                "full_name": f"Customer {i}",
                "email": f"customer{i}@example.com",
                "country": self.rng.choice(COUNTRIES),
                "segment": self.rng.choice(SEGMENTS),
            }
            self._emit("customers", "I", at, self.customers[key])
        for i in range(1, self.n_products + 1):
            key = f"P{i:04d}"
            category = self.rng.choice(CATEGORIES)
            self.products[key] = {
                "product_id": key,
                "product_name": f"{category} item {i}",
                "category": category,
                "list_price": f"{self.rng.randrange(500, 50000) / 100:.2f}",
            }
            self._emit("products", "I", at, self.products[key])

    def _change_master_data(self, day: date) -> None:
        changed = self.rng.sample(sorted(self.customers), max(2, len(self.customers) // 20))
        for key in changed[:-1]:
            row = self.customers[key]
            row["country"] = self.rng.choice(COUNTRIES)
            row["segment"] = self.rng.choice(SEGMENTS)
            self._emit("customers", "U", self._moment(day), row)
        # A deleted customer keeps its past orders; the source only sends the key.
        self._emit("customers", "D", self._moment(day), {"customer_id": changed[-1]})
        del self.customers[changed[-1]]

        for key in self.rng.sample(sorted(self.products), max(1, len(self.products) // 20)):
            self.products[key]["category"] = self.rng.choice(CATEGORIES)
            self._emit("products", "U", self._moment(day), self.products[key])

    def _progress_orders(self, day: date) -> None:
        next_status = {"placed": "shipped", "shipped": "delivered"}
        for row in self.orders.values():
            if row["status"] not in next_status or self.rng.random() > 0.6:
                continue
            cancelled = row["status"] == "placed" and self.rng.random() < 0.1
            row["status"] = "cancelled" if cancelled else next_status[row["status"]]
            self._emit("orders", "U", self._moment(day), row)
        for key in self.rng.sample(sorted(self.items), 2):
            self._emit("order_items", "D", self._moment(day), {"order_item_id": key})
            del self.items[key]

    def _create_orders(self, day: date, number: int) -> None:
        for i in range(1, self.orders_per_day + 1):
            at = self._moment(day)
            order_id = f"O{number:03d}{i:05d}"
            self.orders[order_id] = {
                "order_id": order_id,
                "customer_id": self.rng.choice(sorted(self.customers)),
                "order_ts": at.isoformat(sep=" "),
                "status": "placed",
            }
            self._emit("orders", "I", at, self.orders[order_id])
            for line in range(1, self.rng.randint(1, 4) + 1):
                product = self.products[self.rng.choice(sorted(self.products))]
                item_id = f"{order_id}-{line}"
                self.items[item_id] = {
                    "order_item_id": item_id,
                    "order_id": order_id,
                    "product_id": product["product_id"],
                    "quantity": self.rng.randint(1, 5),
                    "unit_price": product["list_price"],
                    "discount_pct": self.rng.choice(("0", "0", "0.05", "0.1", "0.15")),
                }
                self._emit("order_items", "I", at, self.items[item_id])


def _invalid_rows(day: date, number: int) -> dict[str, list[dict]]:
    """One row per rule we want to see fail. Each must end up in quarantine."""
    at = f"{day.isoformat()} 12:00:00"
    cdc = {"op": "I", "updated_at": at}
    seq = 10_000_000 + number * 100
    order = {"customer_id": "C00001", "order_ts": at, "status": "placed"}
    item = {
        "order_id": f"O{number:03d}00001",
        "product_id": "P0001",
        "quantity": 1,
        "unit_price": "10.00",
        "discount_pct": "0",
    }
    return {
        "customers": [
            {**cdc, "change_seq": seq + 1, "customer_id": f"X{number}1", "full_name": "Bad email",
             "email": "not-an-email", "country": "US", "segment": "consumer"},
        ],
        "products": [
            {**cdc, "change_seq": seq + 2, "product_id": f"X{number}1", "product_name": "Free",
             "category": "Books", "list_price": "0.00"},
        ],
        "orders": [
            {**cdc, **order, "change_seq": seq + 3, "order_id": f"X{number}1", "status": "lost"},
            {**cdc, **order, "change_seq": seq + 4, "order_id": f"X{number}2",
             "order_ts": "32/13/2025"},
            {**cdc, **order, "change_seq": seq + 5, "order_id": f"X{number}3",
             "customer_id": None},
        ],
        "order_items": [
            {**cdc, **item, "change_seq": seq + 6, "order_item_id": f"X{number}1", "quantity": -3},
            {**cdc, **item, "change_seq": seq + 7, "order_item_id": f"X{number}2",
             "discount_pct": "1.5"},
        ],
    }  # fmt: skip


def generate(
    landing: str | Path,
    *,
    start: date = date(2025, 1, 6),
    days: int = 3,
    first_day: int = 1,
    seed: int = 42,
    customers: int = 200,
    products: int = 40,
    orders_per_day: int = 150,
    breaking_file: bool = False,
) -> dict[str, Counter]:
    """Write ``<landing>/<entity>/<yyyy-mm-dd>/`` files and return what was injected per entity.

    Days before ``first_day`` are simulated but not written, so a landing zone can be extended
    one day at a time with the same seed.
    """
    landing = Path(landing)
    simulator = SourceSimulator(seed, customers, products, orders_per_day)
    held: dict[str, list[dict]] = {}
    injected: dict[str, Counter] = {}

    for number in range(1, days + 1):
        day = start + timedelta(days=number - 1)
        events = simulator.run_day(day, number)
        invalid = _invalid_rows(day, number)
        for entity, rows in events.items():
            late = held.pop(entity, [])
            # Master data on day 1 is a full extract, so nothing is held back from it.
            if number > 1 or entity in ("orders", "order_items"):
                held[entity] = [r for r in rows if simulator.rng.random() < LATE_RATE]
            held_seqs = {r["change_seq"] for r in held.get(entity, [])}
            on_time = [r for r in rows if r["change_seq"] not in held_seqs]
            sample_size = max(1, int(len(on_time) * DUPLICATE_RATE)) if on_time else 0
            duplicates = simulator.rng.sample(on_time, sample_size)
            batch = on_time + late + duplicates + invalid[entity]
            simulator.rng.shuffle(batch)
            if number < first_day:
                continue

            folder = landing / entity / day.isoformat()
            folder.mkdir(parents=True, exist_ok=True)
            is_json = entity != "products"
            stats = injected.setdefault(entity, Counter())
            stats.update(
                rows=len(batch) + is_json,
                late=len(late),
                duplicates=len(duplicates),
                invalid=len(invalid[entity]) + is_json,
            )
            if is_json:
                _write_json(folder / f"{entity}_{day:%Y%m%d}.json", batch)
            else:
                _write_csv(folder / f"{entity}_{day:%Y%m%d}.csv", batch)
        if breaking_file and number == EVOLUTION_DAY and number >= first_day:
            _write_breaking_file(landing / "products" / day.isoformat())
    return injected


def _write_json(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row) + "\n")
        handle.write('{"op": "I", "change_seq": 99, "truncated\n')


def _write_csv(path: Path, rows: list[dict]) -> None:
    names = ["op", "change_seq", "updated_at", "product_id", "product_name", "category"]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=[*names, "list_price"], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def _write_breaking_file(folder: Path) -> None:
    """A products extract where ``category`` was dropped upstream."""
    text = "op,change_seq,updated_at,product_id,product_name,list_price\n"
    text += "U,99999999,2025-01-08 09:00:00,P0001,Renamed without category,1.00\n"
    (folder / "products_breaking.csv").write_text(text, encoding="utf-8")
