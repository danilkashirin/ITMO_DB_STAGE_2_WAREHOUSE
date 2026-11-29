from __future__ import annotations

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class GeneratorConfig:
    movements: int
    seed: int
    start_date: date
    end_date: date
    products: int
    warehouses: int
    suppliers: int
    batch_size: int

    def log_summary(self) -> str:
        return (
            f"movements={self.movements}, seed={self.seed}, start={self.start_date}, "
            f"end={self.end_date}, products={self.products}, "
            f"warehouses={self.warehouses}, suppliers={self.suppliers}, batch_size={self.batch_size}"
        )


@dataclass(frozen=True)
class Location:
    warehouse_code: str
    location_code: str
    location_name: str


@dataclass(frozen=True)
class Catalog:
    skus: tuple[str, ...]
    product_names: tuple[str, ...]
    units_of_measure: tuple[str, ...]
    locations: tuple[Location, ...]
    suppliers: tuple[str, ...]
    opening_movements: int
