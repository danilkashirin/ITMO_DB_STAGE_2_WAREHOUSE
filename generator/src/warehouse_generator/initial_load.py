"""Synthetic timeline, operation generation, and initial-load orchestration."""

import logging
import math
import random
from calendar import monthrange
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import psycopg

from warehouse_generator.catalog import CATEGORIES, insert_reference_data
from warehouse_generator.database import (
    copy_rows,
    create_staging_tables,
    insert_staged_rows,
    reconcile_balances,
)
from warehouse_generator.models import Catalog, GeneratorConfig, Location
from warehouse_generator.pricing import transaction_price

LOGGER = logging.getLogger("warehouse_generator")
MAX_SHIPMENT_MILLIUNITS = 15_000
MAX_TRANSFER_MILLIUNITS = 20_000
MAX_ADJUSTMENT_MILLIUNITS = 10_000

# Weekday activity, seasonality by month, and busy warehouse hours form a
# synthetic load profile; these weights are demonstration assumptions.
WEEKDAY_WEIGHTS = (1.30, 1.12, 1.08, 1.08, 1.22, 0.72, 0.48)  # Monday..Sunday
MONTH_WEIGHTS = (0.78, 0.82, 0.90, 0.96, 1.00, 0.96, 0.92, 1.00, 1.08, 1.20, 1.38, 1.50)
HOUR_WEIGHTS = (
    0.04, 0.03, 0.03, 0.03, 0.04, 0.08, 0.25, 0.60,
    1.15, 1.50, 1.60, 1.40, 1.00, 0.65, 1.00, 1.30,
    1.30, 1.00, 0.55, 0.25, 0.12, 0.08, 0.06, 0.05,
)


def _day_weight(day: date) -> float:
    weekday = WEEKDAY_WEIGHTS[day.weekday()]
    month = MONTH_WEIGHTS[day.month - 1]
    day_of_year = day.timetuple().tm_yday
    annual_peak = 1.0 + 0.28 * math.cos(2 * math.pi * (day_of_year - 335) / 365.2425)
    last_day = monthrange(day.year, day.month)[1]
    month_close = 1.22 if day.day >= last_day - 1 else 1.0
    return weekday * month * annual_peak * month_close


def _allocate_daily_movements(total: int, start: date, end: date) -> list[tuple[date, int]]:
    dates = [start + timedelta(days=index) for index in range((end - start).days + 1)]
    weights = [_day_weight(day) for day in dates]
    weight_sum = sum(weights)
    exact_quotas = [total * weight / weight_sum for weight in weights]
    quotas = [math.floor(value) for value in exact_quotas]
    remainder = total - sum(quotas)
    order = sorted(range(len(dates)), key=lambda i: (exact_quotas[i] - quotas[i], -i), reverse=True)
    for index in order[:remainder]:
        quotas[index] += 1
    return list(zip(dates, quotas))


def _daily_document_events(
    rng: random.Random, day: date, movement_quota: int
) -> list[tuple[datetime, int]]:
    line_counts: list[int] = []
    remaining = movement_quota
    while remaining:
        count = min(remaining, rng.randint(3, 12))
        line_counts.append(count)
        remaining -= count

    hours = rng.choices(range(24), weights=HOUR_WEIGHTS, k=len(line_counts))
    timestamps = [
        datetime.combine(day, time(hour, rng.randrange(60), rng.randrange(60)), tzinfo=timezone.utc)
        for hour in hours
    ]
    return sorted(zip(timestamps, line_counts), key=lambda event: event[0])


def _flush_buffers(
    cur: psycopg.Cursor,
    documents: list[tuple],
    lines: list[tuple],
    movements: list[tuple],
) -> None:
    for table, rows in (
        ("seed_document", documents),
        ("seed_line", lines),
        ("seed_movement", movements),
    ):
        if rows:
            copy_rows(cur, f"COPY {table} FROM STDIN", rows)
            rows.clear()


def _initial_stock(
    cur: psycopg.Cursor,
    config: GeneratorConfig,
    catalog: Catalog,
    rng: random.Random,
    units_by_sku: dict[str, str],
    names_by_sku: dict[str, str],
    balances: dict[tuple[str, str], int],
    available_products: dict[str, list[str]],
    available_skus: dict[str, set[str]],
    documents: list[tuple],
    lines: list[tuple],
    movements: list[tuple],
) -> tuple[int, int, int]:
    occurred_at = datetime.combine(config.start_date, time.min, tzinfo=timezone.utc)
    documents_count = 0
    movement_count = 0

    for location_index, location in enumerate(catalog.locations, start=1):
        event_key = f"init:{config.seed}:opening:{location.warehouse_code}:{location.location_code}"
        document_number = f"GEN-{config.seed}-OPEN-{location_index:04d}"
        supplier_code = catalog.suppliers[(location_index - 1) % len(catalog.suppliers)]
        documents.append((event_key, document_number, "RECEIPT", occurred_at,
                          supplier_code, None, occurred_at, occurred_at))
        location_key = f"{location.warehouse_code}/{location.location_code}"
        available_products[location_key] = list(catalog.skus)
        available_skus[location_key] = set(catalog.skus)

        for line_number, sku in enumerate(catalog.skus, start=1):
            if units_by_sku[sku] == "pcs":
                quantity_milliunits = rng.randint(25, 150) * 1000
            else:
                quantity_milliunits = rng.randint(25_000, 150_000)
            quantity = Decimal(quantity_milliunits) / 1000
            balances[(sku, location_key)] = quantity_milliunits
            price = transaction_price(config.seed, sku, occurred_at, "RECEIPT",
                                      event_key, line_number, supplier_code,
                                      product_name=names_by_sku[sku],
                                      unit_of_measure=units_by_sku[sku])
            lines.append((event_key, line_number, sku, quantity, price, occurred_at, occurred_at))
            movements.append((event_key, line_number, "RECEIPT", None, None,
                              location.warehouse_code, location.location_code,
                              quantity, occurred_at, occurred_at))
            movement_count += 1
            if len(movements) >= config.batch_size:
                _flush_buffers(cur, documents, lines, movements)
        documents_count += 1

    _flush_buffers(cur, documents, lines, movements)
    return documents_count, movement_count, movement_count


def _select_source(
    rng: random.Random,
    locations: tuple[Location, ...],
    available_skus: dict[str, set[str]],
) -> Location | None:
    candidates = [
        location for location in locations
        if available_skus.get(f"{location.warehouse_code}/{location.location_code}")
    ]
    return rng.choice(candidates) if candidates else None


def _generate_document(
    cur: psycopg.Cursor,
    config: GeneratorConfig,
    catalog: Catalog,
    rng: random.Random,
    units_by_sku: dict[str, str],
    names_by_sku: dict[str, str],
    balances: dict[tuple[str, str], int],
    available_products: dict[str, list[str]],
    available_skus: dict[str, set[str]],
    document_number: int,
    line_count: int,
    occurred_at: datetime,
    documents: list[tuple],
    lines: list[tuple],
    movements: list[tuple],
) -> None:
    document_type = rng.choices(
        ("RECEIPT", "SHIPMENT", "TRANSFER", "ADJUSTMENT"), weights=(30, 45, 20, 5)
    )[0]
    adjustment_movement = None
    if document_type == "ADJUSTMENT":
        adjustment_movement = "ADJUSTMENT_IN" if rng.random() < 0.5 else "ADJUSTMENT_OUT"

    source = None
    needs_source = document_type in ("SHIPMENT", "TRANSFER") or adjustment_movement == "ADJUSTMENT_OUT"
    if needs_source:
        source = _select_source(rng, catalog.locations, available_skus)
        if source is None:
            document_type = "RECEIPT"
            adjustment_movement = None

    needs_destination = document_type == "RECEIPT" or adjustment_movement == "ADJUSTMENT_IN"
    if needs_destination:
        destination = rng.choice(catalog.locations)
        supplier_code = rng.choice(catalog.suppliers) if document_type == "RECEIPT" else None
    else:
        assert source is not None
        destination = (
            rng.choice([location for location in catalog.locations if location != source])
            if document_type == "TRANSFER" else None
        )
        supplier_code = None

    event_key = f"init:{config.seed}:doc:{document_number:09d}"
    number = f"GEN-{config.seed}-{document_number:09d}"
    reason = "Automated inventory adjustment" if document_type == "ADJUSTMENT" else None
    documents.append((event_key, number, document_type, occurred_at, supplier_code,
                      reason, occurred_at, occurred_at))

    for line_number in range(1, line_count + 1):
        is_outbound = document_type in ("SHIPMENT", "TRANSFER") or adjustment_movement == "ADJUSTMENT_OUT"
        if is_outbound:
            assert source is not None
            source_key = f"{source.warehouse_code}/{source.location_code}"
            sku = rng.choice(available_products[source_key])
            available = balances[(sku, source_key)]
            discrete = units_by_sku[sku] == "pcs"
            if document_type == "SHIPMENT":
                requested = rng.randint(1, MAX_SHIPMENT_MILLIUNITS // 1000) * 1000 if discrete \
                    else rng.randint(1_000, MAX_SHIPMENT_MILLIUNITS)
            elif document_type == "TRANSFER":
                requested = rng.randint(1, MAX_TRANSFER_MILLIUNITS // 1000) * 1000 if discrete \
                    else rng.randint(1_000, MAX_TRANSFER_MILLIUNITS)
            else:
                requested = rng.randint(1, MAX_ADJUSTMENT_MILLIUNITS // 1000) * 1000 if discrete \
                    else rng.randint(1_000, MAX_ADJUSTMENT_MILLIUNITS)
            reserve = 1000 if discrete else 1
            quantity_milliunits = min(available - reserve, requested)
            balances[(sku, source_key)] -= quantity_milliunits
            if balances[(sku, source_key)] <= reserve:
                available_products[source_key].remove(sku)
                available_skus[source_key].remove(sku)
            from_warehouse, from_location = source.warehouse_code, source.location_code

            if document_type == "TRANSFER":
                assert destination is not None
                to_warehouse, to_location = destination.warehouse_code, destination.location_code
                destination_key = f"{to_warehouse}/{to_location}"
                balances[(sku, destination_key)] = balances.get((sku, destination_key), 0) + quantity_milliunits
                if sku not in available_skus[destination_key]:
                    available_products[destination_key].append(sku)
                    available_skus[destination_key].add(sku)
                movement_type = "TRANSFER"
            else:
                to_warehouse = to_location = None
                movement_type = "SHIPMENT" if document_type == "SHIPMENT" else adjustment_movement
        else:
            assert destination is not None
            sku = rng.choice(catalog.skus)
            minimum, maximum = (
                (1_000, MAX_ADJUSTMENT_MILLIUNITS)
                if document_type == "ADJUSTMENT" else (5_000, 50_000)
            )
            if units_by_sku[sku] == "pcs":
                quantity_milliunits = rng.randint(minimum // 1000, maximum // 1000) * 1000
            else:
                quantity_milliunits = rng.randint(minimum, maximum)
            from_warehouse = from_location = None
            to_warehouse, to_location = destination.warehouse_code, destination.location_code
            destination_key = f"{to_warehouse}/{to_location}"
            balances[(sku, destination_key)] = balances.get((sku, destination_key), 0) + quantity_milliunits
            if sku not in available_skus[destination_key]:
                available_products[destination_key].append(sku)
                available_skus[destination_key].add(sku)
            movement_type = "RECEIPT" if document_type == "RECEIPT" else adjustment_movement

        quantity = Decimal(quantity_milliunits) / 1000
        price = transaction_price(config.seed, sku, occurred_at, movement_type,
                                  event_key, line_number, supplier_code,
                                  product_name=names_by_sku[sku],
                                  unit_of_measure=units_by_sku[sku])
        lines.append((event_key, line_number, sku, quantity, price, occurred_at, occurred_at))
        movements.append((event_key, line_number, movement_type, from_warehouse, from_location,
                          to_warehouse, to_location, quantity, occurred_at, occurred_at))
        if len(movements) >= config.batch_size:
            _flush_buffers(cur, documents, lines, movements)


def run_initial_load(
    cur: psycopg.Cursor, config: GeneratorConfig, catalog: Catalog
) -> dict[str, int]:
    rng = random.Random(config.seed)
    units_by_sku = dict(zip(catalog.skus, catalog.units_of_measure, strict=True))
    names_by_sku = dict(zip(catalog.skus, catalog.product_names, strict=True))
    balances: dict[tuple[str, str], int] = {}
    available_products: dict[str, list[str]] = {}
    available_skus: dict[str, set[str]] = {}
    documents: list[tuple] = []
    lines: list[tuple] = []
    movements: list[tuple] = []

    insert_reference_data(cur, config, catalog)
    create_staging_tables(cur)
    documents_count, movement_count, line_count = _initial_stock(
        cur, config, catalog, rng, units_by_sku, names_by_sku, balances, available_products, available_skus,
        documents, lines, movements,
    )
    remaining = config.movements - movement_count
    daily_quotas = _allocate_daily_movements(remaining, config.start_date, config.end_date)
    document_number = documents_count

    for day, movement_quota in daily_quotas:
        for occurred_at, line_target in _daily_document_events(rng, day, movement_quota):
            document_number += 1
            _generate_document(
                cur, config, catalog, rng, units_by_sku, names_by_sku, balances, available_products,
                available_skus,
                document_number, line_target, occurred_at,
                documents, lines, movements,
            )
            movement_count += line_target
            line_count += line_target
        if day.day == 1:
            LOGGER.info("Generated through %s: %s/%s movements", day, movement_count, config.movements)

    _flush_buffers(cur, documents, lines, movements)
    balance_time = datetime.combine(config.end_date, time.max, tzinfo=timezone.utc)
    balance_rows = (
        (sku, *location_key.split("/", 1), Decimal(quantity) / 1000, balance_time)
        for (sku, location_key), quantity in balances.items()
    )
    copy_rows(cur, "COPY seed_balance FROM STDIN", balance_rows)

    insert_staged_rows(cur)
    LOGGER.info("Checking movement journal against current balances")
    mismatch_count = reconcile_balances(cur)
    if mismatch_count:
        raise RuntimeError(f"balance/history reconciliation found {mismatch_count} mismatched rows")

    if movement_count != config.movements:
        raise RuntimeError(f"generated {movement_count} movements, expected {config.movements}")

    return {
        "categories": len(CATEGORIES),
        "products": len(catalog.skus),
        "suppliers": len(catalog.suppliers),
        "warehouses": config.warehouses,
        "locations": config.warehouses * (len(catalog.locations) // config.warehouses + 2),
        "documents": document_number,
        "lines": line_count,
        "movements": movement_count,
        "balances": len(balances),
    }
