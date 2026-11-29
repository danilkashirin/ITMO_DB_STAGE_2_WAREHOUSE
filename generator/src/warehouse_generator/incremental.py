"""Generate warehouse operations with optional deterministic data-quality errors."""

from __future__ import annotations

import logging
import math
import os
import random
import argparse
from calendar import monthrange
from datetime import datetime, timezone
from decimal import Decimal

import psycopg

from warehouse_generator.pricing import transaction_price
from warehouse_generator.catalog import PRODUCT_BRANDS, RECLASSIFICATION_CATEGORIES
from warehouse_generator.database import connect_kwargs_from_env

LOG = logging.getLogger("warehouse_incremental_generator")
TICK_SECONDS = 10
MEAN_EVENT_INTERVAL_SECONDS = 300
DEFAULT_ERROR_RATE = 0.005
BACKFILL_LOCK_ID = 74_281_022_601
WEEKDAY_WEIGHTS = (1.30, 1.12, 1.08, 1.08, 1.22, 0.72, 0.48)
MONTH_WEIGHTS = (0.78, 0.82, 0.90, 0.96, 1.00, 0.96, 0.92, 1.00, 1.08, 1.20, 1.38, 1.50)
HOUR_WEIGHTS = (0.04, 0.03, 0.03, 0.03, 0.04, 0.08, 0.25, 0.60, 1.15, 1.50, 1.60, 1.40,
                1.00, 0.65, 1.00, 1.30, 1.30, 1.00, 0.55, 0.25, 0.12, 0.08, 0.06, 0.05)


def data_error_for_event(seed: int, event_key: str, error_rate: float,
                         movement_type: str, unit: str) -> str | None:
    """Choose at most one error without consuming the operation's random stream."""
    error_rng = random.Random(f"data-error:v1:{seed}:{event_key}")
    if error_rng.random() >= error_rate:
        return None
    errors = ["missing_price" if movement_type in ("RECEIPT", "SHIPMENT")
              else "unexpected_price"]
    if unit == "pcs":
        errors.append("fractional_pieces")
    if movement_type != "TRANSFER":
        errors.append("movement_type_mismatch")
    return error_rng.choice(errors)


def event_probability(at: datetime, rng: random.Random) -> float:
    """Seasonal non-homogeneous Poisson intensity, with deterministic noise."""
    day_of_year = at.timetuple().tm_yday
    annual = 1.0 + 0.28 * math.cos(2 * math.pi * (day_of_year - 335) / 365.2425)
    month_end = 1.22 if at.day >= monthrange(at.year, at.month)[1] - 1 else 1.0
    profile = (
        HOUR_WEIGHTS[at.hour] / (sum(HOUR_WEIGHTS) / 24)
        * WEEKDAY_WEIGHTS[at.weekday()] / (sum(WEEKDAY_WEIGHTS) / 7)
        * MONTH_WEIGHTS[at.month - 1] / (sum(MONTH_WEIGHTS) / 12)
        * annual * month_end
    )
    deterministic_noise = 0.65 + 0.70 * rng.random()
    intensity = profile * deterministic_noise / MEAN_EVENT_INTERVAL_SECONDS
    return 1.0 - math.exp(-intensity * TICK_SECONDS)


def one_operation(conn: psycopg.Connection, rng: random.Random, occurred_at: datetime,
                  event_key: str, document_number: str, seed: int,
                  error_rate: float = DEFAULT_ERROR_RATE) -> str | None:
    """Write an operation atomically; inject errors only into selected recorded fields."""
    # Vary SQL selections per slot without relying on PostgreSQL random() or
    # Python's process-dependent hash(). Keep event keys stable for retries.
    selection_key = f"{seed}:{event_key}"
    kind = rng.choices(("RECEIPT", "SHIPMENT", "TRANSFER", "ADJUSTMENT_IN", "ADJUSTMENT_OUT"),
                       weights=(30, 40, 15, 7, 8))[0]
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (event_key,))
            if kind in ("SHIPMENT", "TRANSFER", "ADJUSTMENT_OUT"):
                cur.execute("""
                    SELECT b.product_id, p.unit_of_measure, b.location_id, b.quantity
                    FROM warehouse.stock_balance b
                    JOIN warehouse.product p USING (product_id)
                    JOIN warehouse.storage_location l USING (location_id)
                    WHERE b.quantity >= CASE WHEN p.unit_of_measure='pcs' THEN 2 ELSE 0.002 END
                      AND l.location_type='STORAGE' AND l.is_active AND p.is_active
                    ORDER BY md5(b.product_id::text || ':' || b.location_id::text || ':' || %s::text),
                             b.product_id, b.location_id
                    LIMIT 1 FOR UPDATE OF b
                """, (selection_key,))
                source = cur.fetchone()
                if source is None:
                    kind = "RECEIPT"

            if kind in ("RECEIPT", "ADJUSTMENT_IN"):
                cur.execute("""
                    SELECT p.product_id, p.unit_of_measure, l.location_id
                    FROM warehouse.product p
                    CROSS JOIN LATERAL (
                        SELECT location_id FROM warehouse.storage_location
                        WHERE location_type='STORAGE' AND is_active
                        ORDER BY md5(location_id::text || ':' || %s::text), location_id LIMIT 1
                    ) l
                    WHERE p.is_active
                    ORDER BY md5(p.product_id::text || ':' || l.location_id::text || ':' || %s::text),
                             p.product_id LIMIT 1
                """, (selection_key, selection_key))
                product_id, unit, to_location = cur.fetchone()
                quantity = (Decimal(rng.randint(1, 30)) if unit == "pcs"
                            else Decimal(rng.randint(1000, 30000)) / Decimal(1000))
                from_location = None
                supplier_id = None
                if kind == "RECEIPT":
                    cur.execute("""SELECT supplier_id FROM warehouse.supplier WHERE is_active
                        ORDER BY md5(supplier_id::text || ':' || %s::text), supplier_id LIMIT 1""",
                                (selection_key,))
                    row = cur.fetchone()
                    supplier_id = row[0] if row else None
                movement_type = kind
            else:
                product_id, unit, from_location, available = source
                available = Decimal(available)
                maximum = min(Decimal(20) if unit == "pcs" else Decimal("20.000"),
                              available - (Decimal(1) if unit == "pcs" else Decimal("0.001")))
                if unit == "pcs":
                    quantity = Decimal(rng.randint(1, int(maximum)))
                else:
                    quantity = min(Decimal(rng.randint(1000, 20000)) / 1000, maximum).quantize(Decimal("0.001"))
                to_location = None
                supplier_id = None
                movement_type = kind
                if kind == "TRANSFER":
                    cur.execute("""
                        SELECT location_id FROM warehouse.storage_location
                        WHERE location_type='STORAGE' AND is_active AND location_id <> %s
                        ORDER BY md5(location_id::text || ':' || %s::text), location_id LIMIT 1
                    """, (from_location, selection_key))
                    to_location = cur.fetchone()[0]

            cur.execute("""
                INSERT INTO warehouse.stock_document
                    (document_number, document_type, status, occurred_at, supplier_id, reason,
                     source_event_key, created_at, modified_at)
                VALUES (%s, %s, 'POSTED', %s, %s, %s, %s, now(), now())
                ON CONFLICT (source_event_key) DO NOTHING
                RETURNING document_id
            """, (document_number, "ADJUSTMENT" if kind.startswith("ADJUSTMENT") else kind,
                  occurred_at, supplier_id,
                  "Synthetic cycle-count adjustment" if kind.startswith("ADJUSTMENT") else None,
                  event_key))
            inserted = cur.fetchone()
            if inserted is None:
                return None
            document_id = inserted[0]

            # A small deterministic share of events also changes the OLTP dimensions,
            # so the source emits both new rows and updates for downstream ETL.
            master_roll = rng.random()
            if master_roll < 0.001:
                cur.execute("""
                    SELECT p.name, p.category_id, p.unit_of_measure
                    FROM warehouse.product p
                    ORDER BY md5(p.product_id::text || ':' || %s::text), p.product_id LIMIT 1
                """, (selection_key,))
                template_name, category_id, unit = cur.fetchone()
                sku = f"SKU-INC-{event_key.rsplit(':', 1)[-1]}"
                base_name = next((template_name[len(brand) + 1:] for brand in PRODUCT_BRANDS
                                  if template_name.startswith(brand + " ")), template_name)
                cur.execute("""
                    INSERT INTO warehouse.product
                        (sku, name, category_id, unit_of_measure, is_active, created_at, modified_at)
                    VALUES (%s, %s, %s, %s, true, now(), now())
                """, (sku, f"North Farm {base_name}", category_id,
                      unit))
                LOG.info("Created incremental food product %s", sku)
            elif master_roll < 0.0055:
                # Reclassify an existing SKU without changing the item or brand.
                eligible_names = []
                current_categories = []
                target_categories = []
                for base_name, (first, second) in RECLASSIFICATION_CATEGORIES.items():
                    for brand in PRODUCT_BRANDS:
                        eligible_names.extend((f"{brand} {base_name}", f"{brand} {base_name}"))
                        current_categories.extend((first, second))
                        target_categories.extend((second, first))
                cur.execute("""
                    SELECT p.product_id, changes.target_category
                    FROM warehouse.product p
                    JOIN warehouse.product_category c USING (category_id)
                    JOIN unnest(%s::text[], %s::text[], %s::text[])
                         AS changes(product_name, current_category, target_category)
                      ON p.name=changes.product_name AND c.name=changes.current_category
                    ORDER BY md5(p.product_id::text || ':' || %s::text), p.product_id LIMIT 1
                """, (eligible_names, current_categories, target_categories, selection_key))
                change = cur.fetchone()
                if change is not None:
                    product_to_change, new_category = change
                    cur.execute("""
                        UPDATE warehouse.product SET category_id=(
                            SELECT category_id FROM warehouse.product_category WHERE name=%s
                        ) WHERE product_id=%s
                    """, (new_category, product_to_change))
                    LOG.info("Reclassified product_id=%s to %s", product_to_change, new_category)
            elif master_roll < 0.01:
                # Keep at least one approved supplier available for future receipts.
                cur.execute("""
                    SELECT supplier_id, is_active FROM warehouse.supplier s
                    WHERE NOT is_active OR EXISTS (
                        SELECT 1 FROM warehouse.supplier other
                        WHERE other.is_active AND other.supplier_id<>s.supplier_id
                    )
                    ORDER BY md5(supplier_id::text || ':' || %s::text), supplier_id LIMIT 1
                """, (selection_key,))
                change = cur.fetchone()
                if change is not None:
                    supplier_to_change, was_active = change
                    cur.execute("UPDATE warehouse.supplier SET is_active=%s WHERE supplier_id=%s",
                                (not was_active, supplier_to_change))
                    LOG.info("Changed supplier availability: supplier_id=%s active=%s",
                             supplier_to_change, not was_active)
            # Use stable business keys for the same price model as initial load.
            cur.execute("SELECT sku, name, unit_of_measure FROM warehouse.product WHERE product_id=%s",
                        (product_id,))
            price_sku, price_name, price_unit = cur.fetchone()
            supplier_code = None
            if supplier_id is not None:
                cur.execute("SELECT code FROM warehouse.supplier WHERE supplier_id=%s", (supplier_id,))
                supplier_code = cur.fetchone()[0]
            price = transaction_price(seed, price_sku, occurred_at, movement_type,
                                      event_key, 1, supplier_code,
                                      product_name=price_name, unit_of_measure=price_unit)
            # Keep physical quantities/routes and balance deltas intact. Errors
            # pass OLTP constraints but violate rules checked downstream by ETL.
            error_kind = data_error_for_event(seed, event_key, error_rate, movement_type, price_unit)
            line_quantity = quantity
            recorded_movement_type = movement_type
            if error_kind == "missing_price":
                price = None
            elif error_kind == "unexpected_price":
                price = Decimal("1.00")
            elif error_kind == "fractional_pieces":
                line_quantity += Decimal("0.500")
            elif error_kind == "movement_type_mismatch":
                recorded_movement_type = {
                    "RECEIPT": "ADJUSTMENT_IN", "ADJUSTMENT_IN": "RECEIPT",
                    "SHIPMENT": "ADJUSTMENT_OUT", "ADJUSTMENT_OUT": "SHIPMENT",
                }[movement_type]
            cur.execute("""
                INSERT INTO warehouse.stock_document_line
                    (document_id, line_number, product_id, quantity, unit_price, created_at, modified_at)
                VALUES (%s, 1, %s, %s, %s, now(), now())
            """, (document_id, product_id, line_quantity, price))
            cur.execute("""
                INSERT INTO warehouse.stock_movement
                    (document_id, line_number, movement_type, from_location_id, to_location_id,
                     quantity, occurred_at, created_at)
                VALUES (%s, 1, %s, %s, %s, %s, %s, now())
            """, (document_id, recorded_movement_type, from_location, to_location, quantity, occurred_at))

            if from_location is not None:
                cur.execute("""
                    UPDATE warehouse.stock_balance SET quantity=quantity-%s, modified_at=now()
                    WHERE product_id=%s AND location_id=%s
                """, (quantity, product_id, from_location))
            if to_location is not None:
                cur.execute("""
                    INSERT INTO warehouse.stock_balance(product_id, location_id, quantity, modified_at)
                    VALUES (%s, %s, %s, now())
                    ON CONFLICT (product_id, location_id)
                    DO UPDATE SET quantity=warehouse.stock_balance.quantity+EXCLUDED.quantity,
                                  modified_at=now()
                """, (product_id, to_location, quantity))
    if error_kind is not None:
        LOG.warning("Injected data-quality error: source_event_key=%s document_id=%s error=%s",
                    event_key, document_id, error_kind)
    return kind


def parse_timestamp(value: str, *, end_of_day: bool = False) -> datetime:
    if len(value) == 10:
        try:
            day = datetime.fromisoformat(value).date()
            return datetime.combine(day, datetime.max.time() if end_of_day else datetime.min.time(),
                                    tzinfo=timezone.utc)
        except ValueError:
            pass
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise argparse.ArgumentTypeError("use ISO-8601, e.g. 2026-11-08T00:00:00Z") from exc
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone, preferably Z (UTC)")
    return parsed.astimezone(timezone.utc)


def backfill(start: datetime, end: datetime, seed: int,
             error_rate: float = DEFAULT_ERROR_RATE) -> None:
    if end < start:
        raise ValueError("--end must be on or after --start")
    if not math.isfinite(error_rate) or not 0 <= error_rate <= 1:
        raise ValueError("--error-rate must be a finite number between 0 and 1")
    first_slot = math.ceil(start.timestamp() / TICK_SECONDS)
    last_slot = math.floor(end.timestamp() / TICK_SECONDS)
    if last_slot - first_slot > 31_536_000 // TICK_SECONDS:
        raise ValueError("a single backfill range cannot exceed one year")
    scanned = inserted = duplicate_or_empty = before_watermark = 0
    with psycopg.connect(**connect_kwargs_from_env(), application_name="warehouse-incremental-backfill") as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_lock(%s)", (BACKFILL_LOCK_ID,))
        with conn.cursor() as cur:
            cur.execute("SELECT max(occurred_at) FROM warehouse.stock_movement")
            watermark = cur.fetchone()[0]
        for slot in range(first_slot, last_slot + 1):
            occurred_at = datetime.fromtimestamp(slot * TICK_SECONDS, tz=timezone.utc)
            rng = random.Random(f"{seed}:{slot}")
            scanned += 1
            if rng.random() >= event_probability(occurred_at, rng):
                continue
            key = f"inc:v1:{slot}"
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM warehouse.stock_document WHERE source_event_key=%s", (key,))
                if cur.fetchone() is not None:
                    duplicate_or_empty += 1
                    continue
            if watermark is not None and occurred_at < watermark:
                before_watermark += 1
                continue
            result = one_operation(conn, rng, occurred_at, key, f"INC-{slot}", seed, error_rate)
            if result is None:
                duplicate_or_empty += 1
            else:
                inserted += 1
                watermark = occurred_at
    LOG.info("Backfill complete: slots=%s inserted=%s already_present=%s before_watermark=%s "
             "seed=%s error_rate=%s",
             scanned, inserted, duplicate_or_empty, before_watermark, seed, error_rate)


def parse_error_rate(value: str) -> float:
    try:
        rate = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("use a number between 0 and 1") from exc
    if not math.isfinite(rate) or not 0 <= rate <= 1:
        raise argparse.ArgumentTypeError("use a finite number between 0 and 1")
    return rate


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    seed = int(os.getenv("INCREMENTAL_GENERATOR_SEED", os.getenv("GENERATOR_SEED", "42")))
    parser = argparse.ArgumentParser()
    parser.add_argument("--backfill", action="store_true", help="fill a historical time range once")
    parser.add_argument("--start", type=parse_timestamp, help="inclusive UTC date or timezone-aware ISO-8601 timestamp")
    parser.add_argument("--end", type=lambda v: parse_timestamp(v, end_of_day=True),
                        help="inclusive UTC date or timezone-aware ISO-8601 timestamp")
    parser.add_argument("--error-rate", type=parse_error_rate, default=DEFAULT_ERROR_RATE,
                        help="probability of a data-quality error per new operation (default: 0.005; 0 disables)")
    args = parser.parse_args()
    if not args.backfill:
        parser.error("continuous generation is disabled; use --backfill with --start and --end")
    if args.start is None or args.end is None:
        parser.error("--backfill requires both --start and --end")
    backfill(args.start, args.end, seed, args.error_rate)


if __name__ == "__main__":
    main()
