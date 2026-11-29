from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from typing import Sequence

import psycopg

from warehouse_generator.catalog import SUPPLIERS, WAREHOUSES, build_catalog
from warehouse_generator.database import connect_kwargs_from_env, ensure_empty_database
from warehouse_generator.initial_load import run_initial_load
from warehouse_generator.models import GeneratorConfig


def parse_args(argv: Sequence[str] | None = None) -> GeneratorConfig:
    parser = argparse.ArgumentParser(
        prog="warehouse-seed",
        description="Fill an empty warehouse PostgreSQL database with deterministic initial data.",
    )
    parser.add_argument("--movements", type=int, default=1_000_000,
                        help="target stock_movement rows, including opening stock (default: 1000000)")
    parser.add_argument("--seed", type=int, default=42, help="random seed (default: 42)")
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2025, 1, 1),
                        help="first history date, YYYY-MM-DD (default: 2025-01-01)")
    parser.add_argument("--end-date", type=date.fromisoformat, default=date(2026, 11, 1),
                        help="last history date, inclusive, YYYY-MM-DD (default: 2026-11-01)")
    parser.add_argument("--products", type=int, default=500, help="number of products (default: 500)")
    parser.add_argument("--warehouses", type=int, choices=range(1, len(WAREHOUSES) + 1), default=10,
                        help="number of warehouses, 1..10 (default: 10)")
    parser.add_argument("--suppliers", type=int, default=40,
                        help=f"number of suppliers, 1..{len(SUPPLIERS)} (default: 40)")
    parser.add_argument("--batch-size", type=int, default=5_000,
                        help="movement rows buffered per COPY batch (default: 5000)")
    args = parser.parse_args(argv)

    if args.movements <= 0:
        parser.error("--movements must be positive")
    if args.end_date < args.start_date:
        parser.error("--end-date must be on or after --start-date")
    if (args.end_date - args.start_date).days >= 1095:
        parser.error("the date range cannot exceed 1095 days")
    if args.products < 1:
        parser.error("--products must be positive")
    if not 1 <= args.suppliers <= len(SUPPLIERS):
        parser.error(f"--suppliers must be between 1 and {len(SUPPLIERS)}")
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")

    config = GeneratorConfig(
        movements=args.movements, seed=args.seed, start_date=args.start_date,
        end_date=args.end_date, products=args.products, warehouses=args.warehouses,
        suppliers=args.suppliers, batch_size=args.batch_size,
    )
    catalog = build_catalog(config)
    if config.movements < catalog.opening_movements:
        parser.error(
            f"--movements must be at least {catalog.opening_movements} for "
            f"{config.products} products in {len(catalog.locations)} storage locations"
        )
    return config


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger = logging.getLogger("warehouse_generator")
    config = parse_args(argv)
    catalog = build_catalog(config)
    logger.info("Initial generation parameters: %s", config.log_summary())

    try:
        with psycopg.connect(**connect_kwargs_from_env(), application_name="warehouse-seed-generator") as conn:
            with conn.cursor() as cur:
                ensure_empty_database(cur)
                counts = run_initial_load(cur, config, catalog)
        logger.info("Initial generation committed successfully")
        for name, count in counts.items():
            logger.info("%s: %s", name, count)
        logger.info("Balance/history reconciliation: OK")
        return 0
    except (psycopg.Error, RuntimeError, ValueError) as exc:
        logger.error("Generation failed; the transaction was rolled back: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
