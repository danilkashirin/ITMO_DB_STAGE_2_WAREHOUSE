"""PostgreSQL connection, staging tables, bulk inserts, and reconciliation."""

import os
from typing import Iterable

import psycopg
from psycopg import sql

TABLES = (
    "product_category", "product", "supplier", "warehouse", "storage_location",
    "stock_document", "stock_document_line", "stock_movement", "stock_balance",
)


def connect_kwargs_from_env() -> dict[str, str | int]:
    kwargs: dict[str, str | int] = {
        "host": os.getenv("PGHOST", "127.0.0.1"),
        "port": int(os.getenv("PGPORT", "5433")),
        "dbname": os.getenv("PGDATABASE", "warehouse_oltp"),
        "user": os.getenv("PGUSER", "warehouse_app"),
    }
    password = os.getenv("PGPASSWORD") or os.getenv("WAREHOUSE_APP_PASSWORD")
    if password:
        kwargs["password"] = password
    return kwargs


def ensure_empty_database(cur: psycopg.Cursor) -> None:
    cur.execute("SELECT pg_advisory_xact_lock(hashtext('warehouse_seed_generator_v1'))")
    for table in TABLES:
        cur.execute(
            sql.SQL("SELECT EXISTS (SELECT 1 FROM warehouse.{} LIMIT 1)").format(sql.Identifier(table))
        )
        if cur.fetchone()[0]:
            raise RuntimeError(
                f"warehouse.{table} already contains rows; initial generation requires an empty schema. "
                "No rows were deleted or changed."
            )


def create_staging_tables(cur: psycopg.Cursor) -> None:
    statements = (
        """CREATE TEMP TABLE seed_document (
            event_key text PRIMARY KEY, document_number text NOT NULL, document_type text NOT NULL,
            occurred_at timestamptz NOT NULL, supplier_code text, reason text,
            created_at timestamptz NOT NULL, modified_at timestamptz NOT NULL
        ) ON COMMIT DROP""",
        """CREATE TEMP TABLE seed_line (
            event_key text NOT NULL, line_number integer NOT NULL, sku text NOT NULL,
            quantity numeric(14,3) NOT NULL, unit_price numeric(14,2), created_at timestamptz NOT NULL,
            modified_at timestamptz NOT NULL
        ) ON COMMIT DROP""",
        """CREATE TEMP TABLE seed_movement (
            event_key text NOT NULL, line_number integer NOT NULL, movement_type text NOT NULL,
            from_warehouse_code text, from_location_code text,
            to_warehouse_code text, to_location_code text,
            quantity numeric(14,3) NOT NULL, occurred_at timestamptz NOT NULL,
            created_at timestamptz NOT NULL
        ) ON COMMIT DROP""",
        """CREATE TEMP TABLE seed_balance (
            sku text NOT NULL, warehouse_code text NOT NULL, location_code text NOT NULL,
            quantity numeric(14,3) NOT NULL, modified_at timestamptz NOT NULL
        ) ON COMMIT DROP""",
    )
    for statement in statements:
        cur.execute(statement)


def copy_rows(cur: psycopg.Cursor, statement: str, rows: Iterable[tuple]) -> None:
    with cur.copy(statement) as copy:
        for row in rows:
            copy.write_row(row)


def insert_staged_rows(cur: psycopg.Cursor) -> None:
    cur.execute("""
        INSERT INTO warehouse.stock_document
            (document_number, document_type, status, occurred_at, supplier_id, reason,
             source_event_key, created_at, modified_at)
        SELECT d.document_number, d.document_type, 'POSTED', d.occurred_at, s.supplier_id,
               d.reason, d.event_key, d.created_at, d.modified_at
        FROM seed_document d
        LEFT JOIN warehouse.supplier s ON s.code = d.supplier_code
        ORDER BY d.event_key
    """)
    cur.execute("""
        INSERT INTO warehouse.stock_document_line
            (document_id, line_number, product_id, quantity, unit_price, created_at, modified_at)
        SELECT d.document_id, l.line_number, p.product_id, l.quantity, l.unit_price, l.created_at, l.modified_at
        FROM seed_line l
        JOIN warehouse.stock_document d ON d.source_event_key = l.event_key
        JOIN warehouse.product p ON p.sku = l.sku
        ORDER BY d.document_id, l.line_number
    """)
    cur.execute("""
        INSERT INTO warehouse.stock_movement
            (document_id, line_number, movement_type, from_location_id, to_location_id,
             quantity, occurred_at, created_at)
        SELECT d.document_id, m.line_number, m.movement_type, from_loc.location_id,
               to_loc.location_id, m.quantity, m.occurred_at, m.created_at
        FROM seed_movement m
        JOIN warehouse.stock_document d ON d.source_event_key = m.event_key
        LEFT JOIN warehouse.warehouse from_wh ON from_wh.code = m.from_warehouse_code
        LEFT JOIN warehouse.storage_location from_loc
          ON from_loc.warehouse_id = from_wh.warehouse_id AND from_loc.code = m.from_location_code
        LEFT JOIN warehouse.warehouse to_wh ON to_wh.code = m.to_warehouse_code
        LEFT JOIN warehouse.storage_location to_loc
          ON to_loc.warehouse_id = to_wh.warehouse_id AND to_loc.code = m.to_location_code
        ORDER BY d.document_id, m.line_number
    """)
    cur.execute("""
        INSERT INTO warehouse.stock_balance (product_id, location_id, quantity, modified_at)
        SELECT p.product_id, loc.location_id, b.quantity, b.modified_at
        FROM seed_balance b
        JOIN warehouse.product p ON p.sku = b.sku
        JOIN warehouse.warehouse w ON w.code = b.warehouse_code
        JOIN warehouse.storage_location loc ON loc.warehouse_id = w.warehouse_id AND loc.code = b.location_code
        ORDER BY p.product_id, loc.location_id
    """)


def reconcile_balances(cur: psycopg.Cursor) -> int:
    cur.execute("""
        WITH movement_totals AS (
            SELECT l.product_id, m.from_location_id AS location_id, -m.quantity AS delta
            FROM warehouse.stock_movement m
            JOIN warehouse.stock_document_line l USING (document_id, line_number)
            WHERE m.from_location_id IS NOT NULL
            UNION ALL
            SELECT l.product_id, m.to_location_id AS location_id, m.quantity AS delta
            FROM warehouse.stock_movement m
            JOIN warehouse.stock_document_line l USING (document_id, line_number)
            WHERE m.to_location_id IS NOT NULL
        ), aggregate_movements AS (
            SELECT product_id, location_id, SUM(delta) AS quantity
            FROM movement_totals GROUP BY product_id, location_id
        )
        SELECT COUNT(*)
        FROM aggregate_movements m
        FULL JOIN warehouse.stock_balance b USING (product_id, location_id)
        WHERE m.quantity IS DISTINCT FROM b.quantity
    """)
    return cur.fetchone()[0]
