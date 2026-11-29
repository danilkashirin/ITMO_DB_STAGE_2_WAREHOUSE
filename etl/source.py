"""Read-only source snapshots and indexed selection of affected operations."""

from contextlib import contextmanager
import os

import psycopg
from psycopg import sql
from psycopg.rows import dict_row


ETL_LOCK = 74_281_022_602
GENERATOR_LOCK = 74_281_022_601
TABLES = {
    "product_category": ("category_id",),
    "product": ("product_id",),
    "supplier": ("supplier_id",),
    "warehouse": ("warehouse_id",),
    "storage_location": ("location_id",),
    "stock_document": ("document_id",),
    "stock_document_line": ("document_id", "line_number"),
    "stock_movement": ("movement_id",),
    "stock_balance": ("product_id", "location_id"),
}
REFERENCES = set(list(TABLES)[:5])


def connect():
    return psycopg.connect(host=os.getenv("PGHOST", "127.0.0.1"),
        port=int(os.getenv("PGPORT", "5433")), dbname=os.getenv("PGDATABASE", "warehouse_oltp"),
        user=os.getenv("PGUSER", "warehouse_app"),
        password=os.getenv("PGPASSWORD") or os.environ["WAREHOUSE_APP_PASSWORD"],
        application_name="warehouse-staging", options="-c timezone=UTC", autocommit=True)


@contextmanager
def coordinator():
    with connect() as conn:
        if not conn.execute("SELECT pg_try_advisory_lock(%s)", (ETL_LOCK,)).fetchone()[0]:
            raise RuntimeError("Another staging operation is running for this source")
        yield conn, source_name(conn)


def source_name(conn):
    return conn.execute("SELECT current_database() || ':' || oid::text FROM pg_database "
                        "WHERE datname=current_database()").fetchone()[0]


def ensure_index(conn):
    conn.execute("CREATE INDEX IF NOT EXISTS stock_movement_created_at_idx "
                 "ON warehouse.stock_movement (created_at, movement_id)")


@contextmanager
def snapshot(control):
    # Share both generator locks: initial load and backfill must commit before
    # we capture the timestamp-based high-water mark.
    control.execute("SELECT pg_advisory_lock(%s)", (GENERATOR_LOCK,))
    try:
        control.execute("SELECT pg_advisory_lock(hashtext('warehouse_seed_generator_v1'))")
        try:
            with connect() as conn:
                conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
                conn.read_only = True
                with conn.transaction():
                    at, snapshot_id = conn.execute("SELECT transaction_timestamp(), pg_current_snapshot()::text").fetchone()
                    yield conn, at, snapshot_id
        finally:
            control.execute("SELECT pg_advisory_unlock(hashtext('warehouse_seed_generator_v1'))")
    finally:
        control.execute("SELECT pg_advisory_unlock(%s)", (GENERATOR_LOCK,))


def selection(table, lower, upper):
    keys = sql.SQL(", ").join(sql.Identifier("t", key) for key in TABLES[table])
    query = sql.SQL("SELECT t.* FROM warehouse.{} t").format(sql.Identifier(table))
    params = ()
    if lower is not None and table not in REFERENCES:
        if table == "stock_balance":
            query += sql.SQL(" WHERE t.modified_at >= %s AND t.modified_at <= %s")
            params = (lower, upper)
        else:
            # Changed parents reselect existing children even if the movement's
            # created_at did not change. UNION preserves one copy of each line.
            cte = sql.SQL("""
                WITH changed_documents AS (
                    SELECT document_id FROM warehouse.stock_document
                    WHERE modified_at >= %s AND modified_at <= %s
                ), selected_lines AS (
                    SELECT document_id, line_number FROM warehouse.stock_document_line
                    WHERE modified_at >= %s AND modified_at <= %s
                    UNION
                    SELECT l.document_id, l.line_number FROM warehouse.stock_document_line l
                    JOIN changed_documents d USING (document_id)
                    UNION
                    SELECT document_id, line_number FROM warehouse.stock_movement
                    WHERE created_at >= %s AND created_at <= %s
                )
            """)
            if table == "stock_document":
                query += sql.SQL(" WHERE t.document_id IN (SELECT document_id FROM changed_documents "
                                 "UNION SELECT document_id FROM selected_lines)")
            else:
                query += sql.SQL(" WHERE (t.document_id, t.line_number) IN "
                                 "(SELECT document_id, line_number FROM selected_lines)")
            query = cte + query
            params = (lower, upper) * 3
    return query + sql.SQL(" ORDER BY ") + keys, params


def chunks(conn, table, lower, upper, chunk_size):
    query, params = selection(table, lower, upper)
    with conn.cursor(name="extract_" + table, row_factory=dict_row) as cur:
        cur.execute(query, params)
        while rows := cur.fetchmany(chunk_size):
            yield rows
