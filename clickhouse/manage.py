#!/usr/bin/env python3
"""Create/check the ClickHouse schema and refresh marts after a loaded batch."""

import argparse
from datetime import date
import json
from pathlib import Path
import re
import subprocess
import sys


ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "compose.clickhouse.yaml")]
MARTS = ("rmv_turnover_daily", "rmv_stock_daily")
TABLES = {
    "dim_product": (10, "ReplacingMergeTree(batch_id)", "product_id, observed_from, product_key", ""),
    "dim_supplier": (8, "ReplacingMergeTree(batch_id)", "supplier_id, observed_from, supplier_key", ""),
    "dim_warehouse": (5, "ReplacingMergeTree(batch_id)", "warehouse_id", ""),
    "fact_movement": (11, "ReplacingMergeTree(batch_id, is_deleted)", "toDate(occurred_at), movement_id", "toYYYYMM(occurred_at)"),
    "mart_turnover_daily": (15, "MergeTree", "warehouse_id, product_id, day", "toYYYYMM(day)"),
    "mart_stock_daily": (5, "MergeTree", "warehouse_id, product_id, day", "toYYYYMM(day)"),
}


def query(sql):
    command = COMPOSE + [
        "exec", "-T", "clickhouse", "sh", "-c",
        'exec clickhouse-client --user "$CLICKHOUSE_USER" '
        '--password "$CLICKHOUSE_PASSWORD" "$@"',
        "clickhouse-client", "--multiquery", "--format", "JSONEachRow",
    ]
    result = subprocess.run(command, input=sql, cwd=ROOT, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "ClickHouse command failed")
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def verify_schema():
    rows = query("""
        SELECT t.name, t.engine_full, t.sorting_key, t.partition_key, c.columns
        FROM system.tables AS t
        LEFT JOIN
        (
            SELECT database, table, count() AS columns
            FROM system.columns WHERE database = 'warehouse_dwh'
            GROUP BY database, table
        ) AS c ON c.database = t.database AND c.table = t.name
        WHERE t.database = 'warehouse_dwh'
    """)
    actual = {row["name"]: row for row in rows}
    normalize = lambda value: re.sub(r"[\s()]", "", value)
    for name, (columns, engine, sorting, partition) in TABLES.items():
        row = actual.get(name)
        engine_definition = (re.match(r"^\w+(?:\([^)]*\))?", row["engine_full"]).group(0)
                             if row else "")
        if (row is None or int(row["columns"]) != columns
                or normalize(engine_definition) != normalize(engine)
                or normalize(row["sorting_key"]) != normalize(sorting)
                or normalize(row["partition_key"]) != normalize(partition)):
            raise RuntimeError(
                f"Структура {name} отличается от DDL. "
                "IF NOT EXISTS не обновляет существующие таблицы; "
                "требуется отдельное согласованное изменение схемы."
            )


def pause():
    # Stop the dependent view first; STOP also cancels a running refresh.
    for name in reversed(MARTS):
        query(f"SYSTEM STOP VIEW warehouse_dwh.{name}")


def initialize():
    sys.path.insert(0, str(ROOT / "etl"))
    from schema import initialize as create_schema
    create_schema(query)
    verify_schema()
    pause()
    print("Схема проверена: 6 аналитических таблиц, 54 поля. Пересчёт витрин остановлен.")


def refresh(batch_id, as_of):
    pause()
    context = query("SELECT batch_id, as_of FROM warehouse_etl.refresh_context FINAL")
    if context:
        previous = context[0]
        if batch_id < int(previous["batch_id"]):
            raise RuntimeError("Номер пакета не может уменьшаться.")
        if batch_id == int(previous["batch_id"]) and as_of != previous["as_of"]:
            raise RuntimeError("Повтор пакета должен сохранять дату среза.")
        if as_of < previous["as_of"]:
            raise RuntimeError("Горизонт дневной истории не может уменьшаться.")
    newest = query("""
        SELECT max(batch_id) AS batch_id FROM
        (
            SELECT batch_id FROM warehouse_dwh.v_product_versions
            UNION ALL SELECT batch_id FROM warehouse_dwh.v_supplier_versions
            UNION ALL SELECT batch_id FROM warehouse_dwh.v_warehouse_current
            UNION ALL SELECT batch_id FROM warehouse_dwh.v_movement_current
        )
    """)[0]
    if batch_id < int(newest["batch_id"]):
        raise RuntimeError("В хранилище есть данные более нового пакета.")
    query(f"INSERT INTO warehouse_etl.refresh_context VALUES ({batch_id}, '{as_of}')")
    try:
        for name in MARTS:
            query(f"SYSTEM START VIEW warehouse_dwh.{name}; "
                  f"SYSTEM REFRESH VIEW warehouse_dwh.{name}; "
                  f"SYSTEM WAIT VIEW warehouse_dwh.{name};")
        for name in ("mart_turnover_daily", "mart_stock_daily"):
            check = query(f"SELECT count() AS rows, min(batch_id) AS first_batch, "
                          f"max(batch_id) AS last_batch FROM warehouse_dwh.{name}")[0]
            if int(check["rows"]) and (
                    int(check["first_batch"]) != batch_id
                    or int(check["last_batch"]) != batch_id):
                raise RuntimeError(f"Витрина {name} не относится к пакету {batch_id}.")
    finally:
        pause()
    print(f"Обе витрины обновлены: пакет {batch_id}, срез по {as_of} включительно.")


def status():
    verify_schema()
    result = {
        "tables": query("SELECT name, engine, total_rows AS physical_rows FROM system.tables "
                        "WHERE database='warehouse_dwh' AND engine != 'View' "
                        "AND engine != 'MaterializedView' ORDER BY name"),
        "context": query("SELECT * FROM warehouse_etl.refresh_context FINAL"),
        "refreshes": query("SELECT view, status, last_success_time, exception "
                           "FROM system.view_refreshes WHERE database='warehouse_dwh' "
                           "ORDER BY view"),
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))


def positive_batch(value):
    number = int(value)
    if not 0 < number < 2 ** 64:
        raise argparse.ArgumentTypeError("batch-id должен быть положительным UInt64")
    return number


def business_date(value):
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("Дата должна иметь формат YYYY-MM-DD") from error
    if not date(1970, 1, 1) <= parsed <= date(2149, 6, 6):
        raise argparse.ArgumentTypeError("Дата вне диапазона ClickHouse Date")
    return parsed.isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("init", "pause", "status"):
        commands.add_parser(name)
    refresh_command = commands.add_parser("refresh")
    refresh_command.add_argument("--batch-id", required=True, type=positive_batch)
    refresh_command.add_argument("--as-of", required=True, type=business_date)
    args = parser.parse_args()
    try:
        if args.command == "init":
            initialize()
        elif args.command == "pause":
            pause()
            print("Пересчёт витрин остановлен.")
        elif args.command == "status":
            status()
        else:
            refresh(args.batch_id, args.as_of)
    except (RuntimeError, OSError) as error:
        print(f"Ошибка: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
