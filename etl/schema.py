"""Idempotent schema bootstrap shared by native and HTTP administration."""

from pathlib import Path
import re

ROOT = Path(__file__).resolve().parent.parent


def initialize(query, dwh="warehouse_dwh", etl="warehouse_etl", staging="warehouse_staging"):
    def render(text):
        for original, actual in (("warehouse_dwh", dwh), ("warehouse_etl", etl), ("warehouse_staging", staging)):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", actual):
                raise ValueError("Invalid database identifier")
            text = text.replace(original, actual)
        return text

    first = (ROOT / "clickhouse/initdb/001_schema.sql").read_text()
    for statement in first.split(";"):
        if statement.strip():
            query(render(statement))
    engine = query(f"SELECT engine_full FROM system.tables WHERE database='{dwh}' AND name='fact_movement'")[0]["engine_full"]
    if "ReplacingMergeTree(batch_id, is_deleted)" not in engine:
        if int(query(f"SELECT count() AS n FROM {dwh}.fact_movement")[0]["n"]):
            raise RuntimeError("Nonempty legacy fact table requires an explicit data-preserving upgrade")
        # The old fact is empty. Atomic replacement changes no business data.
        match = re.search(r"CREATE TABLE IF NOT EXISTS warehouse_dwh\.fact_movement\b.*?;", first, re.S)
        query(render(match.group().replace("CREATE TABLE IF NOT EXISTS", "CREATE OR REPLACE TABLE", 1)))
    for filename in ("002_read_views.sql", "003_marts.sql", "004_staging.sql", "005_pipeline.sql"):
        text = (ROOT / "clickhouse/initdb" / filename).read_text()
        for statement in text.split(";"):
            if statement.strip():
                query(render(statement))
