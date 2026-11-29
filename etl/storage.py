"""ClickHouse HTTP transport and staging integrity checks; no implicit retries."""

import base64
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
import logging
import os
from pathlib import Path
import re
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parent.parent
MODULUS = 1 << 256


def json_value(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat(sep=" ").replace("+00:00", "")
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(f"Unsupported source type: {type(value).__name__}")


def encode(value):
    return json.dumps(value, default=json_value, ensure_ascii=False, separators=(",", ":"))


def identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError("Database name must be a simple SQL identifier")
    return value


def literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


class Digest:
    """Row count + order-independent sum of SHA-256 row hashes, modulo 2**256."""

    def __init__(self):
        self.rows = 0
        self.checksum = 0

    def add(self, row):
        # All six fields are covered, including timestamps and source identity.
        raw = encode([row[name] for name in (
            "batch_id", "source_table", "source_id", "source_modified_at", "extracted_at", "payload"
        )]).encode()
        self.checksum = (self.checksum + int.from_bytes(hashlib.sha256(raw).digest(), "big")) % MODULUS
        self.rows += 1

    def result(self):
        return {"rows": self.rows, "checksum": f"{self.checksum:064x}"}


class ClickHouse:
    def __init__(self):
        self.url = os.getenv("CLICKHOUSE_URL", "http://127.0.0.1:8124").rstrip("/")
        address = urlsplit(self.url)
        if address.scheme not in ("http", "https") or address.username or address.password or address.query:
            raise ValueError("CLICKHOUSE_URL must be an HTTP(S) address without credentials or query")
        user = os.getenv("CLICKHOUSE_USER", "warehouse_app")
        password = os.environ["CLICKHOUSE_PASSWORD"]
        self.authorization = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
        self.staging = identifier(os.getenv("STAGING_DATABASE", "warehouse_staging"))
        self.etl = identifier(os.getenv("ETL_DATABASE", "warehouse_etl"))
        self.dwh = identifier(os.getenv("DWH_DATABASE", "warehouse_dwh"))

    def request(self, statement, data=None):
        params = {"wait_end_of_query": 1, "date_time_output_format": "iso",
                  "date_time_input_format": "best_effort",
                  "output_format_json_quote_64bit_integers": 0, "max_threads": 2,
                  "max_memory_usage": 536870912}
        if data is None:
            body = statement.encode()
        else:
            params["query"] = statement
            body = data
        request = Request(self.url + "/?" + urlencode(params), data=body,
                          headers={"Authorization": self.authorization,
                                   "Content-Type": "text/plain; charset=utf-8"})
        try:
            return urlopen(request, timeout=300)
        except HTTPError as exc:
            detail = exc.read().decode(errors="replace")[:2000]
            raise RuntimeError(f"ClickHouse HTTP {exc.code}: {detail}") from None

    def rows(self, statement):
        with self.request(statement + " FORMAT JSONEachRow") as response:
            for line in response:
                if line.strip():
                    yield json.loads(line, parse_float=Decimal)

    def query(self, statement):
        return list(self.rows(statement))

    def execute(self, statement):
        with self.request(statement) as response:
            response.read()

    def command(self, statement):
        if statement.lstrip().upper().startswith(("SELECT", "WITH", "SHOW")):
            return self.query(statement)
        self.execute(statement)
        return []

    def insert(self, table, rows):
        if rows:
            body = ("\n".join(encode(row) for row in rows) + "\n").encode()
            with self.request(f"INSERT INTO {table} FORMAT JSONEachRow", body) as response:
                response.read()

    def initialize(self):
        ddl = (ROOT / "clickhouse/initdb/004_staging.sql").read_text() + "\n" + (ROOT / "clickhouse/initdb/005_pipeline.sql").read_text()
        ddl = ddl.replace("warehouse_staging", self.staging).replace("warehouse_etl", self.etl)
        # The DDL contains no semicolons in string literals.
        for statement in ddl.split(";"):
            if statement.strip():
                self.execute(statement)
        columns = self.query(f"SELECT name, type FROM system.columns WHERE database={literal(self.staging)} "
                             "AND table='source_rows' ORDER BY position")
        expected = [("batch_id", "UInt64"), ("source_table", "LowCardinality(String)"),
                    ("source_id", "String"), ("source_modified_at", "DateTime64(6, 'UTC')"),
                    ("extracted_at", "DateTime64(6, 'UTC')"), ("payload", "String")]
        if [(c["name"], c["type"]) for c in columns] != expected:
            raise RuntimeError("Existing staging structure differs from 004_staging.sql")

    def current(self, batch_id):
        rows = self.query(f"SELECT * FROM {self.etl}.batch_current WHERE batch_id={int(batch_id)}")
        if not rows:
            raise RuntimeError(f"Unknown batch {batch_id}")
        return rows[0]

    def log(self, state, **changes):
        state.update(changes)
        state["event_no"] += 1
        self.insert(f"{self.etl}.batch_log", [state.copy()])

    def source_rows(self, batch):
        columns = "batch_id, source_table, source_id, source_modified_at, extracted_at, payload"
        for field in ("source_modified_at", "extracted_at"):
            columns = columns.replace(field, f"formatDateTime({field}, '%Y-%m-%d %H:%i:%S.%f', 'UTC') AS {field}")
        return self.rows(f"SELECT {columns} FROM {self.staging}.source_rows WHERE batch_id={int(batch)}")

    def verify(self, state):
        from runlog import read_input, checkpoint
        batch = int(state["batch_id"])
        if state["status"] not in ("EXTRACTING", "EXTRACTED", "SUCCEEDED"):
            raise RuntimeError(f"Batch {batch} is not a complete reusable extract")
        expected = json.loads(state["manifest"])
        digests = {name: Digest() for name in expected}
        read=0
        for row in self.source_rows(batch):
            read+=1
            read_input(batch,read)
            if row["source_table"] not in digests:
                raise RuntimeError("Unexpected source table in saved batch")
            digests[row["source_table"]].add(row)
        actual = {name: digest.result() for name, digest in digests.items()}
        unique = self.query(f"SELECT count() AS rows, uniqExact(tuple(source_table, source_id)) AS keys "
                            f"FROM {self.staging}.source_rows WHERE batch_id={batch}")[0]
        if actual != expected or int(unique["rows"]) != int(unique["keys"]):
            raise RuntimeError(f"Batch {batch}: count, checksum, or unique source keys do not match")
        checkpoint()
        logging.getLogger("warehouse_staging").info("integrity batch=%s rows=%s verified=true",batch,read)
        return actual
