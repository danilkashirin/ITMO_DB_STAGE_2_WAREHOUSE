CREATE DATABASE IF NOT EXISTS warehouse_staging ENGINE = Atomic;
CREATE DATABASE IF NOT EXISTS warehouse_etl ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS warehouse_staging.source_rows
(
    batch_id UInt64,
    source_table LowCardinality(String),
    source_id String,
    source_modified_at DateTime64(6, 'UTC'),
    extracted_at DateTime64(6, 'UTC'),
    payload String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(extracted_at)
ORDER BY (batch_id, source_table, source_id);

-- Append-only journal: every transition is retained, even after raw-data cleanup.
CREATE TABLE IF NOT EXISTS warehouse_etl.batch_log
(
    batch_id UInt64,
    event_no UInt64,
    source_name String,
    mode LowCardinality(String),
    status LowCardinality(String),
    started_at DateTime64(6, 'UTC'),
    finished_at Nullable(DateTime64(6, 'UTC')),
    lower_bound Nullable(DateTime64(6, 'UTC')),
    upper_bound DateTime64(6, 'UTC'),
    source_snapshot String,
    rows_read UInt64,
    rows_staged UInt64,
    rows_loaded UInt64,
    rows_rejected UInt64,
    error_message String,
    manifest String
)
ENGINE = MergeTree
ORDER BY (batch_id, event_no);

CREATE VIEW IF NOT EXISTS warehouse_etl.batch_current AS
SELECT
    batch_id,
    state.1 AS event_no,
    state.2 AS source_name,
    state.3 AS mode,
    state.4 AS status,
    state.5 AS started_at,
    state.6 AS finished_at,
    state.7 AS lower_bound,
    state.8 AS upper_bound,
    state.9 AS source_snapshot,
    state.10 AS rows_read,
    state.11 AS rows_staged,
    state.12 AS rows_loaded,
    state.13 AS rows_rejected,
    state.14 AS error_message,
    state.15 AS manifest
FROM
(
    SELECT batch_id, argMax(tuple(event_no, source_name, mode, status, started_at,
        finished_at, lower_bound, upper_bound, source_snapshot, rows_read, rows_staged,
        rows_loaded, rows_rejected, error_message, manifest), event_no) AS state
    FROM warehouse_etl.batch_log
    GROUP BY batch_id
);

-- A partial extract is never exposed as input to downstream transformation.
CREATE VIEW IF NOT EXISTS warehouse_staging.source_rows_ready AS
SELECT r.*
FROM warehouse_staging.source_rows AS r
INNER JOIN warehouse_etl.batch_current AS b USING (batch_id)
WHERE b.status IN ('EXTRACTED', 'SUCCEEDED');
