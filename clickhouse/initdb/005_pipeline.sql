CREATE TABLE IF NOT EXISTS warehouse_etl.run_log
(
    run_id String,
    event_no UInt64,
    command LowCardinality(String),
    batch_ids Array(UInt64),
    started_at DateTime64(6, 'UTC'),
    finished_at Nullable(DateTime64(6, 'UTC')),
    status LowCardinality(String),
    log_file String,
    error_message String,
    rows_read UInt64 DEFAULT 0,
    rows_loaded UInt64 DEFAULT 0,
    rows_rejected UInt64 DEFAULT 0
)
ENGINE = MergeTree ORDER BY (run_id, event_no);

ALTER TABLE warehouse_etl.run_log ADD COLUMN IF NOT EXISTS rows_read UInt64 DEFAULT 0;
ALTER TABLE warehouse_etl.run_log ADD COLUMN IF NOT EXISTS rows_loaded UInt64 DEFAULT 0;
ALTER TABLE warehouse_etl.run_log ADD COLUMN IF NOT EXISTS rows_rejected UInt64 DEFAULT 0;

CREATE OR REPLACE VIEW warehouse_etl.run_current AS
SELECT run_id, last_event_no AS event_no, s.1 AS command, s.2 AS batch_ids, s.3 AS started_at,
       s.4 AS finished_at, s.5 AS status, s.6 AS log_file, s.7 AS error_message,
       s.8 AS rows_read, s.9 AS rows_loaded, s.10 AS rows_rejected
FROM (
    SELECT run_id, max(event_no) AS last_event_no, argMax(tuple(command,batch_ids,started_at,finished_at,status,log_file,error_message,rows_read,rows_loaded,rows_rejected),event_no) AS s
    FROM warehouse_etl.run_log GROUP BY run_id
);

CREATE TABLE IF NOT EXISTS warehouse_etl.load_log
(
    batch_id UInt64,
    event_no UInt64,
    run_id String,
    attempt UInt32,
    status LowCardinality(String),
    phase LowCardinality(String),
    started_at DateTime64(6, 'UTC'),
    finished_at Nullable(DateTime64(6, 'UTC')),
    as_of Date,
    rows_loaded UInt64,
    rows_rejected UInt64,
    manifest String,
    error_message String
)
ENGINE = MergeTree ORDER BY (batch_id,event_no);

CREATE OR REPLACE VIEW warehouse_etl.load_current AS
SELECT batch_id, s.1 AS event_no, s.2 AS run_id, s.3 AS attempt,
       s.4 AS status, s.5 AS phase, s.6 AS started_at, s.7 AS finished_at,
       s.8 AS as_of, s.9 AS rows_loaded, s.10 AS rows_rejected,
       s.11 AS manifest, s.12 AS error_message
FROM (
    SELECT batch_id, argMax(tuple(event_no,run_id,attempt,status,phase,started_at,
        finished_at,as_of,rows_loaded,rows_rejected,manifest,error_message),event_no) AS s
    FROM warehouse_etl.load_log GROUP BY batch_id
);

CREATE TABLE IF NOT EXISTS warehouse_etl.prepared_rows
(
    batch_id UInt64,
    target_table LowCardinality(String),
    source_key String,
    payload String
)
ENGINE = MergeTree ORDER BY (batch_id,target_table,source_key);

CREATE TABLE IF NOT EXISTS warehouse_etl.source_balances
(
    product_id UInt64,
    location_id UInt64,
    warehouse_id UInt64,
    quantity Decimal(14,3),
    batch_id UInt64
)
ENGINE = ReplacingMergeTree(batch_id) ORDER BY (product_id,location_id);

CREATE TABLE IF NOT EXISTS warehouse_etl.quarantine
(
    batch_id UInt64,
    entity_type LowCardinality(String),
    source_id String,
    error_codes Array(String),
    error_details String,
    raw_payload String,
    detected_at DateTime64(6, 'UTC'),
    movement_id UInt64,
    occurred_at Nullable(DateTime64(6, 'UTC')),
    product_id Nullable(UInt64),
    from_warehouse_id Nullable(UInt64),
    to_warehouse_id Nullable(UInt64),
    quantity Nullable(Decimal(14,3)),
    delta_known Bool
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(detected_at)
ORDER BY (batch_id,entity_type,source_id);
