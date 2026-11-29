CREATE DATABASE IF NOT EXISTS warehouse_dwh ENGINE = Atomic;

CREATE TABLE IF NOT EXISTS warehouse_dwh.dim_product
(
    product_key UInt64,
    product_id UInt64,
    sku String,
    name String,
    category_name LowCardinality(String),
    unit_of_measure LowCardinality(String),
    is_active Bool,
    observed_from DateTime64(6, 'UTC'),
    observed_to Nullable(DateTime64(6, 'UTC')),
    batch_id UInt64,
    CONSTRAINT product_keys_positive CHECK product_key > 0 AND product_id > 0,
    CONSTRAINT product_labels_not_empty CHECK notEmpty(trimBoth(sku)) AND notEmpty(trimBoth(name)),
    CONSTRAINT product_observation_interval CHECK isNull(observed_to) OR observed_to > observed_from
)
ENGINE = ReplacingMergeTree(batch_id)
ORDER BY (product_id, observed_from, product_key);

CREATE TABLE IF NOT EXISTS warehouse_dwh.dim_supplier
(
    supplier_key UInt64,
    supplier_id UInt64,
    code Nullable(String),
    name String,
    is_active Bool,
    observed_from DateTime64(6, 'UTC'),
    observed_to Nullable(DateTime64(6, 'UTC')),
    batch_id UInt64,
    CONSTRAINT supplier_keys_positive CHECK supplier_key > 0 AND supplier_id > 0,
    CONSTRAINT supplier_name_not_empty CHECK notEmpty(trimBoth(name)),
    CONSTRAINT supplier_observation_interval CHECK isNull(observed_to) OR observed_to > observed_from
)
ENGINE = ReplacingMergeTree(batch_id)
ORDER BY (supplier_id, observed_from, supplier_key);

CREATE TABLE IF NOT EXISTS warehouse_dwh.dim_warehouse
(
    warehouse_id UInt64,
    code String,
    name String,
    is_active Bool,
    batch_id UInt64,
    CONSTRAINT warehouse_key_positive CHECK warehouse_id > 0,
    CONSTRAINT warehouse_labels_not_empty CHECK notEmpty(trimBoth(code)) AND notEmpty(trimBoth(name))
)
ENGINE = ReplacingMergeTree(batch_id)
ORDER BY warehouse_id;

CREATE TABLE IF NOT EXISTS warehouse_dwh.fact_movement
(
    movement_id UInt64,
    occurred_at DateTime64(6, 'UTC'),
    product_key UInt64,
    movement_type LowCardinality(String),
    from_warehouse_id Nullable(UInt64),
    to_warehouse_id Nullable(UInt64),
    supplier_key Nullable(UInt64),
    quantity Decimal(14, 3),
    unit_price Nullable(Decimal(14, 2)),
    batch_id UInt64,
    is_deleted UInt8 DEFAULT 0,
    CONSTRAINT movement_keys_positive CHECK movement_id > 0 AND product_key > 0,
    CONSTRAINT movement_quantity_positive CHECK quantity > 0,
    CONSTRAINT movement_route CHECK
        (movement_type IN ('RECEIPT', 'ADJUSTMENT_IN')
            AND isNull(from_warehouse_id) AND isNotNull(to_warehouse_id))
        OR (movement_type IN ('SHIPMENT', 'ADJUSTMENT_OUT')
            AND isNotNull(from_warehouse_id) AND isNull(to_warehouse_id))
        OR (movement_type = 'TRANSFER'
            AND isNotNull(from_warehouse_id) AND isNotNull(to_warehouse_id)),
    CONSTRAINT movement_supplier CHECK
        (movement_type = 'RECEIPT' AND isNotNull(supplier_key))
        OR (movement_type != 'RECEIPT' AND isNull(supplier_key)),
    CONSTRAINT movement_price CHECK
        (movement_type IN ('RECEIPT', 'SHIPMENT')
            AND ifNull(unit_price > 0, false))
        OR (movement_type NOT IN ('RECEIPT', 'SHIPMENT')
            AND isNull(unit_price))
)
ENGINE = ReplacingMergeTree(batch_id, is_deleted)
PARTITION BY toYYYYMM(occurred_at)
ORDER BY (toDate(occurred_at), movement_id);

CREATE TABLE IF NOT EXISTS warehouse_dwh.mart_turnover_daily
(
    day Date,
    warehouse_id UInt64,
    product_id UInt64,
    receipt_quantity Decimal(38, 3),
    shipment_quantity Decimal(38, 3),
    transfer_in_quantity Decimal(38, 3),
    transfer_out_quantity Decimal(38, 3),
    adjustment_in_quantity Decimal(38, 3),
    adjustment_out_quantity Decimal(38, 3),
    purchase_amount Decimal(38, 2),
    sales_amount Decimal(38, 2),
    purchase_amount_exact Decimal(38, 5),
    sales_amount_exact Decimal(38, 5),
    movement_count UInt64,
    batch_id UInt64,
    CONSTRAINT turnover_keys_positive CHECK warehouse_id > 0 AND product_id > 0,
    CONSTRAINT turnover_quantities_nonnegative CHECK receipt_quantity >= 0 AND shipment_quantity >= 0
        AND transfer_in_quantity >= 0 AND transfer_out_quantity >= 0
        AND adjustment_in_quantity >= 0 AND adjustment_out_quantity >= 0,
    CONSTRAINT turnover_amounts_nonnegative CHECK purchase_amount >= 0 AND sales_amount >= 0
        AND purchase_amount_exact >= 0 AND sales_amount_exact >= 0
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (warehouse_id, product_id, day);

CREATE TABLE IF NOT EXISTS warehouse_dwh.mart_stock_daily
(
    day Date,
    warehouse_id UInt64,
    product_id UInt64,
    closing_quantity Decimal(38, 3),
    batch_id UInt64,
    CONSTRAINT stock_keys_positive CHECK warehouse_id > 0 AND product_id > 0
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(day)
ORDER BY (warehouse_id, product_id, day);

ALTER TABLE warehouse_dwh.mart_stock_daily
    ADD PROJECTION IF NOT EXISTS by_day
    (SELECT * ORDER BY (day, warehouse_id, product_id));

CREATE DATABASE IF NOT EXISTS warehouse_etl ENGINE = Atomic;

-- The latest row fixes the batch and the inclusive business-date horizon for both marts.
CREATE TABLE IF NOT EXISTS warehouse_etl.refresh_context
(
    batch_id UInt64,
    as_of Date,
    CONSTRAINT refresh_batch_positive CHECK batch_id > 0
)
ENGINE = ReplacingMergeTree(batch_id)
ORDER BY tuple();
