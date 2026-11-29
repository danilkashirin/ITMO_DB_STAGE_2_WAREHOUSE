-- Views are stopped by the server profile, including after a restart.
-- The controller starts and refreshes them only after a complete source batch.
CREATE MATERIALIZED VIEW IF NOT EXISTS warehouse_dwh.rmv_turnover_daily
REFRESH EVERY 1 DAY
TO warehouse_dwh.mart_turnover_daily
EMPTY
AS
WITH prepared AS
(
    SELECT
        toDate(f.occurred_at) AS day,
        p.product_id,
        f.movement_type,
        f.quantity,
        ifNull(f.from_warehouse_id, 0) AS from_wh,
        ifNull(f.to_warehouse_id, 0) AS to_wh,
        toDecimal128(f.quantity, 3)
            * toDecimal128(ifNull(f.unit_price, 0), 2) AS amount_exact,
        c.batch_id AS calc_batch
    FROM warehouse_dwh.v_movement_current AS f
    INNER JOIN warehouse_dwh.v_product_versions AS p USING (product_key)
    CROSS JOIN (SELECT * FROM warehouse_etl.refresh_context FINAL) AS c
    WHERE toDate(f.occurred_at) <= c.as_of
), expanded AS
(
    -- A warehouse participates once even when both locations belong to it.
    SELECT
        *,
        arrayJoin(arrayDistinct(arrayFilter(x -> x > 0, [from_wh, to_wh])))
            AS warehouse_id
    FROM prepared
)
SELECT
    day,
    warehouse_id,
    product_id,
    sumIf(quantity, movement_type = 'RECEIPT') AS receipt_quantity,
    sumIf(quantity, movement_type = 'SHIPMENT') AS shipment_quantity,
    sumIf(quantity, movement_type = 'TRANSFER'
        AND from_wh != to_wh AND warehouse_id = to_wh) AS transfer_in_quantity,
    sumIf(quantity, movement_type = 'TRANSFER'
        AND from_wh != to_wh AND warehouse_id = from_wh) AS transfer_out_quantity,
    sumIf(quantity, movement_type = 'ADJUSTMENT_IN') AS adjustment_in_quantity,
    sumIf(quantity, movement_type = 'ADJUSTMENT_OUT') AS adjustment_out_quantity,
    CAST(sumIf(round(amount_exact, 2), movement_type = 'RECEIPT')
        AS Decimal(38, 2)) AS purchase_amount,
    CAST(sumIf(round(amount_exact, 2), movement_type = 'SHIPMENT')
        AS Decimal(38, 2)) AS sales_amount,
    sumIf(amount_exact, movement_type = 'RECEIPT') AS purchase_amount_exact,
    sumIf(amount_exact, movement_type = 'SHIPMENT') AS sales_amount_exact,
    count() AS movement_count,
    calc_batch AS batch_id
FROM expanded
GROUP BY day, warehouse_id, product_id, calc_batch;

CREATE MATERIALIZED VIEW IF NOT EXISTS warehouse_dwh.rmv_stock_daily
REFRESH EVERY 1 DAY
DEPENDS ON warehouse_dwh.rmv_turnover_daily
TO warehouse_dwh.mart_stock_daily
EMPTY
AS
WITH bounds AS
(
    SELECT warehouse_id, product_id, min(day) AS first_day
    FROM warehouse_dwh.mart_turnover_daily
    GROUP BY warehouse_id, product_id
), dates AS
(
    SELECT
        warehouse_id,
        product_id,
        addDays(first_day, arrayJoin(range(
            toUInt32(dateDiff('day', first_day, c.as_of) + 1)))) AS day,
        c.batch_id AS calc_batch
    FROM bounds
    CROSS JOIN (SELECT * FROM warehouse_etl.refresh_context FINAL) AS c
), flows AS
(
    SELECT
        day,
        warehouse_id,
        product_id,
        receipt_quantity + transfer_in_quantity + adjustment_in_quantity
            - shipment_quantity - transfer_out_quantity - adjustment_out_quantity
            AS delta
    FROM warehouse_dwh.mart_turnover_daily
)
SELECT
    d.day,
    d.warehouse_id,
    d.product_id,
    sum(ifNull(f.delta, toDecimal128(0, 3))) OVER
    (
        PARTITION BY d.warehouse_id, d.product_id
        ORDER BY d.day
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS closing_quantity,
    d.calc_batch AS batch_id
FROM dates AS d
LEFT JOIN flows AS f
    ON d.day = f.day
    AND d.warehouse_id = f.warehouse_id
    AND d.product_id = f.product_id;

SYSTEM STOP VIEW warehouse_dwh.rmv_turnover_daily;
SYSTEM STOP VIEW warehouse_dwh.rmv_stock_daily;
