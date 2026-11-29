-- Сопоставимый вариант задачи главы 4. Общий период: 01.01.2025–31.10.2026 UTC.
WITH closing AS (
    SELECT warehouse_id,product_id,closing_quantity,toUInt8(1) AS observed
    FROM warehouse_dwh.mart_stock_daily WHERE day='2026-10-31'
), opening AS (
    SELECT warehouse_id,product_id,closing_quantity
    FROM warehouse_dwh.mart_stock_daily WHERE day='2026-09-30'
), flows AS (
    SELECT warehouse_id,product_id,sum(receipt_quantity+transfer_in_quantity+adjustment_in_quantity
        -shipment_quantity-transfer_out_quantity-adjustment_out_quantity) AS movement_change
    FROM warehouse_dwh.mart_turnover_daily WHERE day>'2026-09-30' AND day<='2026-10-31'
    GROUP BY warehouse_id,product_id
)
SELECT w.warehouse_id AS warehouse_id,w.code AS warehouse_code,p.product_id AS product_id,p.sku,p.name AS product_name,p.unit_of_measure,
    ifNull(o.closing_quantity,0) AS previous_quantity,ifNull(c.closing_quantity,0) AS closing_quantity,
    ifNull(c.closing_quantity,0)-ifNull(o.closing_quantity,0) AS stock_change,
    ifNull(f.movement_change,0) AS movement_change,ifNull(c.observed,0) AS has_movement_history
FROM warehouse_dwh.v_product_current p CROSS JOIN warehouse_dwh.v_warehouse_current w
LEFT JOIN closing c ON c.product_id=p.product_id AND c.warehouse_id=w.warehouse_id
LEFT JOIN opening o ON o.product_id=p.product_id AND o.warehouse_id=w.warehouse_id
LEFT JOIN flows f ON f.product_id=p.product_id AND f.warehouse_id=w.warehouse_id
ORDER BY p.product_id,w.warehouse_id;
