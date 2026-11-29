-- Сопоставимый вариант задачи главы 4. Общий период: 01.01.2025–31.10.2026 UTC.
WITH movements AS (
SELECT f.movement_id, f.occurred_at, p.product_id AS product_id, f.movement_type,
    f.from_warehouse_id, f.to_warehouse_id, f.quantity, f.unit_price
FROM warehouse_dwh.v_movement_current AS f
JOIN warehouse_dwh.v_product_versions AS p USING (product_key)
WHERE f.occurred_at >= toDateTime64('2025-01-01 00:00:00',6,'UTC')
    AND f.occurred_at < toDateTime64('2026-11-01 00:00:00',6,'UTC') 
), participants AS (
SELECT *, arrayJoin(arrayDistinct(arrayFilter(x -> x>0,
    [ifNull(from_warehouse_id,0),ifNull(to_warehouse_id,0)]))) AS warehouse_id,
    if(warehouse_id=to_warehouse_id,quantity,toDecimal128(0,3))
      - if(warehouse_id=from_warehouse_id,quantity,toDecimal128(0,3)) AS delta
FROM movements
), stocks AS (
    SELECT warehouse_id,product_id,
        sumIf(delta,occurred_at<toDateTime64('2026-10-01 00:00:00',6,'UTC')) AS previous_quantity,
        sum(delta) AS closing_quantity,
        sumIf(delta,occurred_at>=toDateTime64('2026-10-01 00:00:00',6,'UTC')) AS movement_change,
        toUInt8(1) AS has_movement_history
    FROM participants GROUP BY warehouse_id,product_id
)
SELECT w.warehouse_id AS warehouse_id,w.code AS warehouse_code,p.product_id AS product_id,p.sku,p.name AS product_name,p.unit_of_measure,
    ifNull(s.previous_quantity,0) AS previous_quantity,ifNull(s.closing_quantity,0) AS closing_quantity,
    ifNull(s.closing_quantity,0)-ifNull(s.previous_quantity,0) AS stock_change,
    ifNull(s.movement_change,0) AS movement_change,ifNull(s.has_movement_history,0) AS has_movement_history
FROM warehouse_dwh.v_product_current p CROSS JOIN warehouse_dwh.v_warehouse_current w
LEFT JOIN stocks s ON s.product_id=p.product_id AND s.warehouse_id=w.warehouse_id
ORDER BY p.product_id,w.warehouse_id;
