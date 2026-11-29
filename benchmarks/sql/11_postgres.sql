-- Сопоставимый вариант задачи главы 4. Общий период: 01.01.2025–31.10.2026 UTC.
WITH movements AS NOT MATERIALIZED (
SELECT m.movement_id, m.occurred_at, l.product_id, m.movement_type,
    src.warehouse_id AS from_warehouse_id, dst.warehouse_id AS to_warehouse_id,
    m.quantity, l.unit_price
FROM warehouse.stock_movement AS m
JOIN warehouse.stock_document_line AS l USING (document_id, line_number)
LEFT JOIN warehouse.storage_location AS src ON src.location_id=m.from_location_id
LEFT JOIN warehouse.storage_location AS dst ON dst.location_id=m.to_location_id
WHERE m.occurred_at >= TIMESTAMPTZ '2025-01-01 00:00:00+00'
    AND m.occurred_at < TIMESTAMPTZ '2026-11-01 00:00:00+00' 
), participants AS (
SELECT m.*, side.warehouse_id,
    CASE WHEN side.warehouse_id=m.to_warehouse_id THEN m.quantity ELSE 0 END
      - CASE WHEN side.warehouse_id=m.from_warehouse_id THEN m.quantity ELSE 0 END AS delta
FROM movements AS m
CROSS JOIN LATERAL (VALUES (m.from_warehouse_id,1),(m.to_warehouse_id,2)) AS side(warehouse_id,role)
WHERE side.warehouse_id IS NOT NULL
    AND (side.role=1 OR m.to_warehouse_id IS DISTINCT FROM m.from_warehouse_id)
), stocks AS (
    SELECT warehouse_id,product_id,
        sum(CASE WHEN occurred_at<TIMESTAMPTZ '2026-10-01 00:00:00+00' THEN delta ELSE 0 END) AS previous_quantity,
        sum(delta) AS closing_quantity,
        sum(CASE WHEN occurred_at>=TIMESTAMPTZ '2026-10-01 00:00:00+00' THEN delta ELSE 0 END) AS movement_change,
        1 AS has_movement_history
    FROM participants GROUP BY warehouse_id,product_id
)
SELECT w.warehouse_id,w.code AS warehouse_code,p.product_id,p.sku,p.name AS product_name,p.unit_of_measure,
    coalesce(s.previous_quantity,0) AS previous_quantity,coalesce(s.closing_quantity,0) AS closing_quantity,
    coalesce(s.closing_quantity,0)-coalesce(s.previous_quantity,0) AS stock_change,
    coalesce(s.movement_change,0) AS movement_change,coalesce(s.has_movement_history,0) AS has_movement_history
FROM warehouse.product p CROSS JOIN warehouse.warehouse w
LEFT JOIN stocks s ON s.product_id=p.product_id AND s.warehouse_id=w.warehouse_id
ORDER BY p.product_id,w.warehouse_id;
