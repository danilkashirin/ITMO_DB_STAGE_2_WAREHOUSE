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
), totals AS (
    SELECT warehouse_id,product_id,
        sum(CASE WHEN movement_type='SHIPMENT' THEN round(quantity*unit_price,2) ELSE 0 END) AS revenue,
        sum(CASE WHEN movement_type='SHIPMENT' THEN quantity ELSE 0 END) AS sold_quantity,
        count(*) AS operation_count
    FROM participants GROUP BY warehouse_id,product_id
), ranked AS (
    SELECT *,dense_rank() OVER(PARTITION BY warehouse_id ORDER BY revenue DESC) AS revenue_rank,
        dense_rank() OVER(PARTITION BY warehouse_id ORDER BY operation_count DESC) AS activity_rank,
        sum(revenue) OVER(PARTITION BY warehouse_id) AS warehouse_revenue,
        sum(revenue) OVER(PARTITION BY warehouse_id ORDER BY revenue DESC,product_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_revenue
    FROM totals
)
SELECT r.warehouse_id,w.code AS warehouse_code,r.product_id,p.sku,p.name AS product_name,
    p.unit_of_measure,r.revenue,r.sold_quantity,r.operation_count,r.revenue_rank,r.activity_rank,
    round((100.0*r.revenue::double precision/nullif(r.warehouse_revenue::double precision,0))::numeric,2) AS revenue_share_pct,
    round((100.0*r.cumulative_revenue::double precision/nullif(r.warehouse_revenue::double precision,0))::numeric,2) AS cumulative_share_pct
FROM ranked r JOIN warehouse.product p USING(product_id) JOIN warehouse.warehouse w USING(warehouse_id)
WHERE r.revenue_rank<=10 OR r.activity_rank<=10
ORDER BY r.warehouse_id,r.revenue_rank,r.product_id;
