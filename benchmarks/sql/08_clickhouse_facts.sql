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
), totals AS (
    SELECT warehouse_id,product_id,
        sumIf(round(toDecimal128(quantity,3)*toDecimal128(ifNull(unit_price,0),2),2),movement_type='SHIPMENT') AS revenue,
        sumIf(quantity,movement_type='SHIPMENT') AS sold_quantity,count() AS operation_count
    FROM participants GROUP BY warehouse_id,product_id
), ranked AS (
    SELECT *,dense_rank() OVER(PARTITION BY warehouse_id ORDER BY revenue DESC) AS revenue_rank,
        dense_rank() OVER(PARTITION BY warehouse_id ORDER BY operation_count DESC) AS activity_rank,
        sum(revenue) OVER(PARTITION BY warehouse_id) AS warehouse_revenue,
        sum(revenue) OVER(PARTITION BY warehouse_id ORDER BY revenue DESC,product_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_revenue
    FROM totals
)
SELECT r.warehouse_id AS warehouse_id,w.code AS warehouse_code,r.product_id AS product_id,p.sku,p.name AS product_name,
    p.unit_of_measure,r.revenue,r.sold_quantity,r.operation_count,r.revenue_rank,r.activity_rank,
    round(100.0*toFloat64(r.revenue)/nullIf(toFloat64(r.warehouse_revenue),0),2) AS revenue_share_pct,
    round(100.0*toFloat64(r.cumulative_revenue)/nullIf(toFloat64(r.warehouse_revenue),0),2) AS cumulative_share_pct
FROM ranked r JOIN warehouse_dwh.v_product_current p USING(product_id)
JOIN warehouse_dwh.v_warehouse_current w USING(warehouse_id)
WHERE r.revenue_rank<=10 OR r.activity_rank<=10
ORDER BY r.warehouse_id,r.revenue_rank,r.product_id;
