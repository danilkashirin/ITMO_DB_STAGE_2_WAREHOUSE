-- 8. Лидеры выручки и нагрузки каждого склада; накопленная доля выручки.
-- Количества разных единиц не используются для общего рейтинга товаров.
WITH
    toDate('2026-09-01') AS date_from,
    toDate('2026-11-15') AS date_to,
    toUInt32(10) AS top_n,
    totals AS
    (
        SELECT warehouse_id, product_id, sum(sales_amount) AS revenue,
            sum(shipment_quantity) AS sold_quantity, sum(movement_count) AS operation_count
        FROM warehouse_dwh.mart_turnover_daily
        WHERE day BETWEEN date_from AND date_to
        GROUP BY warehouse_id, product_id
    ), ranked AS
    (
        SELECT *,
            dense_rank() OVER (PARTITION BY warehouse_id ORDER BY revenue DESC) AS revenue_rank,
            dense_rank() OVER (PARTITION BY warehouse_id ORDER BY operation_count DESC) AS activity_rank,
            sum(revenue) OVER (PARTITION BY warehouse_id) AS warehouse_revenue,
            sum(revenue) OVER (PARTITION BY warehouse_id ORDER BY revenue DESC, product_id
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_revenue
        FROM totals
    )
SELECT r.warehouse_id AS warehouse_id, w.code AS warehouse_code, r.product_id AS product_id, p.sku, p.name AS product_name,
    p.unit_of_measure, r.revenue, r.sold_quantity, r.operation_count, r.revenue_rank, r.activity_rank,
    round(100.0 * toFloat64(r.revenue) / nullIf(toFloat64(r.warehouse_revenue), 0), 2) AS revenue_share_pct,
    round(100.0 * toFloat64(r.cumulative_revenue) / nullIf(toFloat64(r.warehouse_revenue), 0), 2) AS cumulative_share_pct
FROM ranked AS r
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
WHERE r.revenue_rank <= top_n OR r.activity_rank <= top_n
ORDER BY r.warehouse_id, r.revenue_rank, r.product_id;
