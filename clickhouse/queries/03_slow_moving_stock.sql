-- 3. Положительный запас без продаж либо с продажами <= 10% остатка за 90 дней.
-- Короткая история не считается доказательством отсутствия спроса.
WITH
    toDate('2026-11-15') AS as_of,
    toUInt32(90) AS lookback_days,
    0.10 AS maximum_sales_to_stock,
    quarantine_latest AS
    (
        SELECT * FROM warehouse_etl.quarantine FINAL
        WHERE entity_type = 'movement'
        ORDER BY batch_id DESC LIMIT 1 BY source_id
    ), unresolved AS
    (
        SELECT q.* FROM quarantine_latest AS q
        LEFT JOIN warehouse_dwh.v_movement_current AS f ON f.movement_id = q.movement_id
        WHERE ifNull(f.batch_id, 0) < q.batch_id
            AND (isNull(q.occurred_at) OR toDate(q.occurred_at) <= as_of)
    ), quality_pairs AS
    (
        SELECT product_id,
            arrayJoin(arrayDistinct(arrayFilter(x -> x > 0,
                [ifNull(from_warehouse_id, 0), ifNull(to_warehouse_id, 0)]))) AS warehouse_id,
            uniqExact(source_id) AS unresolved_movements
        FROM unresolved WHERE product_id IS NOT NULL
        GROUP BY product_id, warehouse_id
    ), quality_global AS
    (
        SELECT countIf(NOT delta_known OR product_id IS NULL) AS unknown_scope FROM unresolved
    ),
    history AS
    (
        SELECT s.warehouse_id, s.product_id, count() AS observed_days,
            sum(ifNull(t.shipment_quantity, 0)) AS sold_quantity,
            sum(ifNull(t.sales_amount, 0)) AS revenue
        FROM warehouse_dwh.mart_stock_daily AS s
        LEFT JOIN warehouse_dwh.mart_turnover_daily AS t USING (day, warehouse_id, product_id)
        WHERE s.day BETWEEN as_of - (lookback_days - 1) AND as_of
        GROUP BY s.warehouse_id, s.product_id
    ), last_sales AS
    (
        SELECT warehouse_id, product_id, max(day) AS last_sale_day
        FROM warehouse_dwh.mart_turnover_daily WHERE day <= as_of AND shipment_quantity > 0
        GROUP BY warehouse_id, product_id
    )
SELECT s.warehouse_id AS warehouse_id, w.code AS warehouse_code, s.product_id AS product_id, p.sku,
    p.name AS product_name, p.unit_of_measure, s.closing_quantity, h.sold_quantity, h.revenue,
    round(toFloat64(h.sold_quantity) / toFloat64(s.closing_quantity), 4) AS sales_to_stock_ratio,
    l.last_sale_day, dateDiff('day', l.last_sale_day, as_of) AS days_since_last_sale,
    ifNull(q.unresolved_movements, 0) AS quarantine_movements,
    multiIf(quarantine_movements > 0 OR g.unknown_scope > 0, 'ПРОВЕРИТЬ КАРАНТИН',
        h.sold_quantity = 0, 'БЕЗ ПРОДАЖ', 'НИЗКИЙ ОБОРОТ') AS stock_status
FROM warehouse_dwh.mart_stock_daily AS s
INNER JOIN history AS h USING (warehouse_id, product_id)
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
LEFT JOIN last_sales AS l USING (warehouse_id, product_id)
LEFT JOIN quality_pairs AS q USING (warehouse_id, product_id)
CROSS JOIN quality_global AS g
WHERE s.day = as_of AND s.closing_quantity > 0 AND h.observed_days = lookback_days
    AND toFloat64(h.sold_quantity) / toFloat64(s.closing_quantity) <= maximum_sales_to_stock
ORDER BY sales_to_stock_ratio, days_since_last_sale DESC NULLS FIRST, s.warehouse_id, s.product_id
SETTINGS join_use_nulls = 1;
