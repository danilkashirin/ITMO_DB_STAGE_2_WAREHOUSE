-- 1. Покрытие запаса продажами за 28 календарных дней, критический запас — 7 дней.
-- Неполная история и неразобранный quarantine выделяются отдельно.
WITH
    toDate('2026-11-15') AS as_of,
    toUInt32(28) AS lookback_days,
    7.0 AS critical_days,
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
            sum(ifNull(t.shipment_quantity, 0)) AS sold_quantity
        FROM warehouse_dwh.mart_stock_daily AS s
        LEFT JOIN warehouse_dwh.mart_turnover_daily AS t USING (day, warehouse_id, product_id)
        WHERE s.day BETWEEN as_of - (lookback_days - 1) AND as_of
        GROUP BY s.warehouse_id, s.product_id
    ), metrics AS
    (
        SELECT s.warehouse_id AS warehouse_id, s.product_id AS product_id, p.sku, p.name AS product_name, p.unit_of_measure,
            w.code AS warehouse_code, s.closing_quantity, h.sold_quantity, h.observed_days,
            if(h.observed_days = lookback_days, toFloat64(h.sold_quantity) / lookback_days, NULL) AS daily_sales,
            toFloat64(s.closing_quantity) / nullIf(daily_sales, 0) AS coverage_days,
            ifNull(q.unresolved_movements, 0) AS quarantine_movements, g.unknown_scope
        FROM warehouse_dwh.mart_stock_daily AS s
        INNER JOIN history AS h USING (warehouse_id, product_id)
        INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
        INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
        LEFT JOIN quality_pairs AS q USING (warehouse_id, product_id)
        CROSS JOIN quality_global AS g
        WHERE s.day = as_of AND p.is_active AND w.is_active
    )
SELECT warehouse_id, warehouse_code, product_id, sku, product_name, unit_of_measure,
    closing_quantity, sold_quantity, observed_days, round(daily_sales, 3) AS average_daily_sales,
    round(coverage_days, 2) AS days_of_stock, quarantine_movements,
    multiIf(quarantine_movements > 0 OR unknown_scope > 0 OR closing_quantity < 0, 'ПРОВЕРИТЬ КАРАНТИН',
        observed_days < lookback_days, 'НЕДОСТАТОЧНО ИСТОРИИ',
        sold_quantity = 0, 'НЕТ ПРОДАЖ', coverage_days < critical_days, 'РИСК ДЕФИЦИТА',
        'ДОСТАТОЧНО') AS risk_status
FROM metrics
ORDER BY (risk_status = 'РИСК ДЕФИЦИТА') DESC, days_of_stock ASC NULLS LAST, warehouse_id, product_id
SETTINGS join_use_nulls = 1;
