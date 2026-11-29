-- 10. Дневные продажи, средние за 7/28 дней и сравнение с предыдущей неделей.
-- Фильтры 0 означают все товары/склады. Нулевые дни берутся из календаря остатков.
WITH
    toDate('2026-10-01') AS date_from,
    toDate('2026-11-15') AS date_to,
    toUInt64(1) AS warehouse_filter,
    toUInt64(0) AS product_filter,
    10.0 AS trend_threshold_pct,
    daily AS
    (
        SELECT s.day, s.warehouse_id, s.product_id, ifNull(t.shipment_quantity, 0) AS sold_quantity
        FROM warehouse_dwh.mart_stock_daily AS s
        LEFT JOIN warehouse_dwh.mart_turnover_daily AS t USING (day, warehouse_id, product_id)
        WHERE s.day BETWEEN date_from - 27 AND date_to
            AND (warehouse_filter = 0 OR s.warehouse_id = warehouse_filter)
            AND (product_filter = 0 OR s.product_id = product_filter)
    ), rolling AS
    (
        SELECT *, count() OVER week AS days_7, count() OVER month AS days_28,
            if(days_7 = 7, avg(toFloat64(sold_quantity)) OVER week, NULL) AS average_7,
            if(days_28 = 28, avg(toFloat64(sold_quantity)) OVER month, NULL) AS average_28
        FROM daily
        WINDOW week AS (PARTITION BY warehouse_id, product_id ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW),
            month AS (PARTITION BY warehouse_id, product_id ORDER BY day ROWS BETWEEN 27 PRECEDING AND CURRENT ROW)
    ), previous AS
    (
        SELECT *, lagInFrame(average_7, 7, NULL) OVER
            (PARTITION BY warehouse_id, product_id ORDER BY day
                ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS previous_average_7
        FROM rolling
    ), changes AS
    (
        SELECT *, 100.0 * (average_7 / nullIf(previous_average_7, 0) - 1) AS weekly_change_pct
        FROM previous
    )
SELECT c.day, c.warehouse_id AS warehouse_id, w.code AS warehouse_code, c.product_id AS product_id, p.sku,
    p.name AS product_name, p.unit_of_measure, c.sold_quantity, c.days_28 AS observed_days,
    round(c.average_7, 3) AS average_daily_sales_7, round(c.average_28, 3) AS average_daily_sales_28,
    round(c.previous_average_7, 3) AS previous_week_average, round(c.weekly_change_pct, 2) AS weekly_change_pct,
    multiIf(isNull(c.previous_average_7), 'НЕДОСТАТОЧНО ИСТОРИИ',
        c.previous_average_7 = 0 AND c.average_7 > 0, 'ПРОДАЖИ НАЧАЛИСЬ',
        c.average_7 = 0 AND c.previous_average_7 = 0, 'НЕТ ПРОДАЖ',
        c.weekly_change_pct >= trend_threshold_pct, 'РОСТ',
        c.weekly_change_pct <= -trend_threshold_pct, 'СНИЖЕНИЕ', 'БЕЗ ЗАМЕТНОГО ИЗМЕНЕНИЯ') AS sales_trend
FROM changes AS c
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
WHERE c.day BETWEEN date_from AND date_to
ORDER BY c.warehouse_id, c.product_id, c.day
SETTINGS join_use_nulls = 1;
