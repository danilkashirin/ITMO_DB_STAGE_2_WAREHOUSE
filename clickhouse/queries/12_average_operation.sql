-- 12. Средний размер движения по товару, складу, типу и полному месяцу.
-- Межскладское движение участвует один раз на каждом складе, внутреннее — один раз.
WITH
    toDate('2026-09-01') AS month_from,
    toDate('2026-10-01') AS month_to,
    participants AS
    (
        SELECT toStartOfMonth(f.occurred_at) AS month, p.product_id, f.movement_type, f.quantity,
            arrayJoin(arrayDistinct(arrayFilter(x -> x > 0,
                [ifNull(f.from_warehouse_id, 0), ifNull(f.to_warehouse_id, 0)]))) AS warehouse_id
        FROM warehouse_dwh.v_movement_current AS f
        INNER JOIN warehouse_dwh.v_product_versions AS p USING (product_key)
        WHERE toDate(f.occurred_at) >= addMonths(month_from, -1)
            AND toDate(f.occurred_at) < addMonths(month_to, 1)
    ), monthly AS
    (
        SELECT month, warehouse_id, product_id, movement_type, count() AS operation_count,
            sum(quantity) AS total_quantity, min(quantity) AS minimum_quantity, max(quantity) AS maximum_quantity,
            toDecimal128(sum(quantity), 6) / count() AS average_quantity
        FROM participants
        GROUP BY month, warehouse_id, product_id, movement_type
        HAVING addMonths(toDate(month), 1) - 1 <= (SELECT as_of FROM warehouse_etl.refresh_context FINAL)
    ), previous AS
    (
        SELECT *, lagInFrame(toNullable(month), 1, NULL) OVER history AS previous_month,
            lagInFrame(toNullable(average_quantity), 1, NULL) OVER history AS previous_average
        FROM monthly
        WINDOW history AS (PARTITION BY warehouse_id, product_id, movement_type ORDER BY month
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
    )
SELECT m.month, m.warehouse_id AS warehouse_id, w.code AS warehouse_code, m.product_id AS product_id, p.sku,
    p.name AS product_name, p.unit_of_measure, m.movement_type, m.operation_count, m.total_quantity,
    m.minimum_quantity, m.maximum_quantity, round(m.average_quantity, 3) AS average_operation_quantity,
    if(dateDiff('month', m.previous_month, m.month) = 1, round(m.previous_average, 3), NULL) AS previous_month_average,
    if(dateDiff('month', m.previous_month, m.month) = 1,
        round(100.0 * (toFloat64(m.average_quantity) / nullIf(toFloat64(m.previous_average), 0) - 1), 2), NULL) AS average_change_pct
FROM previous AS m
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
WHERE toDate(m.month) BETWEEN month_from AND month_to
ORDER BY m.warehouse_id, m.product_id, m.movement_type, m.month;
