-- 6. Рост средневзвешенной закупочной цены относительно предыдущего месяца.
-- Параметры месяцев задаются первым числом. Используются полные месяцы.
WITH
    toDate('2026-05-01') AS month_from,
    toDate('2026-10-01') AS month_to,
    3.0 AS minimum_growth_pct,
    monthly AS
    (
        SELECT product_id, toStartOfMonth(day) AS month,
            sum(receipt_quantity) AS purchased_quantity,
            sum(purchase_amount_exact) / nullIf(sum(receipt_quantity), 0) AS purchase_price
        FROM warehouse_dwh.mart_turnover_daily
        WHERE day >= addMonths(month_from, -1) AND day < addMonths(month_to, 1)
        GROUP BY product_id, month
        HAVING purchased_quantity > 0
            AND addMonths(month, 1) - 1 <= (SELECT as_of FROM warehouse_etl.refresh_context FINAL)
    ), previous AS
    (
        SELECT *,
            lagInFrame(toNullable(month), 1, NULL) OVER history AS previous_month,
            lagInFrame(purchase_price, 1, NULL) OVER history AS previous_price
        FROM monthly
        WINDOW history AS (PARTITION BY product_id ORDER BY month
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
    ), changes AS
    (
        SELECT *, 100.0 * (toFloat64(purchase_price) / nullIf(toFloat64(previous_price), 0) - 1) AS growth_pct
        FROM previous
        WHERE dateDiff('month', previous_month, month) = 1
    )
SELECT c.month, c.product_id, p.sku, p.name AS product_name, p.unit_of_measure,
    c.purchased_quantity, round(c.previous_price, 2) AS previous_purchase_price,
    round(c.purchase_price, 2) AS current_purchase_price, round(c.growth_pct, 2) AS price_growth_pct
FROM changes AS c
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
WHERE c.month BETWEEN month_from AND month_to AND c.growth_pct >= minimum_growth_pct
ORDER BY c.growth_pct DESC, c.product_id, c.month;
