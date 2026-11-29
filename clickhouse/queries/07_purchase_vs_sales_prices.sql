-- 7. Товары, у которых закупочная цена растёт быстрее продажной.
-- Сравниваются соседние полные месяцы с закупками и продажами в обоих.
WITH
    toDate('2026-05-01') AS month_from,
    toDate('2026-10-01') AS month_to,
    0.0 AS minimum_gap_pp,
    monthly AS
    (
        SELECT product_id, toStartOfMonth(day) AS month,
            sum(purchase_amount_exact) / nullIf(sum(receipt_quantity), 0) AS purchase_price,
            sum(sales_amount_exact) / nullIf(sum(shipment_quantity), 0) AS sales_price
        FROM warehouse_dwh.mart_turnover_daily
        WHERE day >= addMonths(month_from, -1) AND day < addMonths(month_to, 1)
        GROUP BY product_id, month
        HAVING addMonths(month, 1) - 1 <= (SELECT as_of FROM warehouse_etl.refresh_context FINAL)
    ), previous AS
    (
        SELECT *,
            lagInFrame(toNullable(month), 1, NULL) OVER history AS previous_month,
            lagInFrame(purchase_price, 1, NULL) OVER history AS previous_purchase_price,
            lagInFrame(sales_price, 1, NULL) OVER history AS previous_sales_price
        FROM monthly
        WINDOW history AS (PARTITION BY product_id ORDER BY month
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
    ), changes AS
    (
        SELECT *,
            100.0 * (toFloat64(purchase_price) / nullIf(toFloat64(previous_purchase_price), 0) - 1) AS purchase_growth_pct,
            100.0 * (toFloat64(sales_price) / nullIf(toFloat64(previous_sales_price), 0) - 1) AS sales_growth_pct
        FROM previous
        WHERE dateDiff('month', previous_month, month) = 1
    )
SELECT c.month, c.product_id, p.sku, p.name AS product_name, p.unit_of_measure,
    round(c.purchase_price, 2) AS average_purchase_price, round(c.sales_price, 2) AS average_sales_price,
    round(c.purchase_growth_pct, 2) AS purchase_growth_pct,
    round(c.sales_growth_pct, 2) AS sales_growth_pct,
    round(c.purchase_growth_pct - c.sales_growth_pct, 2) AS growth_gap_pp
FROM changes AS c
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
WHERE c.month BETWEEN month_from AND month_to
    AND c.purchase_growth_pct - c.sales_growth_pct > minimum_gap_pp
ORDER BY growth_gap_pp DESC, c.product_id, c.month;
