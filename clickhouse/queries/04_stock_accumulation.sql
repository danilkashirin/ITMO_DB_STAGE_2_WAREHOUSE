-- 4. Закупки превышают продажи и запас вырос за период; виден вклад остальных потоков.
WITH
    toDate('2026-09-01') AS date_from,
    toDate('2026-11-15') AS as_of,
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
    flows AS
    (
        SELECT warehouse_id, product_id, sum(receipt_quantity) AS purchased_quantity,
            sum(shipment_quantity) AS sold_quantity,
            sum(transfer_in_quantity) - sum(transfer_out_quantity) AS net_transfers,
            sum(adjustment_in_quantity) - sum(adjustment_out_quantity) AS net_adjustments
        FROM warehouse_dwh.mart_turnover_daily
        WHERE day BETWEEN date_from AND as_of
        GROUP BY warehouse_id, product_id
    ), opening AS
    (
        SELECT warehouse_id, product_id, closing_quantity AS opening_quantity
        FROM warehouse_dwh.mart_stock_daily WHERE day = date_from - 1
    )
SELECT s.warehouse_id AS warehouse_id, w.code AS warehouse_code, s.product_id AS product_id, p.sku,
    p.name AS product_name, p.unit_of_measure, ifNull(o.opening_quantity, 0) AS opening_quantity,
    s.closing_quantity, s.closing_quantity - opening_quantity AS stock_increase,
    f.purchased_quantity, f.sold_quantity, f.purchased_quantity - f.sold_quantity AS purchase_sales_gap,
    f.net_transfers, f.net_adjustments,
    round(100.0 * toFloat64(stock_increase) / nullIf(toFloat64(opening_quantity), 0), 2) AS stock_growth_pct,
    if(ifNull(q.unresolved_movements, 0) > 0 OR g.unknown_scope > 0,
        'ПРОВЕРИТЬ КАРАНТИН', 'ПРИНЯТЫЕ ДАННЫЕ') AS data_status
FROM warehouse_dwh.mart_stock_daily AS s
INNER JOIN flows AS f USING (warehouse_id, product_id)
LEFT JOIN opening AS o USING (warehouse_id, product_id)
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
LEFT JOIN quality_pairs AS q USING (warehouse_id, product_id)
CROSS JOIN quality_global AS g
WHERE s.day = as_of AND f.purchased_quantity > f.sold_quantity
    AND s.closing_quantity > ifNull(o.opening_quantity, 0)
ORDER BY stock_growth_pct DESC NULLS LAST, s.warehouse_id, s.product_id
SETTINGS join_use_nulls = 1;
