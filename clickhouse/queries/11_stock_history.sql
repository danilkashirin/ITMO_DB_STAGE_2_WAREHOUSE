-- 11. Остатки на две даты и объяснение изменения дневными потоками.
-- Ненаблюдавшиеся пары дают ноль с явным признаком отсутствия истории движений.
WITH
    toDate('2026-11-15') AS as_of,
    toDate('2026-10-31') AS comparison_day,
    toUInt64(0) AS warehouse_filter,
    toUInt64(0) AS product_filter,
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
    closing AS
    (
        SELECT warehouse_id, product_id, closing_quantity, toUInt8(1) AS observed
        FROM warehouse_dwh.mart_stock_daily WHERE day = as_of
    ), opening AS
    (
        SELECT warehouse_id, product_id, closing_quantity
        FROM warehouse_dwh.mart_stock_daily WHERE day = comparison_day
    ), flows AS
    (
        SELECT warehouse_id, product_id,
            sum(receipt_quantity + transfer_in_quantity + adjustment_in_quantity
                - shipment_quantity - transfer_out_quantity - adjustment_out_quantity) AS net_change
        FROM warehouse_dwh.mart_turnover_daily
        WHERE day > comparison_day AND day <= as_of
        GROUP BY warehouse_id, product_id
    )
SELECT as_of AS stock_day, comparison_day, w.warehouse_id AS warehouse_id, w.code AS warehouse_code,
    p.product_id AS product_id, p.sku, p.name AS product_name, p.unit_of_measure,
    ifNull(o.closing_quantity, 0) AS previous_quantity,
    ifNull(c.closing_quantity, 0) AS closing_quantity,
    closing_quantity - previous_quantity AS stock_change, ifNull(f.net_change, 0) AS movement_change,
    ifNull(c.observed, 0) AS has_movement_history,
    ifNull(q.unresolved_movements, 0) AS quarantine_movements,
    multiIf(quarantine_movements > 0 OR g.unknown_scope > 0, 'ПРОВЕРИТЬ КАРАНТИН',
        has_movement_history = 0, 'НЕТ ДВИЖЕНИЙ', 'ПРИНЯТЫЕ ДАННЫЕ') AS data_status
FROM warehouse_dwh.v_product_current AS p CROSS JOIN warehouse_dwh.v_warehouse_current AS w
LEFT JOIN closing AS c ON c.product_id = p.product_id AND c.warehouse_id = w.warehouse_id
LEFT JOIN opening AS o ON o.product_id = p.product_id AND o.warehouse_id = w.warehouse_id
LEFT JOIN flows AS f ON f.product_id = p.product_id AND f.warehouse_id = w.warehouse_id
LEFT JOIN quality_pairs AS q ON q.product_id = p.product_id AND q.warehouse_id = w.warehouse_id
CROSS JOIN quality_global AS g
WHERE (warehouse_filter = 0 OR w.warehouse_id = warehouse_filter)
    AND (product_filter = 0 OR p.product_id = product_filter)
ORDER BY p.product_id, w.warehouse_id
SETTINGS join_use_nulls = 1;
