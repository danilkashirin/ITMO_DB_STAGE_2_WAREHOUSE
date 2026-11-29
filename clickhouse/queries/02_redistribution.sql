-- 2. Перемещения одного SKU: получателю до 7 дней, донору оставить 30 дней продаж.
-- Оконные интервалы распределяют запас без повторного обещания одной партии.
-- Расчёт в целых минимальных единицах: 1 шт. или 0.001 кг/л.
WITH
    toDate('2026-11-15') AS as_of,
    toUInt32(28) AS lookback_days,
    toUInt32(7) AS target_days,
    toUInt32(30) AS reserve_days,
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
    ), quantities AS
    (
        SELECT s.warehouse_id AS warehouse_id, s.product_id AS product_id, p.unit_of_measure,
            toInt128(if(p.unit_of_measure = 'pcs', 1000, 1)) AS step_milli,
            toInt128(h.sold_quantity * 1000) AS sold_milli,
            intDiv(toInt128(s.closing_quantity * 1000), step_milli) AS stock_units,
            toInt128(lookback_days) * step_milli AS denominator,
            greatest(intDiv(toInt128(target_days) * sold_milli + denominator - 1, denominator) - stock_units, 0) AS needed_units,
            greatest(stock_units - intDiv(toInt128(reserve_days) * sold_milli + denominator - 1, denominator), 0) AS spare_units
        FROM warehouse_dwh.mart_stock_daily AS s
        INNER JOIN history AS h USING (warehouse_id, product_id)
        INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
        INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
        LEFT JOIN quality_pairs AS q USING (warehouse_id, product_id)
        CROSS JOIN quality_global AS g
        WHERE s.day = as_of AND h.observed_days = lookback_days
            AND s.closing_quantity >= 0 AND p.is_active AND w.is_active
            AND ifNull(q.unresolved_movements, 0) = 0 AND g.unknown_scope = 0
    ), needs AS
    (
        SELECT *, sum(needed_units) OVER (PARTITION BY product_id
            ORDER BY toFloat64(stock_units) / nullIf(toFloat64(sold_milli), 0), warehouse_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS need_end
        FROM quantities WHERE needed_units > 0
    ), donors AS
    (
        SELECT *, sum(spare_units) OVER (PARTITION BY product_id ORDER BY spare_units DESC, warehouse_id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS donor_end
        FROM quantities WHERE spare_units > 0
    ), allocation AS
    (
        SELECT n.product_id AS product_id, n.step_milli AS step_milli, d.warehouse_id AS from_warehouse_id,
            n.warehouse_id AS to_warehouse_id, n.needed_units AS needed_units, d.spare_units AS spare_units,
            least(n.need_end, d.donor_end) - greatest(n.need_end - n.needed_units, d.donor_end - d.spare_units) AS transfer_units
        FROM needs AS n INNER JOIN donors AS d ON n.product_id = d.product_id
        WHERE n.warehouse_id != d.warehouse_id
    )
SELECT a.product_id AS product_id, p.sku, p.name AS product_name, p.unit_of_measure,
    a.from_warehouse_id, src.code AS from_warehouse, a.to_warehouse_id, dst.code AS to_warehouse,
    toDecimal128(a.transfer_units * a.step_milli, 3) / 1000 AS proposed_quantity,
    toDecimal128(a.needed_units * a.step_milli, 3) / 1000 AS recipient_need,
    toDecimal128(a.spare_units * a.step_milli, 3) / 1000 AS donor_available
FROM allocation AS a
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS src ON src.warehouse_id = a.from_warehouse_id
INNER JOIN warehouse_dwh.v_warehouse_current AS dst ON dst.warehouse_id = a.to_warehouse_id
WHERE a.transfer_units > 0
ORDER BY a.product_id, a.to_warehouse_id, a.from_warehouse_id
SETTINGS join_use_nulls = 1;
