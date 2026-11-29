-- 5. Сравнение поставщиков одного товара на одном складе за общий период.
-- Фильтр 0 означает все товары/склады. Неактивные сейчас поставщики сохраняются.
WITH
    toDate('2026-09-01') AS date_from,
    toDate('2026-11-15') AS date_to,
    toUInt64(0) AS warehouse_filter,
    toUInt64(0) AS product_filter,
    purchases AS
    (
        SELECT p.product_id, s.supplier_id, f.to_warehouse_id AS warehouse_id,
            sum(f.quantity) AS purchased_quantity,
            sum(toDecimal128(f.quantity, 3) * toDecimal128(f.unit_price, 2)) AS exact_cost,
            sum(round(toDecimal128(f.quantity, 3) * toDecimal128(f.unit_price, 2), 2)) AS purchase_cost,
            min(f.unit_price) AS minimum_price, max(f.unit_price) AS maximum_price,
            count() AS operation_count
        FROM warehouse_dwh.v_movement_current AS f
        INNER JOIN warehouse_dwh.v_product_versions AS p USING (product_key)
        INNER JOIN warehouse_dwh.v_supplier_versions AS s USING (supplier_key)
        WHERE f.movement_type = 'RECEIPT'
            AND toDate(f.occurred_at) BETWEEN date_from AND date_to
            AND (warehouse_filter = 0 OR f.to_warehouse_id = warehouse_filter)
            AND (product_filter = 0 OR p.product_id = product_filter)
        GROUP BY p.product_id, s.supplier_id, warehouse_id
    ), prices AS
    (
        SELECT *, exact_cost / nullIf(purchased_quantity, 0) AS weighted_price,
            sum(purchased_quantity) OVER (PARTITION BY warehouse_id, product_id) AS total_quantity,
            count() OVER (PARTITION BY warehouse_id, product_id) AS supplier_count
        FROM purchases
    ), ranked AS
    (
        SELECT *, dense_rank() OVER
            (PARTITION BY warehouse_id, product_id ORDER BY weighted_price) AS price_rank
        FROM prices
    )
SELECT r.product_id AS product_id, p.sku, p.name AS product_name, p.unit_of_measure,
    r.warehouse_id AS warehouse_id, w.code AS warehouse_code, r.supplier_id AS supplier_id, s.name AS supplier_name,
    s.is_active AS supplier_active,
    r.purchased_quantity, r.purchase_cost, round(r.weighted_price, 2) AS average_purchase_price,
    r.minimum_price, r.maximum_price, r.operation_count,
    round(100.0 * toFloat64(r.purchased_quantity) / toFloat64(r.total_quantity), 2) AS supplier_share_pct,
    r.price_rank
FROM ranked AS r
INNER JOIN warehouse_dwh.v_product_current AS p USING (product_id)
INNER JOIN warehouse_dwh.v_supplier_current AS s USING (supplier_id)
INNER JOIN warehouse_dwh.v_warehouse_current AS w USING (warehouse_id)
WHERE r.supplier_count >= 2
ORDER BY r.warehouse_id, r.product_id, r.price_rank, r.supplier_id
SETTINGS join_use_nulls = 1;
