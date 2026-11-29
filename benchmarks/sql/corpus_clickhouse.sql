SELECT f.movement_id, f.occurred_at, p.product_id AS product_id, f.movement_type,
    f.from_warehouse_id, f.to_warehouse_id, s.supplier_id AS supplier_id, f.quantity, f.unit_price
FROM warehouse_dwh.v_movement_current AS f
JOIN warehouse_dwh.v_product_versions AS p USING (product_key)
LEFT JOIN warehouse_dwh.v_supplier_versions AS s USING (supplier_key)
WHERE f.occurred_at >= toDateTime64('2025-01-01 00:00:00',6,'UTC')
    AND f.occurred_at < toDateTime64('2026-11-01 00:00:00',6,'UTC')
SETTINGS join_use_nulls=1;
