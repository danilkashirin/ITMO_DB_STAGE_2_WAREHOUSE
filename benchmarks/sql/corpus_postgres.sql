SELECT m.movement_id, m.occurred_at, l.product_id, m.movement_type,
    src.warehouse_id AS from_warehouse_id, dst.warehouse_id AS to_warehouse_id,
    d.supplier_id, m.quantity, l.unit_price
FROM warehouse.stock_movement AS m
JOIN warehouse.stock_document_line AS l USING (document_id, line_number)
JOIN warehouse.stock_document AS d ON d.document_id=m.document_id
LEFT JOIN warehouse.storage_location AS src ON src.location_id=m.from_location_id
LEFT JOIN warehouse.storage_location AS dst ON dst.location_id=m.to_location_id
WHERE m.occurred_at >= TIMESTAMPTZ '2025-01-01 00:00:00+00'
    AND m.occurred_at < TIMESTAMPTZ '2026-11-01 00:00:00+00' ;
