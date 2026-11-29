CREATE VIEW IF NOT EXISTS warehouse_dwh.v_product_versions AS
SELECT * FROM warehouse_dwh.dim_product FINAL;

CREATE VIEW IF NOT EXISTS warehouse_dwh.v_supplier_versions AS
SELECT * FROM warehouse_dwh.dim_supplier FINAL;

CREATE VIEW IF NOT EXISTS warehouse_dwh.v_warehouse_current AS
SELECT * FROM warehouse_dwh.dim_warehouse FINAL;

CREATE OR REPLACE VIEW warehouse_dwh.v_movement_current AS
SELECT * FROM warehouse_dwh.fact_movement FINAL;

CREATE VIEW IF NOT EXISTS warehouse_dwh.v_product_current AS
SELECT * FROM warehouse_dwh.v_product_versions WHERE observed_to IS NULL;

CREATE VIEW IF NOT EXISTS warehouse_dwh.v_supplier_current AS
SELECT * FROM warehouse_dwh.v_supplier_versions WHERE observed_to IS NULL;
