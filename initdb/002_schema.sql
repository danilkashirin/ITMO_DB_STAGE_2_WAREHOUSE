SET ROLE warehouse_app;
SET search_path = warehouse, public;

CREATE TABLE product_category (
    category_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT product_category_name_not_empty CHECK (btrim(name) <> '')
);

CREATE TABLE product (
    product_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku text NOT NULL UNIQUE,
    name text NOT NULL,
    category_id bigint NOT NULL REFERENCES product_category(category_id) ON DELETE RESTRICT,
    unit_of_measure text NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT product_sku_not_empty CHECK (btrim(sku) <> ''),
    CONSTRAINT product_name_not_empty CHECK (btrim(name) <> ''),
    CONSTRAINT product_uom_not_empty CHECK (btrim(unit_of_measure) <> '')
);
CREATE INDEX product_category_id_idx ON product(category_id);

CREATE TABLE supplier (
    supplier_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text UNIQUE,
    name text NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT supplier_name_not_empty CHECK (btrim(name) <> '')
);

CREATE TABLE warehouse (
    warehouse_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE,
    name text NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT warehouse_code_not_empty CHECK (btrim(code) <> ''),
    CONSTRAINT warehouse_name_not_empty CHECK (btrim(name) <> '')
);

CREATE TABLE storage_location (
    location_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    warehouse_id bigint NOT NULL REFERENCES warehouse(warehouse_id) ON DELETE RESTRICT,
    code text NOT NULL,
    name text NOT NULL,
    location_type text NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT storage_location_code_unique UNIQUE (warehouse_id, code),
    CONSTRAINT storage_location_type_valid CHECK (location_type IN ('RECEIVING', 'STORAGE', 'SHIPPING')),
    CONSTRAINT storage_location_code_not_empty CHECK (btrim(code) <> ''),
    CONSTRAINT storage_location_name_not_empty CHECK (btrim(name) <> '')
);

CREATE TABLE stock_document (
    document_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_number text NOT NULL UNIQUE,
    document_type text NOT NULL,
    status text NOT NULL DEFAULT 'DRAFT',
    occurred_at timestamptz NOT NULL,
    supplier_id bigint REFERENCES supplier(supplier_id) ON DELETE RESTRICT,
    reason text,
    reversal_of_document_id bigint UNIQUE REFERENCES stock_document(document_id) ON DELETE RESTRICT,
    source_event_key text UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT stock_document_type_valid CHECK (document_type IN ('RECEIPT', 'SHIPMENT', 'TRANSFER', 'ADJUSTMENT')),
    CONSTRAINT stock_document_status_valid CHECK (status IN ('DRAFT', 'POSTED', 'REVERSED')),
    CONSTRAINT stock_document_supplier_by_type CHECK ((document_type = 'RECEIPT' AND supplier_id IS NOT NULL) OR (document_type <> 'RECEIPT' AND supplier_id IS NULL)),
    CONSTRAINT stock_document_adjustment_reason CHECK (document_type <> 'ADJUSTMENT' OR nullif(btrim(reason), '') IS NOT NULL),
    CONSTRAINT stock_document_number_not_empty CHECK (btrim(document_number) <> '')
);
CREATE INDEX stock_document_type_time_idx ON stock_document(document_type, occurred_at);
CREATE INDEX stock_document_modified_at_idx ON stock_document(modified_at);

CREATE TABLE stock_document_line (
    document_id bigint NOT NULL REFERENCES stock_document(document_id) ON DELETE RESTRICT,
    line_number integer NOT NULL,
    product_id bigint NOT NULL REFERENCES product(product_id) ON DELETE RESTRICT,
    quantity numeric(14, 3) NOT NULL,
    unit_price numeric(14, 2),
    created_at timestamptz NOT NULL DEFAULT now(),
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT stock_document_line_pk PRIMARY KEY (document_id, line_number),
    CONSTRAINT stock_document_line_number_positive CHECK (line_number > 0),
    CONSTRAINT stock_document_line_quantity_positive CHECK (quantity > 0),
    CONSTRAINT stock_document_line_price_positive CHECK (
        unit_price IS NULL OR (unit_price > 0 AND unit_price <> 'NaN'::numeric)
    )
);
CREATE INDEX stock_document_line_product_id_idx ON stock_document_line(product_id);
CREATE INDEX stock_document_line_modified_at_idx ON stock_document_line(modified_at);

CREATE TABLE stock_movement (
    movement_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id bigint NOT NULL,
    line_number integer NOT NULL,
    movement_type text NOT NULL,
    from_location_id bigint REFERENCES storage_location(location_id) ON DELETE RESTRICT,
    to_location_id bigint REFERENCES storage_location(location_id) ON DELETE RESTRICT,
    quantity numeric(14, 3) NOT NULL,
    occurred_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT stock_movement_document_line_fk FOREIGN KEY (document_id, line_number)
        REFERENCES stock_document_line(document_id, line_number) ON DELETE RESTRICT,
    CONSTRAINT stock_movement_quantity_positive CHECK (quantity > 0),
    CONSTRAINT stock_movement_route_valid CHECK (
        (movement_type IN ('RECEIPT', 'ADJUSTMENT_IN') AND from_location_id IS NULL AND to_location_id IS NOT NULL)
        OR (movement_type IN ('SHIPMENT', 'ADJUSTMENT_OUT') AND from_location_id IS NOT NULL AND to_location_id IS NULL)
        OR (movement_type = 'TRANSFER' AND from_location_id IS NOT NULL AND to_location_id IS NOT NULL AND from_location_id <> to_location_id)
    )
);
CREATE INDEX stock_movement_document_line_idx ON stock_movement(document_id, line_number);
CREATE INDEX stock_movement_occurred_at_idx ON stock_movement(occurred_at);
CREATE INDEX stock_movement_created_at_idx ON stock_movement(created_at, movement_id);
CREATE INDEX stock_movement_from_location_idx ON stock_movement(from_location_id) WHERE from_location_id IS NOT NULL;
CREATE INDEX stock_movement_to_location_idx ON stock_movement(to_location_id) WHERE to_location_id IS NOT NULL;

CREATE TABLE stock_balance (
    product_id bigint NOT NULL REFERENCES product(product_id) ON DELETE RESTRICT,
    location_id bigint NOT NULL REFERENCES storage_location(location_id) ON DELETE RESTRICT,
    quantity numeric(14, 3) NOT NULL DEFAULT 0,
    modified_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT stock_balance_pk PRIMARY KEY (product_id, location_id),
    CONSTRAINT stock_balance_quantity_nonnegative CHECK (quantity >= 0)
);
CREATE INDEX stock_balance_location_product_idx ON stock_balance(location_id, product_id);

CREATE FUNCTION set_modified_at() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.modified_at := now();
    RETURN NEW;
END;
$$;

CREATE TRIGGER product_category_set_modified_at BEFORE UPDATE ON product_category
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER product_set_modified_at BEFORE UPDATE ON product
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER supplier_set_modified_at BEFORE UPDATE ON supplier
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER warehouse_set_modified_at BEFORE UPDATE ON warehouse
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER storage_location_set_modified_at BEFORE UPDATE ON storage_location
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER stock_document_set_modified_at BEFORE UPDATE ON stock_document
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER stock_document_line_set_modified_at BEFORE UPDATE ON stock_document_line
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
CREATE TRIGGER stock_balance_set_modified_at BEFORE UPDATE ON stock_balance
FOR EACH ROW EXECUTE FUNCTION set_modified_at();
