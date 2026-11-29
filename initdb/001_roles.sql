\getenv warehouse_app_password WAREHOUSE_APP_PASSWORD
CREATE ROLE warehouse_app LOGIN PASSWORD :'warehouse_app_password';
GRANT CONNECT ON DATABASE warehouse_oltp TO warehouse_app;
CREATE SCHEMA warehouse AUTHORIZATION warehouse_app;
ALTER ROLE warehouse_app SET search_path = warehouse, public;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
