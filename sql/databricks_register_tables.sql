-- Registers the Delta tables in Unity Catalog so SQL warehouses and Power BI can query them.
-- Run in Databricks after the first pipeline run. Replace <account>. Not executed in this project.
-- Requires an external location that covers the abfss path.

CREATE CATALOG IF NOT EXISTS retail;
CREATE SCHEMA IF NOT EXISTS retail.silver;
CREATE SCHEMA IF NOT EXISTS retail.gold;

CREATE TABLE IF NOT EXISTS retail.silver.customers
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/silver/customers';
CREATE TABLE IF NOT EXISTS retail.silver.products
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/silver/products';
CREATE TABLE IF NOT EXISTS retail.silver.orders
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/silver/orders';
CREATE TABLE IF NOT EXISTS retail.silver.order_items
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/silver/order_items';

CREATE TABLE IF NOT EXISTS retail.gold.daily_sales
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/gold/daily_sales';
CREATE TABLE IF NOT EXISTS retail.gold.product_performance
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/gold/product_performance';
CREATE TABLE IF NOT EXISTS retail.gold.customer_value
    USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/tables/gold/customer_value';

-- Analysts read Gold only. Bronze and the quarantine hold clear-text personal data.
GRANT USE CATALOG ON CATALOG retail TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail.gold TO `analysts`;
