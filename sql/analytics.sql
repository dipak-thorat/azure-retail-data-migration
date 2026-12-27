-- Spark SQL: run in Databricks SQL Warehouse after registering the Gold tables.
SELECT business_date, product_category, record_count, total_amount
FROM gold_daily
ORDER BY business_date, product_category;
SELECT product_category, SUM(total_amount) AS category_total, SUM(record_count) AS records
FROM gold_daily GROUP BY product_category ORDER BY category_total DESC;
-- Offline: sqlite3 output/warehouse.sqlite
-- SELECT * FROM gold; amounts are stored in cents locally.
