-- Databricks SQL: select the configured catalog/schema in your SQL editor.
SELECT sale_id, COUNT(*) FROM silver GROUP BY sale_id HAVING COUNT(*)>1;
SELECT COUNT(*) AS invalid_count FROM silver
WHERE sale_id IS NULL OR store_id IS NULL OR amount IS NULL OR amount < 0;
SELECT COUNT(*) AS rows, SUM(amount) AS total FROM silver;
SELECT SUM(record_count) AS rows, SUM(total_amount) AS total FROM gold_daily;
-- Last two queries must match. Quarantine is separate from Silver.
-- Read audit in the notebook, and inspect the rejected records only with approved access.
