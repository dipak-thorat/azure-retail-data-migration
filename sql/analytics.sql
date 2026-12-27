-- Standard SQL for the Gold reporting table.
SELECT business_date, product_category, record_count, total_amount
FROM gold_daily
ORDER BY business_date, product_category;
SELECT product_category, SUM(total_amount) AS category_total, SUM(record_count) AS records
FROM gold_daily GROUP BY product_category ORDER BY category_total DESC, product_category;
