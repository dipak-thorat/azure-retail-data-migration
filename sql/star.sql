-- Local reporting mart. Keep immutable Silver and a soft-delete flag in the mart.
CREATE TABLE dim_store AS SELECT DISTINCT entity AS store_id FROM silver;
CREATE TABLE dim_product AS SELECT DISTINCT category AS product_category FROM silver;
CREATE TABLE fact_sales (
    sale_id TEXT PRIMARY KEY, store_id TEXT, product_category TEXT,
    business_date TEXT, amount_cents INTEGER NOT NULL CHECK(amount_cents>=0),
    deleted INTEGER NOT NULL DEFAULT 0 CHECK(deleted IN (0,1)),
    change_seq INTEGER NOT NULL DEFAULT 0
);
INSERT INTO fact_sales (sale_id,store_id,product_category,business_date,amount_cents)
SELECT id,entity,category,business_date,amount_cents FROM silver;
CREATE VIEW active_sales AS
SELECT f.* FROM fact_sales f JOIN dim_store s ON s.store_id=f.store_id
JOIN dim_product p ON p.product_category=f.product_category WHERE f.deleted=0;
CREATE TABLE applied_changes(seq INTEGER PRIMARY KEY, sale_id TEXT, operation TEXT, amount INTEGER);
