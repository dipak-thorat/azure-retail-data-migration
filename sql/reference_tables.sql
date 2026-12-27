-- Source owner only, after loading the synthetic sales snapshot.
CREATE TABLE dbo.stores (store_id VARCHAR(40) PRIMARY KEY);
CREATE TABLE dbo.products (product_category VARCHAR(40) PRIMARY KEY);
INSERT INTO dbo.stores SELECT DISTINCT store_id FROM dbo.sales WHERE store_id IS NOT NULL;
INSERT INTO dbo.products SELECT DISTINCT product_category FROM dbo.sales WHERE product_category IS NOT NULL;
