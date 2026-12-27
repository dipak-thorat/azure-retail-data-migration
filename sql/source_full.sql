-- SOURCE OWNER ONLY: set up synthetic data in a sandbox, never run on a read-only client system.
CREATE TABLE dbo.sales (sale_id VARCHAR(40), store_id VARCHAR(40), product_category VARCHAR(40), business_date VARCHAR(10), amount VARCHAR(40), last_modified DATETIME2(6));
-- full: run full first, then incremental separately.
INSERT INTO dbo.sales VALUES ('S001', 'STORE01', 'Electronics', '2025-01-01', '100.00', '2025-01-01T09:00:00');
INSERT INTO dbo.sales VALUES ('S002', 'STORE02', 'Grocery', '2025-01-01', '40.50', '2025-01-01T10:00:00');
INSERT INTO dbo.sales VALUES ('S003', 'STORE01', 'Clothing', '2025-01-02', '75.25', '2025-01-02T09:00:00');
INSERT INTO dbo.sales VALUES ('S004', 'STORE03', 'Electronics', '2025-01-02', '200.00', '2025-01-02T10:00:00');
INSERT INTO dbo.sales VALUES ('S002', 'STORE02', 'Grocery', '2025-01-01', '40.50', '2025-01-01T10:00:00');
INSERT INTO dbo.sales VALUES ('S005', 'STORE02', 'Clothing', '2025-01-02', 'oops', '2025-01-02T11:00:00');
INSERT INTO dbo.sales VALUES ('S009', 'STORE04', 'Grocery', '2025-01-02', '16.49', '2025-01-02T12:00:00');
