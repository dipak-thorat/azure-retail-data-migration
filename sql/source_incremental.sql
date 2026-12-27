-- incremental: run full first, then incremental separately.
INSERT INTO dbo.sales VALUES ('S001', 'STORE01', 'Electronics', '2025-01-01', '125.00', '2025-01-03T09:00:00');
INSERT INTO dbo.sales VALUES ('S006', 'STORE02', 'Grocery', '2025-01-03', '30.00', '2025-01-03T10:00:00');
INSERT INTO dbo.sales VALUES ('S007', 'STORE03', 'Clothing', '2025-01-03', '60.00', '2025-01-03T10:30:00');
INSERT INTO dbo.sales VALUES ('S006', 'STORE02', 'Grocery', '2025-01-03', '30.00', '2025-01-03T10:00:00');
INSERT INTO dbo.sales VALUES ('S008', 'STORE03', 'Clothing', '2025-01-03', '-20.00', '2025-01-03T11:00:00');
INSERT INTO dbo.sales VALUES ('S005', 'STORE02', 'Clothing', '2025-01-02', '49.99', '2025-01-03T12:00:00');
