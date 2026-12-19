-- Reconstructed setup for a new, empty Azure SQL database.
IF SCHEMA_ID('retail') IS NULL EXEC('CREATE SCHEMA retail');
GO
CREATE TABLE retail.customers (
 customer_id INT PRIMARY KEY, name NVARCHAR(100) NOT NULL,
 city NVARCHAR(100) NOT NULL, modified_date DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);
CREATE TABLE retail.products (
 product_id INT PRIMARY KEY, name NVARCHAR(100) NOT NULL,
 category NVARCHAR(100) NOT NULL, price DECIMAL(8,2) NOT NULL
);
-- Stores schema is illustrative; original schema was not confirmed.
CREATE TABLE retail.stores (
 store_id INT PRIMARY KEY, name NVARCHAR(100) NOT NULL, city NVARCHAR(100) NOT NULL
);
-- Deliberately no customer/product FK or positive quantity constraint:
-- invalid source orders are retained for Silver quarantine testing.
CREATE TABLE retail.orders (
 order_id INT PRIMARY KEY, customer_id INT NOT NULL, product_id INT NOT NULL,
 quantity INT NOT NULL, order_date DATE NOT NULL,
 modified_date DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);
GO
