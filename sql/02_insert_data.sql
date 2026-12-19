-- Final-state sample fixture; run once on empty tables.
-- This does not recreate historical SCD versions or ingestion history.
SET XACT_ABORT ON;
BEGIN TRANSACTION;
INSERT INTO retail.customers (customer_id,name,city) VALUES
(1,'Asha','Gurgaon'),(2,'Ravi','Noida'),(3,'Meena','Pune'),(4,'Kiran','Jaipur'),(5,'Divya','Mumbai');
INSERT INTO retail.products (product_id,name,category,price) VALUES
(101,'Fresh Milk 1L','Dairy',60),(102,'Curd 500g','Dairy',40),(103,'Paneer 200g','Dairy',90),(104,'Ghee 1L','Dairy',550),(105,'Butter 100g','Dairy',58);
-- Illustrative store fixture; not an export of the original store data.
INSERT INTO retail.stores (store_id,name,city) VALUES (1,'Sample Store','Delhi');
INSERT INTO retail.orders (order_id,customer_id,product_id,quantity,order_date) VALUES
(1,1,101,2,'2026-11-01'),(2,2,102,6,'2026-11-01'),
(3,1,103,1,'2026-11-02'),(4,3,104,1,'2026-11-02'),
(5,4,101,3,'2026-11-03'),(6,5,105,2,'2026-11-03'),
(7,2,103,2,'2026-11-04'),(8,3,101,4,'2026-11-04'),
(9,99,101,0,'2026-11-04'),(10,1,102,3,'2026-11-05'),
(11,4,104,1,'2026-11-05'),(12,1,101,-3,'2026-11-06');
COMMIT;
-- Expected: 10 valid orders, 25 units, revenue 2386; 2 invalid orders.
SELECT COUNT(*) AS valid_orders,SUM(o.quantity) AS units,SUM(o.quantity*p.price) AS revenue
FROM retail.orders o JOIN retail.customers c ON c.customer_id=o.customer_id
JOIN retail.products p ON p.product_id=o.product_id WHERE o.quantity>0;
