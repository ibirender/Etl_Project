-- Average Order Value
-- Returns the average revenue per order across all transactions.
SELECT AVG(quantity * price) AS avg_order_value
FROM raw_amazon;
