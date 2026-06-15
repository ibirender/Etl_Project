-- Total Orders Per Day
-- Count of orders placed each day.
SELECT
    order_date,
    COUNT(*) AS total_orders
FROM raw_amazon
GROUP BY order_date
ORDER BY order_date;
