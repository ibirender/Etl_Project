-- Least Selling 5 Products
-- Bottom 5 products by total revenue generated.
SELECT
    product,
    ROUND(SUM(quantity * price), 2) AS total_revenue,
    SUM(quantity) AS total_units_sold
FROM raw_amazon
GROUP BY product
ORDER BY total_revenue ASC
LIMIT 5;
