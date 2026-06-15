-- Category-wise Revenue
-- Returns total revenue for each product category, sorted highest first.
SELECT
    category,
    ROUND(SUM(quantity * price), 2) AS revenue
FROM raw_amazon
GROUP BY category
ORDER BY revenue DESC;
