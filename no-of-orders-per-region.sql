-- Number of Orders Per Region
-- Geographic distribution of order volume.
SELECT
    region,
    COUNT(*) AS order_count
FROM raw_amazon
GROUP BY region
ORDER BY order_count DESC;
