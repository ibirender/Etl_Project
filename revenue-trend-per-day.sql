-- Revenue Trend Per Day
-- Daily revenue time-series for trend analysis.
SELECT
    CAST(order_date AS DATE) AS order_date,
    ROUND(SUM(quantity * price), 2) AS daily_revenue,
    COUNT(*) AS total_orders
FROM raw_amazon
GROUP BY CAST(order_date AS DATE)
ORDER BY order_date;
