
SELECT
    city,
    SUM(total_amount) AS total_sales,
    AVG(total_amount) AS avg_order_value
FROM sales_gold
GROUP BY city
ORDER BY total_sales DESC;
