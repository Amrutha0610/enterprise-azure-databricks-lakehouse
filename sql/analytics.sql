-- Revenue and discount by country
SELECT country,
       SUM(units)                                                AS units,
       SUM(net_revenue)                                          AS net_revenue,
       ROUND(100 * SUM(discount_amount) / SUM(gross_revenue), 2) AS discount_pct
FROM gold_daily_sales
GROUP BY country
ORDER BY net_revenue DESC;

-- Daily net revenue with the change from the previous day
WITH daily AS (
    SELECT order_date, SUM(net_revenue) AS net_revenue
    FROM gold_daily_sales
    GROUP BY order_date
)
SELECT order_date,
       net_revenue,
       net_revenue - LAG(net_revenue) OVER (ORDER BY order_date) AS change
FROM daily
ORDER BY order_date;

-- Top three products per category by net revenue
WITH totals AS (
    SELECT category, product_name, SUM(units) AS units, SUM(net_revenue) AS net_revenue
    FROM gold_product_performance
    GROUP BY category, product_name
), ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY category ORDER BY net_revenue DESC) AS position
    FROM totals
)
SELECT category, position, product_name, units, net_revenue
FROM ranked
WHERE position <= 3
ORDER BY category, position;

-- Customer value by segment
SELECT segment,
       COUNT(*)                                    AS customers,
       SUM(net_revenue)                            AS net_revenue,
       ROUND(SUM(net_revenue) / SUM(orders), 2)    AS avg_order_value,
       SUM(CASE WHEN orders > 1 THEN 1 ELSE 0 END) AS repeat_customers
FROM gold_customer_value
GROUP BY segment
ORDER BY net_revenue DESC;
