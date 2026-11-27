-- DuckDB: example analytical queries after generating data.
-- Run in DuckDB shell from the project root or with DuckDB Python API.
CREATE OR REPLACE VIEW orders AS SELECT * FROM read_csv_auto('data/silver/orders_clean.csv');
-- KPIs by region and category:
SELECT region, category, COUNT(*) AS paid_orders,
       SUM(quantity) AS units_sold,
       ROUND(SUM(net_kopeks) / 100.0, 2) AS revenue_rub
FROM orders
GROUP BY region, category
ORDER BY revenue_rub DESC;

-- Monthly trend:
SELECT year_month, COUNT(*) AS orders,
       ROUND(SUM(net_kopeks) / 100.0, 2) AS revenue_rub
FROM orders
GROUP BY year_month
ORDER BY year_month;
