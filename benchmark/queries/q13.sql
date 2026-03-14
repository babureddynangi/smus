-- Phase B | q13 | year=2024, category=travel, country IN (US,GB), ts >= 2024-06-01
SELECT
    country,
    category,
    DATE_TRUNC('month', ts)     AS month,
    COUNT(*)                    AS txn_count,
    ROUND(SUM(amount), 2)       AS total_amount
FROM transactions
WHERE year = 2024
  AND category = 'travel'
  AND country IN ('US', 'GB')
  AND ts >= TIMESTAMP '2024-06-01'
GROUP BY country, category, DATE_TRUNC('month', ts)
ORDER BY month;
