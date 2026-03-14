-- Phase B | q17 | year=2024, category=travel, country=US, ts >= 2024-03-01, fraud_flag=false
SELECT
    country,
    category,
    DATE_TRUNC('month', ts)     AS month,
    COUNT(*)                    AS txn_count,
    ROUND(SUM(amount), 2)       AS total_amount
FROM transactions
WHERE year = 2024
  AND category = 'travel'
  AND country = 'US'
  AND ts >= TIMESTAMP '2024-03-01'
  AND fraud_flag = false
GROUP BY country, category, DATE_TRUNC('month', ts)
ORDER BY month;
