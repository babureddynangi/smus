-- Phase A | q05 | year=2023, category IN (retail,food), amount > 1000
SELECT
    category,
    COUNT(*)                AS txn_count,
    ROUND(SUM(amount), 2)   AS total_amount,
    ROUND(AVG(amount), 2)   AS avg_amount
FROM transactions
WHERE year = 2023
  AND category IN ('retail', 'food')
  AND amount > 1000.0
GROUP BY category
ORDER BY total_amount DESC;
