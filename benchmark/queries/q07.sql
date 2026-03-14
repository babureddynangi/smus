-- Phase A | q07 | year=2023, category=entertainment, amount > 200
SELECT
    category,
    COUNT(*)                AS txn_count,
    ROUND(SUM(amount), 2)   AS total_amount,
    ROUND(AVG(amount), 2)   AS avg_amount
FROM transactions
WHERE year = 2023
  AND category = 'entertainment'
  AND amount > 200.0
GROUP BY category
ORDER BY total_amount DESC;
