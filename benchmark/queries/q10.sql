-- Phase A | q10 | year=2023, category=entertainment, amount > 1000, status=completed
SELECT
    category,
    status,
    COUNT(*)                AS txn_count,
    ROUND(SUM(amount), 2)   AS total_amount,
    ROUND(AVG(amount), 2)   AS avg_amount
FROM transactions
WHERE year = 2023
  AND category = 'entertainment'
  AND amount > 1000.0
  AND status = 'completed'
GROUP BY category, status
ORDER BY total_amount DESC;
