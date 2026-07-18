SELECT
    transaction_id,
    count() AS duplicate_count
FROM fact_wallet_transaction
GROUP BY transaction_id
HAVING count() > 1
ORDER BY duplicate_count DESC;