SELECT
    wallet_id,
    count() AS transaction_count,
    countIf(status = 'success') AS successful_transaction_count,
    sumIf(amount, status = 'success') AS total_success_amount
FROM fact_wallet_transaction
GROUP BY wallet_id
ORDER BY transaction_count DESC
LIMIT 10;