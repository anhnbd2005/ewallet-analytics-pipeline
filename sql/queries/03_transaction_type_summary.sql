SELECT
    transaction_type,
    count() AS total_transactions,
    countIf(status = 'success') AS successful_transactions,
    sumIf(amount, status = 'success') AS total_success_amount
FROM fact_wallet_transaction
GROUP BY transaction_type
ORDER BY total_transactions DESC;