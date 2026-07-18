SELECT
    toDate(created_at) AS summary_date,
    count() AS total_transactions,
    countIf(status = 'success') AS successful_transactions,
    countIf(status = 'failed') AS failed_transactions,
    sumIf(amount, status = 'success') AS total_success_amount,
    uniqExact(wallet_id) AS active_wallets
FROM fact_wallet_transaction
GROUP BY summary_date
ORDER BY summary_date;