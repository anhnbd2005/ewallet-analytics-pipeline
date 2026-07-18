SELECT *
FROM fact_wallet_transaction
WHERE transaction_id IS NULL
   OR wallet_id IS NULL
   OR transaction_type IS NULL
   OR status IS NULL
   OR created_at IS NULL;