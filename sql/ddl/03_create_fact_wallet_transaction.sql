CREATE TABLE IF NOT EXISTS fact_wallet_transaction
(
    transaction_id String,
    wallet_id String,
    transaction_type String,
    amount Decimal(18, 2),
    status String,
    created_at DateTime,
    ingested_at DateTime
)
ENGINE = MergeTree
ORDER BY (wallet_id, created_at, transaction_id);
