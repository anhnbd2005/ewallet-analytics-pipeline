CREATE TABLE IF NOT EXISTS rejected_wallet_transaction
(
    raw_payload String,

    transaction_id Nullable(String),
    wallet_id Nullable(String),
    transaction_type Nullable(String),
    amount Nullable(Float64),
    status Nullable(String),
    created_at Nullable(DateTime),
    ingested_at Nullable(DateTime),

    error_reason String,

    kafka_partition Int32,
    kafka_offset Int64,
    kafka_timestamp Nullable(DateTime),

    rejected_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (rejected_at, kafka_partition, kafka_offset);
