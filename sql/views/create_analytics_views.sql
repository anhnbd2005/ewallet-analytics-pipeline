CREATE OR REPLACE VIEW vw_daily_transaction_summary AS
SELECT
    toDate(created_at) AS event_date,
    count() AS total_transactions,
    countIf(status = 'success') AS success_transactions,
    countIf(status = 'failed') AS failed_transactions,
    countIf(status = 'pending') AS pending_transactions,
    sumIf(amount, status = 'success') AS total_success_amount,
    round(countIf(status = 'failed') * 100.0 / count(), 2) AS failed_rate_percent
FROM fact_wallet_transaction
GROUP BY event_date
ORDER BY event_date;


CREATE OR REPLACE VIEW vw_transaction_type_summary AS
SELECT
    transaction_type,
    count() AS total_transactions,
    countIf(status = 'success') AS success_transactions,
    countIf(status = 'failed') AS failed_transactions,
    countIf(status = 'pending') AS pending_transactions,
    sumIf(amount, status = 'success') AS total_success_amount
FROM fact_wallet_transaction
GROUP BY transaction_type
ORDER BY total_transactions DESC;


CREATE OR REPLACE VIEW vw_status_summary AS
SELECT
    status,
    count() AS total_transactions,
    sum(amount) AS total_amount
FROM fact_wallet_transaction
GROUP BY status
ORDER BY total_transactions DESC;


CREATE OR REPLACE VIEW vw_wallet_activity_summary AS
SELECT
    wallet_id,
    count() AS total_transactions,
    countIf(status = 'success') AS success_transactions,
    countIf(status = 'failed') AS failed_transactions,
    countIf(status = 'pending') AS pending_transactions,
    sumIf(amount, status = 'success') AS total_success_amount
FROM fact_wallet_transaction
GROUP BY wallet_id
ORDER BY total_transactions DESC;


CREATE OR REPLACE VIEW vw_monthly_transaction_summary AS
SELECT
    toStartOfMonth(created_at) AS event_month,
    count() AS total_transactions,
    countIf(status = 'success') AS success_transactions,
    countIf(status = 'failed') AS failed_transactions,
    countIf(status = 'pending') AS pending_transactions,
    sumIf(amount, status = 'success') AS total_success_amount
FROM fact_wallet_transaction
GROUP BY event_month
ORDER BY event_month;


CREATE OR REPLACE VIEW vw_data_quality_events AS
SELECT
    toDate(created_at) AS quality_date,
    'accepted' AS record_result,
    CAST(NULL, 'Nullable(String)') AS error_reason
FROM fact_wallet_transaction

UNION ALL

SELECT
    coalesce(
        toDate(created_at),
        toDate(rejected_at)
    ) AS quality_date,
    'rejected' AS record_result,
    error_reason
FROM rejected_wallet_transaction;


CREATE OR REPLACE VIEW vw_data_quality_summary AS
SELECT
    toDate(rejected_at) AS event_date,
    error_reason,
    count() AS rejected_transactions
FROM rejected_wallet_transaction
GROUP BY
    event_date,
    error_reason
ORDER BY
    event_date,
    rejected_transactions DESC;


CREATE OR REPLACE VIEW vw_data_quality_rate AS
SELECT
    accepted.total_accepted,
    rejected.total_rejected,
    round(
        rejected.total_rejected * 100.0
        / (accepted.total_accepted + rejected.total_rejected),
        2
    ) AS rejected_rate_percent
FROM
(
    SELECT count() AS total_accepted
    FROM fact_wallet_transaction
) AS accepted
CROSS JOIN
(
    SELECT count() AS total_rejected
    FROM rejected_wallet_transaction
) AS rejected;
