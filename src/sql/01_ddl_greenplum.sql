CREATE SCHEMA IF NOT EXISTS student__staging;
CREATE SCHEMA IF NOT EXISTS student__dwh;

CREATE TABLE IF NOT EXISTS student__staging.transactions (
    operation_id VARCHAR(60),
    account_number_from INTEGER,
    account_number_to INTEGER,
    currency_code INTEGER,
    country VARCHAR(30),
    status VARCHAR(30),
    transaction_type VARCHAR(30),
    amount INTEGER,
    transaction_dt TIMESTAMP
)
DISTRIBUTED BY (currency_code);

CREATE TABLE IF NOT EXISTS student__staging.currencies (
    date_update TIMESTAMP,
    currency_code INTEGER,
    currency_code_with INTEGER,
    currency_with_div NUMERIC(5, 3)
)
DISTRIBUTED REPLICATED;

CREATE TABLE IF NOT EXISTS student__dwh.global_metrics (
    date_update DATE,
    currency_from INTEGER,
    amount_total NUMERIC(18, 2),
    cnt_transactions INTEGER,
    avg_transactions_per_account NUMERIC(18, 4),
    cnt_accounts_make_transactions INTEGER
)
DISTRIBUTED BY (currency_from);
