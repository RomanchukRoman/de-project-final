DELETE FROM student__dwh.global_metrics
WHERE date_update = '{ds}'::date;

INSERT INTO student__dwh.global_metrics (
    date_update,
    currency_from,
    amount_total,
    cnt_transactions,
    avg_transactions_per_account,
    cnt_accounts_make_transactions
)
WITH chargebacks AS (
    SELECT DISTINCT operation_id
    FROM student__staging.transactions
    WHERE status = 'chargeback'
),
done_ops AS (
    SELECT DISTINCT ON (t.operation_id)
        t.operation_id,
        t.account_number_from,
        t.currency_code,
        t.amount,
        t.transaction_dt
    FROM student__staging.transactions t
    LEFT JOIN chargebacks c
        ON t.operation_id = c.operation_id
    WHERE t.status = 'done'
      AND t.account_number_from >= 0
      AND t.transaction_dt >= '{ds}'::timestamp
      AND t.transaction_dt < ('{ds}'::date + INTERVAL '1 day')
      AND c.operation_id IS NULL
    ORDER BY t.operation_id, t.transaction_dt DESC
),
converted AS (
    SELECT
        d.transaction_dt::date AS date_update,
        d.currency_code AS currency_from,
        d.account_number_from,
        d.operation_id,
        ABS(d.amount) / 100.0 * CASE
            WHEN d.currency_code = 420 THEN 1
            ELSE cur.currency_with_div
        END AS amount_usd
    FROM done_ops d
    LEFT JOIN student__staging.currencies cur
        ON d.currency_code = cur.currency_code
       AND cur.currency_code_with = 420
       AND cur.date_update::date = d.transaction_dt::date
)
SELECT
    date_update,
    currency_from,
    ROUND(SUM(amount_usd)::numeric, 2) AS amount_total,
    COUNT(DISTINCT operation_id) AS cnt_transactions,
    ROUND(
        COUNT(DISTINCT operation_id)::numeric
        / NULLIF(COUNT(DISTINCT account_number_from), 0),
        4
    ) AS avg_transactions_per_account,
    COUNT(DISTINCT account_number_from) AS cnt_accounts_make_transactions
FROM converted
WHERE amount_usd IS NOT NULL
GROUP BY date_update, currency_from;
