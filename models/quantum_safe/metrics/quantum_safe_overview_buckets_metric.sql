{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Table: for each wallet balance bucket, how much of the balance is in safe
-- wallets vs exposed wallets, and what share of all safe balance sits in that
-- bucket.
-- One set of rows per CHAIN: 'all' buckets wallets by their total balance
-- across the covered chains; each chain in quantum_safe_chains() buckets them
-- by their balance on that chain only. Categories are cross-chain in every view.
--   SAFE_PCT          = safe USD in bucket / total USD in bucket
--   EXPOSED_PCT       = exposed USD in bucket / total USD in bucket
--   SHARE_OF_SAFE_PCT = safe USD in bucket / safe USD across all buckets of the chain

WITH wallets AS (
    SELECT 'all' AS chain, balance_bucket, bucket_order, is_safe, usd_balance
    FROM {{ ref('quantum_safe_wallet_balances') }}

    UNION ALL

    SELECT chain, balance_bucket, bucket_order, is_safe, usd_balance
    FROM {{ ref('quantum_safe_wallet_chain_balances') }}
),

buckets AS (
    SELECT
        chain,
        balance_bucket,
        bucket_order,
        SUM(usd_balance) AS total_usd,
        SUM(IFF(is_safe, usd_balance, 0)) AS safe_usd,
        SUM(IFF(is_safe, 0, usd_balance)) AS exposed_usd,
        COUNT(*) AS num_wallets,
        COUNT_IF(is_safe) AS num_safe_wallets
    FROM wallets
    GROUP BY 1, 2, 3
)

SELECT
    chain AS CHAIN,
    balance_bucket AS BALANCE_BUCKET,
    bucket_order AS BUCKET_ORDER,
    total_usd AS TOTAL_USD,
    safe_usd AS SAFE_USD,
    exposed_usd AS EXPOSED_USD,
    num_wallets AS NUM_WALLETS,
    num_safe_wallets AS NUM_SAFE_WALLETS,
    safe_usd / NULLIF(total_usd, 0) AS SAFE_PCT,
    exposed_usd / NULLIF(total_usd, 0) AS EXPOSED_PCT,
    safe_usd / NULLIF(SUM(safe_usd) OVER (PARTITION BY chain), 0) AS SHARE_OF_SAFE_PCT
FROM buckets
