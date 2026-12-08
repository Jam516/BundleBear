{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- One row per EOA wallet holding a realizable token balance on the covered
-- chains, with its total USD balance across those chains, quantum-safety
-- category and balance bucket. Rolled up from quantum_safe_wallet_chain_balances
-- (see that model for the category rules) so the balances view is only scanned once.

WITH wallets AS (
    SELECT
        address,
        SUM(usd_balance) AS usd_balance,
        COUNT(*) AS num_chains,
        -- Category is cross-chain, so it is the same on every row of a wallet.
        ANY_VALUE(wallet_category) AS wallet_category,
        ANY_VALUE(wallet_category_label) AS wallet_category_label,
        ANY_VALUE(is_safe) AS is_safe
    FROM {{ ref('quantum_safe_wallet_chain_balances') }}
    GROUP BY 1
)

SELECT
    address,
    usd_balance,
    num_chains,
    wallet_category,
    wallet_category_label,
    is_safe,
    {{ quantum_safe_balance_bucket('usd_balance') }} AS balance_bucket,
    {{ quantum_safe_bucket_order('usd_balance') }} AS bucket_order
FROM wallets
