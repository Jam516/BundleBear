{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Pie chart: total USD wallet balance per quantum-safety category
-- (Exposed vs Bunker today; new safe categories appear automatically).

SELECT
    wallet_category AS CATEGORY,
    wallet_category_label AS CATEGORY_LABEL,
    is_safe AS IS_SAFE,
    SUM(usd_balance) AS USD_BALANCE,
    COUNT(*) AS NUM_WALLETS,
    SUM(usd_balance) / NULLIF(SUM(SUM(usd_balance)) OVER (), 0) AS PCT_BALANCE
FROM {{ ref('quantum_safe_wallet_balances') }}
GROUP BY 1, 2, 3
