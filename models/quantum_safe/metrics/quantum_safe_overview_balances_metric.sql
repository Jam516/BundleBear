{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Pie chart: total USD wallet balance per quantum-safety category
-- (Exposed vs Bunker today; new safe categories appear automatically).
-- One set of rows per CHAIN: 'all' (balances summed across the covered chains)
-- plus each chain in quantum_safe_chains() (only the balance held on that chain).
-- Categories are cross-chain in every view: a wallet exposed on one chain is
-- counted as exposed on all of them.

WITH wallets AS (
    SELECT 'all' AS chain, wallet_category, wallet_category_label, is_safe, usd_balance
    FROM {{ ref('quantum_safe_wallet_balances') }}

    UNION ALL

    SELECT chain, wallet_category, wallet_category_label, is_safe, usd_balance
    FROM {{ ref('quantum_safe_wallet_chain_balances') }}
)

SELECT
    chain AS CHAIN,
    wallet_category AS CATEGORY,
    wallet_category_label AS CATEGORY_LABEL,
    is_safe AS IS_SAFE,
    SUM(usd_balance) AS USD_BALANCE,
    COUNT(*) AS NUM_WALLETS,
    SUM(usd_balance) / NULLIF(SUM(SUM(usd_balance)) OVER (PARTITION BY chain), 0) AS PCT_BALANCE
FROM wallets
GROUP BY 1, 2, 3, 4
