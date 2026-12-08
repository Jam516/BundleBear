{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Table: the 10 quantum-safe wallets (IS_SAFE, today the Bunkers) holding the
-- most USD balance.
-- One set of rows per CHAIN: 'all' ranks wallets by their total balance across
-- the covered chains; each chain in quantum_safe_chains() ranks them by their
-- balance on that chain only. Safety is cross-chain in every view.
-- Reads the two wallet tables only, so it can be rebuilt on its own
-- (dbt build -s quantum_safe_overview_top_wallets_metric) without the
-- expensive balances scan.

WITH wallets AS (
    SELECT 'all' AS chain, address, usd_balance, wallet_category, wallet_category_label
    FROM {{ ref('quantum_safe_wallet_balances') }}
    WHERE is_safe

    UNION ALL

    SELECT chain, address, usd_balance, wallet_category, wallet_category_label
    FROM {{ ref('quantum_safe_wallet_chain_balances') }}
    WHERE is_safe
)

SELECT
    chain AS CHAIN,
    ROW_NUMBER() OVER (PARTITION BY chain ORDER BY usd_balance DESC, address) AS WALLET_RANK,
    address AS ADDRESS,
    usd_balance AS USD_BALANCE,
    wallet_category AS CATEGORY,
    wallet_category_label AS CATEGORY_LABEL
FROM wallets
QUALIFY WALLET_RANK <= 10
