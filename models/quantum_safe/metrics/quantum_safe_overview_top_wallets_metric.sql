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
),

top_wallets AS (
    SELECT
        chain,
        ROW_NUMBER() OVER (PARTITION BY chain ORDER BY usd_balance DESC, address) AS wallet_rank,
        address,
        usd_balance,
        wallet_category,
        wallet_category_label
    FROM wallets
    QUALIFY wallet_rank <= 10
),

-- Entity label (e.g. "OKX 9") from Allium's identity table. Prefer the label
-- on the row's own chain; otherwise (and always for 'all') take one from any
-- covered chain, since the same key controls the address everywhere.
labels AS (
    SELECT
        t.chain,
        t.address,
        e.NAME AS label
    FROM top_wallets t
    JOIN {{ source('common_identity', 'entities') }} e
        ON e.ADDRESS = t.address
        AND e.CHAIN IN ({{ quantum_safe_chain_list() }})
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY t.chain, t.address
        ORDER BY IFF(e.CHAIN = t.chain, 0, 1), IFF(e.CHAIN = 'ethereum', 0, 1), e.CHAIN
    ) = 1
)

SELECT
    t.chain AS CHAIN,
    t.wallet_rank AS WALLET_RANK,
    t.address AS ADDRESS,
    l.label AS LABEL,
    t.usd_balance AS USD_BALANCE,
    t.wallet_category AS CATEGORY,
    t.wallet_category_label AS CATEGORY_LABEL
FROM top_wallets t
LEFT JOIN labels l
    ON l.chain = t.chain
    AND l.address = t.address
