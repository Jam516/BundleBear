{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Built from the daily rollups and the first-userop table instead of
-- full scans of ERC4337_ALL_USEROPS / ERC4337_ALL_ENTRYPOINT_TRANSACTIONS.

WITH userops AS (
    SELECT
    CHAIN,
    SUM(NUM_USEROPS) AS NUM_USEROPS,
    SUM(NUM_SPONSORED_USEROPS) AS NUM_SPONSORED_USEROPS,
    SUM(SPONSORED_GAS_USD) AS SPONSORED_GAS_USD
    FROM {{ ref('erc4337_all_day_userops_rollup') }}
    GROUP BY 1
)

, userops_stats AS (
    SELECT CHAIN, NUM_USEROPS FROM userops

    UNION ALL
    SELECT 'all' AS CHAIN, SUM(NUM_USEROPS) FROM userops
)

, accounts AS (
    -- one row per (chain, sender), so COUNT(*) = distinct senders per chain
    SELECT
    CHAIN,
    COUNT(*) AS NUM_ACCOUNTS
    FROM {{ ref('erc4337_all_first_userops') }}
    GROUP BY 1

    UNION ALL
    SELECT
    'all' AS CHAIN,
    COUNT(DISTINCT SENDER) AS NUM_ACCOUNTS
    FROM {{ ref('erc4337_all_first_userops') }}
)

, txns AS (
    SELECT
    CHAIN,
    SUM(NUM_TXNS) AS NUM_TXNS
    FROM {{ ref('erc4337_all_day_entrypoint_txns_rollup') }}
    GROUP BY 1

    UNION ALL
    SELECT
    'all' AS CHAIN,
    SUM(NUM_TXNS) AS NUM_TXNS
    FROM {{ ref('erc4337_all_day_entrypoint_txns_rollup') }}
)

, paymaster_spend AS (
    SELECT
    CHAIN,
    ROUND(SPONSORED_GAS_USD) AS GAS_SPENT
    FROM userops
    WHERE NUM_SPONSORED_USEROPS > 0

    UNION ALL
    SELECT
    'all' AS CHAIN,
    ROUND(SUM(SPONSORED_GAS_USD)) AS GAS_SPENT
    FROM userops
    WHERE NUM_SPONSORED_USEROPS > 0
)

SELECT
    u.CHAIN,
    u.NUM_USEROPS,
    a.NUM_ACCOUNTS,
    t.NUM_TXNS,
    p.GAS_SPENT
FROM userops_stats u
INNER JOIN accounts a ON u.CHAIN = a.CHAIN
INNER JOIN txns t ON u.CHAIN = t.CHAIN
INNER JOIN paymaster_spend p ON u.CHAIN = p.CHAIN
