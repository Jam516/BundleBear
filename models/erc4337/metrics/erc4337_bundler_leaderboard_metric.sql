{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- All-time totals summed from the daily rollups instead of full scans.

WITH txns AS (
SELECT 
BUNDLER_NAME,
CHAIN,
SUM(NUM_TXNS_WITH_REVENUE) AS NUM_TXNS,
SUM(REVENUE) AS REVENUE
FROM {{ ref('erc4337_all_day_entrypoint_txns_rollup') }}
GROUP BY 1,2
HAVING SUM(NUM_TXNS_WITH_REVENUE) > 0
),

usops AS (
SELECT 
BUNDLER_NAME,
CHAIN,
SUM(NUM_USEROPS) AS NUM_USEROPS
FROM {{ ref('erc4337_all_day_userops_rollup') }}
GROUP BY 1,2
)

SELECT 
t.BUNDLER_NAME,
t.CHAIN,
NUM_USEROPS,
NUM_TXNS,
REVENUE
FROM txns t
INNER JOIN usops u 
ON u.BUNDLER_NAME = t.BUNDLER_NAME
AND u.CHAIN = t.CHAIN

UNION ALL 
SELECT 
t.BUNDLER_NAME,
'all' AS CHAIN,
SUM(NUM_USEROPS) AS NUM_USEROPS,
SUM(NUM_TXNS) AS NUM_TXNS,
SUM(REVENUE) AS REVENUE
FROM txns t
INNER JOIN usops u 
ON u.BUNDLER_NAME = t.BUNDLER_NAME
AND u.CHAIN = t.CHAIN
group by 1,2
