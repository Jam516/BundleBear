{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- All-time totals summed from the daily rollup instead of full scans.
-- NUM_SPONSORED_USEROPS / SPONSORED_GAS_USD already apply the
-- non-zero paymaster and NaN / outlier filters.

WITH seg AS (
SELECT 
CHAIN,
PAYMASTER_NAME,
SUM(NUM_SPONSORED_USEROPS) AS NUM_USEROPS,
SUM(SPONSORED_GAS_USD) AS GAS_SPENT
FROM {{ ref('erc4337_all_day_userops_rollup') }}
GROUP BY 1,2
HAVING SUM(NUM_SPONSORED_USEROPS) > 0
)

SELECT CHAIN, PAYMASTER_NAME, NUM_USEROPS, GAS_SPENT
FROM seg

UNION ALL
SELECT 
'all' AS CHAIN,
PAYMASTER_NAME,
SUM(NUM_USEROPS) AS NUM_USEROPS,
SUM(GAS_SPENT) AS GAS_SPENT
FROM seg
GROUP BY 1,2
