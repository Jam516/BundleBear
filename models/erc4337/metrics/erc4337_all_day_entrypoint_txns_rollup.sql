{{ config
(
    materialized = 'incremental',
    incremental_strategy = 'delete+insert',
    copy_grants=true,
    unique_key = ['date']
)
}}

-- Daily per-chain rollup of ERC4337_ALL_ENTRYPOINT_TRANSACTIONS by bundler.
-- NUM_TXNS counts every bundle; NUM_TXNS_WITH_REVENUE / REVENUE apply the
-- same NaN / outlier filter the bundler leaderboard has always used.

SELECT
    DATE_TRUNC('day', BLOCK_TIME) AS DATE,
    CHAIN,
    BUNDLER_NAME,
    COUNT(*) AS NUM_TXNS,
    COUNT_IF(
        BUNDLER_REVENUE_USD != 'NaN'
        AND BUNDLER_REVENUE_USD < 1000000000
    ) AS NUM_TXNS_WITH_REVENUE,
    SUM(CASE WHEN
        BUNDLER_REVENUE_USD != 'NaN'
        AND BUNDLER_REVENUE_USD < 1000000000
        THEN BUNDLER_REVENUE_USD END
    ) AS REVENUE
FROM {{ ref('erc4337_all_entrypoint_transactions') }}
{% if is_incremental() %}
WHERE BLOCK_TIME >= DATE_TRUNC('day', CURRENT_DATE()) - INTERVAL '3 day'
{% endif %}
GROUP BY 1,2,3
