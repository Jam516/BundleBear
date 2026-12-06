{{ config
(
    materialized = 'incremental',
    incremental_strategy = 'delete+insert',
    copy_grants=true,
    unique_key = ['date']
)
}}

-- Daily per-chain rollup of ERC4337_ALL_USEROPS by bundler and paymaster.
-- Additive metrics (counts, sums) for leaderboards and summary stats are read
-- from here instead of re-scanning the full userops history every day.
-- delete+insert on DATE replaces each recomputed day wholesale, so NULL
-- bundler/paymaster names can't produce duplicate rows.

SELECT
    DATE_TRUNC('day', BLOCK_TIME) AS DATE,
    CHAIN,
    BUNDLER_NAME,
    PAYMASTER_NAME,
    COUNT(*) AS NUM_USEROPS,
    COUNT_IF(
        PAYMASTER != '0x0000000000000000000000000000000000000000'
        AND ACTUALGASCOST_USD != 'NaN'
        AND ACTUALGASCOST_USD < 1000000000
    ) AS NUM_SPONSORED_USEROPS,
    SUM(CASE WHEN
        PAYMASTER != '0x0000000000000000000000000000000000000000'
        AND ACTUALGASCOST_USD != 'NaN'
        AND ACTUALGASCOST_USD < 1000000000
        THEN ACTUALGASCOST_USD END
    ) AS SPONSORED_GAS_USD
FROM {{ ref('erc4337_all_userops') }}
{% if is_incremental() %}
WHERE BLOCK_TIME >= DATE_TRUNC('day', CURRENT_DATE()) - INTERVAL '3 day'
{% endif %}
GROUP BY 1,2,3,4
