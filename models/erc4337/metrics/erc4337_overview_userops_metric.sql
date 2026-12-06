{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Rolled up from the daily per-chain rollup instead of scanning
-- 24 months of ERC4337_ALL_USEROPS three times.

{% set timeframes = ['day', 'week', 'month'] %}

{% for tf in timeframes %}
SELECT
TO_VARCHAR(DATE_TRUNC('{{ tf }}', DATE), 'YYYY-MM-DD') AS DATE,
'{{ tf }}' AS TIMEFRAME,
CHAIN,
SUM(NUM_USEROPS) AS NUM_USEROPS
FROM {{ ref('erc4337_all_day_userops_rollup') }}
WHERE DATE >= DATE_TRUNC('month', CURRENT_DATE()) - INTERVAL '24 months'
GROUP BY 1,2,3
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
