{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Top 5 apps by userops per day / week / month, per chain and across all
-- chains. Op counts are additive, so this reads the small daily app rollup
-- instead of scanning 6 months of ERC4337_ALL_USEROPS six times.

{% set timeframes = ['day', 'week', 'month'] %}

WITH daily AS (
    SELECT
    r.DATE,
    r.CHAIN,
    COALESCE(l.NAME, r.CALLED_CONTRACT) AS PROJECT,
    r.NUM_USEROPS
    FROM {{ ref('erc4337_all_day_app_ops_rollup') }} r
    LEFT JOIN {{ ref('erc4337_labels_apps') }} l ON r.CALLED_CONTRACT = l.ADDRESS
    WHERE r.DATE >= DATE_TRUNC('month', CURRENT_DATE()) - INTERVAL '6 months'
)

{% for tf in timeframes %}
, {{ tf }}_seg_ranked AS (
    SELECT
    DATE_TRUNC('{{ tf }}', DATE) AS DATE,
    CHAIN,
    PROJECT,
    SUM(NUM_USEROPS) AS NUM_OPS,
    ROW_NUMBER() OVER(PARTITION BY DATE_TRUNC('{{ tf }}', DATE), CHAIN ORDER BY SUM(NUM_USEROPS) DESC, PROJECT) AS RN
    FROM daily
    GROUP BY 1, 2, 3
)

, {{ tf }}_agg_ranked AS (
    SELECT
    DATE_TRUNC('{{ tf }}', DATE) AS DATE,
    PROJECT,
    SUM(NUM_USEROPS) AS NUM_OPS,
    ROW_NUMBER() OVER(PARTITION BY DATE_TRUNC('{{ tf }}', DATE) ORDER BY SUM(NUM_USEROPS) DESC, PROJECT) AS RN
    FROM daily
    GROUP BY 1, 2
)

, {{ tf }}_metrics AS (
    SELECT
    TO_VARCHAR(DATE, 'YYYY-MM-DD') AS DATE,
    CHAIN,
    '{{ tf }}' AS TIMEFRAME,
    CASE WHEN RN <= 5 THEN PROJECT ELSE 'Other' END AS PROJECT,
    SUM(NUM_OPS) AS NUM_OPS
    FROM {{ tf }}_seg_ranked
    GROUP BY 1, 2, 3, 4

    UNION ALL
    SELECT
    TO_VARCHAR(DATE, 'YYYY-MM-DD') AS DATE,
    'all' AS CHAIN,
    '{{ tf }}' AS TIMEFRAME,
    CASE WHEN RN <= 5 THEN PROJECT ELSE 'Other' END AS PROJECT,
    SUM(NUM_OPS) AS NUM_OPS
    FROM {{ tf }}_agg_ranked
    GROUP BY 1, 2, 3, 4
)
{% endfor %}

{% for tf in timeframes %}
SELECT
DATE,
TIMEFRAME,
CHAIN,
PROJECT,
NUM_OPS
FROM {{ tf }}_metrics
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
