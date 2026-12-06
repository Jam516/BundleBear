{{ config
(
    materialized = 'incremental',
    incremental_strategy = 'delete+insert',
    copy_grants=true,
    unique_key = ['date', 'timeframe', 'chain'],
    post_hook = "DELETE FROM {{ this }} WHERE DATE < TO_VARCHAR(DATE_TRUNC('month', CURRENT_DATE()) - INTERVAL '6 months', 'YYYY-MM-DD')"
)
}}

-- Top 5 apps by distinct senders per day / week / month, per chain and
-- across all chains. Distinct counts don't add up across periods, so each
-- run recomputes only the periods that can still change (those touching
-- the last 3 days, matching the upstream 3-day lookback) and replaces them
-- wholesale. delete+insert on (date, timeframe, chain) also removes apps
-- that drop out of a period's top 5, which a MERGE on project would leave
-- behind. The post_hook keeps the table at the same 6-month window the
-- full-rebuild version had.

{% set timeframes = ['day', 'week', 'month'] %}

WITH
{% for tf in timeframes %}
{{ tf }}_userops AS (
    SELECT
    DATE_TRUNC('{{ tf }}', u.BLOCK_TIME) AS DATE,
    u.CHAIN,
    COALESCE(l.NAME, u.CALLED_CONTRACT) AS PROJECT,
    u.SENDER
    FROM {{ ref('erc4337_all_userops') }} u
    LEFT JOIN {{ ref('erc4337_labels_apps') }} l ON u.CALLED_CONTRACT = l.ADDRESS
    {% if is_incremental() %}
    WHERE u.BLOCK_TIME >= DATE_TRUNC('{{ tf }}', DATEADD('day', -3, CURRENT_DATE()))
    {% else %}
    WHERE u.BLOCK_TIME > DATE_TRUNC('month', CURRENT_DATE()) - INTERVAL '6 months'
    {% endif %}
)

, {{ tf }}_seg_ranked AS (
    SELECT
    DATE,
    CHAIN,
    PROJECT,
    COUNT(DISTINCT SENDER) AS NUM_UNIQUE_SENDERS,
    ROW_NUMBER() OVER(PARTITION BY DATE, CHAIN ORDER BY COUNT(DISTINCT SENDER) DESC, PROJECT) AS RN
    FROM {{ tf }}_userops
    GROUP BY 1, 2, 3
)

, {{ tf }}_agg_ranked AS (
    SELECT
    DATE,
    PROJECT,
    COUNT(DISTINCT SENDER) AS NUM_UNIQUE_SENDERS,
    ROW_NUMBER() OVER(PARTITION BY DATE ORDER BY COUNT(DISTINCT SENDER) DESC, PROJECT) AS RN
    FROM {{ tf }}_userops
    GROUP BY 1, 2
)

, {{ tf }}_metrics AS (
    SELECT
    TO_VARCHAR(DATE, 'YYYY-MM-DD') AS DATE,
    CHAIN,
    '{{ tf }}' AS TIMEFRAME,
    CASE WHEN RN <= 5 THEN PROJECT ELSE 'Other' END AS PROJECT,
    SUM(NUM_UNIQUE_SENDERS) AS NUM_UNIQUE_SENDERS
    FROM {{ tf }}_seg_ranked
    GROUP BY 1, 2, 3, 4

    UNION ALL
    SELECT
    TO_VARCHAR(DATE, 'YYYY-MM-DD') AS DATE,
    'all' AS CHAIN,
    '{{ tf }}' AS TIMEFRAME,
    CASE WHEN RN <= 5 THEN PROJECT ELSE 'Other' END AS PROJECT,
    SUM(NUM_UNIQUE_SENDERS) AS NUM_UNIQUE_SENDERS
    FROM {{ tf }}_agg_ranked
    GROUP BY 1, 2, 3, 4
)
{% if not loop.last %},{% endif %}
{% endfor %}

{% for tf in timeframes %}
SELECT
DATE,
TIMEFRAME,
CHAIN,
PROJECT,
NUM_UNIQUE_SENDERS
FROM {{ tf }}_metrics
{% if not loop.last %}
UNION ALL
{% endif %}
{% endfor %}
