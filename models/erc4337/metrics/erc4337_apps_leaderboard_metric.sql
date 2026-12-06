{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- Distinct senders come from ERC4337_ALL_APP_SENDERS (one row per
-- chain / contract / sender) and op counts from the daily app rollup,
-- instead of two full scans of ERC4337_ALL_USEROPS.

WITH senders AS (
    SELECT
    s.CHAIN,
    COALESCE(l.NAME, s.CALLED_CONTRACT) AS PROJECT,
    s.SENDER
    FROM {{ ref('erc4337_all_app_senders') }} s
    LEFT JOIN {{ ref('erc4337_labels_apps') }} l ON s.CALLED_CONTRACT = l.ADDRESS
)

, ops AS (
    SELECT
    r.CHAIN,
    COALESCE(l.NAME, r.CALLED_CONTRACT) AS PROJECT,
    SUM(r.NUM_OPS) AS NUM_OPS
    FROM {{ ref('erc4337_all_day_app_ops_rollup') }} r
    LEFT JOIN {{ ref('erc4337_labels_apps') }} l ON r.CALLED_CONTRACT = l.ADDRESS
    GROUP BY 1,2
)

, seg AS (
    SELECT 
    s.CHAIN,
    s.PROJECT,
    s.NUM_UNIQUE_SENDERS,
    o.NUM_OPS,
    ROW_NUMBER() OVER (PARTITION BY s.CHAIN ORDER BY s.NUM_UNIQUE_SENDERS DESC, s.PROJECT) as rank
    FROM (
        SELECT CHAIN, PROJECT, COUNT(DISTINCT SENDER) AS NUM_UNIQUE_SENDERS
        FROM senders
        GROUP BY 1,2
    ) s
    LEFT JOIN ops o ON o.CHAIN = s.CHAIN AND EQUAL_NULL(o.PROJECT, s.PROJECT)
)

, agg AS (
    SELECT 
    s.PROJECT,
    s.NUM_UNIQUE_SENDERS,
    o.NUM_OPS,
    ROW_NUMBER() OVER (ORDER BY s.NUM_UNIQUE_SENDERS DESC, s.PROJECT) as rank
    FROM (
        SELECT PROJECT, COUNT(DISTINCT SENDER) AS NUM_UNIQUE_SENDERS
        FROM senders
        GROUP BY 1
    ) s
    LEFT JOIN (
        SELECT PROJECT, SUM(NUM_OPS) AS NUM_OPS FROM ops GROUP BY 1
    ) o ON EQUAL_NULL(o.PROJECT, s.PROJECT)
)

SELECT 
'all' AS CHAIN,
PROJECT,
NUM_UNIQUE_SENDERS,
NUM_OPS
FROM agg
WHERE rank <= 10

union all

SELECT 
CHAIN,
PROJECT,
NUM_UNIQUE_SENDERS,
NUM_OPS
FROM seg
WHERE rank <= 10
