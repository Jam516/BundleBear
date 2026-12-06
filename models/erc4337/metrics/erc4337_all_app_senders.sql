{{ config
(
    materialized = 'incremental',
    incremental_strategy = 'append',
    copy_grants=true
)
}}

-- One row per (chain, called contract, sender), with the first time that
-- sender called that contract. Insert-only: each run adds pairs seen in the
-- last few days that aren't already in the table. Lets the apps leaderboard
-- count all-time distinct senders without scanning every userop.

SELECT
    u.CHAIN,
    u.CALLED_CONTRACT,
    u.SENDER,
    MIN(u.BLOCK_TIME) AS FIRST_BLOCK_TIME
FROM {{ ref('erc4337_all_userops') }} u
{% if is_incremental() %}
WHERE u.BLOCK_TIME >= DATE_TRUNC('day', CURRENT_DATE()) - INTERVAL '3 day'
AND NOT EXISTS (
    SELECT 1 FROM {{ this }} t
    WHERE t.CHAIN = u.CHAIN
    AND t.SENDER = u.SENDER
    AND EQUAL_NULL(t.CALLED_CONTRACT, u.CALLED_CONTRACT)
)
{% endif %}
GROUP BY 1,2,3
