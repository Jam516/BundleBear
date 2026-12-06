{{ config(
    materialized = 'incremental',
    incremental_strategy = 'append',
    copy_grants=true
) }}

-- First userop of every (chain, sender). Insert-only: each run only looks at
-- recent userops and adds senders that aren't in the table yet, instead of
-- ranking the full userops history every day.

SELECT
    u.SENDER,
    u.CHAIN,
    u.BLOCK_TIME,
    u.CALLED_CONTRACT,
    u.OP_HASH
FROM {{ ref('erc4337_all_userops') }} u
{% if is_incremental() %}
WHERE u.BLOCK_TIME >= DATE_TRUNC('day', CURRENT_DATE()) - INTERVAL '3 day'
AND NOT EXISTS (
    SELECT 1 FROM {{ this }} t
    WHERE t.CHAIN = u.CHAIN
    AND t.SENDER = u.SENDER
)
{% endif %}
QUALIFY ROW_NUMBER() OVER (PARTITION BY u.CHAIN, u.SENDER ORDER BY u.BLOCK_TIME ASC) = 1
