{{ config
(
    materialized = 'incremental',
    incremental_strategy = 'delete+insert',
    copy_grants=true,
    unique_key = ['date']
)
}}

-- Daily per-chain userop counts by called contract. App labels are joined
-- downstream so label changes apply without rebuilding this table.

SELECT
    DATE_TRUNC('day', BLOCK_TIME) AS DATE,
    CHAIN,
    CALLED_CONTRACT,
    COUNT(*) AS NUM_USEROPS,
    COUNT(OP_HASH) AS NUM_OPS
FROM {{ ref('erc4337_all_userops') }}
{% if is_incremental() %}
WHERE BLOCK_TIME >= DATE_TRUNC('day', CURRENT_DATE()) - INTERVAL '3 day'
{% endif %}
GROUP BY 1,2,3
