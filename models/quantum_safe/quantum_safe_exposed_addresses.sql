{{ config
(
    materialized = 'incremental',
    copy_grants=true,
    incremental_strategy = 'append',
    cluster_by = ['address']
)
}}

-- Every address whose secp256k1 public key has been revealed onchain on one of
-- the covered chains. A public key is revealed when the address:
--   1. sends a transaction (it is recoverable from the tx signature), or
--   2. signs an EIP-7702 authorization (recoverable from the authorization
--      signature, even when someone else sponsors the set code transaction).
-- Addresses NOT in this table are candidate "bunkers".
-- One row per address with the first time its key was exposed. The incremental
-- run only appends addresses that are not already in the table.

WITH new_exposures AS (
    SELECT
        t.FROM_ADDRESS AS address,
        t.CHAIN AS chain,
        t.BLOCK_TIMESTAMP AS block_time
    FROM {{ source('crosschain_raw', 'transactions') }} t
    WHERE t.CHAIN IN ({{ quantum_safe_chain_list() }})
    {% if is_incremental() %}
    AND t.BLOCK_TIMESTAMP >= CURRENT_DATE() - interval '3 day'
    {% endif %}

    UNION ALL

    SELECT
        a.value:authority::STRING AS address,
        t.CHAIN AS chain,
        t.BLOCK_TIMESTAMP AS block_time
    FROM {{ source('crosschain_raw', 'transactions') }} t,
        LATERAL FLATTEN(input => t.AUTHORIZATION_LIST) a
    WHERE t.CHAIN IN ({{ quantum_safe_chain_list() }})
    AND t.TRANSACTION_TYPE = 4
    AND ARRAY_SIZE(t.AUTHORIZATION_LIST) > 0
    AND a.value:authority IS NOT NULL
    {% if is_incremental() %}
    AND t.BLOCK_TIMESTAMP >= CURRENT_DATE() - interval '3 day'
    {% endif %}
),

first_exposure AS (
    SELECT
        LOWER(address) AS address,
        MIN(block_time) AS first_exposed_time,
        MIN_BY(chain, block_time) AS first_exposed_chain
    FROM new_exposures
    WHERE address IS NOT NULL
    GROUP BY 1
)

SELECT
    f.address,
    f.first_exposed_time,
    f.first_exposed_chain
FROM first_exposure f
{% if is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1 FROM {{ this }} e WHERE e.address = f.address
)
{% endif %}
