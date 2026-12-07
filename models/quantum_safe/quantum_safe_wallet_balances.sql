{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- One row per EOA wallet holding a realizable token balance on the covered
-- chains, with its total USD balance, quantum-safety category and balance bucket.
--
-- Wallet categories, in priority order (first match wins):
--   bunker  - has never sent a transaction or signed an EIP-7702 authorization
--             on any covered chain, so its public key is most likely not exposed.
--   exposed - public key is onchain; no protection if elliptic curve
--             cryptography is broken.
-- To add a new safe category (e.g. wallets migrated to post-quantum signatures
-- via EIP-8141 + ML-DSA/SLH-DSA/FN-DSA precompiles), add a CTE with the
-- protected addresses, LEFT JOIN it below and add a CASE branch ABOVE 'exposed'
-- in both wallet_category and wallet_category_label. Downstream metrics pick it
-- up automatically through IS_SAFE / WALLET_CATEGORY.

WITH realizable_tokens AS (
    SELECT
        CHAIN,
        ADDRESS AS token_address
    FROM {{ source('common_tokens', 'profile_beta') }}
    WHERE IS_REALIZABLE = TRUE
    AND CHAIN IN ({{ quantum_safe_chain_list() }})
),

wallet_balances AS (
    SELECT
        b.ADDRESS AS address,
        SUM(b.USD_BALANCE_CURRENT) AS usd_balance,
        COUNT(DISTINCT b.CHAIN) AS num_chains
    FROM {{ source('crosschain_assets', 'fungible_balances_latest_evm') }} b
    LEFT JOIN realizable_tokens r
        ON b.CHAIN = r.CHAIN
        AND b.TOKEN_ADDRESS = r.token_address
    WHERE b.CHAIN IN ({{ quantum_safe_chain_list() }})
    -- Realizable tokens only, except native gas tokens (ETH, BNB, AVAX, POL),
    -- which are always counted: PROFILE_BETA marks some of them (e.g. native
    -- ETH on Base, BNB on BSC) as not realizable.
    AND (r.token_address IS NOT NULL OR b.TOKEN_TYPE = 'native')
    AND b.USD_BALANCE_CURRENT > 0
    -- Burn addresses have no usable private key; they are neither safe nor exposed wallets.
    AND b.ADDRESS NOT IN (
        '0x0000000000000000000000000000000000000000',
        '0x000000000000000000000000000000000000dead'
    )
    GROUP BY 1
),

-- Contracts never send transactions, so without this filter every contract
-- (bridges, token contracts, multisigs...) would look like a bunker.
-- Only keyed EOA wallets are in scope.
contracts AS (
    SELECT DISTINCT ADDRESS AS address
    FROM {{ source('crosschain_raw', 'contracts') }}
    WHERE CHAIN IN ({{ quantum_safe_chain_list() }})
),

exposed AS (
    SELECT address
    FROM {{ ref('quantum_safe_exposed_addresses') }}
),

categorised AS (
    SELECT
        w.address,
        w.usd_balance,
        w.num_chains,
        CASE
            WHEN e.address IS NULL THEN 'bunker'
            ELSE 'exposed'
        END AS wallet_category,
        CASE
            WHEN e.address IS NULL THEN 'Bunker'
            ELSE 'Exposed'
        END AS wallet_category_label
    FROM wallet_balances w
    LEFT JOIN contracts c
        ON w.address = c.address
    LEFT JOIN exposed e
        ON w.address = e.address
    WHERE c.address IS NULL
)

SELECT
    address,
    usd_balance,
    num_chains,
    wallet_category,
    wallet_category_label,
    wallet_category != 'exposed' AS is_safe,
    CASE
        WHEN usd_balance < 1 THEN '<1'
        WHEN usd_balance < 10 THEN '1-10'
        WHEN usd_balance < 100 THEN '10-100'
        WHEN usd_balance < 1000 THEN '100-1000'
        WHEN usd_balance < 10000 THEN '1000-10000'
        WHEN usd_balance < 100000 THEN '10000-100000'
        WHEN usd_balance < 1000000 THEN '100000-1000000'
        ELSE '>=1000000'
    END AS balance_bucket,
    CASE
        WHEN usd_balance < 1 THEN 1
        WHEN usd_balance < 10 THEN 2
        WHEN usd_balance < 100 THEN 3
        WHEN usd_balance < 1000 THEN 4
        WHEN usd_balance < 10000 THEN 5
        WHEN usd_balance < 100000 THEN 6
        WHEN usd_balance < 1000000 THEN 7
        ELSE 8
    END AS bucket_order
FROM categorised
