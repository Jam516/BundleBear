{{ config
(
    materialized = 'table',
    copy_grants=true
)
}}

-- One row per (EOA wallet, chain) with a realizable token balance on that
-- chain, with its USD balance on the chain, quantum-safety category and the
-- balance bucket of that per-chain balance. Feeds the per-chain views of the
-- Quantum Safe Wallets dashboard; quantum_safe_wallet_balances rolls it up to
-- one row per wallet for the cross-chain view, so the expensive balances scan
-- runs once for both.
--
-- The category is cross-chain on purpose: a wallet that has revealed its public
-- key on ANY covered chain is exposed on every chain, because the same private
-- key controls the same address everywhere.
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

WITH token_balances AS (
    SELECT
        b.ADDRESS AS address,
        b.CHAIN AS chain,
        b.TOKEN_ADDRESS AS token_address,
        b.TOKEN_TYPE AS token_type,
        SUM(b.USD_BALANCE_CURRENT) AS usd_balance
    FROM {{ source('crosschain_assets', 'fungible_balances_latest_evm') }} b
    WHERE b.CHAIN IN ({{ quantum_safe_chain_list() }})
    -- Realizable tokens only (PROFILE_BETA.IS_REALIZABLE, inlined as constants
    -- so the filter is applied inside the balances view, see the macro), except
    -- native gas tokens (ETH, BNB, AVAX, POL), which are always counted:
    -- PROFILE_BETA marks some of them (e.g. native ETH on Base, BNB on BSC) as
    -- not realizable.
    AND (
        b.TOKEN_TYPE = 'native'
        OR (b.CHAIN, b.TOKEN_ADDRESS) IN ({{ quantum_safe_realizable_token_pairs() }})
    )
    AND b.USD_BALANCE_CURRENT > 0
    -- Burn addresses, precompiles, system contracts and predeploys have no
    -- private key; they are neither safe nor exposed wallets. Most are missing
    -- from the contracts table below because they were never deployed by a
    -- transaction (see the macro).
    AND NOT {{ quantum_safe_is_non_wallet('b.ADDRESS') }}
    GROUP BY 1, 2, 3, 4
),

-- Price sanity check. A token's DEX liquidity and trader count can be faked
-- with self-priced pools (ATC on Base and BSC passed both, then added ~$350B
-- of "bunker" balance at ~$3.9k per token). What a fake price can't fake is
-- trading volume in line with the value it claims: real tokens trade a
-- meaningful share of their supply. Drop any non-stable, non-LST token whose
-- total counted holdings on a chain are more than
-- var('quantum_safe_max_holdings_to_volume', 10000) times its average daily
-- DEX volume. For scale: LINK on Ethereum is ~1,200x ($7.3B held, $5.9M/day);
-- ATC was ~25,000x on Base and ~85,000x on BSC.
token_totals AS (
    SELECT chain, token_address, SUM(usd_balance) AS total_usd
    FROM token_balances
    WHERE token_type != 'native'
    GROUP BY 1, 2
),

implausible_tokens AS (
    SELECT t.chain, t.token_address
    FROM token_totals t
    JOIN {{ source('common_tokens', 'profile_beta') }} p
        ON p.CHAIN = t.chain
        AND p.ADDRESS = t.token_address
    WHERE p.TOKEN_TYPE NOT IN ('stablecoin', 'lst')
    AND t.total_usd > {{ var('quantum_safe_max_holdings_to_volume', 10000) }}
        * GREATEST(COALESCE(p.AVG_DAILY_VOLUME_USD, 0), 1)
),

wallet_balances AS (
    SELECT
        tb.address,
        tb.chain,
        SUM(tb.usd_balance) AS usd_balance
    FROM token_balances tb
    LEFT JOIN implausible_tokens i
        ON i.chain = tb.chain
        AND i.token_address = tb.token_address
    WHERE i.token_address IS NULL
    GROUP BY 1, 2
),

-- Contracts never send transactions, so without this filter every contract
-- (bridges, token contracts, multisigs...) would look like a bunker.
-- Only keyed EOA wallets are in scope. An address that is a contract on any
-- covered chain is excluded on all of them.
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
        w.chain,
        w.usd_balance,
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
    chain,
    usd_balance,
    wallet_category,
    wallet_category_label,
    wallet_category != 'exposed' AS is_safe,
    {{ quantum_safe_balance_bucket('usd_balance') }} AS balance_bucket,
    {{ quantum_safe_bucket_order('usd_balance') }} AS bucket_order
FROM categorised
