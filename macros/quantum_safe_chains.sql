{#
    EVM chains covered by the Quantum Safe Wallets dashboard.
    A wallet only counts as a "bunker" if it has never sent a transaction
    (or signed an EIP-7702 authorization) on ANY of these chains, and only
    balances on these chains are counted. Names match the CHAIN column in
    CROSSCHAIN.RAW.TRANSACTIONS, CROSSCHAIN.ASSETS.FUNGIBLE_BALANCES_LATEST_EVM
    and COMMON.TOKENS.PROFILE_BETA.
#}
{% macro quantum_safe_chains() %}
    {{ return([
        'ethereum',
        'base',
        'bsc',
        'arbitrum',
        'robinhood',
        'polygon',
        'avalanche',
        'optimism'
    ]) }}
{% endmacro %}

{% macro quantum_safe_chain_list() %}
    {%- for chain in quantum_safe_chains() -%}
        '{{ chain }}'{% if not loop.last %}, {% endif %}
    {%- endfor -%}
{% endmacro %}

{#
    Literal (CHAIN, TOKEN_ADDRESS) pairs of the realizable tokens on the
    covered chains, read from COMMON.TOKENS.PROFILE_BETA at compile time.
    On top of IS_REALIZABLE, a token must have HAS_SUFFICIENT_LIQUIDITY and,
    unless it is a stablecoin or LST, at least
    var('quantum_safe_min_token_liquidity_usd') (default $250k) of DEX pool
    liquidity. IS_REALIZABLE alone let through thinly traded tokens whose
    holdings are far larger than any market for them (e.g. USAD on Base,
    $0 liquidity, ~$2.9B of "bunker" balance; GT on Ethereum, $191k
    liquidity, a single $1.2B holder; M on BSC, $1 liquidity). Stablecoins
    and LSTs are exempt because they redeem with their issuer, so DEX
    liquidity understates them (e.g. USDT on Base has ~$44k of pools).
    Other tokens also need at least var('quantum_safe_min_token_traders_7d')
    (default 100) unique traders in the last 7 days, because pool liquidity
    can be faked with a self-priced pool: ATC on Base reported $285M of
    liquidity in 2 pools with 80 traders, priced at ~$3.9k, and added ~$347B
    of "bunker" balance.
    Inlining the list as constants (instead of joining PROFILE_BETA) lets
    Snowflake push the filter into the FUNGIBLE_BALANCES_LATEST_EVM secure
    view, so it only prices the few hundred tokens we count instead of every
    spam token balance.
#}
{% macro quantum_safe_realizable_token_pairs() %}
    {%- if execute -%}
        {%- set rows = run_query(
            "SELECT DISTINCT CHAIN, ADDRESS FROM " ~ source('common_tokens', 'profile_beta') ~
            " WHERE IS_REALIZABLE = TRUE AND HAS_SUFFICIENT_LIQUIDITY = TRUE" ~
            " AND (TOKEN_TYPE IN ('stablecoin', 'lst')" ~
            " OR (TOTAL_POOL_LIQUIDITY_USD >= " ~ var('quantum_safe_min_token_liquidity_usd', 250000) ~
            " AND UNIQUE_TRADERS_7D >= " ~ var('quantum_safe_min_token_traders_7d', 100) ~ "))" ~
            " AND CHAIN IN (" ~ quantum_safe_chain_list() ~ ")" ~
            " AND ADDRESS IS NOT NULL ORDER BY 1, 2"
        ) -%}
        {%- if rows | length == 0 -%}
            {{ exceptions.raise_compiler_error("quantum_safe: no realizable tokens found in PROFILE_BETA") }}
        {%- endif -%}
        {%- for row in rows -%}
            ('{{ row[0] }}', '{{ row[1] }}'){% if not loop.last %}, {% endif %}
        {%- endfor -%}
    {%- else -%}
        ('', '')
    {%- endif -%}
{% endmacro %}

{#
    Wallet balance buckets used by the Quantum Safe Wallets breakdown table.
    quantum_safe_balance_bucket gives the label, quantum_safe_bucket_order its
    sort position. Shared by the cross-chain and per-chain wallet tables.
#}
{% macro quantum_safe_balance_bucket(col) %}
    CASE
        WHEN {{ col }} < 1 THEN '<1'
        WHEN {{ col }} < 10 THEN '1-10'
        WHEN {{ col }} < 100 THEN '10-100'
        WHEN {{ col }} < 1000 THEN '100-1000'
        WHEN {{ col }} < 10000 THEN '1000-10000'
        WHEN {{ col }} < 100000 THEN '10000-100000'
        WHEN {{ col }} < 1000000 THEN '100000-1000000'
        ELSE '>=1000000'
    END
{% endmacro %}

{% macro quantum_safe_bucket_order(col) %}
    CASE
        WHEN {{ col }} < 1 THEN 1
        WHEN {{ col }} < 10 THEN 2
        WHEN {{ col }} < 100 THEN 3
        WHEN {{ col }} < 1000 THEN 4
        WHEN {{ col }} < 10000 THEN 5
        WHEN {{ col }} < 100000 THEN 6
        WHEN {{ col }} < 1000000 THEN 7
        ELSE 8
    END
{% endmacro %}

{#
    Addresses that hold balances but are not keyed wallets: precompiles,
    genesis / system contracts and predeploys that never appear in
    CROSSCHAIN.RAW.CONTRACTS (they were placed in state at genesis or by a
    hard fork, not deployed by a transaction), and burn addresses. Nobody has
    a private key for them, so they are neither bunkers nor exposed wallets.
    Applied on every chain: none of these addresses can be a keyed EOA anywhere.
    Returns a boolean SQL expression, TRUE when {{ col }} is NOT a wallet.

    Prefix ranges:
      0x00000000000000000000000000000000...  16+ leading zero bytes. Covers
          EVM precompiles (0x01-0x11), BSC system contracts (0x1000-0x1008
          incl. TokenHub 0x1004, 0x2000-0x2006 incl. StakeHub, 0x3000),
          Polygon PoS genesis contracts (0x1000, 0x1001, POL/MATIC 0x1010),
          Arbitrum / Robinhood Chain precompiles (0x64-0x73, NodeInterface
          0xc8, ArbDebug 0xff, ArbOS 0xa4b05) and the zero / 0x...dead burns.
          A real key landing in this range is computationally impossible.
      0x4200000000000000000000000000000000000xxx  OP Stack predeploys on Base
          and OP Mainnet (L2ToL1MessagePasser 0x...16, WETH 0x...06,
          fee vaults 0x...11/19/1a, bridges...).
      0xc0d3c0d3c0d3c0d3c0d3c0d3c0d3c0d3c0d3xxxx  OP Stack predeploy implementations.
      0xdeaddeaddeaddeaddeaddeaddeaddeaddead....  OP legacy / system addresses
          (L1 attributes depositor, legacy OVM_ETH) and the 0xdeaddead... burn.
      0x0100.../0x0200.../0x0300...0000xxxx  Avalanche C-Chain precompiles
          (0x0100...0000 is also where burned fees go) and Subnet-EVM precompiles.
    Explicit addresses: burn addresses, OP Stack preinstalls and Ethereum
    system contracts (EIP-4788, EIP-2935, EIP-7002, EIP-7251).

    Sources: specs.optimism.io / docs.optimism.io (predeploys, preinstalls),
    docs.bnbchain.org (system contracts), docs.polygon.technology (genesis
    contracts), docs.arbitrum.io + docs.robinhood.com/chain (precompiles),
    build.avax.network (precompiles), EIPs 4788/2935/7002/7251.
#}
{% macro quantum_safe_is_non_wallet(col) %}
    (
        {{ col }} LIKE '0x00000000000000000000000000000000%'
        OR {{ col }} LIKE '0x4200000000000000000000000000000000000%'
        OR {{ col }} LIKE '0xc0d3c0d3c0d3c0d3c0d3c0d3c0d3c0d3c0d3%'
        OR {{ col }} LIKE '0xdeaddeaddeaddeaddeaddeaddeaddeaddead%'
        OR {{ col }} LIKE '0x0100000000000000000000000000000000000%'
        OR {{ col }} LIKE '0x0200000000000000000000000000000000000%'
        OR {{ col }} LIKE '0x0300000000000000000000000000000000000%'
        OR {{ col }} IN (
            -- Burn addresses
            '0xffffffffffffffffffffffffffffffffffffffff',
            '0xffffffffffffffffffffffffffffffffffffdead',
            '0xdead000000000000000042069420694206942069',
            -- OP Stack preinstalls (Base, OP Mainnet)
            '0x69f4d1788e39c87893c980c06edf4b7f686e2938',
            '0xfb1bffc9d739b8d520daf37df666da4c687191ea',
            '0x998739bfdaadde7c933b942a68053933098f9eda',
            '0xa1dabef33b3b82c7814b6d82a79e50f4ac44102b',
            '0x914d7fec6aac8cd542e72bca78b30650d45643d7',
            '0xca11bde05977b3631167028862be2a173976ca11',
            '0x13b0d85ccb8bf860b6b79af3029fca081ae9bef2',
            '0xba5ed099633d3b313e4d5f7bdc1305d3c28ba5ed',
            '0x4e59b44847b379578588920ca78fbf26c0b4956c',
            '0x000000000022d473030f116ddee9f6b43ac78ba3',
            '0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789',
            '0x7fc98430eaedbb6070b35b39d798725049088348',
            '0x0000000071727de22e5e9d8baf0edac6f37da032',
            '0xefc2c1444ebcc4db75e7613d20c6a62ff67a167c',
            -- Ethereum system contracts (beacon roots, block hashes,
            -- withdrawal and consolidation requests)
            '0x000f3df6d732807ef1319fb7b8bb8522d0beac02',
            '0x0000f90827f1c53a10cb7a02335b175320002935',
            '0x00000961ef480eb55e80d19ad83579a64c007002',
            '0x0000bbddc7ce488642fb579f8b00f3a590007251'
        )
    )
{% endmacro %}
