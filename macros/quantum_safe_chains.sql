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
    Inlining the list as constants (instead of joining PROFILE_BETA) lets
    Snowflake push the filter into the FUNGIBLE_BALANCES_LATEST_EVM secure
    view, so it only prices the few hundred tokens we count instead of every
    spam token balance.
#}
{% macro quantum_safe_realizable_token_pairs() %}
    {%- if execute -%}
        {%- set rows = run_query(
            "SELECT DISTINCT CHAIN, ADDRESS FROM " ~ source('common_tokens', 'profile_beta') ~
            " WHERE IS_REALIZABLE = TRUE AND CHAIN IN (" ~ quantum_safe_chain_list() ~ ")" ~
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
