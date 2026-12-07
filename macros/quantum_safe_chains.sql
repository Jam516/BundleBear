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
