"""
Compatibility wrapper around the single MEXC futures client.

New code should import from api.mexc directly. This module remains so older
scanner code uses the same WEB_TOKEN-only implementation instead of a second
client with different endpoints.
"""

from api.mexc import (  # noqa: F401
    MEXC_DEMO,
    WEB_TOKEN,
    calc_volume,
    cancel_all_orders,
    close_position,
    get_account_asset,
    get_all_contracts,
    get_all_tickers,
    get_contract_info,
    get_contract_size,
    get_depth,
    get_max_leverage,
    get_order_info,
    get_open_positions,
    get_orderbook_summary,
    get_ticker,
    get_zero_fee_symbols,
    has_api_keys,
    is_auth_configured,
    set_leverage,
    submit_order,
)
