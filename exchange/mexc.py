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
    cancel_all_orders_async,
    close_position,
    close_position_async,
    close_async_client,
    get_account_asset,
    get_account_asset_async,
    get_all_contracts,
    get_all_tickers,
    get_all_tickers_async,
    get_contract_info,
    get_contract_info_async,
    get_contract_size,
    get_contract_size_async,
    get_depth,
    get_depth_async,
    get_max_leverage,
    get_max_leverage_async,
    get_order_info,
    get_order_info_async,
    get_open_positions,
    get_open_positions_async,
    get_orderbook_summary,
    get_orderbook_summary_async,
    get_ticker,
    get_ticker_async,
    get_zero_fee_symbols,
    get_zero_fee_symbols_async,
    has_api_keys,
    is_auth_configured,
    load_contract_sizes_async,
    set_leverage,
    set_leverage_async,
    submit_order,
    submit_order_async,
)
