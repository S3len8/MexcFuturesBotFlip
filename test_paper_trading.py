import tempfile
import unittest
from collections import deque
from pathlib import Path
from unittest.mock import patch

import live_trading_core as core
from bot.paper_trading import INITIAL_BALANCE, PaperAccount


class PaperAccountExecutionTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.data_file = str(Path(self.temp_dir.name) / "paper.json")

    def tearDown(self):
        for cache in (
            core._mexc_orderbook_levels,
            core._mexc_depth_versions,
            core._mexc_ws_depths,
            core._mexc_ws_depth_ts,
            core._spreads,
            core._spread_updated_at,
        ):
            cache.pop("TEST", None)
        self.temp_dir.cleanup()

    def account(self) -> PaperAccount:
        return PaperAccount(data_file=self.data_file, persist_db=False)

    def test_contract_pnl_and_both_taker_fees_change_balance(self):
        account = self.account()
        opened = account.open_long(
            "TEST",
            100.0,
            leverage=10,
            volume=10,
            contract_size=0.1,
            taker_fee_rate=0.0006,
            maker_fee_rate=0.0002,
        )

        self.assertTrue(opened)
        self.assertAlmostEqual(account.margin_used, 10.0)
        self.assertAlmostEqual(account.balance, INITIAL_BALANCE - 0.06)

        closed = account.close_position("TEST", 101.0)

        self.assertTrue(closed)
        trade = account.trade_history[-1]
        self.assertAlmostEqual(trade.entry_fee, 0.06)
        self.assertAlmostEqual(trade.exit_fee, 0.0606)
        self.assertAlmostEqual(trade.pnl, 0.8794)
        self.assertAlmostEqual(account.balance, INITIAL_BALANCE + 0.8794)
        self.assertEqual(account.margin_used, 0.0)

    def test_actual_rounded_notional_must_fit_available_margin(self):
        account = self.account()

        opened = account.open_long(
            "TEST",
            100.0,
            leverage=1,
            volume=1,
            contract_size=25.0,
            taker_fee_rate=0.0,
        )

        self.assertFalse(opened)
        self.assertFalse(account.open_positions)

    def test_open_position_survives_account_restart(self):
        account = self.account()
        self.assertTrue(
            account.open_short(
                "TEST",
                50.0,
                leverage=5,
                volume=2,
                contract_size=0.5,
                taker_fee_rate=0.0006,
                initial_spread=0.25,
                target_exit_spread=0.05,
                take_profit_price=49.5,
            )
        )

        restored = self.account()

        self.assertIn("TEST", restored.open_positions)
        position = restored.open_positions["TEST"]
        self.assertAlmostEqual(restored.margin_used, position.margin)
        self.assertAlmostEqual(position.target_exit_spread, 0.05)
        self.assertAlmostEqual(position.take_profit_price, 49.5)


class RealisticPaperStrategyTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.account = PaperAccount(
            data_file=str(Path(self.temp_dir.name) / "paper.json"),
            persist_db=False,
        )
        core._paper_signal_armed.clear()
        core._paper_pending_orders.clear()
        core._paper_order_history.clear()

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_live_signal_enters_at_vwap_and_time_stop_exits_at_vwap(self):
        entry_book = {
            "bid": 99.9,
            "ask": 100.0,
            "spread_pct": 0.01,
            "spread_amount": 0.1,
            "ask_levels": [(100.0, 10), (100.1, 10)],
            "bid_levels": [(99.9, 10), (99.8, 10)],
        }
        settings = {
            "target_leverage": 10,
            "max_trades_per_day": 100,
            "max_margin_usdt": 10,
            "margin_fraction": 0.5,
            "manual_position_value_enabled": False,
            "entry_depth_fraction": 0.65,
            "toxic_flow_levels": 2,
            "max_slippage_share_of_edge": 0.35,
            "time_stop_sec": 4,
        }
        contract = {
            "contractSize": 1,
            "minVol": 1,
            "volScale": 0,
            "priceScale": 1,
            "maxLeverage": 10,
            "takerFeeRate": 0.0,
            "makerFeeRate": 0.0,
        }
        signal = {"threshold": 0.005, "edge": 0.01, "zscore": 3.0}
        daily = {"count": 0, "date": core.datetime.now(core.timezone.utc).date()}
        last_signal = {}
        trade_times = deque(maxlen=5)

        current_book = [entry_book]
        signal_enabled = [True]

        def run_at(now_ts):
            with (
                patch.object(core.time, "time", return_value=now_ts),
                patch.object(core.random, "uniform", return_value=0.4),
                patch.object(core, "_real_effective_settings", return_value=settings),
                patch.object(
                    core,
                    "_fresh_orderbook_summary",
                    side_effect=lambda *args, **kwargs: current_book[0],
                ),
                patch.object(core, "_binance_bid_ask", return_value=(101.0, 101.1)),
                patch.object(
                    core,
                    "_confirmed_signal",
                    side_effect=lambda coin, side, max_age: signal
                    if signal_enabled[0] and side == "LONG"
                    else None,
                ),
                patch.object(
                    core, "_real_strategy_sort_key", return_value=(0, 0, "TEST")
                ),
                patch.object(core, "get_contract_size", return_value=contract),
                patch.object(core, "calc_volume", return_value=1),
                patch.object(core, "_trading_coins", []),
            ):
                core._run_realistic_paper_strategy(
                    self.account,
                    {"TEST": float(current_book[0]["ask"])},
                    {"TESTUSDT": 101.05},
                    ["TEST"],
                    trade_times=trade_times,
                    last_signal_time=last_signal,
                    daily_state=daily,
                )

        run_at(1000.0)
        self.assertNotIn("TEST", self.account.open_positions)
        self.assertEqual(len(core._paper_pending_orders), 1)
        pending_entry = next(iter(core._paper_pending_orders.values()))
        self.assertEqual(pending_entry["kind"], "entry")
        self.assertEqual(pending_entry["latency_ms"], 400.0)

        signal_enabled[0] = False
        run_at(1000.2)
        self.assertNotIn("TEST", self.account.open_positions)

        run_at(1000.41)
        self.assertIn("TEST", self.account.open_positions)
        self.assertAlmostEqual(self.account.open_positions["TEST"].entry_price, 100.0)
        self.assertIsNone(self.account.open_positions["TEST"].take_profit_price)
        self.assertEqual(daily["count"], 1)

        exit_book = {
            **entry_book,
            "bid": 99.8,
            "ask": 99.9,
            "bid_levels": [(99.8, 10), (99.7, 10)],
            "ask_levels": [(99.9, 10), (100.0, 10)],
        }
        current_book[0] = exit_book
        run_at(1000.82)
        self.assertIsNotNone(self.account.open_positions["TEST"].take_profit_price)

        self.account.open_positions["TEST"].open_time = 995.0
        run_at(1001.0)
        self.assertIn("TEST", self.account.open_positions)
        self.assertTrue(
            any(
                order["kind"] == "close"
                for order in core._paper_pending_orders.values()
            )
        )

        run_at(1001.41)

        self.assertNotIn("TEST", self.account.open_positions)
        trade = self.account.trade_history[-1]
        self.assertAlmostEqual(trade.exit_price, 99.8)
        self.assertTrue(trade.reason.startswith("emergency-timeout"))

    def test_entry_fok_is_rejected_if_price_moves_during_rest_latency(self):
        order = core._paper_submit_rest_order(
            "entry",
            "TEST",
            "LONG",
            {
                "volume": 1,
                "limit_price": 100.0,
                "take_profit_price": 101.0,
                "open_kwargs": {
                    "leverage": 10,
                    "volume": 1,
                    "contract_size": 1,
                },
            },
            now_ts=1000.0,
        )
        order["execute_at"] = 1000.4
        moved_book = {
            "bid": 100.1,
            "ask": 100.2,
            "bid_levels": [(100.1, 10)],
            "ask_levels": [(100.2, 10)],
        }
        daily = {"count": 0, "date": core.datetime.now(core.timezone.utc).date()}
        with patch.object(core, "_fresh_orderbook_summary", return_value=moved_book):
            core._process_due_paper_rest_orders(
                self.account, daily, now_ts=1000.41
            )

        self.assertNotIn("TEST", self.account.open_positions)
        self.assertEqual(daily["count"], 0)
        self.assertEqual(core._paper_order_history[-1]["status"], "rejected")

    def test_mexc_depth_is_built_from_websocket_update_without_rest_snapshot(self):
        core._mexc_orderbook_levels.pop("TEST", None)
        core._mexc_depth_versions.pop("TEST", None)

        book = core._merge_mexc_depth_update(
            "TEST_USDT",
            asks=[[101.0, 2.0], [102.0, 3.0]],
            bids=[[100.0, 2.5], [99.0, 4.0]],
            version=1,
        )

        self.assertIsNotNone(book)
        self.assertEqual(book["ask_levels"][0], (101.0, 2.0))
        self.assertEqual(book["bid_levels"][0], (100.0, 2.5))

    def test_orderbook_lookup_never_uses_spread_or_rest_fallback(self):
        core._mexc_ws_depths.pop("TEST", None)
        core._mexc_ws_depth_ts.pop("TEST", None)
        core._spreads["TEST"] = {"bid": 100.0, "ask": 101.0}
        core._spread_updated_at["TEST"] = core.time.time()

        self.assertIsNone(core._fresh_orderbook_summary("TEST", allow_rest=True))


if __name__ == "__main__":
    unittest.main()
