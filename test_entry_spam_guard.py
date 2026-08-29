import unittest
from unittest.mock import AsyncMock, patch

import live_trading_core as core


class EntrySpamGuardTests(unittest.TestCase):
    def setUp(self):
        core._entry_signal_armed.clear()
        core._entry_inflight.clear()
        core._real_submit_attempt_times.clear()
        core._exit_retry_after.clear()
        core._mexc_order_pause_until = 0.0
        core._mexc_entry_pause_until = 0.0
        core._zscore_history.clear()
        core._signal_states.clear()
        core._reference_mid.clear()
        core._market_packet_sequence.clear()
        core._mexc_ws_depths.clear()
        core._binance_books.clear()
        core._binance_books_ts.clear()
        core._snapshot_previous_binance_books.clear()

    def test_depth_sizing_uses_65_percent_of_visible_levels(self):
        book = core._depth_summary_from_levels(
            "GRAM_USDT",
            asks=[[1.001, 100], [1.002, 500]],
            bids=[[1.000, 80], [0.999, 500]],
        )
        with (
            patch.object(core, "_fresh_orderbook_summary", return_value=book),
            patch.object(
                core, "get_contract_size", return_value={"minVol": 1, "volScale": 0}
            ),
        ):
            ok, volume, _, book = core._orderbook_sized_entry("GRAM", "LONG", 500)
        self.assertTrue(ok)
        self.assertEqual(volume, 390)
        self.assertEqual(book["preflight"]["levels_used"], 2)

    def test_mexc_three_field_depth_uses_quantity_not_order_count(self):
        book = core._depth_summary_from_levels(
            "GRAM_USDT",
            asks=[[1.001, 99, 7]],
            bids=[[1.000, 88, 6]],
        )
        self.assertIsNotNone(book)
        self.assertEqual(book["ask_qty_1"], 7)
        self.assertEqual(book["bid_qty_1"], 6)

    def test_quote_snapshot_rejects_stale_venue(self):
        core._binance_books["GRAMUSDT"] = {
            "bid": 100.0,
            "ask": 100.1,
        }
        core._mexc_ws_depths["GRAM"] = {
            "bid": 102.0,
            "ask": 102.1,
        }
        core._binance_books_ts["GRAMUSDT"] = 999.90
        core._mexc_ws_depth_ts["GRAM"] = 999.65

        snapshot = core._latest_quote_snapshot("GRAM", now_ts=1000.0)

        self.assertIsNone(snapshot)

    def test_depth_sizing_skips_below_exchange_minimum(self):
        book = core._depth_summary_from_levels(
            "GRAM_USDT",
            asks=[[1.001, 5]],
            bids=[[1.000, 5]],
        )
        with (
            patch.object(core, "_fresh_orderbook_summary", return_value=book),
            patch.object(
                core, "get_contract_size", return_value={"minVol": 10, "volScale": 0}
            ),
        ):
            ok, volume, _, _ = core._orderbook_sized_entry("GRAM", "LONG", 20)
        self.assertFalse(ok)
        self.assertEqual(volume, 0)

    def test_rejected_signal_stays_blocked_until_edge_resets(self):
        key = core._entry_signal_key("GRAM", "LONG")
        core._entry_signal_armed[key] = False
        core._refresh_entry_signal_arms(
            "GRAM",
            long_delta=0.0015,
            short_delta=-0.001,
            trigger_delta=0.001,
            settings={"entry_signal_reset_ratio": 0.5},
        )
        self.assertFalse(core._entry_signal_armed[key])
        core._refresh_entry_signal_arms(
            "GRAM",
            long_delta=0.0004,
            short_delta=-0.001,
            trigger_delta=0.001,
            settings={"entry_signal_reset_ratio": 0.5},
        )
        self.assertTrue(core._entry_signal_armed[key])

    def test_close_retry_is_throttled(self):
        allowed, _ = core._can_submit_close(
            "GRAM", {"max_submit_attempts_per_minute": 4}
        )
        self.assertTrue(allowed)
        core._record_close_attempt("GRAM", {"exit_retry_cooldown_sec": 5})
        allowed, reason = core._can_submit_close(
            "GRAM", {"max_submit_attempts_per_minute": 4}
        )
        self.assertFalse(allowed)
        self.assertIn("close retry cooldown", reason)

    def test_10014_pauses_all_order_submits(self):
        handled = core._handle_mexc_order_response(
            {"success": False, "code": 10014},
            {"mexc_10014_cooldown_sec": 900},
        )
        self.assertTrue(handled)
        allowed, reason = core._can_submit_entry_attempt(
            {"max_submit_attempts_per_minute": 4}
        )
        self.assertFalse(allowed)
        self.assertIn("MEXC order cooldown", reason)
        core._mexc_order_pause_until = 0.0
        allowed, _ = core._can_submit_close(
            "GRAM", {"max_submit_attempts_per_minute": 4}
        )
        self.assertTrue(allowed)

    def test_dynamic_zscore_threshold_expands_with_volatility(self):
        quiet = core._zscore_metrics([0.0] * 30, 0.002, 0.001, 2.5)
        volatile = core._zscore_metrics([-0.002, 0.002] * 15, 0.004, 0.001, 2.5)
        self.assertEqual(quiet["threshold"], 0.001)
        self.assertGreater(volatile["threshold"], quiet["threshold"])

    def test_toxic_flow_requires_two_packets_after_multi_level_sweep(self):
        core._mexc_ws_depths["GRAM"] = {
            "bid": 98.9,
            "ask": 99.0,
            "bid_levels": [(98.9, 100)],
            "ask_levels": [(99.0, 100)],
        }
        key = core._entry_signal_key("GRAM", "LONG")
        core._zscore_history[key] = core.deque([0.0] * 30, maxlen=240)
        core._zscore_history[core._entry_signal_key("GRAM", "SHORT")] = core.deque(
            [0.0] * 30, maxlen=240
        )
        core._reference_mid["GRAM"] = 100.0
        previous = {
            "bid": 99.9,
            "ask": 100.0,
            "bid_levels": [(99.9, 20), (99.8, 20)],
            "ask_levels": [(100.0, 20), (100.1, 20)],
        }
        first = {
            "bid": 100.2,
            "ask": 100.3,
            "bid_levels": [(100.2, 20), (100.1, 20)],
            "ask_levels": [(100.3, 20), (100.4, 20)],
        }
        cfg = {
            "zscore_min_samples": 10,
            "zscore_entry_level": 2.0,
            "toxic_flow_confirm_packets": 2,
            "toxic_flow_levels": 2,
            "toxic_flow_min_depth_usdt": 1000,
        }
        core._update_reference_signal_state("GRAM", first, previous, cfg)
        self.assertEqual(core._signal_states[key]["confirmations"], 1)
        self.assertFalse(core._signal_states[key]["confirmed"])
        second = {
            **first,
            "bid": 100.21,
            "ask": 100.31,
            "bid_levels": [(100.21, 20), (100.11, 20)],
            "ask_levels": [(100.31, 20), (100.41, 20)],
        }
        core._update_reference_signal_state("GRAM", second, first, cfg)
        self.assertTrue(core._signal_states[key]["confirmed"])

    def test_slippage_rejects_when_it_consumes_the_edge(self):
        book = {
            "ask_levels": [(100.0, 5), (101.0, 5)],
            "bid_levels": [(99.9, 5), (99.8, 5)],
        }
        contract = {"minVol": 1, "volScale": 0}
        ok, _, _, checked = core._sized_entry_from_book(
            "GRAM", "LONG", 8, book, contract, expected_edge_ratio=0.02
        )
        self.assertTrue(ok)
        self.assertAlmostEqual(checked["preflight"]["average_price"], 100.1666666667)
        rejected, _, reason, _ = core._sized_entry_from_book(
            "GRAM", "LONG", 8, book, contract, expected_edge_ratio=0.004
        )
        self.assertFalse(rejected)
        self.assertIn("consumes", reason)

    def test_time_stop_is_clamped_to_requirement(self):
        self.assertEqual(core._time_stop_seconds({"time_stop_sec": 2}), 3.0)
        self.assertEqual(core._time_stop_seconds({"time_stop_sec": 4}), 4.0)
        self.assertEqual(core._time_stop_seconds({"time_stop_sec": 8}), 5.0)

    def test_take_profit_price_uses_reference_and_tick(self):
        self.assertAlmostEqual(
            core._take_profit_limit_price(101.04, 100, 0.1, "LONG"), 101.0
        )
        self.assertAlmostEqual(
            core._take_profit_limit_price(98.96, 100, 0.1, "SHORT"), 99.0
        )


class ExecutionRequirementTests(unittest.IsolatedAsyncioTestCase):
    async def test_take_profit_is_submitted_as_immediate_limit_close(self):
        response = {"success": True, "data": 12345}
        with (
            patch.object(core, "_mexc_tick_size_async", AsyncMock(return_value=0.1)),
            patch.object(
                core, "close_position_async", AsyncMock(return_value=response)
            ) as submit,
            patch.object(core, "_record_submit_attempt"),
            patch.object(core, "_record_real_order"),
        ):
            result = await core._place_take_profit_async(
                "GRAM_USDT", "LONG", 10, 100, 101.04
            )
        self.assertTrue(result["success"])
        self.assertEqual(result["order_id"], 12345)
        submit.assert_awaited_once_with(
            symbol="GRAM_USDT",
            side=4,
            vol=10,
            price=101.0,
            order_type=1,
            open_type=2,
        )


if __name__ == "__main__":
    unittest.main()
