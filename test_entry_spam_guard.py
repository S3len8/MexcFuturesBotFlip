import unittest
from unittest.mock import patch

import live_trading_core as core


class EntrySpamGuardTests(unittest.TestCase):
    def setUp(self):
        core._entry_signal_armed.clear()
        core._entry_inflight.clear()
        core._real_submit_attempt_times.clear()
        core._exit_retry_after.clear()
        core._mexc_order_pause_until = 0.0
        core._mexc_entry_pause_until = 0.0

    def test_depth_sizing_uses_65_percent_of_best_level(self):
        book = core._depth_summary_from_levels(
            "GRAM_USDT",
            asks=[[1.001, 100], [1.002, 500]],
            bids=[[1.000, 80], [0.999, 500]],
        )
        with (
            patch.object(core, "_fresh_orderbook_summary", return_value=book),
            patch.object(core, "get_contract_size", return_value={"minVol": 1, "volScale": 0}),
        ):
            ok, volume, _, _ = core._orderbook_sized_entry("GRAM", "LONG", 90)
        self.assertTrue(ok)
        self.assertEqual(volume, 65)

    def test_depth_sizing_skips_below_exchange_minimum(self):
        book = core._depth_summary_from_levels(
            "GRAM_USDT",
            asks=[[1.001, 5]],
            bids=[[1.000, 5]],
        )
        with (
            patch.object(core, "_fresh_orderbook_summary", return_value=book),
            patch.object(core, "get_contract_size", return_value={"minVol": 10, "volScale": 0}),
        ):
            ok, volume, _, _ = core._orderbook_sized_entry("GRAM", "LONG", 20)
        self.assertFalse(ok)
        self.assertEqual(volume, 0)

    def test_rejected_signal_stays_blocked_until_edge_resets(self):
        key = core._entry_signal_key("GRAM", "LONG")
        core._entry_signal_armed[key] = False
        core._refresh_entry_signal_arms(
            "GRAM", long_delta=0.0015, short_delta=-0.001,
            trigger_delta=0.001, settings={"entry_signal_reset_ratio": 0.5},
        )
        self.assertFalse(core._entry_signal_armed[key])
        core._refresh_entry_signal_arms(
            "GRAM", long_delta=0.0004, short_delta=-0.001,
            trigger_delta=0.001, settings={"entry_signal_reset_ratio": 0.5},
        )
        self.assertTrue(core._entry_signal_armed[key])

    def test_close_retry_is_throttled(self):
        allowed, _ = core._can_submit_close("GRAM", {"max_submit_attempts_per_minute": 4})
        self.assertTrue(allowed)
        core._record_close_attempt("GRAM", {"exit_retry_cooldown_sec": 5})
        allowed, reason = core._can_submit_close("GRAM", {"max_submit_attempts_per_minute": 4})
        self.assertFalse(allowed)
        self.assertIn("close retry cooldown", reason)

    def test_10014_pauses_all_order_submits(self):
        handled = core._handle_mexc_order_response(
            {"success": False, "code": 10014},
            {"mexc_10014_cooldown_sec": 900},
        )
        self.assertTrue(handled)
        allowed, reason = core._can_submit_entry_attempt({"max_submit_attempts_per_minute": 4})
        self.assertFalse(allowed)
        self.assertIn("MEXC order cooldown", reason)
        core._mexc_order_pause_until = 0.0
        allowed, _ = core._can_submit_close("GRAM", {"max_submit_attempts_per_minute": 4})
        self.assertTrue(allowed)


if __name__ == "__main__":
    unittest.main()
