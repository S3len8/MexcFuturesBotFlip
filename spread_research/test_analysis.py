import unittest

from analyze_gram_spread import analyze, analyze_mexc_only, synchronize


class SpreadAnalysisTests(unittest.TestCase):
    def test_synchronize_keeps_only_common_timestamps(self):
        b = {1: {"close": 100, "volume": 2}, 2: {"close": 100, "volume": 3}}
        m = {2: {"close": 101, "volume": 4}, 3: {"close": 102, "volume": 5}}
        rows = synchronize(b, m)
        self.assertEqual([row["timestamp"] for row in rows], [2])
        self.assertAlmostEqual(rows[0]["spread_pct"], 1.0)

    def test_analysis_has_candidates(self):
        rows = []
        for i in range(40):
            ratio = 1 + ((i % 10) - 5) / 1000
            rows.append({"timestamp": i, "datetime_utc": str(i), "log_spread_pct": __import__("math").log(ratio) * 100})
        report = analyze(rows, fee=0.0, max_bars=20)
        self.assertEqual(len(report["candidates"]), 8)

    def test_mexc_only_uses_mexc_price_for_profit(self):
        rows = [
            {"timestamp": 1, "datetime_utc": "1", "spread_pct": 0.13, "mexc_close": 100},
            {"timestamp": 2, "datetime_utc": "2", "spread_pct": 0.00, "mexc_close": 99},
        ]
        report = analyze_mexc_only(rows, entry_pct=0.12, max_bars=10)
        self.assertEqual(report["trades"], 1)
        self.assertAlmostEqual(report["total_net_pct"], 1.0)


if __name__ == "__main__":
    unittest.main()
