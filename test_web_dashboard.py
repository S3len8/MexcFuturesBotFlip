import tempfile
import unittest
from pathlib import Path

from utils import json_compat as json
import web_dashboard as dashboard


class DashboardFallbackTests(unittest.TestCase):
    def test_paper_balance_is_loaded_from_disk_without_redis(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "paper_trades.json"
            path.write_text(
                json.dumps(
                    {
                        "balance": 93.564,
                        "margin_used": 3.5,
                        "total_trades": 10,
                        "wins": 6,
                        "losses": 4,
                        "trades": [],
                    }
                ),
                encoding="utf-8",
            )

            state = dashboard._fallback_paper_state(path)

        self.assertEqual(state["balance"], 93.56)
        self.assertEqual(state["equity"], 93.56)
        self.assertEqual(state["available_margin"], 90.06)
        self.assertEqual(state["winrate"], 60.0)
        self.assertEqual(state["initial_balance"], 20.0)

    def test_missing_paper_file_uses_initial_balance(self):
        state = dashboard._fallback_paper_state(Path("missing-paper-file.json"))

        self.assertEqual(state["balance"], 20.0)
        self.assertEqual(state["equity"], 20.0)
        self.assertEqual(state["available_margin"], 20.0)


if __name__ == "__main__":
    unittest.main()
