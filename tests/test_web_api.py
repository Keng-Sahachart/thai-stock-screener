"""Automated API tests for Thai Stock Screener Web Dashboard (Read-Only against PostgreSQL)."""

import unittest
from fastapi.testclient import TestClient

from web.main import app


class TestWebAPI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._ctx = TestClient(app)
        cls.client = cls._ctx.__enter__()

    @classmethod
    def tearDownClass(cls):
        cls._ctx.__exit__(None, None, None)

    def test_index_html_served(self):
        for route in ("/", "/screener", "/portfolio", "/ai-radar", "/performance", "/stocks/ITC"):
            resp = self.client.get(route)
            self.assertEqual(resp.status_code, 200, f"Route failed: {route}")
            self.assertIn("text/html", resp.headers.get("content-type", ""))
            self.assertIn("Thai Stock Screener", resp.text)

    def test_overview(self):
        resp = self.client.get("/api/overview")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertIsNotNone(data.get("latest_trade_date"))
        self.assertGreater(data.get("total_stocks", 0), 0)
        self.assertIn("trend_counts", data)
        self.assertIn("uptrend", data["trend_counts"])
        self.assertIn("zone_counts", data)
        self.assertIn("signal_counts", data)
        self.assertIsInstance(data.get("top_vol_surge"), list)
        self.assertIsInstance(data.get("top_macd_accel"), list)

    def test_filters_meta(self):
        resp = self.client.get("/api/filters/meta")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertGreater(len(data.get("available_dates", [])), 0)
        self.assertIn("uptrend", data.get("trend_statuses", []))
        self.assertIn("STRONG_BUY_ZONE", data.get("market_zones", []))

    def test_screener_uptrend_preset(self):
        resp = self.client.get("/api/screener?preset=uptrend")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertGreater(data["total"], 0)
        for item in data["items"]:
            self.assertEqual(item["trend_status"], "uptrend")

    def test_screener_all_preset(self):
        resp = self.client.get("/api/screener?preset=all")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertGreater(data["total"], 100)
        sample = data["items"][0]
        for key in ("symbol", "close", "turnover_mb", "trend_status", "is_excluded"):
            self.assertIn(key, sample)

    def test_stock_chart_and_detail(self):
        # Pick a valid symbol from screener
        scr = self.client.get("/api/screener?preset=uptrend").json()
        symbol = scr["items"][0]["symbol"]

        chart_resp = self.client.get(f"/api/stocks/{symbol}/chart?days=90")
        self.assertEqual(chart_resp.status_code, 200)
        chart_data = chart_resp.json()
        self.assertEqual(chart_data["symbol"], symbol)
        candles = chart_data["candles"]
        self.assertGreater(len(candles), 0)

        # Verify dates are strictly ascending and unique (required by TradingView Lightweight Charts)
        dates = [c["date"] for c in candles]
        self.assertEqual(dates, sorted(set(dates)))

        detail_resp = self.client.get(f"/api/stocks/{symbol}/detail")
        self.assertEqual(detail_resp.status_code, 200)
        detail = detail_resp.json()
        self.assertEqual(detail["symbol"], symbol)
        self.assertIn("snapshot", detail)
        self.assertIn("vi_score", detail)
        self.assertIn("ai_history", detail)

    def test_stock_not_found_returns_404(self):
        resp = self.client.get("/api/stocks/ZZZZ_NONEXISTENT_999/detail")
        self.assertEqual(resp.status_code, 404)
        resp2 = self.client.get("/api/stocks/ZZZZ_NONEXISTENT_999/chart")
        self.assertEqual(resp2.status_code, 404)

    def test_portfolio_and_queue(self):
        p_resp = self.client.get("/api/portfolio")
        self.assertEqual(p_resp.status_code, 200)
        p_data = p_resp.json()
        self.assertIn("summary", p_data)
        self.assertIn("items", p_data)

        q_resp = self.client.get("/api/autobuy-queue?limit=20")
        self.assertEqual(q_resp.status_code, 200)
        q_data = q_resp.json()
        self.assertIn("total", q_data)
        self.assertIn("items", q_data)

    def test_ai_history(self):
        resp = self.client.get("/api/ai/history?days=60&decision=ALL")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertIn("summary", data)
        self.assertIn("items", data)

    def test_performance_endpoints(self):
        s_resp = self.client.get("/api/performance/summary")
        self.assertEqual(s_resp.status_code, 200)
        s = s_resp.json()
        for key in ("kpis", "equity_curve", "weekly", "monthly", "by_symbol"):
            self.assertIn(key, s)
        # Verify equity curve dates are strictly ascending & unique
        dates = [pt["date"] for pt in s["equity_curve"]]
        self.assertEqual(dates, sorted(set(dates)))

        t_resp = self.client.get("/api/performance/trades?result=ALL")
        self.assertEqual(t_resp.status_code, 200)
        t = t_resp.json()
        self.assertIn("total", t)
        self.assertIn("items", t)

        o_resp = self.client.get("/api/performance/orders?side=ALL&status=ALL")
        self.assertEqual(o_resp.status_code, 200)
        o = o_resp.json()
        self.assertIn("total", o)
        self.assertIn("items", o)

        # Invalid enum params should return 422
        self.assertEqual(self.client.get("/api/performance/trades?result=INVALID").status_code, 422)
        self.assertEqual(self.client.get("/api/performance/orders?side=INVALID").status_code, 422)


if __name__ == "__main__":
    unittest.main()
