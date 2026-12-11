#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Automated Unit & Integration Tests for Dual Proposal (Logic + AI) & 2-Phase Auto-Buy
"""

import os
import sys
import json
import asyncio
from datetime import datetime, date, timedelta, timezone
from unittest.mock import patch, MagicMock

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

from core.config_manager import (
    CONFIG_PATH,
    get_auto_buy_controls,
    set_auto_buy_enabled,
    set_auto_buy_delay,
    set_auto_buy_max_picks,
    set_auto_buy_source_mode,
)
from core.ai.base_provider import BaseAIProvider
from core.ai.providers.agy_pi5 import AgyPi5Provider
from jobs.run_auto_buy_executor import (
    BKK_TZ,
    compute_execute_after,
    select_auto_buy_candidates,
    enqueue_auto_buy_candidates,
    execute_single_queue_item,
    get_db_connection,
)
from execution.settrade_executor import execute_real_buy
from execution.order_manager import place_buy_order


def test_config_manager():
    orig_text = CONFIG_PATH.read_text(encoding="utf-8")
    try:
        ctrl = get_auto_buy_controls()
        assert ctrl["enabled"] is False, f"Expected enabled=False, got {ctrl['enabled']}"
        assert set_auto_buy_enabled(True) is True
        assert get_auto_buy_controls()["enabled"] is True
        ok, d = set_auto_buy_delay(25)
        assert ok and d == 25
        ok, d_clamp = set_auto_buy_delay(999)
        assert ok and d_clamp == 180
        ok, m = set_auto_buy_max_picks(3)
        assert ok and m == 3
        ok, sm = set_auto_buy_source_mode("logic_only")
        assert ok and sm == "logic_only"
        ok_bad, _ = set_auto_buy_source_mode("invalid_mode")
        assert ok_bad is False
    finally:
        CONFIG_PATH.write_text(orig_text, encoding="utf-8")
    print("[PASS] test_config_manager")


def test_ai_validator():
    raw = {
        "top_pick": "FAKE_STOCK",
        "evaluations": [
            {"symbol": "ptt", "decision": "BUY", "confidence_score": 120},
            {"symbol": "FAKE_STOCK", "decision": "BUY", "confidence_score": 95},
            {"symbol": "AOT", "decision": "INVALID_DEC", "confidence_score": -10},
        ],
    }
    clean = BaseAIProvider.validate_evaluation_result(raw, ["PTT", "AOT"])
    syms = [e["symbol"] for e in clean["evaluations"]]
    assert syms == ["PTT", "AOT"], f"Unexpected symbols: {syms}"
    assert clean["evaluations"][0]["confidence_score"] == 100
    assert clean["evaluations"][1]["decision"] == "PASS"
    assert clean["evaluations"][1]["confidence_score"] == 0
    assert clean["top_pick"] == "PTT", f"Expected top_pick=PTT, got {clean['top_pick']}"
    print("[PASS] test_ai_validator")


def test_compute_execute_after():
    # 09:15 + 15m = 09:30 -> clamped to 10:02
    t1 = compute_execute_after(datetime(2026, 12, 10, 9, 15, tzinfo=BKK_TZ), 15)
    assert (t1.hour, t1.minute) == (10, 2), f"Expected 10:02, got {t1}"
    # 09:50 + 30m = 10:20
    t2 = compute_execute_after(datetime(2026, 12, 10, 9, 50, tzinfo=BKK_TZ), 30)
    assert (t2.hour, t2.minute) == (10, 20), f"Expected 10:20, got {t2}"
    # 10:30 + 15m = 10:45
    t3 = compute_execute_after(datetime(2026, 12, 10, 10, 30, tzinfo=BKK_TZ), 15)
    assert (t3.hour, t3.minute) == (10, 45), f"Expected 10:45, got {t3}"
    # 12:25 + 15m = 12:40 (intermission) -> 14:32
    t4 = compute_execute_after(datetime(2026, 12, 10, 12, 25, tzinfo=BKK_TZ), 15)
    assert (t4.hour, t4.minute) == (14, 32), f"Expected 14:32, got {t4}"
    print("[PASS] test_compute_execute_after")


def test_select_auto_buy_candidates():
    signals = [
        {"id": 1, "symbol": "AAA", "trade_date": "2026-12-10", "trigger_price": 10.0, "stop_loss_plan": 9.5, "recommended_shares": 100, "priority": 5, "reason": "MACD"},
        {"id": 2, "symbol": "BBB", "trade_date": "2026-12-10", "trigger_price": 20.0, "stop_loss_plan": 19.0, "recommended_shares": 100, "priority": 8, "reason": "Hybrid"},
        {"id": 3, "symbol": "CCC", "trade_date": "2026-12-10", "trigger_price": 15.0, "stop_loss_plan": 14.2, "recommended_shares": 100, "priority": 7, "reason": "MACD"},
    ]
    ai_lookup = {
        "AAA": {"symbol": "AAA", "decision": "BUY", "confidence_score": 88, "momentum_trap_check": {"verdict": "GENUINE_MARKUP"}, "vi_quality_check": {"grade": "GRADE_A"}, "verdict": "Strong"},
        "BBB": {"symbol": "BBB", "decision": "BUY", "confidence_score": 92, "momentum_trap_check": {"verdict": "BULL_TRAP_SUSPECT"}, "vi_quality_check": {"grade": "GRADE_A"}, "verdict": "Trap"},
        "CCC": {"symbol": "CCC", "decision": "BUY", "confidence_score": 82, "momentum_trap_check": {"verdict": "GENUINE_MARKUP"}, "vi_quality_check": {"grade": "GRADE_B"}, "verdict": "Good"},
    }
    ab_cfg = {
        "source_mode": "ai_only",
        "max_picks_per_day": 2,
        "min_confidence_score": 80,
        "require_genuine_markup": True,
        "allowed_vi_grades": ["GRADE_A", "GRADE_B"],
    }
    res_ai = select_auto_buy_candidates(signals, ai_lookup, ab_cfg)
    assert [x["symbol"] for x in res_ai] == ["AAA", "CCC"], f"Unexpected AI picks: {res_ai}"

    res_logic = select_auto_buy_candidates(signals, ai_lookup, {**ab_cfg, "source_mode": "logic_only"})
    assert [x["symbol"] for x in res_logic] == ["BBB", "CCC"], f"Unexpected Logic picks: {res_logic}"

    res_fb = select_auto_buy_candidates(signals, {}, {**ab_cfg, "source_mode": "ai_with_logic_fallback"})
    assert [x["symbol"] for x in res_fb] == ["BBB", "CCC"], f"Unexpected Fallback picks: {res_fb}"

    res_owned = select_auto_buy_candidates(signals, ai_lookup, ab_cfg, owned_symbols={"AAA"})
    assert [x["symbol"] for x in res_owned] == ["CCC"], f"Expected AAA skipped as owned, got {res_owned}"
    print("[PASS] test_select_auto_buy_candidates")


def test_slippage_guard():
    fake_investor = MagicMock()
    fake_quote = {"last": 10.40, "bid": 10.30, "offer": 10.40}  # +4.0% above 10.00
    with patch("execution.settrade_executor.get_pin", return_value="123456"), \
         patch("execution.settrade_executor.get_account_no", return_value="000000"), \
         patch("execution.settrade_executor.Investor", return_value=fake_investor), \
         patch("execution.settrade_executor.get_realtime_quote", return_value=fake_quote):
        res = execute_real_buy(
            signal_id=1,
            symbol="TEST",
            volume=100,
            target_price=10.00,
            stop_loss_plan=9.50,
            atr14=0.25,
            is_fixed_price=False,
            max_slippage_pct=2.5,
        )
        assert res["success"] is False
        assert res.get("skipped_slippage") is True
        assert res.get("slippage_pct") == 4.0
    print("[PASS] test_slippage_guard")


def test_db_queue_lifecycle():
    conn = get_db_connection()
    test_sym = "__TST_ABQ__"
    test_date = date(2099, 12, 31)
    try:
        selected = [{
            "id": None,
            "trade_date": test_date,
            "symbol": test_sym,
            "source_type": "AI",
            "recommended_shares": 100,
            "trigger_price": 10.0,
            "stop_loss_plan": 9.5,
            "atr14": 0.25,
            "confidence_score": 90,
            "vi_grade": "GRADE_A",
            "ai_verdict": "Unit test",
        }]
        inserted = enqueue_auto_buy_candidates(conn, selected, delay_minutes=15)
        assert len(inserted) == 1
        qid = inserted[0]["queue_id"]

        # Cancel it cleanly
        with conn.cursor() as cur:
            cur.execute("UPDATE public.bot_auto_buy_queue SET status = 'CANCELLED' WHERE queue_id = %s;", (qid,))
            conn.commit()

        # Re-check execute_single_queue_item refuses CANCELLED
        res = asyncio.run(execute_single_queue_item(conn, {**inserted[0], "status": "CANCELLED"}, ignore_delay=True))
        assert res["success"] is False
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM public.bot_auto_buy_queue WHERE symbol = %s AND trade_date = %s;", (test_sym, test_date))
            conn.commit()
        conn.close()
    print("[PASS] test_db_queue_lifecycle")


def test_agy_pi5_retry():
    prov = AgyPi5Provider(config={"max_retries": 2})
    calls = {"n": 0}

    def fake_once(prompt):
        calls["n"] += 1
        if calls["n"] == 1:
            return {"error": "conversation update stream lost: subscriber fell behind updates, stalled for 7s", "top_pick": "NONE", "evaluations": []}
        return {"top_pick": "PTT", "evaluations": [{"symbol": "PTT", "decision": "BUY", "confidence_score": 85}]}

    with patch.object(prov, "_evaluate_once", side_effect=fake_once), \
         patch("core.ai.providers.agy_pi5.time.sleep"):
        res = prov.evaluate({"market_date": "2026-12-11", "candidates": []})
        assert calls["n"] == 2, f"Expected 2 attempts, got {calls['n']}"
        assert res["top_pick"] == "PTT"

    # Quota error must NOT retry
    calls["n"] = 0
    def fake_quota(prompt):
        calls["n"] += 1
        return {"error": "Individual quota reached (429)", "top_pick": "NONE", "evaluations": []}

    with patch.object(prov, "_evaluate_once", side_effect=fake_quota), \
         patch("core.ai.providers.agy_pi5.time.sleep"):
        res_q = prov.evaluate({"market_date": "2026-12-11", "candidates": []})
        assert calls["n"] == 1, f"Expected 1 attempt on quota error, got {calls['n']}"
        assert "quota" in res_q["error"].lower()
    print("[PASS] test_agy_pi5_retry")


def test_market_closed_flag():
    fake_cfg = {
        "trading_mode": {"dry_run": False},
        "risk_management": {"check_market_hours": True},
        "budget_limits": {"max_trades_per_day": 99, "max_amount_per_day_thb": 100000.0},
    }
    with patch("execution.order_manager.load_config", return_value=fake_cfg), \
         patch("execution.order_manager.check_daily_budget_limits", return_value=(True, "")), \
         patch("execution.order_manager.is_market_trading_time", return_value=(False, "ช่วงพักกลางวัน Intermission")):
        res = place_buy_order(
            signal_id=None,
            symbol="MCS",
            volume=100,
            target_price=7.90,
            stop_loss_plan=7.50,
            is_fixed_price=True,
        )
        assert res["success"] is False
        assert res.get("market_closed") is True
    print("[PASS] test_market_closed_flag")


if __name__ == "__main__":
    test_config_manager()
    test_ai_validator()
    test_compute_execute_after()
    test_select_auto_buy_candidates()
    test_slippage_guard()
    test_db_queue_lifecycle()
    test_agy_pi5_retry()
    test_market_closed_flag()
    print("\nALL TESTS PASSED!")
