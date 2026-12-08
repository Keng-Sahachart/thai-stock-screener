#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : run_intraday_market_sync.py
LOCATION    : jobs/
OCCASION    : รันระหว่างวันตามรอบเวลาที่กำหนดใน config/bot_config.json (ค่าเริ่มต้นทุก 240 นาที)
DESCRIPTION : ดึงราคาหุ้นทั้งตลาดระหว่างวัน (Near Real-time) โดยตั้งค่าความถี่ได้เพื่อถนอม SD Card
              - อัปเดตตาราง stock_price_history ด้วย force_today=True
              - คำนวณ Indicators/Signals เฉพาะเมื่อเปิด market_sync_compute_indicators
==============================================================================
"""

import argparse
import sys
import time
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from dotenv import load_dotenv
load_dotenv(dotenv_path=ROOT_DIR / ".env")

from core.config_manager import load_bot_config
from core.market_schedule import is_trading_day_calendar
from core.job_notifier import notify_job_start_sync, notify_job_finish_sync
from risk_manager import is_market_trading_time
import update.updateStockPrice as usp


def run_intraday_market_sync(force: bool = False) -> dict:
    """ดึงราคาหุ้นทั้งตลาดระหว่างวันตามการตั้งค่า intraday_sync ใน bot_config.json"""
    cfg = load_bot_config()
    sync_cfg = cfg.get("intraday_sync", {})

    if not force and not sync_cfg.get("market_sync_enabled", True):
        print("⏸️ [INTRADAY MARKET SYNC] ปิดใช้งานใน bot_config.json (market_sync_enabled=false)")
        return {"status": "disabled"}

    if not force:
        is_trading_day, cal_reason = is_trading_day_calendar()
        if not is_trading_day:
            print(f"📅 [INTRADAY MARKET SYNC] ข้ามการทำงาน ({cal_reason})")
            return {"status": "skipped", "reason": cal_reason}

        is_open, mkt_reason = is_market_trading_time()
        if not is_open:
            print(f"⏰ [INTRADAY MARKET SYNC] ข้ามการทำงาน ({mkt_reason})")
            return {"status": "skipped", "reason": mkt_reason}

    start_t = time.time()
    compute_ind = bool(sync_cfg.get("market_sync_compute_indicators", False))
    notify_job_start_sync(
        "Intraday Market Sync",
        f"ดึงราคาหุ้นทั้งตลาดระหว่างวัน (compute_indicators={compute_ind})"
    )

    try:
        print("🔄 [INTRADAY MARKET SYNC] กำลังดึงราคาหุ้นทั้งตลาด (force_today=True)...")
        usp.main(force_today=True)

        if compute_ind:
            print("🔄 [INTRADAY MARKET SYNC] กำลังคำนวณ Indicators และ Signals...")
            import indicators.compute_indicators_v5 as com_ind_v5
            import indicators.compute_signalsV2 as com_sig
            com_ind_v5.main()
            com_sig.main()

        elapsed = time.time() - start_t
        summary = f"อัปเดตราคาทั้งตลาดระหว่างวันเรียบร้อย ({elapsed:.1f}s)"
        print(f"✅ [INTRADAY MARKET SYNC] {summary}")
        notify_job_finish_sync("Intraday Market Sync", elapsed_seconds=elapsed, summary=summary)
        return {"status": "ok", "elapsed_seconds": elapsed, "computed_indicators": compute_ind}
    except Exception as e:
        elapsed = time.time() - start_t
        notify_job_finish_sync("Intraday Market Sync", elapsed_seconds=elapsed, success=False, error=str(e))
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Intraday All-Stock Market Price Sync")
    parser.add_argument("--force", action="store_true", help="บังคับรันโดยข้ามการตรวจเวลาตลาดเปิด/config")
    args = parser.parse_args()
    run_intraday_market_sync(force=args.force)
