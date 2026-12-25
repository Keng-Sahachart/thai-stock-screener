#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : run_eod_sync.py
LOCATION    : jobs/
OCCASION    : รันช่วงเย็นหลังตลาดปิด (17:30 - 19:00 น.) หลังรัน taskUpdate.py
DESCRIPTION : ซิงค์ข้อมูลพอร์ตสิ้นวัน:
              - อัปเดต max_price_reached และขยับ trailing_stop_loss
              - สร้างรายงานสรุปสถานะพอร์ต PnL ส่งเข้า Telegram
==============================================================================
"""

import os
import json
import asyncio
import psycopg2
from psycopg2.extras import RealDictCursor
from telegram import Bot
from telegram.request import HTTPXRequest
import time
import sys
from pathlib import Path
ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.append(str(ROOT_DIR))

from dotenv import load_dotenv
from core.job_notifier import notify_job_start, notify_job_finish
from core.position_tracker import (
    calculate_avg_daily_range_pct,
    evaluate_strategy_b_eod,
    sync_active_positions,
)
from execution.order_manager import place_sell_order

load_dotenv()
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
CONFIG_PATH = ROOT_DIR / "config" / "bot_config.json"

def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("posql_host", "localhost"),
        port=os.getenv("posql_port", "5432"),
        dbname=os.getenv("posql_db", "stockEquity"),
        user=os.getenv("posql_user", "AdminKeng"),
        password=os.getenv("posql_password", "P@ssw0rd@19")
    )

async def send_telegram_safe(bot, chat_id, text: str, parse_mode: str = "HTML", retries: int = 3, delay: float = 3.0) -> bool:
    for attempt in range(1, retries + 1):
        try:
            await bot.send_message(chat_id=chat_id, text=text, parse_mode=parse_mode)
            return True
        except Exception as e:
            print(f"⚠️ [EOD SYNC] ส่ง Telegram ไม่สำเร็จ (ครั้งที่ {attempt}/{retries}): {e}")
            if attempt < retries:
                await asyncio.sleep(delay)
    return False


def is_eod_action_enabled(action: str, controls: dict) -> bool:
    if action == "TRAILING_STOP_HIT":
        return controls.get("enable_auto_trailing_stop", controls.get("enable_auto_stop_loss", False))
    elif action == "PARTIAL_TP":
        return controls.get("enable_auto_partial_tp", False)
    elif action == "TIME_STOP":
        return controls.get("enable_auto_time_stop", False)
    return False


async def sync_eod_portfolio():
    config = load_config()
    controls = config.get("auto_sell_controls", {})
    excluded_symbols = set(config.get("excluded_symbols", []))
    avg_range_days = int(config.get("risk_management", {}).get("dynamic_trailing_stop", {}).get("avg_range_days", 14))
    conn = get_db_connection()
    bot = Bot(token=TOKEN, request=HTTPXRequest(connect_timeout=20.0, read_timeout=60.0))

    try:
        # ซิงค์สถานะ Order และ Reconcile Position สิ้นวันก่อนคำนวณ Trailing Stop และออกรายงาน
        try:
            from jobs.sync_order_status import sync_live_orders
            await sync_live_orders(bot=bot)
        except Exception as sync_err:
            print(f"⚠️ ซิงค์สถานะ Order สิ้นวันไม่สำเร็จ: {sync_err}")

        # ซิงค์หุ้นที่ถือในพอร์ตจริงให้มี Position ติดตามความปลอดภัยครบถ้วน
        try:
            sync_active_positions()
        except Exception as pt_err:
            print(f"⚠️ ซิงค์ Position พอร์ตสิ้นวันไม่สำเร็จ: {pt_err}")

        eod_actions_log = []
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # 1. ดึง Position ที่เปิดอยู่ทั้งหมดมาประเมินตาม Strategy B (EOD Only)
            cur.execute("""
                SELECT 
                    b.id, b.symbol, b.entry_date, b.entry_price, b.initial_stop_loss,
                    b.max_price_reached, b.trailing_stop_loss, b.current_volume,
                    COALESCE(b.trailing_active, FALSE) AS trailing_active,
                    COALESCE(b.be_below_streak, 0) AS be_below_streak,
                    COALESCE(b.partial_tp_done, FALSE) AS partial_tp_done,
                    p.date AS price_date, p.high AS today_high, p.close AS today_close
                FROM public.bot_active_positions b
                JOIN (
                    SELECT symbol, high, close, date
                    FROM public.stock_price_history
                    WHERE date = (SELECT MAX(date) FROM public.stock_price_history)
                ) p ON b.symbol = p.symbol
                WHERE b.status = 'OPEN';
            """)
            positions = cur.fetchall()

            pending_sells = []
            for pos in positions:
                pos_id = pos["id"]
                sym = pos["symbol"]
                close_p = float(pos["today_close"] or 0)
                curr_max = float(pos["max_price_reached"] or close_p)
                init_sl = float(pos["initial_stop_loss"])
                prev_trailing = float(pos["trailing_stop_loss"]) if pos["trailing_stop_loss"] else None
                entry_p = float(pos["entry_price"])
                curr_vol = int(pos["current_volume"])

                # คำนวณ % แกว่งเฉลี่ย 14 วันก่อน/ถึงวันล่าสุด และจำนวนวันทำการที่ถือครอง
                avg_range_pct = calculate_avg_daily_range_pct(
                    cur, sym, ref_date=pos["price_date"], lookback_days=avg_range_days
                )
                cur.execute("""
                    SELECT COUNT(*) AS cnt
                    FROM public.stock_price_history
                    WHERE symbol = %s AND date > %s AND date <= %s;
                """, (sym, pos["entry_date"], pos["price_date"]))
                holding_days = int(cur.fetchone()["cnt"] or 0)

                ev = evaluate_strategy_b_eod(
                    entry_price=entry_p,
                    close_price=close_p,
                    prev_max=curr_max,
                    initial_sl=init_sl,
                    current_volume=curr_vol,
                    holding_days=holding_days,
                    prev_trailing=prev_trailing,
                    prev_trailing_active=bool(pos["trailing_active"]),
                    prev_be_below_streak=int(pos["be_below_streak"]),
                    prev_partial_tp_done=bool(pos["partial_tp_done"]),
                    avg_daily_range_pct=avg_range_pct,
                    config=config,
                )

                cur.execute("""
                    UPDATE public.bot_active_positions
                    SET max_price_reached = %s,
                        trailing_stop_loss = %s,
                        trailing_active = %s,
                        be_below_streak = %s,
                        partial_tp_done = %s,
                        updated_at = timezone('Asia/Bangkok', now())
                    WHERE id = %s;
                """, (
                    ev["new_max"],
                    ev["new_trailing"],
                    ev["trailing_active"],
                    ev["be_below_streak"],
                    ev["partial_tp_done"],
                    pos_id,
                ))

                if ev["action"] and sym not in excluded_symbols:
                    # ตรวจคำสั่งขายค้างของวันนี้เพื่อป้องกันการส่งซ้ำ
                    cur.execute("""
                        SELECT order_id FROM public.bot_orders
                        WHERE symbol = %s AND side = 'SELL'
                          AND status IN ('SENT', 'QUEUING', 'PARTIAL')
                          AND created_at::date = CURRENT_DATE;
                    """, (sym,))
                    if not cur.fetchone():
                        pending_sells.append((sym, close_p, ev, holding_days, avg_range_pct))

            conn.commit()

            # 1.1 ดำเนินการส่งคำสั่งขาย/แจ้งเตือนสำหรับหุ้นที่เข้าเงื่อนไข EOD (หลัง commit เพื่อไม่ถือ lock)
            for sym, close_p, ev, holding_days, avg_range_pct in pending_sells:
                action = ev["action"]
                sell_vol = int(ev["sell_volume"])
                reason = ev["reason"]
                if not is_eod_action_enabled(action, controls):
                    alert_msg = (
                        f"⚠️ <b>[EOD ALERT ONLY] {sym} เข้าเงื่อนไข {reason}</b>\n"
                        f"• จำนวนแนะนำขาย: <code>{sell_vol:,}</code> หุ้น\n"
                        f"• ราคาปิด: <code>{close_p:.2f}</code> THB ({ev['cur_gain_pct']:+.2f}%)\n"
                        f"• ถือมาแล้ว: <code>{holding_days}</code> วันทำการ | แกว่งเฉลี่ย: <code>{avg_range_pct:.1f}%</code>\n"
                        f"<i>(ปิดสวิตช์ Auto-Sell สำหรับเงื่อนไขนี้ไว้ จึงไม่ส่งคำสั่งขาย)</i>"
                    )
                    await send_telegram_safe(bot, CHAT_ID, alert_msg)
                    eod_actions_log.append(f"🔔 Alert-only {sym}: {reason} ({sell_vol:,} หุ้น)")
                    continue

                res = place_sell_order(
                    symbol=sym,
                    volume=sell_vol,
                    exit_price=close_p,
                    exit_reason=reason,
                )
                if res.get("success"):
                    mode = "DRY_RUN" if "SIM_" in str(res.get("broker_order_no", "")) else "LIVE"
                    sell_msg = (
                        f"🚨 <b>แจ้งเตือนสั่งขายสิ้นวัน [Strategy B - {mode}]</b>\n"
                        f"• หุ้น: <b>{sym}</b> ({sell_vol:,} หุ้น)\n"
                        f"• เงื่อนไข: <code>{reason}</code>\n"
                        f"• ราคาปิด: <code>{close_p:.2f}</code> THB ({ev['cur_gain_pct']:+.2f}%)\n"
                        f"• Order No: <code>{res.get('broker_order_no', 'N/A')}</code>"
                    )
                    await send_telegram_safe(bot, CHAT_ID, sell_msg)
                    eod_actions_log.append(f"✅ สั่งขาย {sym}: {reason} ({sell_vol:,} หุ้น @ {close_p:.2f})")
                else:
                    err_msg = f"❌ [EOD] สั่งขาย {sym} ({reason}) ไม่สำเร็จ: {res.get('error')}"
                    await send_telegram_safe(bot, CHAT_ID, err_msg, parse_mode=None)
                    eod_actions_log.append(err_msg)

            # 2. สร้างข้อความสรุป EOD ประจำวัน
            cur.execute("""
                SELECT line_available, cash_balance 
                FROM public.account_info_history 
                WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1;
            """)
            acc = cur.fetchone()
            line_avail = float(acc["line_available"]) if acc else 0.0

            cur.execute("""
                SELECT 
                    b.symbol, b.entry_price, b.current_volume,
                    COALESCE(p.close, b.entry_price) AS last_price,
                    b.initial_stop_loss, b.trailing_stop_loss,
                    COALESCE(b.is_adopted, false) AS is_adopted,
                    ROUND(((COALESCE(p.close, b.entry_price) - b.entry_price) / b.entry_price * 100)::numeric, 2) AS pnl_pct
                FROM public.bot_active_positions b
                LEFT JOIN (
                    SELECT symbol, close FROM public.stock_price_history
                    WHERE date = (SELECT MAX(date) FROM public.stock_price_history)
                ) p ON b.symbol = p.symbol
                WHERE b.status = 'OPEN'
                ORDER BY pnl_pct DESC;
            """)
            open_items = cur.fetchall()

            msg = (
                f"🌙 <b>สรุปรายงานสถานะพอร์ตสิ้นวัน (EOD Summary)</b>\n"
                f"• อำนาจซื้อคงเหลือ: <code>{line_avail:,.2f}</code> THB\n"
                f"• จำนวนหุ้นที่บอทถือครอง: <b>{len(open_items)}</b> ตัว\n"
                f"------------------------------------\n"
            )

            if not open_items:
                msg += "<i>ไม่มีสถานะหุ้นที่เปิดอยู่</i>"
            else:
                for item in open_items:
                    trail_str = f"{float(item['trailing_stop_loss']):.2f}" if item["trailing_stop_loss"] else "ยังไม่เปิดใช้งาน"
                    badge = "🛡️ [ADOPT]" if item.get("is_adopted") else "🤖 [BOT]"
                    msg += (
                        f"{badge} <b>{item['symbol']}</b> ({item['current_volume']:,} หุ้น)\n"
                        f"• ทุนฐาน: <code>{float(item['entry_price']):.2f}</code> | ปิด: <code>{float(item['last_price']):.2f}</code>\n"
                        f"• กำไร/ขาดทุนรอบนี้: <code>{float(item['pnl_pct']):+.2f}%</code>\n"
                        f"• Initial SL: <code>{float(item['initial_stop_loss']):.2f}</code> THB\n"
                        f"• Trailing SL: <code>{trail_str}</code>\n\n"
                    )

            if eod_actions_log:
                msg += "📌 <b>รายการดำเนินการสิ้นวัน (Strategy B):</b>\n"
                for line in eod_actions_log:
                    msg += f"• {line}\n"
                msg += "\n"

            await send_telegram_safe(bot, CHAT_ID, msg)
            print("✅ ซิงค์ EOD และส่งรายงานพอร์ตสำเร็จ")

    finally:
        conn.close()

async def main():
    start_t = time.time()
    await notify_job_start("Run EOD Sync", "ซิงค์ Trailing Stop สิ้นวันและสรุปพอร์ต PnL")
    try:
        await sync_eod_portfolio()
        await notify_job_finish("Run EOD Sync", elapsed_seconds=time.time() - start_t, summary="ส่งรายงานสรุปพอร์ตสิ้นวันเรียบร้อย")
    except Exception as e:
        await notify_job_finish("Run EOD Sync", elapsed_seconds=time.time() - start_t, success=False, error=str(e))
        raise e

if __name__ == "__main__":
    asyncio.run(main())