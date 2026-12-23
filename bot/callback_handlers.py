
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : callback_handlers.py
LOCATION    : bot/
OCCASION    : ทำงานเบื้องหลังเมื่อมีผู้ใช้กดปุ่ม Inline Keyboard บน Telegram
              เมื่อมีการกดปุ่มผ่าน Telegram โมดูลนี้จะอัปเดตสถานะของสัญญาณในตาราง bot_trade_signals และเตรียมคำสั่งส่งเข้า bot_orders:
DESCRIPTION :  ตัวจัดการปุ่มกดโต้ตอบทั้งหมด:
              1. ระบบ Auto Scanner:
                 - ปรับหุ้น (adj): ตรวจสอบเพดานหุ้นและเงินสดคงเหลือสดๆ
                 - อนุมัติ (app): ดึง ATR14 คำนวณความเสี่ยง และส่งคำสั่งผ่าน order_manager
                 - ปฏิเสธ (rej): อัปเดตสถานะเป็น REJECTED
              2. ระบบ Manual Buy (/buy):
                 - ปรับราคาตาม Tick (mbuy_p)
                 - ปรับจำนวนหุ้น (mbuy_v)
                 - ยืนยันซื้อ (mbuy_conf)
                 - ยกเลิก (mbuy_cancel)
==============================================================================
"""

import os
import json
import html
import asyncio
import psycopg2
from psycopg2.extras import RealDictCursor
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import ContextTypes
from dotenv import load_dotenv

from execution.order_manager import place_buy_order
from execution.settrade_executor import recalculate_stop_loss
from core.audit_logger import log_event

load_dotenv()
CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "bot_config.json")

def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("posql_host", "localhost"),
        port=os.getenv("posql_port", "5432"),
        dbname=os.getenv("posql_db", "stocks"),
        user=os.getenv("posql_user", "postgres"),
        password=os.getenv("posql_password", "postgres"),
        options="-c lock_timeout=5000 -c idle_in_transaction_session_timeout=60000"
    )

async def show_ai_candidate_charts(update: Update, context: ContextTypes.DEFAULT_TYPE, mode: str = "all"):
    """ส่งกราฟเทคนิคอลเฉพาะหุ้นที่ AI ได้ทำการประเมินในรอบล่าสุด"""
    query = update.callback_query
    chat_id = update.effective_chat.id if update.effective_chat else None

    from core.ai.state import get_last_evaluation
    res = get_last_evaluation()
    evaluations = res.get("evaluations", [])

    # Fallback: หากยังไม่มี state file ให้ดึงหุ้น PENDING ล่าสุดจาก DB
    if not evaluations:
        conn = get_db_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT symbol FROM public.bot_trade_signals
                    WHERE status = 'PENDING'
                      AND trade_date = (SELECT MAX(trade_date) FROM public.bot_trade_signals WHERE status = 'PENDING')
                    ORDER BY priority DESC, id ASC
                    LIMIT 10;
                """)
                rows = cur.fetchall()
                if rows:
                    evaluations = [{"symbol": r["symbol"], "decision": "BUY"} for r in rows]
        finally:
            conn.close()

    if not evaluations:
        if query:
            await query.answer("⚠️ ไม่พบข้อมูลหุ้นในรอบการวิเคราะห์ล่าสุด กรุณากด /ai_scan ใหม่", show_alert=True)
        return

    if mode == "buy":
        target_syms = [ev["symbol"] for ev in evaluations if ev.get("decision") == "BUY"]
        label = f"เฉพาะหุ้นที่ AI แนะนำ BUY ({len(target_syms)} ตัว)"
    else:
        target_syms = [ev["symbol"] for ev in evaluations]
        label = f"หุ้นทั้ง {len(target_syms)} ตัวจาก AI Scorecard"

    if not target_syms:
        if query:
            await query.answer("ℹ️ ไม่มีหุ้นตัวใดที่ AI แนะนำ BUY ในรอบนี้", show_alert=True)
        return

    if query:
        await query.answer(f"🔍 กำลังสร้างกราฟ ({label})...")

    syms_str = ", ".join(target_syms)
    await context.bot.send_message(
        chat_id=chat_id,
        text=f"🔍 <b>กำลังสร้างกราฟเทคนิคอล {label}:</b>\n<code>{syms_str}</code>\n<i>(กรุณารอสักครู่ ระบบกำลังวาดกราฟและสร้างปุ่มกด...)</i>",
        parse_mode="HTML"
    )

    try:
        from jobs.run_buy_scanner import scan_and_notify
        await scan_and_notify(
            run_ai=False,
            target_symbols=target_syms,
            chat_id=chat_id,
            bot_instance=context.bot
        )
    except Exception as e:
        await context.bot.send_message(chat_id=chat_id, text=f"❌ เกิดข้อผิดพลาดในการสร้างกราฟ: {e}")


def build_trade_keyboard(signal_id: int, current_shares: int, price: float, pending_order: dict = None, symbol: str = None):
    ''' สร้าง Inline Keyboard สำหรับปรับจำนวนหุ้นและอนุมัติ/ปฏิเสธสัญญาณซื้อ
    ใช้ฟังก์ชันเดียวกับ jobs/run_buy_scanner.py เพื่อให้ปรับจำนวนหุ้นและราคาตรงกันระหว่างการสแกนและการอนุมัติ '''
    from jobs.run_buy_scanner import build_trade_keyboard as b_kbd
    return b_kbd(signal_id, current_shares, price, pending_order=pending_order, symbol=symbol)


def build_auto_buy_text(ctrl: dict, queued_items: list = None) -> str:
    """สร้างข้อความแสดงสถานะระบบ Auto-Buy Controls และคิวรอซื้อวันนี้"""
    enabled = ctrl.get("enabled", False)
    status_str = "🟢 เปิดใช้งาน (ON)" if enabled else "🔴 ปิดใช้งาน (OFF)"
    delay_min = ctrl.get("delay_minutes", 15)
    max_picks = ctrl.get("max_picks_per_day", 2)
    source_mode = ctrl.get("source_mode", "ai_only")
    min_score = ctrl.get("min_confidence_score", 80)
    max_slip = ctrl.get("max_slippage_pct", 2.5)

    lines = [
        "🤖 <b>ตั้งค่าระบบซื้ออัตโนมัติ (Auto-Buy Controls)</b>",
        f"• สถานะหลัก: <b>{status_str}</b>",
        f"• แหล่งคัดกรอง (Source): <code>{source_mode}</code>",
        f"• เวลา Delay ตรวจสอบ: <code>{delay_min} นาที</code>",
        f"• จำนวนสูงสุดต่อวัน: <code>{max_picks} ตัว/วัน</code>",
        f"• คะแนน AI ขั้นต่ำ: <code>{min_score}/100</code> | Max Slippage: <code>{max_slip}%</code>",
        ""
    ]

    if queued_items:
        lines.append(f"⏳ <b>คิวรอซื้อวันนี้ ({len(queued_items)} รายการ):</b>")
        for qi in queued_items:
            exec_t = qi["execute_after"].strftime("%H:%M น.") if qi.get("execute_after") else "-"
            lines.append(
                f"• <b>{qi['symbol']}</b>: <code>{qi['recommended_shares']:,}</code> หุ้น @ "
                f"<code>{float(qi['trigger_price']):.2f}</code> (ส่งหลัง <code>{exec_t}</code>)"
            )
    else:
        lines.append("ℹ️ <i>ไม่มีรายการในคิวรอซื้อ (QUEUED) สำหรับวันนี้</i>")

    lines.extend([
        "",
        "👉 <b>คำสั่งด่วน:</b>",
        "• <code>/auto_buy on</code> / <code>off</code> (เปิด-ปิด)",
        "• <code>/auto_buy delay 15</code> (ปรับเวลา Delay นาที)",
        "• <code>/auto_buy max 2</code> (ปรับจำนวนหุ้นสูงสุด/วัน)",
        "• <code>/auto_buy source ai_only|logic_only|ai_with_logic_fallback</code>",
    ])
    return "\n".join(lines)


def build_auto_buy_keyboard(ctrl: dict, queued_items: list = None) -> InlineKeyboardMarkup:
    """สร้างปุ่ม Inline Keyboard สำหรับจัดการ Auto-Buy"""
    enabled = ctrl.get("enabled", False)
    toggle_label = "🔴 ปิดระบบ Auto-Buy (OFF)" if enabled else "🟢 เปิดระบบ Auto-Buy (ON)"
    keyboard = [[InlineKeyboardButton(toggle_label, callback_data="ab_toggle")]]
    if queued_items:
        for qi in queued_items:
            keyboard.append([
                InlineKeyboardButton(f"❌ ยกเลิก {qi['symbol']}", callback_data=f"cancel_abq:{qi['queue_id']}"),
                InlineKeyboardButton(f"⚡ ซื้อ {qi['symbol']} เลย", callback_data=f"exec_abq:{qi['queue_id']}"),
            ])
        keyboard.append([InlineKeyboardButton("🛑 ยกเลิกคิวทั้งหมดวันนี้", callback_data="cancel_abq_all")])
    return InlineKeyboardMarkup(keyboard)


def build_auto_sell_text(ctrl: dict) -> str:
    """สร้างข้อความแสดงสถานะระบบ Auto-Sell Controls"""
    cut_on = ctrl.get("enable_auto_cut_loss", False)
    sl_on = ctrl.get("enable_auto_stop_loss", False)
    ts_on = ctrl.get("enable_auto_trailing_stop", False)
    tech_on = ctrl.get("enable_auto_technical_sell", False)

    cut_str = "🟢 เปิด (ON)" if cut_on else "🔴 ปิด (OFF)"
    sl_str = "🟢 เปิด (ON)" if sl_on else "🔴 ปิด (OFF)"
    ts_str = "🟢 เปิด (ON)" if ts_on else "🔴 ปิด (OFF)"
    tech_str = "🟢 เปิด (ON)" if tech_on else "🔴 ปิด (OFF)"

    msg = (
        f"🛡️ <b>การตั้งค่าระบบตัดขายอัตโนมัติ (Auto-Sell Controls)</b>\n\n"
        f"• <b>Hard Cut Loss (-10%):</b> {cut_str}\n"
        f"  <i>(ตัดขายทันทีเมื่อขาดทุนถึง -10% ไม่ว่ากรณีใดๆ)</i>\n"
        f"• <b>Initial Stop Loss:</b> {sl_str}\n"
        f"  <i>(ตัดขายเมื่อราคาตลาดหลุดจุด Stop Loss แรกเข้า)</i>\n"
        f"• <b>Trailing Stop Loss:</b> {ts_str}\n"
        f"  <i>(ตัดขายเมื่อราคาย่อตัวหลุด Trailing Stop ที่ยกตามกำไร)</i>\n"
        f"• <b>Technical Sell Signal:</b> {tech_str}\n"
        f"  <i>(ตัดขายเมื่อมีสัญญาณขาย SELL / SELL-STRONG)</i>\n\n"
        f"💡 <i>เงื่อนไขที่ปิด (OFF) บอทจะแจ้งเตือน ⚠️ [ALERT ONLY] เท่านั้น แต่จะไม่ส่งคำสั่งขาย</i>\n\n"
        f"👉 <b>แตะปุ่มด้านล่างเพื่อเปิด/ปิด หรือพิมพ์คำสั่ง:</b>\n"
        f"• <code>/auto_sell trailing on</code> / <code>off</code> (หรือ <code>/auto_sell ts on</code>)\n"
        f"• <code>/auto_sell sl on</code> / <code>off</code>\n"
        f"• <code>/auto_sell cutloss on</code> / <code>off</code>\n"
        f"• <code>/auto_sell all on</code> / <code>off</code>"
    )
    return msg


def build_auto_sell_keyboard(ctrl: dict, view_mode: str = "auto_sell") -> InlineKeyboardMarkup:
    """สร้างปุ่มเปิด/ปิด Auto-Sell Controls"""
    cut_on = ctrl.get("enable_auto_cut_loss", False)
    sl_on = ctrl.get("enable_auto_stop_loss", False)
    ts_on = ctrl.get("enable_auto_trailing_stop", False)
    tech_on = ctrl.get("enable_auto_technical_sell", False)

    btn_cut = f"🛑 Cut Loss: {'🟢 ON' if cut_on else '🔴 OFF'}"
    btn_sl = f"🛡️ Stop Loss: {'🟢 ON' if sl_on else '🔴 OFF'}"
    btn_ts = f"📈 Trailing: {'🟢 ON' if ts_on else '🔴 OFF'}"
    btn_tech = f"📊 Tech Sell: {'🟢 ON' if tech_on else '🔴 OFF'}"

    keyboard = [
        [
            InlineKeyboardButton(btn_cut, callback_data=f"toggle_auto_sell:cut_loss:{view_mode}"),
            InlineKeyboardButton(btn_sl, callback_data=f"toggle_auto_sell:stop_loss:{view_mode}")
        ],
        [
            InlineKeyboardButton(btn_ts, callback_data=f"toggle_auto_sell:trailing_stop:{view_mode}"),
            InlineKeyboardButton(btn_tech, callback_data=f"toggle_auto_sell:technical_sell:{view_mode}")
        ],
        [
            InlineKeyboardButton("⚡ เปิดทั้งหมด (ON)", callback_data=f"toggle_auto_sell:all_on:{view_mode}"),
            InlineKeyboardButton("⛔ ปิดทั้งหมด (OFF)", callback_data=f"toggle_auto_sell:all_off:{view_mode}")
        ]
    ]
    return InlineKeyboardMarkup(keyboard)


def build_status_text(config: dict, job_notify_on: bool) -> str:
    """สร้างข้อความสถานะระบบสำหรับ /status"""
    t_mode = config.get("trading_mode", {})
    mode_str = "🧪 DRY_RUN (จำลองคำสั่ง)" if t_mode.get("dry_run", True) else "🔴 LIVE (เงินจริง)"

    ctrl = config.get("auto_sell_controls", {})
    cut_loss_str = "🟢 เปิด (ON)" if ctrl.get("enable_auto_cut_loss") else "🔴 ปิด (OFF)"
    stop_loss_str = "🟢 เปิด (ON)" if ctrl.get("enable_auto_stop_loss") else "🔴 ปิด (OFF)"
    trail_str = "🟢 เปิด (ON)" if ctrl.get("enable_auto_trailing_stop") else "🔴 ปิด (OFF)"
    tech_str = "🟢 เปิด (ON)" if ctrl.get("enable_auto_technical_sell") else "🔴 ปิด (OFF)"

    from core.market_schedule import is_trading_day_calendar
    from risk_manager import is_market_trading_time
    is_trading, cal_reason = is_trading_day_calendar()
    is_open_now, mkt_reason = is_market_trading_time()
    cal_str = "🟢 วันทำการปกติ" if is_trading else f"🔴 {cal_reason}"
    mkt_str = "🟢 ตลาดเปิดทำการ" if is_open_now else f"🔴 {mkt_reason}"

    job_notify_str = "🟢 เปิด (ON)" if job_notify_on else "🔴 ปิด (OFF)"
    excluded_list = config.get("excluded_symbols", [])

    try:
        from core.settrade_key_manager import get_api_key_status
        api_st = get_api_key_status()
        api_id_masked = html.escape(api_st.get("app_id_masked") or "-")
        exp_thai = html.escape(api_st.get("expire_date_thai") or "ยังไม่ได้ตั้งค่า")
        api_status_text = html.escape(api_st.get("status_text") or "-")
        api_line = (
            f"• Settrade API Key: <code>{api_id_masked}</code>\n"
            f"• วันหมดอายุ API Key: <code>{exp_thai}</code> ({api_status_text})\n"
        )
    except Exception:
        api_line = "• วันหมดอายุ API Key: <i>ไม่สามารถตรวจสอบได้</i>\n"

    msg = (
        f"⚙️ <b>สถานะการทำงานของระบบบอท</b>\n"
        f"• โหมดเทรดปัจจุบัน: <b>{mode_str}</b>\n"
        f"• ปฏิทินวันทำการ SET: <b>{cal_str}</b>\n"
        f"• สถานะตลาดขณะนี้: <b>{mkt_str}</b>\n"
        f"• แจ้งเตือน Background Jobs: <b>{job_notify_str}</b>\n"
        f"{api_line}"
        f"------------------------------------\n"
        f"🛡️ <b>สถานะสวิตช์ขายอัตโนมัติ (Auto-Sell):</b>\n"
        f"• Hard Cut Loss (-10%): {cut_loss_str}\n"
        f"• Initial Stop Loss: {stop_loss_str}\n"
        f"• Trailing Stop Loss: {trail_str}\n"
        f"• Technical Sell Signal: {tech_str}\n"
        f"------------------------------------\n"
        f"🔒 <b>หุ้นที่ได้รับการยกเว้น ({len(excluded_list)} ตัว):</b>\n"
        f"<code>{', '.join(excluded_list)}</code>\n\n"
        f"👉 ปรับ Auto-Sell พิมพ์: <code>/auto_sell</code> หรือแตะปุ่มด้านล่าง\n"
        f"👉 ปรับการแจ้งเตือน Jobs พิมพ์: <code>/notify_job [on|off]</code>\n"
        f"👉 ดูปฏิทินวันหยุดตลาด พิมพ์: <code>/holidays</code>\n"
        f"👉 จัดการ API Key พิมพ์: <code>/api_key</code>"
    )
    return msg


def build_status_keyboard(ctrl: dict, job_notify_on: bool) -> InlineKeyboardMarkup:
    """สร้างคีย์บอร์ดรวมสำหรับหน้า /status พร้อมปุ่ม Toggle Auto-Sell และ Jobs"""
    cut_on = ctrl.get("enable_auto_cut_loss", False)
    sl_on = ctrl.get("enable_auto_stop_loss", False)
    ts_on = ctrl.get("enable_auto_trailing_stop", False)
    tech_on = ctrl.get("enable_auto_technical_sell", False)

    btn_cut = f"🛑 Cut: {'🟢 ON' if cut_on else '🔴 OFF'}"
    btn_sl = f"🛡️ Stop: {'🟢 ON' if sl_on else '🔴 OFF'}"
    btn_ts = f"📈 Trail: {'🟢 ON' if ts_on else '🔴 OFF'}"
    btn_tech = f"📊 Tech: {'🟢 ON' if tech_on else '🔴 OFF'}"

    next_job_action = "off" if job_notify_on else "on"
    btn_job_text = "🔕 ปิดแจ้งเตือน Jobs" if job_notify_on else "🔔 เปิดแจ้งเตือน Jobs"

    keyboard = [
        [
            InlineKeyboardButton(btn_cut, callback_data="toggle_auto_sell:cut_loss:status"),
            InlineKeyboardButton(btn_sl, callback_data="toggle_auto_sell:stop_loss:status")
        ],
        [
            InlineKeyboardButton(btn_ts, callback_data="toggle_auto_sell:trailing_stop:status"),
            InlineKeyboardButton(btn_tech, callback_data="toggle_auto_sell:technical_sell:status")
        ],
        [
            InlineKeyboardButton(btn_job_text, callback_data=f"toggle_job_notify:{next_job_action}:status")
        ]
    ]
    return InlineKeyboardMarkup(keyboard)


async def handle_signal_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    data = query.data.split(":")
    action = data[0]

    if action == "noop":
        await query.answer()
        return

    if action == "has_pending":
        await query.answer("⚠️ หุ้นตัวนี้มีคำสั่งซื้อของวันนี้หรือรอคิวในตลาดแล้ว (ปิดปุ่ม Approve)", show_alert=True)
        return

    if action == "ai_buy":
        sym = data[1] if len(data) > 1 else ""
        await query.answer()
        context.args = [sym]
        from bot.telegram_app import cmd_buy
        await cmd_buy(update, context)
        return

    if action == "ai_credit_refresh":
        await query.answer("🔄 กำลังรีเฟรชข้อมูลโควตา...")
        from bot.telegram_app import cmd_ai_credit
        await cmd_ai_credit(update, context)
        return

    if action == "test_api_key":
        await query.answer("🧪 กำลังทดสอบ Settrade API...")
        from core.settrade_key_manager import test_settrade_connection, get_api_key_status
        ok, msg, details = await asyncio.to_thread(test_settrade_connection)
        status = get_api_key_status()
        if ok:
            line_avail = details.get("line_available")
            acc_str = f"\n• Line Available: <code>{line_avail:,.2f} บาท</code>" if line_avail is not None else ""
            reply = (
                f"✅ <b>ทดสอบการเชื่อมต่อ Settrade API สำเร็จ!</b>\n"
                f"• App ID: <code>{html.escape(status['app_id_masked'])}</code>\n"
                f"• PTT Last: <code>{details.get('ptt_last')}</code> ({details.get('market_status')})"
                f"{acc_str}\n"
                f"• สถานะวันหมดอายุ: <b>{html.escape(status['status_text'])}</b>"
            )
        else:
            reply = (
                f"❌ <b>เชื่อมต่อ Settrade API ไม่สำเร็จ!</b>\n"
                f"• App ID: <code>{html.escape(status['app_id_masked'])}</code>\n"
                f"• สาเหตุ: <code>{html.escape(msg)}</code>\n\n"
                f"💡 เปลี่ยนคีย์ใหม่ได้ด้วย:\n"
                f"<code>/set_api_key &lt;APP_ID&gt; &lt;APP_SECRET&gt; [DD/MM/YYYY]</code>"
            )
        await query.message.reply_text(reply, parse_mode="HTML")
        return

    if action == "run_scan_ai":
        await query.answer()
        from bot.telegram_app import cmd_ai_scan
        context.args = ["1"]
        await cmd_ai_scan(update, context)
        return

    if action in ("ai_charts", "ai_view_scan"):
        mode = data[1] if len(data) > 1 and action == "ai_charts" else "all"
        await show_ai_candidate_charts(update, context, mode=mode)
        return

    if action == "wait_mkt_no":
        sym = data[1] if len(data) > 1 else ""
        await query.answer("ยกเลิกการรอตลาดเปิดแล้ว")
        msg_txt = f"❌ <b>ยกเลิกคำสั่งซื้อ {sym} แล้ว</b> <i>(ไม่รอตลาดเปิด)</i>"
        try:
            if query.message.photo:
                await query.edit_message_caption(caption=msg_txt, parse_mode="HTML")
            else:
                await query.edit_message_text(msg_txt, parse_mode="HTML")
        except Exception:
            pass
        return

    if action in ("wait_mkt_app", "wait_mkt_mbuy"):
        from datetime import time as _dtime
        from jobs.run_auto_buy_executor import now_bangkok, compute_execute_after

        now_bkk = now_bangkok()
        exec_after = compute_execute_after(now_bkk, delay_minutes=0)
        conn = get_db_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if action == "wait_mkt_app":
                    signal_id = int(data[1])
                    shares = int(data[2])
                    custom_price = float(data[3]) if len(data) > 3 else None
                    cur.execute("""
                        SELECT s.*, i.atr14
                        FROM public.bot_trade_signals s
                        LEFT JOIN public.mv_stock_indicators i
                            ON s.symbol = i.symbol AND s.trade_date = i.trade_date
                        WHERE s.id = %s;
                    """, (signal_id,))
                    sig = cur.fetchone()
                    if not sig:
                        await query.answer("⚠️ ไม่พบข้อมูลสัญญาณนี้", show_alert=True)
                        return
                    sym = sig["symbol"]
                    base_price = float(sig["trigger_price"])
                    if custom_price is not None and abs(custom_price - base_price) >= 0.005:
                        from core.tick_utils import round_to_tick
                        price = round_to_tick(custom_price, mode="nearest")
                        sl = recalculate_stop_loss(price)
                        src_type = "USER_FIXED"
                    else:
                        price = base_price
                        sl = float(sig["stop_loss_plan"])
                        src_type = "USER_MARKET"
                    atr_val = float(sig["atr14"]) if sig.get("atr14") else None
                else:
                    signal_id = None
                    sym = data[1].upper()
                    shares = int(data[2])
                    price = float(data[3])
                    sl = recalculate_stop_loss(price)
                    atr_val = None
                    src_type = "USER_FIXED"

                cur.execute("""
                    INSERT INTO public.bot_auto_buy_queue (
                        signal_id, trade_date, symbol, source_type,
                        recommended_shares, trigger_price, stop_loss_plan, atr14,
                        confidence_score, vi_grade, ai_verdict,
                        status, execute_after
                    ) VALUES (
                        %s, CURRENT_DATE, %s, %s,
                        %s, %s, %s, %s,
                        NULL, NULL, 'ผู้ใช้ยืนยันให้รอตลาดเปิดแล้วส่งซ้ำ',
                        'QUEUED', %s
                    )
                    ON CONFLICT (trade_date, symbol) WHERE status IN ('QUEUED', 'EXECUTED')
                    DO NOTHING
                    RETURNING queue_id;
                """, (signal_id, sym, src_type, shares, price, sl, atr_val, exec_after))
                q_row = cur.fetchone()
                conn.commit()
        finally:
            conn.close()

        if q_row:
            qid = q_row["queue_id"]
            exec_str = exec_after.strftime("%H:%M น.")
            log_event("USER_BUY_QUEUED", f"ผู้ใช้ยืนยันรอตลาดเปิดซื้อ {sym} {shares:,} หุ้น (ส่งหลัง {exec_str})", symbol=sym, level="INFO")
            await query.answer(f"⏳ เข้าคิวรอตลาดเปิด ({exec_str}) แล้ว")
            confirm_txt = (
                f"⏳ <b>บันทึกคิวรอตลาดเปิดสำเร็จ</b>\n"
                f"• หุ้น: <b>{sym}</b>\n"
                f"• จำนวน: <code>{shares:,}</code> หุ้น\n"
                f"• ประเภท: <code>{'ราคาตลาดสด' if src_type == 'USER_MARKET' else f'Fix ราคา {price:.2f} บ.'}</code>\n"
                f"• กำหนดส่งคำสั่งอัตโนมัติ: <code>{exec_str}</code>\n\n"
                f"<i>(ระบบจะส่งคำสั่งซื้อให้อัตโนมัติทันทีเมื่อตลาดเปิดรอบถัดไป)</i>"
            )
            kbd = InlineKeyboardMarkup([[InlineKeyboardButton(f"❌ ยกเลิกคิว {sym}", callback_data=f"cancel_abq:{qid}")]])
        else:
            await query.answer(f"⚠️ หุ้น {sym} อยู่ในคิวรอซื้อหรือซื้อไปแล้ววันนี้", show_alert=True)
            confirm_txt = f"⚠️ <b>หุ้น {sym} อยู่ในคิวรอซื้อหรือดำเนินการไปแล้วสำหรับวันนี้</b>"
            kbd = None

        try:
            if query.message.photo:
                await query.edit_message_caption(caption=confirm_txt, parse_mode="HTML", reply_markup=kbd)
            else:
                await query.edit_message_text(confirm_txt, parse_mode="HTML", reply_markup=kbd)
        except Exception:
            pass
        return

    if action == "ab_toggle":
        from core.config_manager import toggle_auto_buy_enabled, get_auto_buy_controls
        ok, new_state = toggle_auto_buy_enabled()
        ctrl = get_auto_buy_controls()
        conn = get_db_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT * FROM public.bot_auto_buy_queue
                    WHERE trade_date = CURRENT_DATE AND status = 'QUEUED'
                    ORDER BY queue_id ASC;
                """)
                queued_items = cur.fetchall()
        finally:
            conn.close()

        alert_txt = "🟢 เปิดระบบ Auto-Buy แล้ว" if new_state else "🔴 ปิดระบบ Auto-Buy แล้ว (Kill Switch)"
        await query.answer(alert_txt)
        try:
            await query.edit_message_text(
                build_auto_buy_text(ctrl, queued_items),
                parse_mode="HTML",
                reply_markup=build_auto_buy_keyboard(ctrl, queued_items)
            )
        except Exception as e:
            if "Message is not modified" not in str(e):
                print(f"[AB_TOGGLE ERR] {e}")
        return

    if action == "cancel_abq":
        queue_id = int(data[1])
        conn = get_db_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    UPDATE public.bot_auto_buy_queue
                    SET status = 'CANCELLED', error_message = 'Cancelled by user via Telegram'
                    WHERE queue_id = %s AND status = 'QUEUED'
                    RETURNING symbol;
                """, (queue_id,))
                row = cur.fetchone()
                conn.commit()
        finally:
            conn.close()

        if row:
            sym = row["symbol"]
            log_event("AUTO_BUY_CANCELLED", f"ผู้ใช้ยกเลิกคิว Auto-Buy {sym} (#{queue_id})", symbol=sym, level="INFO")
            await query.answer(f"❌ ยกเลิกคิว {sym} แล้ว", show_alert=True)
            try:
                await query.message.reply_text(f"❌ <b>ยกเลิกคิว Auto-Buy หุ้น {sym} เรียบร้อยแล้ว</b>", parse_mode="HTML")
            except Exception:
                pass
        else:
            await query.answer("⚠️ คิวนี้ถูกดำเนินการหรือยกเลิกไปแล้ว", show_alert=True)
        return

    if action == "cancel_abq_all":
        conn = get_db_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    UPDATE public.bot_auto_buy_queue
                    SET status = 'CANCELLED', error_message = 'Cancelled all by user via Telegram'
                    WHERE trade_date = CURRENT_DATE AND status = 'QUEUED'
                    RETURNING symbol;
                """)
                rows = cur.fetchall()
                conn.commit()
        finally:
            conn.close()

        syms = [r["symbol"] for r in rows]
        if syms:
            log_event("AUTO_BUY_CANCELLED_ALL", f"ผู้ใช้ยกเลิกคิว Auto-Buy ทั้งหมดวันนี้: {', '.join(syms)}", level="INFO")
            await query.answer(f"🛑 ยกเลิกคิวทั้งหมด {len(syms)} ตัวแล้ว", show_alert=True)
            try:
                await query.edit_message_text(
                    f"🛑 <b>ยกเลิกคิว Auto-Buy ทั้งหมดวันนี้แล้ว ({len(syms)} ตัว):</b>\n<code>{', '.join(syms)}</code>",
                    parse_mode="HTML"
                )
            except Exception:
                pass
        else:
            await query.answer("ℹ️ ไม่มีคิวที่รออยู่สำหรับวันนี้", show_alert=True)
        return

    if action == "exec_abq":
        queue_id = int(data[1])
        await query.answer("⚡ กำลังส่งคำสั่งซื้อทันที...")
        from jobs.run_auto_buy_executor import execute_single_queue_item
        conn = get_db_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM public.bot_auto_buy_queue WHERE queue_id = %s;", (queue_id,))
                q_item = cur.fetchone()
            if not q_item or q_item["status"] != "QUEUED":
                await query.message.reply_text("⚠️ คิวนี้ไม่อยู่ในสถานะ QUEUED แล้ว")
                return
            res = await execute_single_queue_item(
                conn,
                dict(q_item),
                bot=context.bot,
                chat_id=str(query.message.chat_id),
                ignore_delay=True
            )
            if not res.get("success"):
                await query.message.reply_text(
                    f"⚠️ <b>ไม่สามารถซื้อ {q_item['symbol']} ได้:</b> {html.escape(str(res.get('error', '')))}",
                    parse_mode="HTML"
                )
        finally:
            conn.close()
        return

    if action == "toggle_auto_sell":
        from core.config_manager import (
            toggle_auto_sell_control,
            set_all_auto_sell_controls,
            load_bot_config
        )
        from core.job_notifier import is_job_notification_enabled

        setting_key = data[1] if len(data) > 1 else ""
        view_mode = data[2] if len(data) > 2 else "auto_sell"

        if setting_key == "all_on":
            set_all_auto_sell_controls(True)
            alert_msg = "⚡ เปิด Auto-Sell ทุกเงื่อนไขแล้ว"
        elif setting_key == "all_off":
            set_all_auto_sell_controls(False)
            alert_msg = "⛔ ปิด Auto-Sell ทุกเงื่อนไขแล้ว (แจ้งเตือน Alert Only)"
        else:
            ok, new_val, field_name, display_name = toggle_auto_sell_control(setting_key)
            if ok:
                st = "🟢 เปิด" if new_val else "🔴 ปิด"
                alert_msg = f"{st} {display_name} แล้ว"
            else:
                alert_msg = "⚠️ เกิดข้อผิดพลาดในการเปลี่ยนการตั้งค่า"

        await query.answer(alert_msg)

        cfg = load_bot_config()
        ctrl = cfg.get("auto_sell_controls", {})

        if view_mode == "status":
            job_on = is_job_notification_enabled()
            msg = build_status_text(cfg, job_on)
            keyboard = build_status_keyboard(ctrl, job_on)
        else:
            msg = build_auto_sell_text(ctrl)
            keyboard = build_auto_sell_keyboard(ctrl, view_mode="auto_sell")

        try:
            await query.edit_message_text(msg, parse_mode="HTML", reply_markup=keyboard)
        except Exception:
            pass
        return

    if action == "toggle_job_notify":
        from core.job_notifier import set_job_notification_enabled, is_job_notification_enabled
        from core.config_manager import load_bot_config
        target_state = (data[1] == "on")
        set_job_notification_enabled(target_state)
        view_mode = data[2] if len(data) > 2 else "job"

        alert_msg = "🔔 เปิดการแจ้งเตือน Background Jobs แล้ว" if target_state else "🔕 ปิดการแจ้งเตือน Background Jobs แล้ว"
        await query.answer(alert_msg)

        if view_mode == "status":
            cfg = load_bot_config()
            ctrl = cfg.get("auto_sell_controls", {})
            msg = build_status_text(cfg, target_state)
            keyboard = build_status_keyboard(ctrl, target_state)
        else:
            st_text = "🟢 เปิดใช้งานอยู่ (ON)" if target_state else "🔴 ปิดใช้งานอยู่ (OFF)"
            next_action = "off" if target_state else "on"
            btn_text = "🔕 กดเพื่อปิดการแจ้งเตือน" if target_state else "🔔 กดเพื่อเปิดการแจ้งเตือน"

            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton(btn_text, callback_data=f"toggle_job_notify:{next_action}:job")]
            ])

            msg = (
                f"📢 <b>การตั้งค่าแจ้งเตือน Background Jobs (Crontab)</b>\n"
                f"• สถานะปัจจุบัน: <b>{st_text}</b>\n\n"
                f"<i>เมื่อเปิดใช้งาน ระบบจะแจ้งเตือนความคืบหน้าของ Job ทุกตัว:\n"
                f"• run_buy_scanner.py (สแกนหาจังหวะซื้อ)\n"
                f"• run_sell_monitor.py (ตรวจสอบเงื่อนไขขาย)\n"
                f"• sync_order_status.py (ซิงค์สถานะ Order กับ Settrade)\n"
                f"• taskUpdate.py (อัปเดตราคาและ Indicators สิ้นวัน)\n"
                f"• run_eod_sync.py (สรุปพอร์ตสิ้นวัน)</i>\n\n"
                f"👉 กดปุ่มด้านล่าง หรือพิมพ์ <code>/notify_job on</code> / <code>/notify_job off</code>"
            )

        try:
            await query.edit_message_text(msg, parse_mode="HTML", reply_markup=keyboard)
        except Exception:
            pass
        return

    if action == "summary_nav":
        target_mode = data[1] if len(data) > 1 else "overview"
        if target_mode == "history_hint":
            await query.answer("💡 พิมพ์คำสั่ง /history เพื่อดูประวัติการขายรายไม้", show_alert=True)
            return

        from bot.telegram_app import (
            build_summary_overview_text,
            build_summary_day_text,
            build_summary_month_text,
            build_summary_year_text,
            build_summary_keyboard
        )
        conn = get_db_connection()
        try:
            if target_mode == "day":
                msg = build_summary_day_text(conn)
            elif target_mode == "month":
                msg = build_summary_month_text(conn)
            elif target_mode == "year":
                msg = build_summary_year_text(conn)
            else:
                target_mode = "overview"
                msg = build_summary_overview_text(conn)

            kbd = build_summary_keyboard(current_mode=target_mode)
            await query.edit_message_text(msg, parse_mode="HTML", reply_markup=kbd)
            await query.answer()
        except Exception as ex:
            print(f"[SUMMARY NAV ERROR] {ex}")
            await query.answer("เกิดข้อผิดพลาดในการโหลดข้อมูล")
        finally:
            conn.close()
        return

    if action == "exclude_del":
        from core.config_manager import remove_excluded_symbols
        sym = data[1].upper()
        removed, not_found, full_list = remove_excluded_symbols([sym])
        await query.answer(f"นำ {sym} ออกจาก Excluded Symbols แล้ว", show_alert=True)
        sym_list_str = ", ".join(full_list) if full_list else "(ไม่มี)"
        new_msg = (
            f"🗑️ <b>นำหุ้น {sym} ออกจาก Excluded Symbols เรียบร้อยแล้ว</b>\n\n"
            f"🔒 <b>รายชื่อหุ้นที่ได้รับการยกเว้นปัจจุบัน ({len(full_list)} ตัว):</b>\n"
            f"<code>{sym_list_str}</code>\n\n"
            f"👉 เพิ่มหุ้น: <code>/exclude add &lt;SYM&gt;</code>\n"
            f"👉 ลบหุ้น: <code>/exclude del &lt;SYM&gt;</code>"
        )
        try:
            await query.edit_message_text(new_msg, parse_mode="HTML")
        except Exception:
            pass
        return

    if action == "exclude_add":
        from core.config_manager import add_excluded_symbols
        sym = data[1].upper()
        added, already_in, full_list = add_excluded_symbols([sym])
        await query.answer(f"เพิ่ม {sym} เข้า Excluded Symbols แล้ว", show_alert=True)
        sym_list_str = ", ".join(full_list) if full_list else "(ไม่มี)"
        new_msg = (
            f"✅ <b>เพิ่มหุ้น {sym} เข้าสู่ Excluded Symbols เรียบร้อยแล้ว</b>\n\n"
            f"🔒 <b>รายชื่อหุ้นที่ได้รับการยกเว้นปัจจุบัน ({len(full_list)} ตัว):</b>\n"
            f"<code>{sym_list_str}</code>\n\n"
            f"👉 เพิ่มหุ้น: <code>/exclude add &lt;SYM&gt;</code>\n"
            f"👉 ลบหุ้น: <code>/exclude del &lt;SYM&gt;</code>"
        )
        try:
            await query.edit_message_text(new_msg, parse_mode="HTML")
        except Exception:
            pass
        return

    # =========================================================================
    # ส่วนที่ 1: ระบบสั่งซื้อแบบกำหนดเองผ่านคำสั่ง /buy (Manual Buy)
    # =========================================================================
    if action.startswith("mbuy_"):
        from bot.telegram_app import build_manual_buy_keyboard

        if action == "mbuy_cancel":
            await query.answer()
            await query.edit_message_text("❌ <b>ยกเลิกคำสั่งซื้อเรียบร้อยแล้ว</b>", parse_mode="HTML")
            return

        sym = data[1]
        shares = int(data[2])
        price = float(data[3])

        if action in ("mbuy_p", "mbuy_v"):
            if shares < 100:
                await query.answer("⚠️ จำนวนหุ้นขั้นต่ำคือ 100 หุ้น", show_alert=True)
                return
            if price <= 0:
                await query.answer("⚠️ ราคาไม่ถูกต้อง", show_alert=True)
                return

            sl = recalculate_stop_loss(price)
            cost = round(shares * price * 1.0025, 2)

            conn = get_db_connection()
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT line_available FROM public.account_info_history WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1;")
                acc = cur.fetchone()
                line_avail = float(acc["line_available"]) if acc else 0.0

                cur.execute("""
                    SELECT order_id, broker_order_no, status, volume, target_price 
                    FROM public.bot_orders 
                    WHERE symbol = %s AND side = 'BUY' AND status IN ('SENT', 'QUEUING', 'PARTIAL')
                    ORDER BY order_id DESC;
                """, (sym,))
                pending_orders = cur.fetchall()
            conn.close()

            pending_warning = ""
            if pending_orders:
                p_lines = "\n".join([f"  • Ref: <code>{o['broker_order_no'] or o['order_id']}</code> ({o['volume']:,} หุ้น @ <code>{float(o['target_price']):.2f}</code> THB [{o['status']}])" for o in pending_orders])
                pending_warning = (
                    f"\n\n⚠️ <b>คำเตือน: มีคำสั่งซื้อ {sym} ค้างรออยู่ในตลาดแล้ว {len(pending_orders)} รายการ:</b>\n"
                    f"{p_lines}\n"
                    f"👉 <i>หากต้องการส่งคำสั่งนี้เป็น <b>ไม้เพิ่ม</b> ให้กดปุ่มยืนยันซื้อด้านล่าง</i>"
                )

            new_caption = (
                f"🛒 <b>เตรียมส่งคำสั่งซื้อแบบกำหนดเอง: {sym}</b>\n"
                f"• ราคาเสนอซื้อ: <code>{price:.2f}</code> THB\n"
                f"• Initial SL Plan: <code>{sl:.2f}</code> THB\n"
                f"• ยอดเงินที่ต้องใช้: <code>{cost:,.2f}</code> THB\n"
                f"• อำนาจซื้อคงเหลือ: <code>{line_avail:,.2f}</code> THB"
                f"{pending_warning}\n\n"
                f"<i>ปรับราคาหรือจำนวนหุ้นด้านล่างก่อนกดยืนยัน:</i>"
            )
            new_kbd = build_manual_buy_keyboard(sym, shares, price)
            await query.answer()
            await query.edit_message_text(new_caption, parse_mode="HTML", reply_markup=new_kbd)
            return

        elif action == "mbuy_conf":
            sl = recalculate_stop_loss(price)
            await query.answer("⏳ กำลังตรวจสอบวงเงินและส่งคำสั่งซื้อ...")

            exec_res = await asyncio.to_thread(
                place_buy_order,
                signal_id=None,
                symbol=sym,
                volume=shares,
                target_price=price,
                stop_loss_plan=sl,
                atr14=None,
                is_fixed_price=True
            )

            if exec_res.get("success"):
                mode = "DRY_RUN" if "SIM_" in exec_res.get("broker_order_no", "") else "LIVE"
                await query.edit_message_text(
                    f"✅ <b>ส่งคำสั่งซื้อสำเร็จ [{mode}]</b>\n"
                    f"• หุ้น: <b>{sym}</b>\n• จำนวน: <code>{shares:,}</code> หุ้น\n"
                    f"• ราคาเสนอซื้อ: <code>{exec_res.get('buy_price', price):.2f}</code> THB\n"
                    f"• Initial SL: <code>{exec_res.get('stop_loss', sl):.2f}</code> THB\n"
                    f"• Order No: <code>{exec_res.get('broker_order_no')}</code>\n\n"
                    f"<i>(คำสั่งถูกส่งเข้าตลาดและบันทึกลงระบบเรียบร้อย)</i>",
                    parse_mode="HTML"
                )
            else:
                from datetime import time as _dtime
                from jobs.run_auto_buy_executor import now_bangkok, compute_execute_after
                now_bkk = now_bangkok()
                if exec_res.get("market_closed") and now_bkk.time() < _dtime(14, 32):
                    exec_after = compute_execute_after(now_bkk, delay_minutes=0)
                    exec_str = exec_after.strftime("%H:%M น.")
                    ask_txt = (
                        f"⏸️ <b>ตลาดปิดทำการชั่วคราว ({sym})</b>\n"
                        f"• สาเหตุ: {html.escape(str(exec_res.get('error', '')))}\n\n"
                        f"❓ <b>ต้องการให้ระบบรอตลาดเปิด ({exec_str}) แล้วส่งคำสั่งซื้อ {shares:,} หุ้น @ {price:.2f} บ. ให้อัตโนมัติไหมครับ?</b>"
                    )
                    ask_kbd = InlineKeyboardMarkup([
                        [InlineKeyboardButton(f"⏳ รอตลาดเปิดแล้วส่งซ้ำ ({exec_str})", callback_data=f"wait_mkt_mbuy:{sym}:{shares}:{price}")],
                        [InlineKeyboardButton("❌ ไม่ต้องรอ (ยกเลิก)", callback_data=f"wait_mkt_no:{sym}")],
                    ])
                    await query.edit_message_text(ask_txt, parse_mode="HTML", reply_markup=ask_kbd)
                else:
                    await query.edit_message_text(f"❌ <b>ส่งคำสั่งซื้อไม่สำเร็จ:</b>\n\n{exec_res.get('error')}", parse_mode="HTML")
            return

    # =========================================================================
    # ส่วนที่ 1.5: ระบบสั่งขายผ่านการ์ดสแกนพอร์ต (/scan_port) (Manual Sell Panel)
    # =========================================================================
    if action.startswith("msell_"):
        from bot.telegram_app import build_manual_sell_keyboard, build_port_card_keyboard
        from execution.order_manager import place_sell_order

        if action == "msell_cancel":
            sym = data[1]
            max_shares = int(data[2])
            price = float(data[3])
            orig_kbd = build_port_card_keyboard(sym, max_shares, price)
            await query.answer("ยกเลิกหน้าต่างขาย")
            await query.edit_message_reply_markup(reply_markup=orig_kbd)
            return

        if action == "msell_open":
            sym = data[1]
            max_shares = int(data[2])
            price = float(data[3])
            sell_kbd = build_manual_sell_keyboard(sym, max_shares, max_shares, price)
            await query.answer("เปิดหน้าต่างตั้งราคาขาย")
            await query.edit_message_reply_markup(reply_markup=sell_kbd)
            return

        if action in ("msell_p", "msell_v", "msell_pct"):
            sym = data[1]
            shares = int(data[2])
            max_shares = int(data[3])
            price = float(data[4])

            if shares < 100:
                await query.answer("⚠️ จำนวนหุ้นขั้นต่ำคือ 100 หุ้น", show_alert=True)
                return
            if shares > max_shares:
                await query.answer(f"⚠️ เกินจำนวนที่ถือครอง ({max_shares:,} หุ้น)", show_alert=True)
                return
            if price <= 0:
                await query.answer("⚠️ ราคาไม่ถูกต้อง", show_alert=True)
                return

            sell_kbd = build_manual_sell_keyboard(sym, shares, max_shares, price)
            await query.answer()
            await query.edit_message_reply_markup(reply_markup=sell_kbd)
            return

        if action == "msell_conf":
            sym = data[1]
            shares = int(data[2])
            max_shares = int(data[3])
            price = float(data[4])

            try:
                await query.answer("⏳ กำลังส่งคำสั่งขาย...")
            except Exception:
                pass

            exec_res = await asyncio.to_thread(
                place_sell_order,
                symbol=sym,
                volume=shares,
                exit_price=price,
                exit_reason="MANUAL_CARD_SELL"
            )

            if exec_res.get("success"):
                mode = "DRY_RUN" if "SIM_" in exec_res.get("broker_order_no", "") else "LIVE"
                b_no = exec_res.get("broker_order_no", "-")
                est_val = shares * price

                caption_note = (
                    f"\n\n🚨 <b>ส่งคำสั่งขายสำเร็จ [{mode}]</b>\n"
                    f"• หุ้น: <b>{sym}</b>\n"
                    f"• จำนวนขาย: <code>{shares:,}</code> หุ้น @ <code>{price:.2f}</code> THB (~{est_val:,.0f} บ.)\n"
                    f"• Order No: <code>{b_no}</code>\n"
                    f"<i>(คำสั่งถูกส่งเข้าตลาดและบันทึกสถานะเรียบร้อย)</i>"
                )

                rem_shares = max_shares - shares
                if rem_shares >= 100:
                    new_reply_kbd = build_port_card_keyboard(sym, rem_shares, price)
                else:
                    new_reply_kbd = None

                try:
                    if query.message.caption:
                        new_caption = query.message.caption + caption_note
                        await query.edit_message_caption(caption=new_caption, parse_mode="HTML", reply_markup=new_reply_kbd)
                    else:
                        new_text = (query.message.text or "") + caption_note
                        await query.edit_message_text(text=new_text, parse_mode="HTML", reply_markup=new_reply_kbd)
                except Exception as edit_err:
                    print(f"⚠️ Edit message on msell_conf warning: {edit_err}")
                    await query.message.reply_text(caption_note, parse_mode="HTML")
            else:
                err_msg = exec_res.get("error", "ไม่ทราบสาเหตุ")
                retry_hint = ""
                if "ตลาดปิด" in err_msg or "Intermission" in err_msg or "Off-hour" in err_msg:
                    retry_hint = "\n\n💡 <b>คำแนะนำ:</b> กรุณากดส่งคำสั่งขายอีกครั้งหลังจากตลาดเปิดทำการในรอบถัดไปครับ (รอบบ่ายเปิด 14:25 น.)"
                
                err_note = f"❌ <b>ส่งคำสั่งขาย {sym} ไม่สำเร็จ:</b>\n\n{err_msg}{retry_hint}"
                try:
                    await query.message.reply_text(err_note, parse_mode="HTML")
                except Exception as reply_err:
                    print(f"⚠️ Failed to send sell failure message for {sym}: {reply_err}")
            return

    # =========================================================================
    # ส่วนที่ 2: ระบบตรวจจับและอนุมัติของ Auto Scanner (สัญญาณประจำวัน)
    # =========================================================================
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # 1. การปรับจำนวนหุ้นหรือราคา (adj:signal_id:new_shares[:price], adjp:signal_id:shares:new_price)
            if action in ("adj", "adjp"):
                signal_id = int(data[1])
                target_shares = int(data[2])
                custom_price = float(data[3]) if len(data) > 3 else None

                # กฎความปลอดภัย 1: ห้ามต่ำกว่า Board Lot 100 หุ้น
                if target_shares < 100:
                    await query.answer("⚠️ จำนวนหุ้นขั้นต่ำคือ 100 หุ้น", show_alert=True)
                    return

                # กฎความปลอดภัย 2: ตรวจสอบเพดานสูงสุดต่อไม้ตาม config
                config = load_config()
                max_shares = config.get("budget_limits", {}).get("max_shares_per_trade", 200)
                if target_shares > max_shares:
                    await query.answer(f"⚠️ เกินเพดานสูงสุด ({max_shares:,} หุ้น)", show_alert=True)
                    return

                cur.execute("SELECT trigger_price, symbol FROM public.bot_trade_signals WHERE id = %s;", (signal_id,))
                sig = cur.fetchone()
                if not sig:
                    await query.answer("⚠️ ไม่พบข้อมูลสัญญาณนี้", show_alert=True)
                    return
                if custom_price is not None:
                    from core.tick_utils import round_to_tick
                    p = round_to_tick(custom_price, mode="nearest")
                    if p <= 0:
                        await query.answer("⚠️ ราคาไม่ถูกต้อง", show_alert=True)
                        return
                else:
                    p = float(sig["trigger_price"])
                sym = sig["symbol"]
                est_cost = target_shares * p * 1.0025

                # กฎความปลอดภัย 3: เช็คกับ Line Available ล่าสุดสดๆ ป้องกันเงินไม่พอ
                cur.execute("SELECT line_available FROM public.account_info_history WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1;")
                acc = cur.fetchone()
                line_avail = float(acc["line_available"]) if acc else 0.0

                if est_cost > line_avail:
                    await query.answer(f"❌ เงินสดไม่พอ! ต้องการ {est_cost:,.0f} บ. (มี {line_avail:,.0f} บ.)", show_alert=True)
                    return

                await query.answer()
                new_kbd = build_trade_keyboard(signal_id, target_shares, p, symbol=sym)
                await query.edit_message_reply_markup(reply_markup=new_kbd)

            # 2. กดอนุมัติการซื้อ (app:signal_id:shares[:price])
            elif action == "app":
                signal_id = int(data[1])
                final_shares = int(data[2])
                custom_price = float(data[3]) if len(data) > 3 else None

                # ดึงสัญญาณพร้อม Join หาค่า ATR14 และตรวจเช็คสถานะการหมดอายุ (Auto-Expire)
                cur.execute("""
                    SELECT s.*, i.atr14,
                           (s.expired_at IS NOT NULL AND s.expired_at < timezone('Asia/Bangkok', now())) AS is_expired
                    FROM public.bot_trade_signals s
                    LEFT JOIN public.mv_stock_indicators i 
                        ON s.symbol = i.symbol AND s.trade_date = i.trade_date
                    WHERE s.id = %s;
                """, (signal_id,))
                sig = cur.fetchone()

                if not sig or sig["status"] != "PENDING":
                    await query.answer("⚠️ สัญญาณนี้ไม่อยู่ในสถานะรอดำเนินการ", show_alert=True)
                    return

                sym = sig["symbol"]

                # กฎความปลอดภัย 1: ตรวจเช็คการหมดอายุของสัญญาณ (Signal Expiry Check)
                if sig.get("is_expired"):
                    cur.execute("UPDATE public.bot_trade_signals SET status = 'EXPIRED' WHERE id = %s;", (signal_id,))
                    conn.commit()
                    log_event(
                        event_type="EXPIRED_SIGNAL",
                        message=f"ปฏิเสธการอนุมัติ: สัญญาณ {sym} หมดอายุแล้ว",
                        symbol=sym,
                        level="WARNING"
                    )
                    await query.answer("⌛ สัญญาณนี้หมดอายุแล้ว ไม่สามารถอนุมัติได้", show_alert=True)
                    await query.edit_message_caption(
                        caption=f"⌛ <b>สัญญาณหมดอายุ (Expired): {sym}</b>\n<i>(สัญญาณนี้เลยเวลาที่กำหนดแล้ว ระบบยกเลิกอัตโนมัติ)</i>",
                        parse_mode="HTML"
                    )
                    return

                base_price = float(sig["trigger_price"])
                if custom_price is not None:
                    from core.tick_utils import round_to_tick
                    p = round_to_tick(custom_price, mode="nearest")
                    is_custom_price = abs(p - base_price) >= 0.005
                else:
                    p = base_price
                    is_custom_price = False
                if p <= 0:
                    await query.answer("⚠️ ราคาไม่ถูกต้อง", show_alert=True)
                    return
                sl = recalculate_stop_loss(p) if is_custom_price else float(sig["stop_loss_plan"])
                atr = float(sig["atr14"]) if sig.get("atr14") else None
                est_cost = round(final_shares * p * 1.0025, 2)

                # กฎความปลอดภัย 2: ตรวจเช็ค Line Available สดๆ ณ วินาทีที่กด Approve (Race Condition Protection)
                cur.execute("""
                    SELECT line_available 
                    FROM public.account_info_history 
                    WHERE is_disabled = FALSE 
                    ORDER BY import_date DESC LIMIT 1;
                """)
                acc = cur.fetchone()
                line_avail = float(acc["line_available"]) if acc else 0.0

                if est_cost > line_avail:
                    diff = est_cost - line_avail
                    err_msg = f"❌ เงินสดไม่พอ! ต้องการ {est_cost:,.2f} บ. (มี {line_avail:,.2f} บ. ขาดอีก {diff:,.2f} บ.)"
                    log_event(
                        event_type="REJECTED_INSUFFICIENT_CASH",
                        message=f"ปฏิเสธการอนุมัติ {sym}: เงินสดไม่พอ (ต้องการ {est_cost:,.2f} / มี {line_avail:,.2f})",
                        symbol=sym,
                        level="WARNING"
                    )
                    await query.answer(err_msg, show_alert=True)
                    return

                # กฎความปลอดภัย 3: ตรวจสอบคำสั่งซื้อค้างรอคิวอยู่ในตลาด (Duplicate Pending Buy Protection)
                cur.execute("""
                    SELECT order_id, broker_order_no, status 
                    FROM public.bot_orders 
                    WHERE symbol = %s AND side = 'BUY' AND status IN ('SENT', 'QUEUING', 'PARTIAL');
                """, (sym,))
                pending_buy = cur.fetchone()
                if pending_buy:
                    await query.answer(f"⚠️ มีคำสั่งซื้อ {sym} ค้างรอในตลาดแล้ว (#{pending_buy['broker_order_no']})", show_alert=True)
                    return

                # ปิด Transaction ก่อนเรียก place_buy_order เพื่อไม่ให้ถือ Lock ค้างข้าม Connection จนเกิด Deadlock
                conn.commit()

                # ส่งคำสั่งผ่าน Order Manager (Dry-run หรือ Real Trade ตาม Config) แบบไม่บล็อก Event Loop
                exec_result = await asyncio.to_thread(
                    place_buy_order,
                    signal_id=signal_id,
                    symbol=sym,
                    volume=final_shares,
                    target_price=p,
                    stop_loss_plan=sl,
                    atr14=atr,
                    is_fixed_price=is_custom_price
                )

                if exec_result.get("success"):
                    # อัปเดตสัญญาณเป็น APPROVED เฉพาะเมื่อส่งคำสั่งสำเร็จจริง
                    cur.execute("UPDATE public.bot_trade_signals SET status = 'APPROVED', recommended_shares = %s WHERE id = %s;", (final_shares, signal_id))
                    # ยกเลิกคิว Auto-Buy ของหุ้นตัวเดียวกันในวันนี้ เพื่อป้องกันการซื้อซ้ำเมื่อครบเวลา Delay
                    cur.execute("""
                        UPDATE public.bot_auto_buy_queue
                        SET status = 'CANCELLED', error_message = 'Manual approved by user'
                        WHERE symbol = %s AND trade_date = CURRENT_DATE AND status = 'QUEUED';
                    """, (sym,))
                    conn.commit()
                    
                    mode_label = "DRY_RUN (จำลอง)" if "SIM_" in exec_result.get("broker_order_no", "") else "LIVE (ส่งจริง)"
                    await query.edit_message_caption(
                        caption=f"✅ <b>อนุมัติและเปิดสถานะสำเร็จ [{mode_label}]</b>\n"
                                f"• หุ้น: <b>{sym}</b>\n"
                                f"• จำนวน: <code>{final_shares:,}</code> หุ้น\n"
                                f"• ราคาตั้งซื้อ: <code>{exec_result.get('buy_price', p):.2f}</code> THB\n"
                                f"• Initial SL: <code>{exec_result.get('stop_loss', sl):.2f}</code> THB\n"
                                f"• Order No: <code>{exec_result.get('broker_order_no')}</code>\n\n"
                                f"<i>(ระบบเริ่มติดตามสถานะและคุม Stop Loss ใน bot_active_positions แล้ว)</i>",
                        parse_mode="HTML"
                    )
                else:
                    from datetime import time as _dtime
                    from jobs.run_auto_buy_executor import now_bangkok, compute_execute_after
                    now_bkk = now_bangkok()
                    if exec_result.get("market_closed") and now_bkk.time() < _dtime(14, 32):
                        exec_after = compute_execute_after(now_bkk, delay_minutes=0)
                        exec_str = exec_after.strftime("%H:%M น.")
                        price_desc = f"@ {p:.2f} บ." if is_custom_price else "(ราคาตลาดสด)"
                        cb_wait = f"wait_mkt_app:{signal_id}:{final_shares}:{p:.2f}" if is_custom_price else f"wait_mkt_app:{signal_id}:{final_shares}"
                        ask_txt = (
                            f"⏸️ <b>ตลาดปิดทำการชั่วคราว ({sym})</b>\n"
                            f"• สาเหตุ: {html.escape(str(exec_result.get('error', '')))}\n\n"
                            f"❓ <b>ต้องการให้ระบบรอตลาดเปิด ({exec_str}) แล้วส่งคำสั่งซื้อ {final_shares:,} หุ้น {price_desc} ให้อัตโนมัติไหมครับ?</b>"
                        )
                        ask_kbd = InlineKeyboardMarkup([
                            [InlineKeyboardButton(f"⏳ รอตลาดเปิดแล้วส่งซ้ำ ({exec_str})", callback_data=cb_wait)],
                            [InlineKeyboardButton("❌ ไม่ต้องรอ (ยกเลิก)", callback_data=f"wait_mkt_no:{sym}")],
                        ])
                        await query.answer("⏸️ ตลาดปิดอยู่ — กดยืนยันเพื่อรอตลาดเปิด")
                        await query.edit_message_caption(caption=ask_txt, parse_mode="HTML", reply_markup=ask_kbd)
                    else:
                        await query.answer("❌ ส่งคำสั่งซื้อไม่สำเร็จ!", show_alert=True)
                        await query.edit_message_caption(
                            caption=f"❌ <b>ส่งคำสั่งซื้อล้มเหลว ({sym})</b>\nสาเหตุ: {exec_result.get('error')}",
                            parse_mode="HTML"
                        )

            # 3. กดยกเลิก/ปฏิเสธสัญญาณ (rej:signal_id)
            elif action == "rej":
                signal_id = int(data[1])
                cur.execute("SELECT symbol FROM public.bot_trade_signals WHERE id = %s;", (signal_id,))
                row = cur.fetchone()
                sym = row["symbol"] if row else "UNKNOWN"

                cur.execute("UPDATE public.bot_trade_signals SET status = 'REJECTED' WHERE id = %s;", (signal_id,))
                conn.commit()

                log_event(
                    event_type="REJECTED_SIGNAL",
                    message=f"ผู้ใช้กดปฏิเสธสัญญาณ {sym}",
                    symbol=sym,
                    level="INFO"
                )

                await query.edit_message_caption(
                    caption=f"❌ <b>ปฏิเสธสัญญาณ {sym} เรียบร้อยแล้ว</b>",
                    parse_mode="HTML"
                )
    finally:
        conn.close()