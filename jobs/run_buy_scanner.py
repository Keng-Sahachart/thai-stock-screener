#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : run_buy_scanner.py
LOCATION    : jobs/
OCCASION    : รันเป็น Job ประจำวัน รันช่วงเช้าก่อนตลาดเปิด (09:00 น.) หรือรันตอนค่ำหลังอัปเดตข้อมูลเสร็จ
DESCRIPTION : สคริปต์สแกนและยิงแจ้งเตือนพร้อมกราฟ (jobs/run_buy_scanner.py)
              1. สแกนหาหุ้นผ่าน Aggregator
              2. ส่งต่อให้ AI Router วิเคราะห์ 3 มิติ (ขึ้นจริง/หลอก, งบการเงิน, Risk/Reward)
              3. ส่ง Scorecard สรุปผลเข้า Telegram ตามระดับความละเอียด (1=MINIMAL, 2=COMPACT, 3=DETAILED)
              4. รองรับ Auto-buy อัตโนมัติหาก auto_buy_on_top_pick เปิดใช้งาน
==============================================================================
"""

import os
import html
import asyncio
import psycopg2
from psycopg2.extras import RealDictCursor
from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.request import HTTPXRequest 
from dotenv import load_dotenv

import sys
from pathlib import Path
sys.path.append(str(Path(__file__).resolve().parent.parent))

import time
from core.signals.aggregator import run_signal_aggregator
from core.tick_utils import round_to_tick
from execution.settrade_executor import get_realtime_quote
from bot.chart_generator import generate_stock_chart
from core.job_notifier import notify_job_start, notify_job_finish
from core.ai.router import evaluate_candidates, load_config
from core.ai.formatter import format_ai_evaluation_html, parse_detail_level
from core.config_manager import get_auto_buy_controls
from jobs.run_auto_buy_executor import (
    select_auto_buy_candidates,
    enqueue_auto_buy_candidates,
    run_auto_buy_executor,
)

load_dotenv()

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("posql_host", "localhost"),
        port=os.getenv("posql_port", "5432"),
        dbname=os.getenv("posql_db", "stocks"),
        user=os.getenv("posql_user", "postgres"),
        password=os.getenv("posql_password", "postgres")
    )

def get_tradingview_url(symbol: str) -> str:
    """ดึงและสร้าง URL TradingView จาก config/bot_config.json"""
    cfg = load_config()
    tmpl = cfg.get("tradingview_chart_url_template", "https://th.tradingview.com/chart/sYR6pQNG/?symbol=SET%3A{symbol}")
    return tmpl.replace("{symbol}", symbol).replace("[symbol]", symbol)

def build_trade_keyboard(signal_id: int, current_shares: int, price: float, pending_order: dict = None, symbol: str = None):
    keyboard = []
    
    # 📈 ปุ่มเปิดดูกราฟ TradingView
    if symbol:
        tv_url = get_tradingview_url(symbol)
        keyboard.append([
            InlineKeyboardButton(f"📈 เปิดดูกราฟ TradingView ({symbol})", url=tv_url)
        ])

    if pending_order:
        order_ref = pending_order.get('broker_order_no') or f"#{pending_order.get('order_id')}"
        keyboard.extend([
            [
                InlineKeyboardButton(f"🔒 มี Order #{order_ref} แล้ว ({pending_order['status']})", callback_data=f"has_pending:{signal_id}")
            ],
            [
                InlineKeyboardButton("❌ ปิดการ์ดนี้", callback_data=f"rej:{signal_id}")
            ]
        ])
        return InlineKeyboardMarkup(keyboard)

    from core.tick_utils import adjust_price_by_ticks
    cost = current_shares * price * 1.0025
    p_down = adjust_price_by_ticks(price, -1)
    p_up = adjust_price_by_ticks(price, 1)
    keyboard.extend([
        [
            InlineKeyboardButton("🔻 ราคา", callback_data=f"adjp:{signal_id}:{current_shares}:{p_down:.2f}"),
            InlineKeyboardButton(f"💵 {price:.2f} บ.", callback_data="noop"),
            InlineKeyboardButton("🔺 ราคา", callback_data=f"adjp:{signal_id}:{current_shares}:{p_up:.2f}")
        ],
        [
            InlineKeyboardButton("➖ 100", callback_data=f"adj:{signal_id}:{current_shares - 100}:{price:.2f}"),
            InlineKeyboardButton(f"📦 {current_shares:,} หุ้น ({cost:,.0f} บ.)", callback_data="noop"),
            InlineKeyboardButton("➕ 100", callback_data=f"adj:{signal_id}:{current_shares + 100}:{price:.2f}")
        ],
        [
            InlineKeyboardButton(f"✅ Approve ({cost:,.0f} บ.)", callback_data=f"app:{signal_id}:{current_shares}:{price:.2f}"),
            InlineKeyboardButton("❌ Reject", callback_data=f"rej:{signal_id}")
        ]
    ])
    return InlineKeyboardMarkup(keyboard)

async def scan_and_notify(
    run_ai: bool = False,
    detail_level: int = None,
    target_symbols: list = None,
    chat_id: str = None,
    bot_instance = None
):
    start_t = time.time()
    job_desc = "สแกนหาจังหวะซื้อและประเมินด้วย AI" if run_ai else "สแกนหาจังหวะซื้อทางเทคนิคอลและสร้างการ์ดขออนุมัติ"
    await notify_job_start("Run Buy Scanner", job_desc)
    
    if not target_symbols:
        print("🔍 กำลังรัน Aggregator...")
        run_signal_aggregator()

    bot = bot_instance or Bot(token=TOKEN, request=HTTPXRequest(connect_timeout=20.0, read_timeout=60.0, write_timeout=60.0))
    target_chat = chat_id or CHAT_ID
    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if target_symbols:
                cur.execute("""
                    SELECT s.*, i.atr14, a.line_available 
                    FROM public.bot_trade_signals s
                    LEFT JOIN public.mv_stock_indicators i
                        ON s.symbol = i.symbol AND s.trade_date = i.trade_date
                    CROSS JOIN (
                        SELECT line_available FROM public.account_info_history 
                        WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1
                    ) a
                    WHERE s.status = 'PENDING' 
                      AND s.trade_date = (SELECT MAX(trade_date) FROM public.bot_trade_signals WHERE status = 'PENDING')
                      AND s.symbol = ANY(%s)
                    ORDER BY (CASE WHEN s.trigger_price <= 10.0 THEN 1 WHEN s.trigger_price <= 20.0 THEN 2 WHEN s.trigger_price < 30.0 THEN 3 ELSE 4 END), s.priority DESC, s.id ASC;
                """, (target_symbols,))
            else:
                cur.execute("""
                    SELECT s.*, i.atr14, a.line_available 
                    FROM public.bot_trade_signals s
                    LEFT JOIN public.mv_stock_indicators i
                        ON s.symbol = i.symbol AND s.trade_date = i.trade_date
                    CROSS JOIN (
                        SELECT line_available FROM public.account_info_history 
                        WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1
                    ) a
                    WHERE s.status = 'PENDING' 
                      AND s.trade_date = (SELECT MAX(trade_date) FROM public.bot_trade_signals WHERE status = 'PENDING')
                    ORDER BY (CASE WHEN s.trigger_price <= 10.0 THEN 1 WHEN s.trigger_price <= 20.0 THEN 2 WHEN s.trigger_price < 30.0 THEN 3 ELSE 4 END), s.priority DESC, s.id ASC;
                """)
            signals = cur.fetchall()

            if target_symbols:
                found_syms = {s["symbol"] for s in signals}
                missing_syms = [sym for sym in target_symbols if sym not in found_syms]
                for msym in missing_syms:
                    # 1. ตรวจสอบว่ามีสัญญาณ PENDING อยู่แล้วหรือไม่ (กรณี trade_date ก่อนหน้า)
                    cur.execute("""
                        SELECT s.*, a.line_available 
                        FROM public.bot_trade_signals s
                        CROSS JOIN (
                            SELECT line_available FROM public.account_info_history 
                            WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1
                        ) a
                        WHERE s.status = 'PENDING' AND s.symbol = %s
                        ORDER BY s.id DESC LIMIT 1;
                    """, (msym,))
                    existing_sig = cur.fetchone()
                    if existing_sig:
                        signals.append(existing_sig)
                        continue

                    # 2. ถ้ายังไม่มีสัญญาณ ให้สร้างสัญญาณใหม่จากราคาปิดล่าสุดใน stock_price_history
                    cur.execute("""
                        SELECT p.symbol, p.date as trade_date, p.close as trigger_price,
                               round(p.close * 0.955, 2) as stop_loss_plan, 100 as recommended_shares,
                               a.line_available
                        FROM public.stock_price_history p
                        CROSS JOIN (
                            SELECT line_available FROM public.account_info_history 
                            WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1
                        ) a
                        WHERE p.symbol = %s
                        ORDER BY p.date DESC LIMIT 1;
                    """, (msym,))
                    fb = cur.fetchone()
                    if fb:
                        sig_src = "AI_EVALUATION" if run_ai else "MANUAL_SCAN"
                        sig_type = "AI_RECOMMENDED" if run_ai else "USER_REQUEST"
                        sig_reason = "ผ่านการคัดเลือกและแนะนำโดย AI" if run_ai else "สแกนเฉพาะหุ้นตามคำสั่งผู้ใช้ (/scan)"
                        cur.execute("""
                            INSERT INTO public.bot_trade_signals (
                                symbol, trade_date, signal_type, signal_source,
                                trigger_price, stop_loss_plan, recommended_shares,
                                reason, status, priority, expired_at
                            ) VALUES (
                                %s, %s, %s, %s,
                                %s, %s, %s,
                                %s, 'PENDING', 5, timezone('Asia/Bangkok', now()) + INTERVAL '1 day'
                            ) RETURNING id;
                        """, (
                            fb["symbol"], fb["trade_date"], sig_type, sig_src,
                            fb["trigger_price"], fb["stop_loss_plan"], fb["recommended_shares"],
                            sig_reason
                        ))
                        ins = cur.fetchone()
                        fb["id"] = ins["id"]
                        fb["signal_type"] = sig_type
                        fb["signal_source"] = sig_src
                        fb["reason"] = sig_reason
                        fb["status"] = "PENDING"
                        fb["priority"] = 5
                        signals.append(fb)
                        conn.commit()

                # แจ้งเตือนหากมีหุ้นบางตัวที่หาไม่พบในฐานข้อมูล
                found_all = {s["symbol"] for s in signals}
                not_found = [sym for sym in target_symbols if sym not in found_all]
                if not_found:
                    await bot.send_message(
                        chat_id=target_chat,
                        text=f"⚠️ <b>ไม่พบข้อมูลหุ้นในระบบ:</b> <code>{', '.join(not_found)}</code>",
                        parse_mode="HTML"
                    )

                # จัดเรียงลำดับให้ตรงกับ target_symbols
                order_map = {sym: idx for idx, sym in enumerate(target_symbols)}
                signals.sort(key=lambda x: order_map.get(x["symbol"], 999))

            if not signals:
                print("ไม่มีสัญญาณใหม่")
                msg_txt = "🛡️ <b>ผลการสแกนหุ้น</b>\nไม่พบข้อมูลหุ้นที่ระบุในฐานข้อมูล หรือไม่มีสัญญาณซื้อใหม่" if target_symbols else "🛡️ <b>ผลการสแกนประจำวัน</b>\nไม่พบสัญญาณซื้อใหม่ที่ผ่านเกณฑ์ในขณะนี้"
                await bot.send_message(
                    chat_id=target_chat,
                    text=msg_txt,
                    parse_mode="HTML"
                )
                await notify_job_finish("Run Buy Scanner", elapsed_seconds=time.time() - start_t, summary="ไม่พบสัญญาณซื้อใหม่ที่ผ่านเกณฑ์")
                return

            config = load_config()
            ai_cfg = config.get("ai_evaluation", {})
            ab_cfg = get_auto_buy_controls()
            budget_cfg = config.get("budget_limits", {})
            min_lot_size = int(budget_cfg.get("min_lot_size", 100))
            fee_buffer_pct = float(budget_cfg.get("fee_buffer_pct", 0.0025))
            ai_lookup = {}

            # กรองเฉพาะหุ้นที่อำนาจซื้อคงเหลือ (line_available) สามารถซื้อขั้นต่ำ 1 Board Lot ได้
            skipped_unaffordable = []
            if not target_symbols:
                affordable_signals = []
                for s in signals:
                    s_price = float(s["trigger_price"] or 0.0)
                    s_avail = float(s.get("line_available") or 0.0)
                    min_lot_cost = min_lot_size * s_price * (1.0 + fee_buffer_pct)
                    if s_price <= 0 or s_avail < min_lot_cost:
                        skipped_unaffordable.append(s["symbol"])
                        continue

                    # ปรับ recommended_shares ลงอัตโนมัติ หาก line_available ลดลงจากตอนรัน Aggregator
                    rec_sh = int(s.get("recommended_shares") or min_lot_size)
                    rec_cost = rec_sh * s_price * (1.0 + fee_buffer_pct)
                    if rec_cost > s_avail:
                        max_sh = int(s_avail / (s_price * (1.0 + fee_buffer_pct)) // min_lot_size) * min_lot_size
                        s["recommended_shares"] = max(min_lot_size, max_sh)

                    affordable_signals.append(s)

                signals = affordable_signals
                if not signals:
                    skip_note = ""
                    if skipped_unaffordable:
                        skip_preview = ", ".join(skipped_unaffordable[:10])
                        more_txt = f" (+อีก {len(skipped_unaffordable) - 10} ตัว)" if len(skipped_unaffordable) > 10 else ""
                        skip_note = f"\n💸 <i>ข้าม {len(skipped_unaffordable)} ตัวที่เงินคงเหลือไม่พอซื้อขั้นต่ำ {min_lot_size} หุ้น: {skip_preview}{more_txt}</i>"
                    await bot.send_message(
                        chat_id=target_chat,
                        text=f"🛡️ <b>ผลการสแกนประจำวัน</b>\nไม่พบสัญญาณซื้อที่อำนาจซื้อคงเหลือสามารถซื้อได้ในขณะนี้{skip_note}",
                        parse_mode="HTML"
                    )
                    await notify_job_finish("Run Buy Scanner", elapsed_seconds=time.time() - start_t, summary="ไม่พบสัญญาณที่อำนาจซื้อเพียงพอ")
                    return

            # ดึงข้อมูลหุ้นที่ถืออยู่ในพอร์ตปัจจุบัน + วันที่ซื้อล่าสุด (จาก portfolio_stock, bot_active_positions, bot_orders)
            owned_map = {}
            cur.execute("""
                SELECT symbol, current_volume, average_price
                FROM public.portfolio_stock
                WHERE imported_at = (SELECT MAX(imported_at) FROM public.portfolio_stock)
                  AND current_volume > 0;
            """)
            for r in cur.fetchall():
                owned_map[r["symbol"]] = {
                    "volume": int(r["current_volume"] or 0),
                    "avg_price": float(r["average_price"] or 0.0),
                    "last_buy_date": None,
                }

            cur.execute("""
                SELECT symbol, current_volume, entry_price, entry_date
                FROM public.bot_active_positions
                WHERE status = 'OPEN';
            """)
            for r in cur.fetchall():
                sym_k = r["symbol"]
                if sym_k not in owned_map:
                    owned_map[sym_k] = {
                        "volume": int(r["current_volume"] or 0),
                        "avg_price": float(r["entry_price"] or 0.0),
                        "last_buy_date": r["entry_date"],
                    }
                elif not owned_map[sym_k]["last_buy_date"] and r["entry_date"]:
                    owned_map[sym_k]["last_buy_date"] = r["entry_date"]

            if owned_map:
                cur.execute("""
                    SELECT symbol, MAX(COALESCE(executed_at, created_at)::date) AS last_buy_date
                    FROM public.bot_orders
                    WHERE symbol = ANY(%s)
                      AND side = 'BUY'
                      AND status IN ('FILLED', 'PARTIAL')
                    GROUP BY symbol;
                """, (list(owned_map.keys()),))
                for r in cur.fetchall():
                    if r["last_buy_date"]:
                        owned_map[r["symbol"]]["last_buy_date"] = r["last_buy_date"]

            # =================================================================
            # 📊 1. เสนอซื้อด้วย LOGIC (ส่งเข้า Telegram เสมอ)
            # =================================================================
            logic_lines = [
                f"📊 <b>[เสนอซื้อด้วย LOGIC] พบสัญญาณเทคนิคอล {len(signals)} ตัว</b>",
                f"<i>(วันที่สัญญาณ: {signals[0]['trade_date']} | ยอดเงินคงเหลือ: {float(signals[0].get('line_available') or 0):,.2f} บ.)</i>",
                ""
            ]
            for idx, s in enumerate(signals[:15], 1):
                s_price = float(s["trigger_price"])
                s_sl = float(s["stop_loss_plan"])
                s_sh = int(s["recommended_shares"])
                s_cost = s_price * s_sh * 1.0025
                s_reason = html.escape(str(s.get("reason") or s.get("signal_source") or ""))[:70]
                in_port_tag = " 💼<i>[มีในพอร์ต]</i>" if s["symbol"] in owned_map else ""
                logic_lines.append(
                    f"{idx}. <b>{s['symbol']}</b>{in_port_tag} @ <code>{s_price:.2f}</code> "
                    f"(SL <code>{s_sl:.2f}</code> | {s_sh:,} หุ้น ~{s_cost:,.0f} บ.)\n"
                    f"   └ <i>{s_reason}</i>"
                )
            if len(signals) > 15:
                logic_lines.append(f"\n<i>...และอีก {len(signals) - 15} ตัว (แสดงการ์ดด้านล่าง)</i>")
            if skipped_unaffordable:
                skip_preview = ", ".join(skipped_unaffordable[:10])
                more_txt = f" (+อีก {len(skipped_unaffordable) - 10} ตัว)" if len(skipped_unaffordable) > 10 else ""
                logic_lines.append(f"\n💸 <i>ข้าม {len(skipped_unaffordable)} ตัวที่เงินคงเหลือไม่พอซื้อขั้นต่ำ {min_lot_size} หุ้น: {skip_preview}{more_txt}</i>")

            from core.ai.formatter import split_telegram_html
            for lchunk in split_telegram_html("\n".join(logic_lines), max_length=3800):
                await bot.send_message(chat_id=target_chat, text=lchunk, parse_mode="HTML")

            # =================================================================
            # 🤖 2. AI ROUTER EVALUATION LAYER (เสนอซื้อด้วย AI)
            # =================================================================
            if run_ai and ai_cfg.get("enabled", True):
                chosen_level = parse_detail_level(detail_level or ai_cfg.get("default_detail_level", 1))
                max_ai_cands = ai_cfg.get("max_candidates_to_analyze", 10)
                cand_symbols = [s["symbol"] for s in signals][:max_ai_cands]
                target_date = str(signals[0]["trade_date"])

                print(f"🤖 กำลังส่งหุ้น {len(cand_symbols)} ตัวให้ AI Router ประเมิน (ระดับ {chosen_level})...")
                ai_result = evaluate_candidates(symbols=cand_symbols, target_date=target_date, conn=conn)

                if ai_result and ai_result.get("evaluations"):
                    from core.ai.state import save_last_evaluation
                    save_last_evaluation(ai_result)
                    for ev in ai_result.get("evaluations", []):
                        ai_lookup[ev.get("symbol")] = ev

                    # ส่งการ์ดสรุปผล AI Scorecard เข้า Telegram (แบ่งท่อนหากเกิน 4,000 อักษร)
                    scorecard_html = format_ai_evaluation_html(ai_result, detail_level=chosen_level)
                    chunks = split_telegram_html(scorecard_html, max_length=3800)
                    for chunk in chunks:
                        await bot.send_message(chat_id=target_chat, text=chunk, parse_mode="HTML")
                elif ai_result and ai_result.get("error"):
                    err_raw = str(ai_result.get("error", ""))
                    print(f"⚠️ [Buy Scanner] AI Evaluation Error: {err_raw}")
                    if len(err_raw) > 1500:
                        err_raw = err_raw[:1500] + "... (truncated)"
                    err_html = f"⚠️ <b>AI Evaluation Warning:</b>\nไม่สามารถประมวลผล AI ได้ในรอบนี้ (<code>{html.escape(err_raw)}</code>)\nระบบจะส่งการ์ดสัญญาณเทคนิคอลให้ตามปกติ"
                    await bot.send_message(chat_id=target_chat, text=err_html, parse_mode="HTML")

            # =================================================================
            # ⏳ 3. AUTO-BUY QUEUE / PREVIEW (2-Phase: Pre-Market Queue + Delay Check)
            # =================================================================
            queued_symbols = set()
            if not target_symbols:
                selected_ab = select_auto_buy_candidates(signals, ai_lookup, ab_cfg, owned_symbols=set(owned_map.keys()))
                if ab_cfg.get("enabled", False):
                    if selected_ab:
                        delay_min = int(ab_cfg.get("delay_minutes", 15))
                        inserted_q = enqueue_auto_buy_candidates(conn, selected_ab, delay_minutes=delay_min)
                        if inserted_q:
                            ab_lines = [
                                f"⏳ <b>[AUTO-BUY QUEUE] เตรียมสั่งซื้ออัตโนมัติ {len(inserted_q)} ตัว</b>",
                                f"• โหมด: <code>{ab_cfg.get('source_mode')}</code> | Delay: <code>{delay_min} นาที</code> | Max: <code>{ab_cfg.get('max_picks_per_day')} ตัว/วัน</code>",
                                ""
                            ]
                            ab_keyboard = []
                            for qi in inserted_q:
                                queued_symbols.add(qi["symbol"])
                                exec_t = qi["execute_after"].strftime("%H:%M น.") if qi.get("execute_after") else "-"
                                sc_txt = f"AI {qi['confidence_score']}/100 ({qi.get('vi_grade') or '-'})" if qi.get("confidence_score") is not None else "Logic Priority"
                                ab_lines.append(
                                    f"• <b>{qi['symbol']}</b>: <code>{qi['recommended_shares']:,}</code> หุ้น @ <code>{float(qi['trigger_price']):.2f}</code> "
                                    f"| {sc_txt}\n"
                                    f"  ⏰ จะส่งคำสั่งหลังเวลา: <code>{exec_t}</code>"
                                )
                                ab_keyboard.append([
                                    InlineKeyboardButton(f"❌ ยกเลิก {qi['symbol']}", callback_data=f"cancel_abq:{qi['queue_id']}"),
                                    InlineKeyboardButton(f"⚡ ซื้อ {qi['symbol']} เลย", callback_data=f"exec_abq:{qi['queue_id']}"),
                                ])
                            ab_keyboard.append([
                                InlineKeyboardButton("🛑 ยกเลิกคิวทั้งหมดวันนี้", callback_data="cancel_abq_all")
                            ])
                            ab_lines.append("\n<i>(หากไม่กดยกเลิก ระบบจะยิงคำสั่งซื้ออัตโนมัติเมื่อถึงเวลาและตลาดเปิดทำการ)</i>")
                            await bot.send_message(
                                chat_id=target_chat,
                                text="\n".join(ab_lines),
                                parse_mode="HTML",
                                reply_markup=InlineKeyboardMarkup(ab_keyboard)
                            )

                            # หากตั้ง Delay = 0 และอยู่ในโหมด dry_run หรือตลาดเปิดอยู่ ให้ยิงทันที
                            if delay_min == 0:
                                from risk_manager import is_market_trading_time
                                is_dry = config.get("trading_mode", {}).get("dry_run", True)
                                if is_dry or is_market_trading_time()[0]:
                                    await run_auto_buy_executor(force_ignore_delay=False)
                    else:
                        await bot.send_message(
                            chat_id=target_chat,
                            text="ℹ️ <b>[AUTO-BUY QUEUE]</b> ไม่มีหุ้นผ่านเกณฑ์ Auto-Buy ในรอบนี้ (ไม่ส่งคำสั่งซื้ออัตโนมัติ)",
                            parse_mode="HTML"
                        )
                else:
                    # กรณีปิด Auto-Buy อยู่ ให้แจ้ง Preview ว่าตัวไหนเข้าเกณฑ์ Auto-Buy ตาม Config
                    max_p = ab_cfg.get("max_picks_per_day", 2)
                    src_m = ab_cfg.get("source_mode", "ai_only")
                    if selected_ab:
                        picks_str = ", ".join([
                            f"<b>{x['symbol']}</b> ({x['confidence_score']}/100)" if x.get("confidence_score") is not None else f"<b>{x['symbol']}</b>"
                            for x in selected_ab
                        ])
                        prev_msg = (
                            f"🎯 <b>[สรุปตัวเต็ง Auto-Buy ตาม Config]</b>\n"
                            f"• โหมด: <code>{src_m}</code> | โควตา: <code>{max_p} ตัว/วัน</code>\n"
                            f"• หุ้นที่เข้าเกณฑ์: {picks_str}\n"
                            f"<i>(ปัจจุบันปิด Auto-Buy อยู่ — พิมพ์ /auto_buy on หากต้องการให้ซื้ออัตโนมัติ)</i>"
                        )
                    else:
                        prev_msg = (
                            f"🎯 <b>[สรุปตัวเต็ง Auto-Buy ตาม Config]</b>\n"
                            f"• โหมด: <code>{src_m}</code> | โควตา: <code>{max_p} ตัว/วัน</code>\n"
                            f"• <i>ยังไม่มีหุ้นผ่านเกณฑ์ Auto-Buy ในรอบนี้ (และ Auto-Buy ปิดอยู่)</i>"
                        )
                    await bot.send_message(chat_id=target_chat, text=prev_msg, parse_mode="HTML")

            # =================================================================
            # 📊 INDIVIDUAL CANDIDATE CARDS (พร้อมกราฟ)
            # =================================================================
            for sig in signals:
                sym = sig["symbol"]
                p_signal = float(sig["trigger_price"])
                shares = int(sig["recommended_shares"])
                line_avail = float(sig["line_available"] or 0)

                # ดึงราคาตลาดสด (Real-time) จาก Settrade เพื่อกำหนดราคาเสนอซื้อในการ์ด Telegram
                live_quote = await asyncio.to_thread(get_realtime_quote, None, sym) or {}
                live_last = float(live_quote.get("last", 0.0) or 0.0)
                live_bid = float(live_quote.get("bid", 0.0) or 0.0)
                live_offer = float(live_quote.get("offer", 0.0) or 0.0)
                has_live = (live_offer > 0 or live_last > 0)
                if has_live:
                    raw_card_p = live_offer if live_offer > 0 else live_last
                    p = round_to_tick(raw_card_p, mode="nearest")
                    price_line = (
                        f"• ราคาตลาดสด: <code>{live_last:.2f}</code> THB (Bid: <code>{live_bid:.2f}</code> / Offer: <code>{live_offer:.2f}</code>)\n"
                        f"• ราคาเสนอซื้อ: <code>{p:.2f}</code> THB (ปิดสัญญาณ: <code>{p_signal:.2f}</code>) | SL Plan: <code>{float(sig['stop_loss_plan']):.2f}</code> THB\n"
                    )
                else:
                    p = p_signal
                    price_line = f"• ราคาปิด: <code>{p:.2f}</code> THB | SL Plan: <code>{float(sig['stop_loss_plan']):.2f}</code> THB\n"

                cost = shares * p * (1.0 + fee_buffer_pct)
                min_lot_cost = min_lot_size * p * (1.0 + fee_buffer_pct)
                budget_note = ""
                if line_avail < min_lot_cost:
                    budget_note = (
                        f"\n💸 <b>[อำนาจซื้อไม่พอ]:</b> เงินคงเหลือไม่พอซื้อขั้นต่ำ {min_lot_size} หุ้น "
                        f"(ต้องใช้ ~<code>{min_lot_cost:,.2f}</code> บ.)\n"
                    )

                # ตรวจสอบว่ามีคำสั่งซื้อของวันนี้ หรือรอคิวอยู่ในตลาดแล้วหรือไม่
                cur.execute("""
                    SELECT order_id, broker_order_no, status, volume, target_price 
                    FROM public.bot_orders 
                    WHERE symbol = %s AND side = 'BUY' 
                      AND (status IN ('SENT', 'QUEUING', 'PARTIAL') OR created_at::date = CURRENT_DATE)
                    ORDER BY order_id DESC LIMIT 1;
                """, (sym,))
                pending_order = cur.fetchone()

                pending_note = ""
                if pending_order:
                    p_ref = pending_order['broker_order_no'] or f"#{pending_order['order_id']}"
                    p_st = pending_order['status']
                    p_vol = pending_order['volume']
                    p_prc = float(pending_order['target_price'])
                    pending_note = (
                        f"\n\n⚠️ <b>[แจ้งเตือน: หุ้นตัวนี้มีคำสั่งซื้อของวันนี้แล้ว]</b>\n"
                        f"• Order No: <code>{p_ref}</code> ({p_st})\n"
                        f"• จำนวน: <code>{p_vol:,}</code> หุ้น @ <code>{p_prc:.2f}</code> THB\n"
                        f"🔒 <i>(ปิดปุ่ม Approve เพื่อป้องกันการส่งคำสั่งซื้อซ้ำ)</i>"
                    )

                # ตรวจสอบว่ามีหุ้นนี้อยู่ในพอร์ตแล้วหรือไม่ พร้อมวันที่ซื้อล่าสุดและจำนวนวัน
                owned_info = owned_map.get(sym)
                owned_note = ""
                if owned_info:
                    last_dt = owned_info.get("last_buy_date")
                    if last_dt:
                        from datetime import date as _date
                        days_ago = (_date.today() - last_dt).days
                        date_part = f" | ซื้อล่าสุด: <code>{last_dt.strftime('%d/%m/%Y')}</code> (<code>{days_ago}</code> วันที่แล้ว)"
                    else:
                        date_part = " | ซื้อล่าสุด: <i>ไม่พบประวัติในระบบบอท</i>"
                    owned_note = (
                        f"\n💼 <b>[มีอยู่ในพอร์ตแล้ว]:</b> "
                        f"ถืออยู่ <code>{owned_info['volume']:,}</code> หุ้น "
                        f"(ทุนเฉลี่ย <code>{owned_info['avg_price']:.2f}</code> บ.{date_part})\n"
                    )

                ai_ev = ai_lookup.get(sym)
                ai_snippet = ""
                if ai_ev:
                    ai_dec = ai_ev.get("decision", "PASS")
                    ai_score = ai_ev.get("confidence_score", 0)
                    ai_verdict = ai_ev.get("verdict", "")
                    ai_badge = "✅ BUY" if ai_dec == "BUY" else "❌ PASS"
                    ai_snippet = (
                        f"\n🤖 <b>ความเห็น AI:</b> {ai_badge} (<code>{ai_score}/100</code>)\n"
                        f"• <i>{ai_verdict}</i>\n"
                    )

                queued_note = ""
                if sym in queued_symbols:
                    queued_note = "\n⏳ <b>[อยู่ในคิว Auto-Buy วันนี้แล้ว]</b>\n"

                caption = (
                    f"🚨 <b>ตรวจพบสัญญาณซื้อ: {sym}</b>\n"
                    f"{price_line}"
                    f"• แหล่งสัญญาณ: <code>{html.escape(str(sig['signal_source']))}</code>\n"
                    f"• ประมาณการใช้เงิน: <code>{cost:,.2f}</code> THB\n"
                    f"• อำนาจซื้อคงเหลือ: <code>{line_avail:,.2f}</code> THB\n"
                    f"• สัญญาณเทคนิค: {html.escape(str(sig['reason'] or ''))}"
                    f"{ai_snippet}"
                    f"{owned_note}"
                    f"{budget_note}"
                    f"{queued_note}"
                    f"{pending_note}\n\n"
                    + ("<i>กดปุ่ม 🔻 / 🔺 เพื่อปรับราคา หรือ ➖ / ➕ เพื่อปรับจำนวนหุ้นก่อนกด Approve</i>" if not pending_order else "<i>หุ้นนี้มีคำสั่งซื้อในระบบแล้ว</i>")
                )

                reply_markup = build_trade_keyboard(sig["id"], shares, p, pending_order=pending_order, symbol=sym)
                chart_buf = generate_stock_chart(sym)

                try:
                    if chart_buf:
                        await bot.send_photo(chat_id=target_chat, photo=chart_buf, caption=caption, parse_mode="HTML", reply_markup=reply_markup)
                    else:
                        await bot.send_message(chat_id=target_chat, text=caption, parse_mode="HTML", reply_markup=reply_markup)
                    await asyncio.sleep(2)
                except Exception as e:
                    print(f"Error sending {sym}: {e}")

            # ส่งข้อความสรุปปิดท้ายรอบการสแกน
            sym_tag = f" (เฉพาะหุ้น {len(signals)} ตัวที่เลือก)" if target_symbols else ""
            skip_summary_line = (
                f"• ข้ามหุ้นที่เงินไม่พอซื้อขั้นต่ำ {min_lot_size} หุ้น: <code>{len(skipped_unaffordable)}</code> ตัว\n"
                if skipped_unaffordable else ""
            )
            summary_msg = (
                f"🏁 <b>การสแกนเสร็จสิ้น{sym_tag}</b>\n"
                f"• ตรวจพบสัญญาณซื้อทั้งหมด: <code>{len(signals)}</code> รายการ\n"
                f"{skip_summary_line}"
                f"<i>(สามารถกด Approve หรือปรับจำนวนหุ้นผ่านการ์ดด้านบน หรือพิมพ์ /port เพื่อดูยอดเงิน)</i>"
            )
            await bot.send_message(chat_id=target_chat, text=summary_msg, parse_mode="HTML")
            await notify_job_finish("Run Buy Scanner", elapsed_seconds=time.time() - start_t, summary=f"ตรวจพบสัญญาณซื้อ {len(signals)} รายการ")
    except Exception as e:
        await notify_job_finish("Run Buy Scanner", elapsed_seconds=time.time() - start_t, success=False, error=str(e))
        raise e
    finally:
        conn.close()

if __name__ == "__main__":
    level = int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else None
    cfg = load_config()
    should_ai = cfg.get("ai_evaluation", {}).get("enabled", False)
    asyncio.run(scan_and_notify(run_ai=should_ai, detail_level=level))
