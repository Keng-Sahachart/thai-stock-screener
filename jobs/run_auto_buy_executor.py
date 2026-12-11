#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : run_auto_buy_executor.py
LOCATION    : jobs/
OCCASION    : รันทุก 2 นาทีในช่วงตลาดเปิด (10:02-12:30, 14:30-16:25)
DESCRIPTION : ตัวประมวลผลคิว Auto-Buy (Phase 2: Market-Open Executor)
              - ตรวจสอบคิวใน public.bot_auto_buy_queue ที่ถึงเวลา execute_after แล้ว
              - ตรวจ Guardrails (Max Open Positions, Portfolio Heat, Max Slippage)
              - ส่งคำสั่งซื้อผ่าน order_manager.place_buy_order() พร้อม atr14
              - อัปเดตสถานะคิว + bot_trade_signals และแจ้งเตือนเข้า Telegram
==============================================================================
"""

import os
import sys
import html
import asyncio
from datetime import datetime, time as dtime, timedelta, timezone
from pathlib import Path
import psycopg2
from psycopg2.extras import RealDictCursor
import pandas as pd
from telegram import Bot
from telegram.request import HTTPXRequest
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

load_dotenv()

from core.config_manager import get_auto_buy_controls, load_bot_config
from core.audit_logger import log_event
from execution.order_manager import place_buy_order
import risk_manager as rm

TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
BKK_TZ = timezone(timedelta(hours=7))


def get_db_connection():
    return psycopg2.connect(
        host=os.getenv("posql_host", "localhost"),
        port=os.getenv("posql_port", "5432"),
        dbname=os.getenv("posql_db", "stocks"),
        user=os.getenv("posql_user", "postgres"),
        password=os.getenv("posql_password", "postgres")
    )


def now_bangkok() -> datetime:
    return datetime.now(BKK_TZ)


def compute_execute_after(now_bkk: datetime, delay_minutes: int) -> datetime:
    """
    คำนวณเวลาที่จะส่งคำสั่งซื้ออัตโนมัติ:
    execute_after = max(เวลาปัจจุบัน + delay_minutes, เวลาตลาดเปิด 10:02 น.)
    และหากตกช่วงพักกลางวัน (12:30 - 14:32) ให้เลื่อนไปเปิดบ่าย 14:32 น.
    """
    if now_bkk.tzinfo is None:
        now_bkk = now_bkk.replace(tzinfo=BKK_TZ)

    delay_min = max(0, int(delay_minutes or 0))
    candidate = now_bkk + timedelta(minutes=delay_min)

    morning_exec = candidate.replace(hour=10, minute=2, second=0, microsecond=0)
    afternoon_exec = candidate.replace(hour=14, minute=32, second=0, microsecond=0)

    c_time = candidate.time()
    if c_time < dtime(10, 2):
        return morning_exec
    if dtime(12, 30) < c_time < dtime(14, 32):
        return afternoon_exec
    return candidate


def select_auto_buy_candidates(signals: list, ai_lookup: dict, ab_cfg: dict, owned_symbols: set = None) -> list:
    """
    คัดเลือกหุ้นเข้าคิว Auto-Buy ตาม source_mode และเกณฑ์ Multi-Filter:
    - ai_only: เฉพาะหุ้นที่ AI แนะนำ BUY และผ่านเกณฑ์คะแนน/Trap/VI Grade
    - logic_only: เรียงตามลำดับ Logic (priority DESC, id ASC)
    - ai_with_logic_fallback: ใช้ AI ก่อน หากไม่มีผล AI ค่อยใช้ Logic
    (ข้ามหุ้นที่อยู่ใน owned_symbols เสมอ เพื่อไม่ให้ Auto-Buy ซื้อซ้ำหุ้นที่ถืออยู่แล้ว)
    """
    owned_set = {str(s).upper() for s in (owned_symbols or set())}
    filtered_signals = [s for s in signals if str(s.get("symbol") or "").upper() not in owned_set]

    source_mode = ab_cfg.get("source_mode", "ai_only")
    max_picks = max(1, int(ab_cfg.get("max_picks_per_day", 2)))
    min_score = int(ab_cfg.get("min_confidence_score", 80))
    require_genuine = bool(ab_cfg.get("require_genuine_markup", True))
    allowed_grades = {str(g).upper() for g in ab_cfg.get("allowed_vi_grades", ["GRADE_A", "GRADE_B"])}

    def _from_ai():
        matched = []
        for sig in filtered_signals:
            sym = sig["symbol"]
            ev = ai_lookup.get(sym)
            if not ev:
                continue
            dec = str(ev.get("decision") or "PASS").upper()
            score = int(ev.get("confidence_score") or 0)
            mom_v = str((ev.get("momentum_trap_check") or {}).get("verdict") or "").upper()
            vi_g = str((ev.get("vi_quality_check") or {}).get("grade") or "").upper()

            if dec != "BUY" or score < min_score:
                continue
            if require_genuine and mom_v != "GENUINE_MARKUP":
                continue
            if allowed_grades and vi_g not in allowed_grades:
                continue

            item = dict(sig)
            item["source_type"] = "AI"
            item["confidence_score"] = score
            item["vi_grade"] = vi_g
            item["ai_verdict"] = str(ev.get("verdict") or "")
            matched.append(item)

        matched.sort(key=lambda x: (x.get("confidence_score", 0), x.get("priority", 0)), reverse=True)
        return matched[:max_picks]

    def _from_logic():
        ordered = sorted(filtered_signals, key=lambda x: (-int(x.get("priority", 0) or 0), int(x.get("id", 0) or 0)))
        out = []
        for sig in ordered[:max_picks]:
            item = dict(sig)
            sym = sig["symbol"]
            ev = ai_lookup.get(sym) or {}
            item["source_type"] = "LOGIC"
            item["confidence_score"] = int(ev.get("confidence_score") or 0) if ev else None
            item["vi_grade"] = str((ev.get("vi_quality_check") or {}).get("grade") or "") if ev else None
            item["ai_verdict"] = str(ev.get("verdict") or sig.get("reason") or "")
            out.append(item)
        return out

    if source_mode == "logic_only":
        return _from_logic()
    elif source_mode == "ai_with_logic_fallback":
        return _from_ai() if ai_lookup else _from_logic()
    else:  # ai_only
        return _from_ai() if ai_lookup else []


def enqueue_auto_buy_candidates(conn, selected: list, delay_minutes: int) -> list:
    """บันทึกหุ้นที่ผ่านเกณฑ์ลง public.bot_auto_buy_queue พร้อมเวลา execute_after"""
    if not selected:
        return []

    exec_after = compute_execute_after(now_bangkok(), delay_minutes)
    inserted = []
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        for item in selected:
            cur.execute("""
                INSERT INTO public.bot_auto_buy_queue (
                    signal_id, trade_date, symbol, source_type,
                    recommended_shares, trigger_price, stop_loss_plan, atr14,
                    confidence_score, vi_grade, ai_verdict,
                    status, execute_after
                ) VALUES (
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s,
                    'QUEUED', %s
                )
                ON CONFLICT (trade_date, symbol) WHERE status IN ('QUEUED', 'EXECUTED')
                DO NOTHING
                RETURNING *;
            """, (
                item.get("id"),
                item.get("trade_date"),
                item["symbol"],
                item.get("source_type", "AI"),
                int(item["recommended_shares"]),
                float(item["trigger_price"]),
                float(item["stop_loss_plan"]),
                float(item["atr14"]) if item.get("atr14") else None,
                item.get("confidence_score"),
                item.get("vi_grade"),
                item.get("ai_verdict"),
                exec_after,
            ))
            row = cur.fetchone()
            if row:
                inserted.append(dict(row))
        conn.commit()
    return inserted


def _check_portfolio_guardrails(conn, ab_cfg: dict) -> tuple[bool, str]:
    """ตรวจสอบจำนวน Position สูงสุดและความเสี่ยงรวมพอร์ต (Portfolio Heat)"""
    max_open = int(ab_cfg.get("max_open_positions", 8))
    max_heat = float(ab_cfg.get("max_portfolio_heat_pct", 6.0))

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT COUNT(*) AS cnt FROM public.bot_active_positions WHERE status = 'OPEN';")
        open_cnt = int((cur.fetchone() or {}).get("cnt") or 0)
        if open_cnt >= max_open:
            return False, f"ถือหุ้นครบเพดานสูงสุดแล้ว ({open_cnt}/{max_open} ตัว)"

        if open_cnt > 0 and max_heat > 0:
            try:
                cur.execute("""
                    SELECT p.symbol, p.current_volume, p.average_price, p.market_price
                    FROM public.portfolio_stock p
                    WHERE p.imported_at = (SELECT MAX(imported_at) FROM public.portfolio_stock)
                      AND p.current_volume > 0;
                """)
                port_rows = cur.fetchall()
                if port_rows:
                    df_port = pd.DataFrame(port_rows)
                    for col in ("current_volume", "average_price", "market_price"):
                        df_port[col] = pd.to_numeric(df_port[col], errors="coerce").fillna(0.0)

                    syms = df_port["symbol"].tolist()
                    cur.execute("""
                        SELECT DISTINCT ON (symbol) symbol, atr14
                        FROM public.mv_stock_indicators
                        WHERE symbol = ANY(%s)
                        ORDER BY symbol, trade_date DESC;
                    """, (syms,))
                    ind_rows = cur.fetchall()
                    if ind_rows:
                        df_ind = pd.DataFrame(ind_rows)
                        df_ind["atr14"] = pd.to_numeric(df_ind["atr14"], errors="coerce").fillna(0.0)

                        cur.execute("""
                            SELECT cash_balance FROM public.account_info_history
                            WHERE is_disabled = FALSE ORDER BY import_date DESC LIMIT 1;
                        """)
                        acc = cur.fetchone()
                        cash = float(acc["cash_balance"]) if acc and acc.get("cash_balance") else 0.0
                        port_val = float((df_port["market_price"] * df_port["current_volume"]).sum())
                        total_eq = port_val + cash
                        if total_eq > 0:
                            heat_pct = float(rm.check_portfolio_risk(df_port, df_ind, total_eq))
                            if heat_pct >= max_heat:
                                return False, f"ความเสี่ยงรวมพอร์ต (Portfolio Heat) สูงถึง {heat_pct:.2f}% (เพดาน {max_heat:.2f}%)"
            except Exception as heat_err:
                print(f"[AUTO BUY WARN] ข้ามการตรวจ Portfolio Heat ชั่วคราว: {heat_err}")

    return True, ""


async def execute_single_queue_item(
    conn,
    q_item: dict,
    bot=None,
    chat_id: str = None,
    ignore_delay: bool = False,
) -> dict:
    """ประมวลผลคำสั่ง Auto-Buy 1 รายการจากคิว"""
    ab_cfg = get_auto_buy_controls()
    bot_cfg = load_bot_config()
    is_dry_run = bot_cfg.get("trading_mode", {}).get("dry_run", True)
    mode_label = "DRY_RUN (จำลอง)" if is_dry_run else "LIVE (ส่งจริง)"

    queue_id = q_item["queue_id"]
    sym = q_item["symbol"]
    target_chat = chat_id or CHAT_ID

    if q_item.get("status") != "QUEUED":
        return {"success": False, "error": f"คิว #{queue_id} ({sym}) ไม่อยู่ในสถานะ QUEUED"}

    if not ignore_delay and q_item.get("execute_after"):
        exec_after = q_item["execute_after"]
        if exec_after.tzinfo is None:
            exec_after = exec_after.replace(tzinfo=BKK_TZ)
        if now_bangkok() < exec_after:
            return {"success": False, "deferred": True, "error": f"ยังไม่ถึงเวลา execute_after ({exec_after.strftime('%H:%M')})"}

    source_type = str(q_item.get("source_type") or "AI").upper()
    is_user_pending = source_type in ("USER_MARKET", "USER_FIXED")

    # 1. ตรวจ Portfolio Guardrails (ข้ามสำหรับคำสั่งที่ผู้ใช้ยืนยันเอง)
    if not is_user_pending:
        ok_guard, guard_err = _check_portfolio_guardrails(conn, ab_cfg)
        if not ok_guard:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE public.bot_auto_buy_queue
                    SET status = 'SKIPPED_RISK', error_message = %s, executed_at = timezone('Asia/Bangkok', now())
                    WHERE queue_id = %s;
                """, (guard_err, queue_id))
                conn.commit()
            log_event("AUTO_BUY_SKIPPED_RISK", f"ข้าม Auto-Buy {sym}: {guard_err}", symbol=sym, level="WARNING")
            if bot and target_chat:
                await bot.send_message(
                    chat_id=target_chat,
                    text=f"⚠️ <b>[AUTO-BUY SKIPPED: {sym}]</b>\n• สาเหตุ: {html.escape(guard_err)}",
                    parse_mode="HTML"
                )
            return {"success": False, "skipped_risk": True, "error": guard_err}

    # 2. ส่งคำสั่งซื้อผ่าน Order Manager
    atr_val = float(q_item["atr14"]) if q_item.get("atr14") else None
    is_fixed = (source_type == "USER_FIXED")
    slip_limit = None if is_user_pending else float(ab_cfg.get("max_slippage_pct", 2.5))
    order_res = place_buy_order(
        signal_id=q_item.get("signal_id"),
        symbol=sym,
        volume=int(q_item["recommended_shares"]),
        target_price=float(q_item["trigger_price"]),
        stop_loss_plan=float(q_item["stop_loss_plan"]),
        atr14=atr_val,
        is_fixed_price=is_fixed,
        max_slippage_pct=slip_limit,
    )

    with conn.cursor() as cur:
        if order_res.get("success"):
            cur.execute("""
                UPDATE public.bot_auto_buy_queue
                SET status = 'EXECUTED', order_id = %s, executed_at = timezone('Asia/Bangkok', now())
                WHERE queue_id = %s;
            """, (order_res.get("order_id"), queue_id))
            if q_item.get("signal_id"):
                cur.execute(
                    "UPDATE public.bot_trade_signals SET status = 'APPROVED', recommended_shares = %s WHERE id = %s;",
                    (int(q_item["recommended_shares"]), q_item["signal_id"])
                )
            conn.commit()

            score_str = f"{q_item['confidence_score']}/100" if q_item.get("confidence_score") is not None else "N/A"
            verdict_str = html.escape(str(q_item.get("ai_verdict") or ""))
            msg = (
                f"🤖 <b>[AUTO-BUY EXECUTED] [{mode_label}]</b>\n"
                f"• หุ้น: <b>{sym}</b> (แหล่ง: <code>{q_item.get('source_type', 'AI')}</code>)\n"
                f"• คะแนน AI: <code>{score_str}</code>\n"
                f"• จำนวน: <code>{int(q_item['recommended_shares']):,}</code> หุ้น @ "
                f"<code>{float(order_res.get('buy_price', q_item['trigger_price'])):.2f}</code> THB\n"
                f"• Initial SL: <code>{float(order_res.get('stop_loss', q_item['stop_loss_plan'])):.2f}</code> THB\n"
                f"• Order No: <code>{order_res.get('broker_order_no')}</code>\n"
                f"• เหตุผล: <i>{verdict_str}</i>"
            )
            if bot and target_chat:
                await bot.send_message(chat_id=target_chat, text=msg, parse_mode="HTML")
            return {"success": True, "order_res": order_res}
        else:
            new_status = "SKIPPED_SLIPPAGE" if order_res.get("skipped_slippage") else "FAILED"
            err_txt = str(order_res.get("error") or "Unknown error")
            cur.execute("""
                UPDATE public.bot_auto_buy_queue
                SET status = %s, error_message = %s, executed_at = timezone('Asia/Bangkok', now())
                WHERE queue_id = %s;
            """, (new_status, err_txt, queue_id))
            conn.commit()

            icon = "⏭️" if new_status == "SKIPPED_SLIPPAGE" else "❌"
            if bot and target_chat:
                await bot.send_message(
                    chat_id=target_chat,
                    text=f"{icon} <b>[AUTO-BUY {new_status}: {sym}]</b>\n• สาเหตุ: {html.escape(err_txt)}",
                    parse_mode="HTML"
                )
            return {"success": False, "status": new_status, "error": err_txt}


async def run_auto_buy_executor(force_ignore_delay: bool = False):
    """ประมวลผลคิว Auto-Buy และคิว User รอตลาดเปิด ที่ถึงกำหนดเวลาแล้ว"""
    ab_cfg = get_auto_buy_controls()
    ab_enabled = bool(ab_cfg.get("enabled", False))

    conn = get_db_connection()
    bot = Bot(token=TOKEN, request=HTTPXRequest(connect_timeout=20.0, read_timeout=30.0)) if TOKEN else None
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # 1. กวาดล้างคิวค้างจากวันก่อน
            cur.execute("""
                UPDATE public.bot_auto_buy_queue
                SET status = 'EXPIRED', error_message = 'Expired from previous day'
                WHERE status = 'QUEUED' AND trade_date < CURRENT_DATE;
            """)
            conn.commit()

            # 2. นับจำนวน AI/Logic Auto-Buy ที่ EXECUTED ไปแล้ววันนี้ เทียบกับ max_picks_per_day
            max_picks = int(ab_cfg.get("max_picks_per_day", 2))
            cur.execute("""
                SELECT COUNT(*) AS cnt
                FROM public.bot_auto_buy_queue
                WHERE trade_date = CURRENT_DATE
                  AND status = 'EXECUTED'
                  AND source_type NOT IN ('USER_MARKET', 'USER_FIXED');
            """)
            executed_today = int((cur.fetchone() or {}).get("cnt") or 0)
            remaining_quota = max(0, max_picks - executed_today)

            # 3. ดึงรายการคิวที่ถึงเวลาแล้ว (ถ้าปิด Auto-Buy ให้ดึงเฉพาะ USER_MARKET / USER_FIXED)
            source_filter = "" if ab_enabled else "AND source_type IN ('USER_MARKET', 'USER_FIXED')"
            if force_ignore_delay:
                cur.execute(f"""
                    SELECT * FROM public.bot_auto_buy_queue
                    WHERE status = 'QUEUED' AND trade_date = CURRENT_DATE
                    {source_filter}
                    ORDER BY COALESCE(confidence_score, 0) DESC, queue_id ASC;
                """)
            else:
                cur.execute(f"""
                    SELECT * FROM public.bot_auto_buy_queue
                    WHERE status = 'QUEUED'
                      AND trade_date = CURRENT_DATE
                      AND execute_after <= timezone('Asia/Bangkok', now())
                      {source_filter}
                    ORDER BY COALESCE(confidence_score, 0) DESC, queue_id ASC;
                """)
            due_items = cur.fetchall()

        if not due_items:
            return

        print(f"🤖 [AUTO-BUY EXECUTOR] พบคิวถึงกำหนด {len(due_items)} รายการ (โควตา AI/Logic คงเหลือ: {remaining_quota})")
        for item in due_items:
            is_user_item = str(item.get("source_type") or "").upper() in ("USER_MARKET", "USER_FIXED")
            if not is_user_item and remaining_quota <= 0:
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE public.bot_auto_buy_queue
                        SET status = 'SKIPPED_RISK', error_message = 'Exceeds max_picks_per_day quota', executed_at = timezone('Asia/Bangkok', now())
                        WHERE queue_id = %s;
                    """, (item["queue_id"],))
                    conn.commit()
                continue

            res = await execute_single_queue_item(
                conn,
                dict(item),
                bot=bot,
                chat_id=CHAT_ID,
                ignore_delay=force_ignore_delay,
            )
            if res.get("success") and not is_user_item:
                remaining_quota -= 1
    finally:
        conn.close()


if __name__ == "__main__":
    ignore_flag = "--force" in sys.argv
    asyncio.run(run_auto_buy_executor(force_ignore_delay=ignore_flag))
