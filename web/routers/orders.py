"""Manual buy order API endpoints for the Web Dashboard with Telegram reporting."""

import asyncio
from datetime import datetime
import html
import os
from typing import Optional
from zoneinfo import ZoneInfo

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field
from telegram import Bot
from telegram.request import HTTPXRequest

from core.position_tracker import calculate_initial_stop_loss
from core.tick_utils import get_tick_size, get_tick_size_table_payload, round_to_tick
from execution.order_manager import load_config, place_buy_order
from execution.settrade_executor import get_realtime_quote
from risk_manager import is_market_trading_time
from web.db import get_cursor

router = APIRouter(prefix="/orders", tags=["orders"])


class BuyOrderRequest(BaseModel):
    symbol: str = Field(..., min_length=1, max_length=20)
    volume: int = Field(..., ge=100)
    price: float = Field(..., gt=0)
    stop_loss: Optional[float] = Field(default=None, gt=0)
    atr14: Optional[float] = Field(default=None, ge=0)


async def _send_telegram_html(text: str) -> tuple[bool, Optional[str]]:
    """Send an HTML notification message to the configured Telegram chat."""
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat_id = os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        return False, "Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID"
    try:
        bot = Bot(token=token, request=HTTPXRequest(connect_timeout=15.0, read_timeout=30.0))
        await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML")
        return True, None
    except Exception as exc:
        print(f"[WEB ORDERS] Telegram notify error: {exc}")
        return False, str(exc)


def _fetch_live_quote_payload(symbol: str) -> dict:
    """Fetch live quote (Last, Best Bid, Best Offer) from Settrade API."""
    sym = symbol.strip().upper()
    fetched_at = datetime.now(ZoneInfo("Asia/Bangkok")).strftime("%H:%M:%S")
    try:
        quote = get_realtime_quote(None, sym) or {}
    except Exception as exc:
        return {
            "symbol": sym,
            "last": 0.0,
            "bid": 0.0,
            "offer": 0.0,
            "suggested_buy_price": 0.0,
            "is_live": False,
            "source": "FALLBACK",
            "error": str(exc),
            "fetched_at": fetched_at,
        }

    last_p = float(quote.get("last", 0.0) or 0.0)
    bid_p = float(quote.get("bid", 0.0) or 0.0)
    offer_p = float(quote.get("offer", 0.0) or 0.0)
    base_buy = offer_p if offer_p > 0 else (last_p if last_p > 0 else 0.0)
    suggested_buy = round_to_tick(base_buy, mode="nearest") if base_buy > 0 else 0.0
    is_live = (last_p > 0 or offer_p > 0 or bid_p > 0)
    return {
        "symbol": sym,
        "last": last_p,
        "bid": bid_p,
        "offer": offer_p,
        "suggested_buy_price": suggested_buy,
        "is_live": is_live,
        "source": "SETTRADE" if is_live else "UNAVAILABLE",
        "error": None if is_live else "ไม่พบข้อมูลราคาตลาดสดจาก Settrade API",
        "fetched_at": fetched_at,
    }


@router.get("/quote")
async def get_order_live_quote(symbol: str = Query(..., min_length=1, max_length=20)):
    """Return real-time market quote (Last, Bid, Offer) from Settrade API."""
    sym = symbol.strip().upper()
    return await asyncio.to_thread(_fetch_live_quote_payload, sym)


@router.get("/context")
def get_order_context(symbol: str = Query(..., min_length=1, max_length=20)):
    """Return trading mode, buying power, daily budget usage, market status, and pending BUY orders."""
    sym = symbol.strip().upper()
    config = load_config()
    is_dry_run = bool(config.get("trading_mode", {}).get("dry_run", True))
    budget_cfg = config.get("budget_limits", {})
    max_trades = int(budget_cfg.get("max_trades_per_day", 3))
    max_amount = float(budget_cfg.get("max_amount_per_day_thb", 8000.0))
    fee_buffer = float(budget_cfg.get("fee_buffer_pct", 0.0025))
    risk_cfg = config.get("risk_management", {})
    safety_clamp = risk_cfg.get("safety_clamp", {})
    min_stop_pct = float(safety_clamp.get("min_stop_pct", 4.0))
    max_stop_pct = float(safety_clamp.get("max_stop_pct", 5.5))
    atr_mult_map = risk_cfg.get("atr_multiplier", {})
    check_market = bool(risk_cfg.get("check_market_hours", True))
    is_open, market_reason = is_market_trading_time()

    with get_cursor() as cur:
        cur.execute(
            """
            SELECT quote_type
            FROM public.master_stock_classification
            WHERE UPPER(symbol) = %s
            LIMIT 1
            """,
            (sym,),
        )
        cls_row = cur.fetchone()
        quote_type = (cls_row["quote_type"] if cls_row and cls_row["quote_type"] else "EQUITY")
        atr_multiplier = float(atr_mult_map.get(quote_type, atr_mult_map.get("DEFAULT", 2.0)))
        cur.execute(
            """
            SELECT line_available
            FROM public.account_info_history
            WHERE is_disabled = FALSE
            ORDER BY import_date DESC
            LIMIT 1
            """
        )
        acc = cur.fetchone()
        line_available = float(acc["line_available"]) if acc and acc["line_available"] is not None else 0.0

        cur.execute(
            """
            SELECT COUNT(*) AS trade_count,
                   COALESCE(SUM(volume * COALESCE(executed_price, target_price) * (1.0 + %s)), 0.0) AS spent_today
            FROM public.bot_orders
            WHERE side = 'BUY'
              AND (created_at::date = CURRENT_DATE OR executed_at::date = CURRENT_DATE)
              AND status NOT IN ('REJECTED', 'CANCELLED')
            """,
            (fee_buffer,),
        )
        usage = cur.fetchone()
        trade_count_today = int(usage["trade_count"]) if usage else 0
        spent_today = float(usage["spent_today"]) if usage else 0.0

        cur.execute(
            """
            SELECT order_id, broker_order_no, status, volume, target_price
            FROM public.bot_orders
            WHERE symbol = %s
              AND side = 'BUY'
              AND status IN ('SENT', 'QUEUING', 'PARTIAL')
            ORDER BY order_id DESC
            """,
            (sym,),
        )
        pending_orders = [
            {
                "order_id": r["order_id"],
                "broker_order_no": r["broker_order_no"],
                "status": r["status"],
                "volume": int(r["volume"]) if r["volume"] is not None else 0,
                "target_price": float(r["target_price"]) if r["target_price"] is not None else 0.0,
            }
            for r in cur.fetchall()
        ]

    return {
        "symbol": sym,
        "mode": "DRY_RUN" if is_dry_run else "LIVE",
        "is_dry_run": is_dry_run,
        "line_available": round(line_available, 2),
        "max_trades_per_day": max_trades,
        "max_amount_per_day_thb": max_amount,
        "fee_buffer_pct": fee_buffer,
        "trade_count_today": trade_count_today,
        "spent_today": round(spent_today, 2),
        "check_market_hours": check_market,
        "is_market_open": is_open,
        "market_reason": market_reason,
        "pending_orders": pending_orders,
        "tick_size_table": get_tick_size_table_payload(),
        "risk_config": {
            "quote_type": quote_type,
            "atr_multiplier": atr_multiplier,
            "min_stop_pct": min_stop_pct,
            "max_stop_pct": max_stop_pct,
        },
    }


@router.post("/buy")
async def submit_manual_buy(payload: BuyOrderRequest):
    """Submit a manual BUY order via order_manager and report the result to Telegram."""
    sym = payload.symbol.strip().upper()
    if payload.volume < 100 or payload.volume % 100 != 0:
        raise HTTPException(status_code=400, detail="จำนวนหุ้นต้องเป็นทวีคูณของ 100 (Lot 100) และไม่น้อยกว่า 100 หุ้น")

    raw_price = round(float(payload.price), 4)
    tick = get_tick_size(raw_price, direction=1)
    down_price = round_to_tick(raw_price, mode="down")
    up_price = round_to_tick(raw_price, mode="up")
    if abs(raw_price - down_price) > 1e-6:
        raise HTTPException(
            status_code=400,
            detail=(
                f"ราคาเสนอซื้อ {raw_price:.2f} บาท ไม่ตรง Tick Size ของ SET "
                f"(ช่วงนี้ขั้นละ {tick:.2f} บาท) กรุณาใช้ราคา {down_price:.2f} หรือ {up_price:.2f} บาท"
            ),
        )
    buy_price = down_price
    if buy_price <= 0:
        raise HTTPException(status_code=400, detail="ราคาเสนอซื้อไม่ถูกต้อง")

    config = load_config()
    if payload.stop_loss is not None and 0 < payload.stop_loss < buy_price:
        sl_plan = round_to_tick(payload.stop_loss, mode="down")
    else:
        with get_cursor() as cur:
            cur.execute(
                """
                SELECT quote_type
                FROM public.master_stock_classification
                WHERE UPPER(symbol) = %s
                LIMIT 1
                """,
                (sym,),
            )
            cls_row = cur.fetchone()
            quote_type = (cls_row["quote_type"] if cls_row and cls_row["quote_type"] else "EQUITY")
        sl_raw = calculate_initial_stop_loss(buy_price, payload.atr14, quote_type, config)
        sl_plan = round_to_tick(sl_raw, mode="down")

    is_dry_run = bool(config.get("trading_mode", {}).get("dry_run", True))
    mode_label = "DRY_RUN" if is_dry_run else "LIVE"
    fee_buffer = float(config.get("budget_limits", {}).get("fee_buffer_pct", 0.0025))

    exec_res = await asyncio.to_thread(
        place_buy_order,
        signal_id=None,
        symbol=sym,
        volume=payload.volume,
        target_price=buy_price,
        stop_loss_plan=sl_plan,
        atr14=payload.atr14,
        is_fixed_price=True,
    )

    live_quote = await asyncio.to_thread(_fetch_live_quote_payload, sym)
    quote_line = ""
    if live_quote.get("is_live"):
        quote_line = (
            f"• ราคาตลาดสด: <code>{live_quote['last']:.2f}</code> THB "
            f"(Bid: <code>{live_quote['bid']:.2f}</code> / Offer: <code>{live_quote['offer']:.2f}</code>)\n"
        )

    if exec_res.get("success"):
        actual_price = float(exec_res.get("buy_price", buy_price) or buy_price)
        actual_sl = float(exec_res.get("stop_loss", sl_plan) or sl_plan)
        order_no = str(exec_res.get("broker_order_no") or "")
        actual_mode = "DRY_RUN" if "SIM_" in order_no else mode_label
        est_cost = round(payload.volume * actual_price * (1.0 + fee_buffer), 2)

        tg_msg = (
            f"✅ <b>ส่งคำสั่งซื้อสำเร็จ [{actual_mode}] (Web Dashboard)</b>\n"
            f"• หุ้น: <b>{html.escape(sym)}</b>\n"
            f"• จำนวน: <code>{payload.volume:,}</code> หุ้น\n"
            f"{quote_line}"
            f"• ราคาเสนอซื้อ: <code>{actual_price:.2f}</code> THB\n"
            f"• มูลค่าโดยประมาณ: <code>{est_cost:,.2f}</code> THB\n"
            f"• Initial SL: <code>{actual_sl:.2f}</code> THB\n"
            f"• Order No: <code>{html.escape(order_no)}</code>\n\n"
            f"<i>(ส่งคำสั่งผ่านหน้า Stock Detail และบันทึกลงระบบเรียบร้อย)</i>"
        )
        tg_ok, tg_err = await _send_telegram_html(tg_msg)
        return {
            "success": True,
            "mode": actual_mode,
            "symbol": sym,
            "volume": payload.volume,
            "buy_price": actual_price,
            "stop_loss": actual_sl,
            "estimated_cost": est_cost,
            "broker_order_no": order_no,
            "telegram_sent": tg_ok,
            "telegram_error": tg_err,
        }

    err_text = str(exec_res.get("error") or "ไม่ทราบสาเหตุ")
    tg_msg = (
        f"❌ <b>ส่งคำสั่งซื้อไม่สำเร็จ [{mode_label}] (Web Dashboard)</b>\n"
        f"• หุ้น: <b>{html.escape(sym)}</b> ({payload.volume:,} หุ้น @ <code>{buy_price:.2f}</code> THB)\n"
        f"• สาเหตุ: {html.escape(err_text)}"
    )
    tg_ok, tg_err = await _send_telegram_html(tg_msg)
    return {
        "success": False,
        "mode": mode_label,
        "symbol": sym,
        "market_closed": bool(exec_res.get("market_closed", False)),
        "error": err_text,
        "telegram_sent": tg_ok,
        "telegram_error": tg_err,
    }
