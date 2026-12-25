'''
สคริปต์คำนวณและอัปเดตสถานะพอร์ต
ซิงค์หุ้นใหม่เข้า bot_active_positions พร้อมคำนวณ Initial Stop Loss ตาม Safety Clamps (Min 4.0% / Max 8.0%)  
ขยับค่า max_price_reached และยกจุด trailing_stop_loss ขึ้นตามกำไร  
'''
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os
import sys
import json
from pathlib import Path
import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from core.tick_utils import adjust_price_by_ticks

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
        password=os.getenv("posql_password", "postgres")
    )

def calculate_initial_stop_loss(entry_price: float, atr14: float, quote_type: str, config: dict):
    """คำนวณ Initial Stop Loss โดยมี Safety Clamp ควบคุมกรอบ % ขาดทุน"""
    risk_cfg = config["risk_management"]
    multipliers = risk_cfg.get("atr_multiplier", {})
    mult = multipliers.get(quote_type, multipliers.get("DEFAULT", 2.0))
    
    min_stop_pct = risk_cfg["safety_clamp"]["min_stop_pct"]
    max_stop_pct = risk_cfg["safety_clamp"]["max_stop_pct"]

    if atr14 and atr14 > 0:
        calculated_sl = entry_price - (atr14 * mult)
        loss_pct = ((entry_price - calculated_sl) / entry_price) * 100.0
        
        # ปรับให้อยู่ในกรอบ Safety Clamp
        if loss_pct < min_stop_pct:
            final_sl = entry_price * (1.0 - (min_stop_pct / 100.0))
        elif loss_pct > max_stop_pct:
            final_sl = entry_price * (1.0 - (max_stop_pct / 100.0))
        else:
            final_sl = calculated_sl
    else:
        # กรณีไม่มี ATR ให้ใช้ค่า Default Clamp (5%)
        final_sl = entry_price * 0.95

    return round(final_sl, 4)

def calculate_avg_daily_range_pct(cur, symbol: str, ref_date=None, lookback_days: int = 14, default_pct: float = 2.5) -> float:
    """คำนวณ % แกว่งเฉลี่ยต่อวัน ((high - low) / close * 100) ย้อนหลัง lookback_days วันทำการ"""
    if ref_date is not None:
        cur.execute("""
            SELECT high, low, close
            FROM public.stock_price_history
            WHERE symbol = %s AND date <= %s
            ORDER BY date DESC
            LIMIT %s;
        """, (symbol, ref_date, lookback_days))
    else:
        cur.execute("""
            SELECT high, low, close
            FROM public.stock_price_history
            WHERE symbol = %s
            ORDER BY date DESC
            LIMIT %s;
        """, (symbol, lookback_days))
    rows = cur.fetchall()
    ranges = []
    for r in rows:
        if isinstance(r, dict):
            h, l, c = r.get("high"), r.get("low"), r.get("close")
        else:
            h, l, c = r[0], r[1], r[2]
        if h is not None and l is not None and c is not None and float(c) > 0:
            ranges.append(((float(h) - float(l)) / float(c)) * 100.0)
    if not ranges:
        return default_pct
    return round(sum(ranges) / len(ranges), 4)


def calculate_trailing_stop_for_position(
    entry_price: float,
    current_price: float,
    prev_max: float,
    initial_sl: float,
    prev_trailing: float = None,
    atr14: float = None,
    quote_type: str = "EQUITY",
    config: dict = None,
    avg_daily_range_pct: float = None,
    prev_trailing_active: bool = False,
):
    """
    คำนวณ max_price_reached และ trailing_stop_loss ใหม่จาก:
    1) Breakeven Stop (ไม่บังคับ min_ticks เมื่อตั้งค่า min_ticks_above_entry = 0)
    2) Dynamic Trailing Stop (เมื่อกำไรถึง trigger ใช้ 1.5 x %แกว่งเฉลี่ย 14 วัน ตาม Peak)
    3) Step Trailing Stop (เฉพาะกรณี enabled = true)
    4) Dynamic ATR Trailing Stop (Fallback เมื่อปิด dynamic_trailing_stop)
    """
    curr_p = float(current_price or 0.0)
    base_max = float(prev_max or curr_p or 0.0)
    new_max = max(base_max, curr_p)

    if not entry_price or entry_price <= 0:
        return new_max, prev_trailing

    entry_p = float(entry_price)
    init_sl = float(initial_sl)
    max_gain_pct = round(((new_max - entry_p) / entry_p) * 100.0, 4)
    risk_cfg = (config or {}).get("risk_management", {})

    potential_candidates = []
    if prev_trailing is not None:
        potential_candidates.append(float(prev_trailing))

    # 1. Breakeven Stop (ล็อกเท่าทุน + buffer; บังคับ min_ticks เฉพาะเมื่อ > 0)
    be_cfg = risk_cfg.get("breakeven_stop", {})
    if be_cfg.get("enabled", True) and max_gain_pct >= float(be_cfg.get("trigger_profit_pct", 3.0)):
        be_buffer_pct = float(be_cfg.get("buffer_pct", 0.3))
        be_stop_price = round(entry_p * (1.0 + (be_buffer_pct / 100.0)), 4)
        min_ticks = int(be_cfg.get("min_ticks_above_entry", 0))
        if min_ticks > 0:
            be_stop_price = max(be_stop_price, adjust_price_by_ticks(entry_p, min_ticks))
        if be_stop_price > init_sl:
            potential_candidates.append(be_stop_price)

    # 2. Dynamic Trailing Stop จาก % แกว่งเฉลี่ย/วัน (เปิดเมื่อกำไรถึงเป้า เช่น +5.0%)
    dyn_cfg = risk_cfg.get("dynamic_trailing_stop", {})
    dyn_enabled = dyn_cfg.get("enabled", False)
    if dyn_enabled:
        dyn_trigger = float(dyn_cfg.get("trigger_profit_pct", 5.0))
        if prev_trailing_active or max_gain_pct >= dyn_trigger:
            lock_pct = float(dyn_cfg.get("lock_profit_pct", 0.5))
            floor_price = round(entry_p * (1.0 + (lock_pct / 100.0)), 4)
            mult = float(dyn_cfg.get("multiplier", 1.5))
            min_pct = float(dyn_cfg.get("min_pct", 2.5))
            max_pct = float(dyn_cfg.get("max_pct", 8.0))
            base_range_pct = float(avg_daily_range_pct) if (avg_daily_range_pct and avg_daily_range_pct > 0) else 2.5
            trail_pct = min(max(base_range_pct * mult, min_pct), max_pct)
            peak_trail = round(new_max * (1.0 - (trail_pct / 100.0)), 4)
            dyn_stop = max(floor_price, peak_trail)
            if dyn_stop > init_sl:
                potential_candidates.append(dyn_stop)

    # 3. Step Trailing Stop (ขั้นบันได % — ปิดไว้ใน Strategy B)
    step_cfg = risk_cfg.get("step_trailing_stop", {})
    if step_cfg.get("enabled", False):
        for step in step_cfg.get("steps", []):
            trig_pct = float(step.get("trigger_profit_pct", 0.0))
            lock_pct = float(step.get("lock_profit_pct", 0.0))
            min_ticks = int(step.get("min_ticks_above_entry", 0))
            if trig_pct > 0 and max_gain_pct >= trig_pct:
                step_price = round(entry_p * (1.0 + (lock_pct / 100.0)), 4)
                if min_ticks > 0:
                    step_price = max(step_price, adjust_price_by_ticks(entry_p, min_ticks))
                if step_price > init_sl:
                    potential_candidates.append(step_price)

    # 4. Dynamic ATR Trailing Stop (ใช้เป็น Fallback เฉพาะเมื่อปิด dynamic_trailing_stop)
    if not dyn_enabled and atr14 and float(atr14) > 0 and new_max > entry_p:
        multipliers = risk_cfg.get("atr_multiplier", {})
        mult = float(multipliers.get(quote_type or "EQUITY", multipliers.get("DEFAULT", 2.0)))
        atr_trailing = round(new_max - (float(atr14) * mult), 4)
        if atr_trailing > init_sl:
            potential_candidates.append(atr_trailing)

    new_trailing = max(potential_candidates) if potential_candidates else prev_trailing
    return new_max, new_trailing


def evaluate_strategy_b_eod(
    entry_price: float,
    close_price: float,
    prev_max: float,
    initial_sl: float,
    current_volume: int,
    holding_days: int,
    prev_trailing: float = None,
    prev_trailing_active: bool = False,
    prev_be_below_streak: int = 0,
    prev_partial_tp_done: bool = False,
    avg_daily_range_pct: float = 2.5,
    config: dict = None,
) -> dict:
    """
    ประเมินเงื่อนไขออกจากสถานะแบบ B ณ ราคาปิดวัน (EOD) เท่านั้น:
    1) Partial Take Profit 50% เมื่อปิด >= +3.5% และถือ >= 200 หุ้น (ส่วนที่เหลือล็อก BE และรันเทรนด์ต่อ)
    2) Breakeven Stop เมื่อปิดทำ New High >= +3.0% (ล็อกทุน +0.3%, ขายเมื่อปิด < TSL ติดกัน 2 วันทำการ)
    3) Dynamic Trailing Stop เมื่อปิดทำ New High >= +5.0% (ตาม Peak 1.5 x %แกว่งเฉลี่ย, clamp 2.5%-8.0%, ขายเมื่อปิด < TSL)
    4) Time Stop เมื่อถือครบ 15 วันทำการ แล้วยังไม่เคยปิด >= +2.0% และยังไม่เปิด Trailing / ยังไม่แบ่งขาย
    """
    risk_cfg = (config or {}).get("risk_management", {})
    be_cfg = risk_cfg.get("breakeven_stop", {})
    dyn_cfg = risk_cfg.get("dynamic_trailing_stop", {})
    ptp_cfg = risk_cfg.get("partial_take_profit", {})
    ts_cfg = risk_cfg.get("time_stop", {})

    entry_p = float(entry_price)
    close_p = float(close_price)
    init_sl = float(initial_sl)
    new_max = max(float(prev_max or close_p), close_p)
    max_gain_pct = round(((new_max - entry_p) / entry_p) * 100.0, 4) if entry_p > 0 else 0.0
    cur_gain_pct = round(((close_p - entry_p) / entry_p) * 100.0, 4) if entry_p > 0 else 0.0

    new_trailing = float(prev_trailing) if prev_trailing is not None else None
    be_active = new_trailing is not None and new_trailing > init_sl
    trailing_active = bool(prev_trailing_active)
    be_below_streak = int(prev_be_below_streak or 0)
    partial_tp_done = bool(prev_partial_tp_done)

    result = {
        "new_max": new_max,
        "new_trailing": new_trailing,
        "trailing_active": trailing_active,
        "be_below_streak": be_below_streak,
        "partial_tp_done": partial_tp_done,
        "max_gain_pct": max_gain_pct,
        "cur_gain_pct": cur_gain_pct,
        "action": None,       # None | "PARTIAL_TP" | "TRAILING_STOP_HIT" | "TIME_STOP"
        "sell_volume": 0,
        "reason": "",
    }

    if entry_p <= 0 or close_p <= 0:
        return result

    # 1. ตรวจสอบ Partial Take Profit 50% (ถ้ายังไม่ได้ทำและถือ >= min_shares)
    if (
        ptp_cfg.get("enabled", True)
        and not partial_tp_done
        and int(current_volume) >= int(ptp_cfg.get("min_shares", 200))
        and cur_gain_pct >= float(ptp_cfg.get("trigger_profit_pct", 3.5))
    ):
        sell_ratio = float(ptp_cfg.get("sell_ratio", 0.5))
        raw_sell = int(current_volume * sell_ratio)
        sell_vol = (raw_sell // 100) * 100
        if sell_vol >= 100 and (int(current_volume) - sell_vol) >= 100:
            lock_buf = float(ptp_cfg.get("lock_be_buffer_pct", 0.3))
            be_price = round(entry_p * (1.0 + (lock_buf / 100.0)), 4)
            new_trailing = max(new_trailing, be_price) if new_trailing is not None else be_price
            be_active = new_trailing > init_sl
            partial_tp_done = True
            result["action"] = "PARTIAL_TP"
            result["sell_volume"] = sell_vol
            result["reason"] = f"PARTIAL_TP_{int(sell_ratio*100)}PCT"

    # 2. อัปเดตเส้น BE / Dynamic Trailing Stop
    new_max, calc_trailing = calculate_trailing_stop_for_position(
        entry_price=entry_p,
        current_price=close_p,
        prev_max=new_max,
        initial_sl=init_sl,
        prev_trailing=new_trailing,
        config=config,
        avg_daily_range_pct=avg_daily_range_pct,
        prev_trailing_active=trailing_active,
    )
    if calc_trailing is not None:
        new_trailing = calc_trailing
        if new_trailing > init_sl:
            be_active = True

    if dyn_cfg.get("enabled", True) and max_gain_pct >= float(dyn_cfg.get("trigger_profit_pct", 5.0)):
        trailing_active = True

    # ถ้าเพิ่งยิง PARTIAL_TP ไปวันนี้ ให้ถือครึ่งที่เหลือต่อและบันทึกสถานะก่อน
    if result["action"] == "PARTIAL_TP":
        result["new_max"] = new_max
        result["new_trailing"] = new_trailing
        result["trailing_active"] = trailing_active
        result["be_below_streak"] = 0
        result["partial_tp_done"] = partial_tp_done
        return result

    # 3. ตัดสินใจขาย (ใช้ < แทน <=)
    if trailing_active and new_trailing is not None:
        be_below_streak = 0
        if close_p < new_trailing:
            result["action"] = "TRAILING_STOP_HIT"
            result["sell_volume"] = int(current_volume)
            result["reason"] = "TRAILING_STOP_HIT"
    elif be_active and new_trailing is not None:
        confirm_days = int(be_cfg.get("confirm_days", 2))
        if close_p < new_trailing:
            be_below_streak += 1
            if be_below_streak >= confirm_days:
                result["action"] = "TRAILING_STOP_HIT"
                result["sell_volume"] = int(current_volume)
                result["reason"] = "TRAILING_STOP_HIT"
        else:
            be_below_streak = 0

    # 4. ตรวจสอบ Time Stop (เมื่อยังไม่เข้าเงื่อนไขขายอื่น และยังไม่เปิด Trailing / ยังไม่แบ่งขาย)
    if (
        result["action"] is None
        and ts_cfg.get("enabled", True)
        and not trailing_active
        and not partial_tp_done
        and int(holding_days) >= int(ts_cfg.get("max_holding_days", 15))
        and max_gain_pct < float(ts_cfg.get("min_max_gain_pct", 2.0))
    ):
        result["action"] = "TIME_STOP"
        result["sell_volume"] = int(current_volume)
        result["reason"] = "TIME_STOP"

    result["new_max"] = new_max
    result["new_trailing"] = new_trailing
    result["trailing_active"] = trailing_active
    result["be_below_streak"] = be_below_streak
    result["partial_tp_done"] = partial_tp_done
    return result


def sync_active_positions():
    config = load_config()
    excluded_symbols = set(config.get("excluded_symbols", []))

    conn = get_db_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            # 1. ดึงพอร์ตล่าสุดพร้อมข้อมูล Indicators
            cur.execute("""
                SELECT 
                    p.symbol,
                    p.current_volume,
                    p.average_price,
                    p.market_price,
                    c.quote_type,
                    i.atr14,
                    b.id AS position_id,
                    b.entry_price,
                    b.initial_stop_loss,
                    b.max_price_reached,
                    b.trailing_stop_loss
                FROM portfolio_stock p
                LEFT JOIN master_stock_classification c ON p.symbol = c.symbol
                LEFT JOIN bot_active_positions b ON p.symbol = b.symbol AND b.status = 'OPEN'
                LEFT JOIN mv_stock_indicators i ON p.symbol = i.symbol 
                    AND i.trade_date = (SELECT MAX(trade_date) FROM mv_stock_indicators)
                WHERE p.imported_at = (SELECT MAX(imported_at) FROM portfolio_stock);
            """)
            rows = cur.fetchall()

            for row in rows:
                sym = row["symbol"]
                curr_vol = row["current_volume"]
                mkt_price = float(row["market_price"] or 0)
                avg_price = float(row["average_price"] or 0)
                atr = float(row["atr14"]) if row["atr14"] else None
                q_type = row["quote_type"] or "EQUITY"

                # ข้ามหุ้นที่อยู่ในรายชื่อยกเว้น (หุ้นติดดอยเดิม)
                if sym in excluded_symbols:
                    continue

                # [Case A] เป็นหุ้นที่บอทเปิดสถานะไว้แล้ว -> อัปเดตปริมาณหุ้น (และ Trailing Stop เฉพาะเมื่อไม่ใช่ EOD_ONLY)
                if row["position_id"]:
                    pos_id = row["position_id"]
                    trailing_eval_mode = config.get("risk_management", {}).get("trailing_eval_mode", "EOD_ONLY")
                    if trailing_eval_mode == "EOD_ONLY":
                        cur.execute("""
                            UPDATE bot_active_positions
                            SET current_volume = %s,
                                updated_at = timezone('Asia/Bangkok', now())
                            WHERE id = %s;
                        """, (curr_vol, pos_id))
                    else:
                        prev_max = float(row["max_price_reached"] or mkt_price)
                        prev_trailing = float(row["trailing_stop_loss"]) if row["trailing_stop_loss"] else None
                        initial_sl = float(row["initial_stop_loss"])
                        entry_p = float(row["entry_price"] or row["average_price"] or 0)

                        new_max, new_trailing = calculate_trailing_stop_for_position(
                            entry_price=entry_p,
                            current_price=mkt_price,
                            prev_max=prev_max,
                            initial_sl=initial_sl,
                            prev_trailing=prev_trailing,
                            atr14=atr,
                            quote_type=q_type,
                            config=config,
                        )

                        cur.execute("""
                            UPDATE bot_active_positions
                            SET max_price_reached = %s,
                                trailing_stop_loss = %s,
                                current_volume = %s,
                                updated_at = timezone('Asia/Bangkok', now())
                            WHERE id = %s;
                        """, (new_max, new_trailing, curr_vol, pos_id))

                # [Case B] มีหุ้นใหม่เข้ามาในพอร์ตและยังไม่มีใน bot_active_positions
                elif curr_vol > 0:
                    # ตรวจสอบก่อนว่าเป็นหุ้นที่ซื้อผ่านคำสั่ง Bot จริงหรือไม่
                    cur.execute("""
                        SELECT order_id FROM public.bot_orders
                        WHERE symbol = %s AND side = 'BUY' AND status = 'FILLED'
                        LIMIT 1;
                    """, (sym,))
                    bot_order = cur.fetchone()
                    if not bot_order:
                        # หุ้นนี้ซื้อแบบ Manual และผู้ใช้ยังไม่ได้สั่ง /adopt -> ข้าม ไม่ auto-insert
                        continue

                    init_sl = calculate_initial_stop_loss(avg_price, atr, q_type, config)
                    cur.execute("""
                        INSERT INTO bot_active_positions (
                            symbol, entry_date, entry_price, entry_atr14,
                            initial_stop_loss, max_price_reached, current_volume,
                            is_managed_by_bot, is_adopted, status
                        ) VALUES (
                            %s, CURRENT_DATE, %s, %s,
                            %s, %s, %s,
                            TRUE, FALSE, 'OPEN'
                        )
                        ON CONFLICT (symbol) WHERE (status = 'OPEN') DO UPDATE
                        SET current_volume = EXCLUDED.current_volume,
                            updated_at = timezone('Asia/Bangkok', now());
                    """, (sym, avg_price, atr, init_sl, mkt_price, curr_vol))
                    print(f"Registered new bot position: {sym} @ {avg_price} (SL: {init_sl})")

            conn.commit()
            print("Position tracker synced successfully.")
    finally:
        conn.close()

if __name__ == "__main__":
    sync_active_positions()