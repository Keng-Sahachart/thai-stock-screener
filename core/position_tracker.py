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

def calculate_trailing_stop_for_position(
    entry_price: float,
    current_price: float,
    prev_max: float,
    initial_sl: float,
    prev_trailing: float = None,
    atr14: float = None,
    quote_type: str = "EQUITY",
    config: dict = None,
):
    """
    คำนวณ max_price_reached และ trailing_stop_loss ใหม่จาก:
    1) Breakeven Stop (อย่างน้อย +1 Tick เหนือทุน)
    2) Step Trailing Stop (ขั้นบันไดแบบ %)
    3) Dynamic ATR Trailing Stop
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

    # 1. Breakeven Stop (ล็อกเท่าทุน + buffer และอย่างน้อย +1 Tick เหนือทุน)
    be_cfg = risk_cfg.get("breakeven_stop", {})
    if be_cfg.get("enabled", True) and max_gain_pct >= float(be_cfg.get("trigger_profit_pct", 2.0)):
        be_buffer_pct = float(be_cfg.get("buffer_pct", 0.3))
        be_price = round(entry_p * (1.0 + (be_buffer_pct / 100.0)), 4)
        tick_floor = adjust_price_by_ticks(entry_p, 1)
        be_stop_price = max(be_price, tick_floor)
        if be_stop_price > init_sl:
            potential_candidates.append(be_stop_price)

    # 2. Step Trailing Stop (ขั้นบันได %)
    step_cfg = risk_cfg.get("step_trailing_stop", {})
    if step_cfg.get("enabled", True):
        for step in step_cfg.get("steps", []):
            trig_pct = float(step.get("trigger_profit_pct", 0.0))
            lock_pct = float(step.get("lock_profit_pct", 0.0))
            min_ticks = int(step.get("min_ticks_above_entry", 1))
            if trig_pct > 0 and max_gain_pct >= trig_pct:
                step_price = round(entry_p * (1.0 + (lock_pct / 100.0)), 4)
                if min_ticks > 0:
                    step_price = max(step_price, adjust_price_by_ticks(entry_p, min_ticks))
                if step_price > init_sl:
                    potential_candidates.append(step_price)

    # 3. Dynamic ATR Trailing Stop
    if atr14 and float(atr14) > 0 and new_max > entry_p:
        multipliers = risk_cfg.get("atr_multiplier", {})
        mult = float(multipliers.get(quote_type or "EQUITY", multipliers.get("DEFAULT", 2.0)))
        atr_trailing = round(new_max - (float(atr14) * mult), 4)
        if atr_trailing > init_sl:
            potential_candidates.append(atr_trailing)

    new_trailing = max(potential_candidates) if potential_candidates else prev_trailing
    return new_max, new_trailing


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

                # [Case A] เป็นหุ้นที่บอทเปิดสถานะไว้แล้ว -> อัปเดต Max Price และ Trailing Stop
                if row["position_id"]:
                    pos_id = row["position_id"]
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