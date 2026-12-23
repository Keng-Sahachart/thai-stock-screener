#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
==============================================================================
FILE NAME   : tick_utils.py
LOCATION    : core/
OCCASION    : ถูกเรียกใช้เมื่อต้องการคำนวณหาราคาเสนอซื้อ-ขายตามขั้นราคาตลาดหลักทรัพย์
DESCRIPTION : คำนวณ Tick Size และปรับราคาขึ้น/ลงตาม Board Lot ของ SET
==============================================================================
"""

from decimal import Decimal, ROUND_HALF_UP, ROUND_FLOOR, ROUND_CEILING


# Single Source of Truth สำหรับตาราง Tick Size ของ SET (มีผล 16 พ.ย. 2569)
# รูปแบบ: (ราคาเพดานไม่รวมค่านั้น หรือ None สำหรับช่วงบนสุด, ขนาด Tick)
TICK_SIZE_TABLE = (
    (2.0, 0.01),     # < 2.00
    (10.0, 0.02),    # 2.00 - < 10.00 (ช่วง 5.00-<10.00 ปรับจาก 0.05 เป็น 0.02)
    (25.0, 0.05),    # 10.00 - < 25.00 (ปรับจาก 0.10 เป็น 0.05)
    (50.0, 0.10),    # 25.00 - < 50.00 (ปรับจาก 0.25 เป็น 0.10)
    (100.0, 0.25),   # 50.00 - < 100.00
    (200.0, 0.50),   # 100.00 - < 200.00
    (400.0, 1.00),   # 200.00 - < 400.00
    (None, 2.00),    # >= 400.00
)


def get_tick_size_table_payload() -> list[dict]:
    """คืนค่าตาราง Tick Size ในรูปแบบ JSON-serializable สำหรับส่งให้ Web Frontend ใช้ร่วมกัน"""
    return [{"max_price": max_p, "tick": tick} for max_p, tick in TICK_SIZE_TABLE]


def get_tick_size(price: float, direction: int = 1) -> float:
    """
    คืนค่าขนาดช่องราคา (Tick) ตามตาราง TICK_SIZE_TABLE (SET มีผล 16 พ.ย. 2569)
    โดยพิจารณาทิศทางการขยับราคา:
      - direction > 0: ใช้ราคาปัจจุบัน
      - direction < 0: ถอยลงเล็กน้อยเพื่อให้จุดขอบช่วงราคา (เช่น 10.00) ใช้ tick ของช่วงล่าง
    """
    check_p = price if direction > 0 else round(price - 0.0001, 4)
    for max_p, tick in TICK_SIZE_TABLE:
        if max_p is None or check_p < max_p:
            return tick
    return TICK_SIZE_TABLE[-1][1]


def round_to_tick(price: float, mode: str = "nearest") -> float:
    """
    ปัดราคาให้ตรงกับ Tick Size ปัจจุบันของ SET โดยใช้ Decimal เพื่อป้องกันความคลาดเคลื่อนของ float
    mode:
      - 'nearest': ปัดเข้าใกล้ Tick ที่สุด
      - 'down'   : ปัดลง (เหมาะกับตั้งราคาซื้อไม่ให้สูงเกิน)
      - 'up'     : ปัดขึ้น (เหมาะกับตั้งราคาขายไม่ให้ต่ำเกิน)
    """
    if price is None or price <= 0:
        return 0.0

    d_price = Decimal(f"{float(price):.4f}")
    tick = Decimal(f"{get_tick_size(float(d_price), direction=1):.2f}")

    if mode == "down":
        rounding = ROUND_FLOOR
    elif mode == "up":
        rounding = ROUND_CEILING
    else:
        rounding = ROUND_HALF_UP

    units = (d_price / tick).to_integral_value(rounding=rounding)
    snapped = units * tick
    if snapped <= 0:
        snapped = tick
    return float(snapped.quantize(Decimal("0.01")))


def adjust_price_by_ticks(base_price: float, ticks: int) -> float:
    """
    ปรับราคาตามจำนวน Ticks
    - ticks > 0: ขยับราคาขึ้น (เช่น ขาย Take Profit)
    - ticks < 0: ขยับราคาลง (เช่น ตั้งรับซื้อหรือขายรีบ Match ที่ Bid)
    """
    if base_price <= 0:
        return 0.0

    curr = round_to_tick(base_price, mode="nearest")
    if ticks == 0:
        return curr

    step = 1 if ticks > 0 else -1
    for _ in range(abs(ticks)):
        t = get_tick_size(curr, step)
        curr = round(curr + (step * t), 2)
    return max(0.01, curr)


