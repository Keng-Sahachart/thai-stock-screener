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


def get_tick_size(price: float, direction: int = 1) -> float:
    """
    คืนค่าขนาดช่องราคา (Tick) ตามกฎ SET ฉบับปรับปรุง (มีผล 16 พ.ย. 2569)
    โดยพิจารณาทิศทางการขยับราคา:
      - < 2.00          : 0.01
      - 2.00 - < 10.00  : 0.02  (ช่วง 5.00-<10.00 ปรับจาก 0.05 เป็น 0.02)
      - 10.00 - < 25.00 : 0.05  (ปรับจาก 0.10 เป็น 0.05)
      - 25.00 - < 50.00 : 0.10  (ปรับจาก 0.25 เป็น 0.10)
      - 50.00 - < 100.00: 0.25
      - 100.00 - < 200.00: 0.50
      - 200.00 - < 400.00: 1.00
      - >= 400.00       : 2.00
    """
    check_p = price if direction > 0 else round(price - 0.0001, 4)
    if check_p < 2.0:
        return 0.01
    elif check_p < 10.0:
        return 0.02
    elif check_p < 25.0:
        return 0.05
    elif check_p < 50.0:
        return 0.10
    elif check_p < 100.0:
        return 0.25
    elif check_p < 200.0:
        return 0.50
    elif check_p < 400.0:
        return 1.00
    else:
        return 2.00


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


