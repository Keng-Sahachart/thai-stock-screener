#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QA Unit Tests for SET Tick Size Rules (effective 16 Nov 2026)."""

from decimal import Decimal
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from core.tick_utils import get_tick_size, round_to_tick, adjust_price_by_ticks


def is_valid_tick(price: float) -> bool:
    d_price = Decimal(f"{price:.2f}")
    tick = Decimal(f"{get_tick_size(float(d_price), direction=1):.2f}")
    return (d_price % tick) == 0


def test_get_tick_size_up():
    cases = [
        (0.50, 0.01),
        (1.99, 0.01),
        (2.00, 0.02),
        (4.98, 0.02),
        (5.00, 0.02),   # New SET rule: 5.00-<10.00 = 0.02
        (6.48, 0.02),
        (9.98, 0.02),
        (10.00, 0.05),  # New SET rule: 10.00-<25.00 = 0.05
        (11.85, 0.05),
        (24.95, 0.05),
        (25.00, 0.10),  # New SET rule: 25.00-<50.00 = 0.10
        (30.00, 0.10),
        (49.90, 0.10),
        (50.00, 0.25),
        (99.75, 0.25),
        (100.00, 0.50),
        (199.50, 0.50),
        (200.00, 1.00),
        (399.00, 1.00),
        (400.00, 2.00),
    ]
    for price, expected in cases:
        actual = get_tick_size(price, direction=1)
        assert actual == expected, f"UP {price}: expected {expected}, got {actual}"


def test_get_tick_size_down():
    cases = [
        (2.00, 0.01),
        (5.00, 0.02),
        (10.00, 0.02),  # Step down from 10.00 -> 9.98
        (25.00, 0.05),  # Step down from 25.00 -> 24.95
        (50.00, 0.10),  # Step down from 50.00 -> 49.90
        (100.00, 0.25),
        (200.00, 0.50),
        (400.00, 1.00),
    ]
    for price, expected in cases:
        actual = get_tick_size(price, direction=-1)
        assert actual == expected, f"DOWN {price}: expected {expected}, got {actual}"


def test_real_cases_and_boundaries():
    # Previous failing cases from Pi 5 logs
    assert adjust_price_by_ticks(6.48, -1) == 6.46   # GGC
    assert adjust_price_by_ticks(7.02, -1) == 7.00   # GLOBAL
    assert adjust_price_by_ticks(6.40, -1) == 6.38   # /buy ggc 100 6.4 minus 1 tick
    assert adjust_price_by_ticks(6.40, 1) == 6.42    # /buy ggc 100 6.4 plus 1 tick
    assert adjust_price_by_ticks(11.85, -1) == 11.80 # SAV
    assert adjust_price_by_ticks(11.85, 1) == 11.90  # SAV
    assert adjust_price_by_ticks(6.68, 1) == 6.70    # MFEC

    # Boundary transitions
    assert adjust_price_by_ticks(10.00, -1) == 9.98
    assert adjust_price_by_ticks(9.98, 1) == 10.00
    assert adjust_price_by_ticks(25.00, -1) == 24.95
    assert adjust_price_by_ticks(24.95, 1) == 25.00
    assert adjust_price_by_ticks(50.00, -1) == 49.90
    assert adjust_price_by_ticks(49.90, 1) == 50.00
    assert adjust_price_by_ticks(100.00, -1) == 99.75
    assert adjust_price_by_ticks(2.00, -1) == 1.99
    assert adjust_price_by_ticks(1.99, 1) == 2.00

    # All adjusted prices remain valid ticks
    for base in [1.50, 2.00, 3.44, 5.00, 6.40, 6.48, 7.02, 9.98, 10.00, 11.85, 24.95, 25.00, 30.00, 49.90, 50.00, 100.00, 200.00, 400.00]:
        for t in (-3, -2, -1, 0, 1, 2, 3):
            p = adjust_price_by_ticks(base, t)
            assert is_valid_tick(p), f"Invalid tick result: {base} + ({t}) -> {p}"


def test_round_to_tick():
    assert round_to_tick(6.43, "nearest") == 6.44
    assert round_to_tick(6.43, "down") == 6.42
    assert round_to_tick(6.43, "up") == 6.44
    assert round_to_tick(6.40, "nearest") == 6.40
    assert round_to_tick(6.97, "down") == 6.96
    assert round_to_tick(6.97, "up") == 6.98
    assert round_to_tick(11.83, "down") == 11.80
    assert round_to_tick(11.83, "up") == 11.85
    assert round_to_tick(25.13, "down") == 25.10
    assert round_to_tick(25.13, "up") == 25.20
    assert round_to_tick(0.0, "nearest") == 0.0


if __name__ == "__main__":
    test_get_tick_size_up()
    test_get_tick_size_down()
    test_real_cases_and_boundaries()
    test_round_to_tick()
    print("ALL TICK UTILS QA TESTS PASSED!")
