"""Trade History & Performance Analytics API endpoints (Read-Only)."""

from typing import List, Optional

from fastapi import APIRouter, Query

from web.db import get_cursor, serialize_rows

router = APIRouter(tags=["performance"])


def _safe_round(val: Optional[float], digits: int = 2) -> Optional[float]:
    if val is None:
        return None
    return round(float(val), digits)


@router.get("/performance/summary")
def get_performance_summary(
    period: str = Query(default="monthly", pattern="^(weekly|monthly)$"),
    days: int = Query(default=0, ge=0, le=3650),
):
    """Return realized P&L KPIs, equity curve, weekly/monthly summaries, and P&L per symbol."""
    date_filter = ""
    params: list = []
    if days > 0:
        date_filter = "AND b.closed_date >= (CURRENT_DATE - (%s || ' days')::interval)"
        params.append(days)

    with get_cursor() as cur:
        # 1. All closed trades in range for KPIs & equity curve
        cur.execute(
            f"""
            SELECT
                b.id AS position_id,
                b.symbol,
                b.entry_date,
                b.closed_date,
                b.current_volume AS volume,
                b.entry_price,
                b.closed_price,
                b.exit_reason,
                COALESCE(b.is_adopted, FALSE) AS is_adopted,
                ROUND((b.closed_price - b.entry_price) * b.current_volume, 2) AS pnl_thb,
                ROUND(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0) * 100)::numeric, 2) AS pnl_pct,
                GREATEST(0, COALESCE(b.closed_date - b.entry_date, 0)) AS hold_days
            FROM public.bot_active_positions b
            WHERE b.status = 'CLOSED'
              AND b.closed_date IS NOT NULL
              AND b.entry_price IS NOT NULL
              AND b.closed_price IS NOT NULL
              AND b.current_volume IS NOT NULL
              {date_filter}
            ORDER BY b.closed_date ASC, b.id ASC
            """,
            tuple(params),
        )
        trades = serialize_rows(cur.fetchall())

        # 2. Weekly summary (ISO Week)
        cur.execute(
            f"""
            SELECT
                TO_CHAR(b.closed_date, 'IYYY-"W"IW') AS period,
                MIN(b.closed_date) AS period_start,
                MAX(b.closed_date) AS period_end,
                COUNT(*) AS trades,
                COUNT(CASE WHEN b.closed_price > b.entry_price THEN 1 END) AS win,
                COUNT(CASE WHEN b.closed_price < b.entry_price THEN 1 END) AS loss,
                COUNT(CASE WHEN b.closed_price = b.entry_price THEN 1 END) AS be,
                COALESCE(ROUND(SUM((b.closed_price - b.entry_price) * b.current_volume), 2), 0) AS pnl_thb,
                COALESCE(ROUND(AVG(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0)) * 100)::numeric, 2), 0) AS avg_pct,
                STRING_AGG(DISTINCT b.symbol, ', ' ORDER BY b.symbol) AS symbols
            FROM public.bot_active_positions b
            WHERE b.status = 'CLOSED'
              AND b.closed_date IS NOT NULL
              AND b.entry_price IS NOT NULL
              AND b.closed_price IS NOT NULL
              AND b.current_volume IS NOT NULL
              {date_filter}
            GROUP BY 1
            ORDER BY period DESC
            """,
            tuple(params),
        )
        weekly = serialize_rows(cur.fetchall())
        for w in weekly:
            tot = int(w.get("trades") or 0)
            w["win_rate_pct"] = round((int(w.get("win") or 0) / tot) * 100.0, 1) if tot > 0 else 0.0

        # 3. Monthly summary
        cur.execute(
            f"""
            SELECT
                TO_CHAR(b.closed_date, 'YYYY-MM') AS period,
                MIN(b.closed_date) AS period_start,
                MAX(b.closed_date) AS period_end,
                COUNT(*) AS trades,
                COUNT(CASE WHEN b.closed_price > b.entry_price THEN 1 END) AS win,
                COUNT(CASE WHEN b.closed_price < b.entry_price THEN 1 END) AS loss,
                COUNT(CASE WHEN b.closed_price = b.entry_price THEN 1 END) AS be,
                COALESCE(ROUND(SUM((b.closed_price - b.entry_price) * b.current_volume), 2), 0) AS pnl_thb,
                COALESCE(ROUND(AVG(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0)) * 100)::numeric, 2), 0) AS avg_pct,
                STRING_AGG(DISTINCT b.symbol, ', ' ORDER BY b.symbol) AS symbols
            FROM public.bot_active_positions b
            WHERE b.status = 'CLOSED'
              AND b.closed_date IS NOT NULL
              AND b.entry_price IS NOT NULL
              AND b.closed_price IS NOT NULL
              AND b.current_volume IS NOT NULL
              {date_filter}
            GROUP BY 1
            ORDER BY period DESC
            """,
            tuple(params),
        )
        monthly = serialize_rows(cur.fetchall())
        for m in monthly:
            tot = int(m.get("trades") or 0)
            m["win_rate_pct"] = round((int(m.get("win") or 0) / tot) * 100.0, 1) if tot > 0 else 0.0

        # 4. P&L per symbol
        cur.execute(
            f"""
            SELECT
                b.symbol,
                COUNT(*) AS trades,
                COUNT(CASE WHEN b.closed_price > b.entry_price THEN 1 END) AS win,
                COUNT(CASE WHEN b.closed_price < b.entry_price THEN 1 END) AS loss,
                COUNT(CASE WHEN b.closed_price = b.entry_price THEN 1 END) AS be,
                COALESCE(SUM(b.current_volume), 0) AS total_volume,
                COALESCE(ROUND(SUM((b.closed_price - b.entry_price) * b.current_volume), 2), 0) AS pnl_thb,
                COALESCE(ROUND(AVG(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0)) * 100)::numeric, 2), 0) AS avg_pct,
                COALESCE(ROUND(MAX(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0)) * 100)::numeric, 2), 0) AS max_win_pct,
                COALESCE(ROUND(MIN(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0)) * 100)::numeric, 2), 0) AS max_loss_pct,
                ROUND(AVG(GREATEST(0, COALESCE(b.closed_date - b.entry_date, 0)))::numeric, 1) AS avg_hold_days,
                MAX(b.closed_date) AS last_closed_date
            FROM public.bot_active_positions b
            WHERE b.status = 'CLOSED'
              AND b.closed_date IS NOT NULL
              AND b.entry_price IS NOT NULL
              AND b.closed_price IS NOT NULL
              AND b.current_volume IS NOT NULL
              {date_filter}
            GROUP BY b.symbol
            ORDER BY pnl_thb DESC, b.symbol ASC
            """,
            tuple(params),
        )
        by_symbol = serialize_rows(cur.fetchall())
        for s in by_symbol:
            tot = int(s.get("trades") or 0)
            s["win_rate_pct"] = round((int(s.get("win") or 0) / tot) * 100.0, 1) if tot > 0 else 0.0

    # Compute KPIs & daily equity curve in Python
    total_trades = len(trades)
    win_trades = [t for t in trades if (t.get("pnl_thb") or 0) > 0]
    loss_trades = [t for t in trades if (t.get("pnl_thb") or 0) < 0]
    be_count = total_trades - len(win_trades) - len(loss_trades)

    gross_profit = sum(float(t.get("pnl_thb") or 0) for t in win_trades)
    gross_loss = abs(sum(float(t.get("pnl_thb") or 0) for t in loss_trades))
    net_pnl = sum(float(t.get("pnl_thb") or 0) for t in trades)

    pct_vals = [float(t["pnl_pct"]) for t in trades if t.get("pnl_pct") is not None]
    hold_vals = [int(t.get("hold_days") or 0) for t in trades]

    best_trade = None
    worst_trade = None
    if trades:
        b = max(trades, key=lambda x: float(x.get("pnl_thb") or 0))
        w = min(trades, key=lambda x: float(x.get("pnl_thb") or 0))
        best_trade = {
            "symbol": b["symbol"],
            "pnl_thb": b["pnl_thb"],
            "pnl_pct": b["pnl_pct"],
            "closed_date": b["closed_date"],
        }
        worst_trade = {
            "symbol": w["symbol"],
            "pnl_thb": w["pnl_thb"],
            "pnl_pct": w["pnl_pct"],
            "closed_date": w["closed_date"],
        }

    # Build cumulative equity curve grouped by closed_date (unique ascending dates for Lightweight Charts)
    daily_map = {}
    for t in trades:
        d = t["closed_date"]
        if d not in daily_map:
            daily_map[d] = {"daily_pnl_thb": 0.0, "trades": 0}
        daily_map[d]["daily_pnl_thb"] += float(t.get("pnl_thb") or 0)
        daily_map[d]["trades"] += 1

    equity_curve: List[dict] = []
    cum = 0.0
    for d in sorted(daily_map.keys()):
        day_pnl = daily_map[d]["daily_pnl_thb"]
        cum += day_pnl
        equity_curve.append(
            {
                "date": d,
                "daily_pnl_thb": round(day_pnl, 2),
                "cumulative_pnl_thb": round(cum, 2),
                "trades": daily_map[d]["trades"],
            }
        )

    profit_factor = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (None if gross_profit == 0 else 99.99)

    return {
        "period": period,
        "days": days,
        "kpis": {
            "total_trades": total_trades,
            "win_count": len(win_trades),
            "loss_count": len(loss_trades),
            "be_count": be_count,
            "win_rate_pct": round((len(win_trades) / total_trades) * 100.0, 1) if total_trades > 0 else 0.0,
            "net_pnl_thb": round(net_pnl, 2),
            "gross_profit_thb": round(gross_profit, 2),
            "gross_loss_thb": round(gross_loss, 2),
            "profit_factor": profit_factor,
            "avg_pnl_thb": _safe_round(net_pnl / total_trades, 2) if total_trades > 0 else 0.0,
            "avg_pnl_pct": _safe_round(sum(pct_vals) / len(pct_vals), 2) if pct_vals else 0.0,
            "avg_win_thb": _safe_round(gross_profit / len(win_trades), 2) if win_trades else 0.0,
            "avg_loss_thb": _safe_round(-gross_loss / len(loss_trades), 2) if loss_trades else 0.0,
            "avg_hold_days": _safe_round(sum(hold_vals) / len(hold_vals), 1) if hold_vals else 0.0,
            "best_trade": best_trade,
            "worst_trade": worst_trade,
        },
        "equity_curve": equity_curve,
        "weekly": weekly,
        "monthly": monthly,
        "by_symbol": by_symbol,
    }


@router.get("/performance/trades")
def get_closed_trades(
    symbol: str = Query(default=""),
    result: str = Query(default="ALL", pattern="^(ALL|WIN|LOSS|BE)$"),
    days: int = Query(default=0, ge=0, le=3650),
    limit: int = Query(default=200, ge=1, le=500),
):
    """Return closed trade history joined with matching FILLED SELL order metadata."""
    where_clauses = ["b.status = 'CLOSED'"]
    params: list = []

    sym = symbol.strip().upper()
    if sym:
        where_clauses.append("UPPER(b.symbol) LIKE %s")
        params.append(f"%{sym}%")
    if days > 0:
        where_clauses.append("b.closed_date >= (CURRENT_DATE - (%s || ' days')::interval)")
        params.append(days)
    if result == "WIN":
        where_clauses.append("b.closed_price > b.entry_price")
    elif result == "LOSS":
        where_clauses.append("b.closed_price < b.entry_price")
    elif result == "BE":
        where_clauses.append("b.closed_price = b.entry_price")

    params.append(limit)
    where_sql = " AND ".join(where_clauses)

    with get_cursor() as cur:
        cur.execute(
            f"""
            SELECT
                b.id AS position_id,
                b.symbol,
                b.current_volume AS volume,
                b.entry_price,
                b.closed_price,
                b.entry_date,
                b.closed_date,
                GREATEST(0, COALESCE(b.closed_date - b.entry_date, 0)) AS hold_days,
                b.exit_reason,
                COALESCE(b.is_adopted, FALSE) AS is_adopted,
                ROUND((b.closed_price - b.entry_price) * b.current_volume, 2) AS pnl_thb,
                ROUND(((b.closed_price - b.entry_price) / NULLIF(b.entry_price, 0) * 100)::numeric, 2) AS pnl_pct,
                CASE
                    WHEN b.closed_price > b.entry_price THEN 'WIN'
                    WHEN b.closed_price < b.entry_price THEN 'LOSS'
                    ELSE 'BE'
                END AS result,
                o.order_id,
                o.broker_order_no,
                o.executed_at
            FROM public.bot_active_positions b
            LEFT JOIN LATERAL (
                SELECT order_id, broker_order_no, executed_at
                FROM public.bot_orders
                WHERE symbol = b.symbol
                  AND side = 'SELL'
                  AND status = 'FILLED'
                  AND (executed_at::date = b.closed_date OR created_at::date = b.closed_date)
                ORDER BY order_id DESC
                LIMIT 1
            ) o ON TRUE
            WHERE {where_sql}
            ORDER BY b.closed_date DESC NULLS LAST, b.id DESC
            LIMIT %s
            """,
            tuple(params),
        )
        rows = serialize_rows(cur.fetchall())

    return {
        "total": len(rows),
        "items": rows,
    }


@router.get("/performance/orders")
def get_order_history(
    symbol: str = Query(default=""),
    side: str = Query(default="ALL", pattern="^(ALL|BUY|SELL)$"),
    status: str = Query(default="ALL", pattern="^(ALL|FILLED|EXPIRED|CANCELLED|PENDING|REJECTED)$"),
    limit: int = Query(default=200, ge=1, le=500),
):
    """Return raw order execution log from bot_orders."""
    where_clauses = ["1=1"]
    params: list = []

    sym = symbol.strip().upper()
    if sym:
        where_clauses.append("UPPER(symbol) LIKE %s")
        params.append(f"%{sym}%")
    if side != "ALL":
        where_clauses.append("UPPER(side) = %s")
        params.append(side)
    if status != "ALL":
        where_clauses.append("UPPER(status) = %s")
        params.append(status)

    params.append(limit)
    where_sql = " AND ".join(where_clauses)

    with get_cursor() as cur:
        cur.execute(
            f"""
            SELECT
                order_id,
                signal_id,
                symbol,
                UPPER(side) AS side,
                order_type,
                volume,
                target_price,
                executed_price,
                UPPER(status) AS status,
                broker_order_no,
                error_message,
                created_at,
                executed_at
            FROM public.bot_orders
            WHERE {where_sql}
            ORDER BY created_at DESC, order_id DESC
            LIMIT %s
            """,
            tuple(params),
        )
        rows = serialize_rows(cur.fetchall())

    return {
        "total": len(rows),
        "items": rows,
    }
