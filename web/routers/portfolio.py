"""Portfolio & Auto-Buy Queue API endpoints."""

from fastapi import APIRouter, Query

from web.db import get_cursor, serialize_rows

router = APIRouter(tags=["portfolio"])


@router.get("/portfolio")
def get_portfolio():
    """Return current portfolio holdings with signals & stop-loss levels."""
    with get_cursor() as cur:
        cur.execute(
            """
            SELECT *
            FROM public.v_portfolio_with_signals
            ORDER BY
                COALESCE(is_managed_by_bot, FALSE) DESC,
                (COALESCE(current_volume, 0) * COALESCE(market_price, 0)) DESC NULLS LAST,
                symbol ASC
            """
        )
        rows = serialize_rows(cur.fetchall())

    total_market_value = 0.0
    total_cost = 0.0
    total_profit = 0.0
    bot_managed_count = 0

    for r in rows:
        vol = float(r.get("current_volume") or 0)
        mkt = float(r.get("market_price") or 0)
        avg = float(r.get("average_price") or 0)
        prof = float(r.get("profit") or 0)
        total_market_value += vol * mkt
        total_cost += vol * avg
        total_profit += prof
        if r.get("is_managed_by_bot"):
            bot_managed_count += 1

    total_profit_pct = round((total_profit / total_cost) * 100.0, 2) if total_cost > 0 else 0.0

    return {
        "summary": {
            "holding_count": len(rows),
            "bot_managed_count": bot_managed_count,
            "total_market_value": round(total_market_value, 2),
            "total_cost": round(total_cost, 2),
            "total_profit": round(total_profit, 2),
            "total_profit_pct": total_profit_pct,
        },
        "items": rows,
    }


@router.get("/autobuy-queue")
def get_autobuy_queue(limit: int = Query(default=50, ge=1, le=200)):
    """Return latest auto-buy queue entries."""
    with get_cursor() as cur:
        cur.execute(
            """
            SELECT
                queue_id, signal_id, trade_date, symbol, source_type,
                recommended_shares, trigger_price, stop_loss_plan, atr14,
                confidence_score, vi_grade, ai_verdict, status,
                execute_after, order_id, error_message, created_at, executed_at
            FROM public.bot_auto_buy_queue
            ORDER BY created_at DESC
            LIMIT %s
            """,
            (limit,),
        )
        rows = serialize_rows(cur.fetchall())

    return {
        "total": len(rows),
        "items": rows,
    }
