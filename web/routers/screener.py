"""Screener, Market Overview, and Filter Metadata API endpoints."""

from datetime import date
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from core.config_manager import get_excluded_symbols
from web.db import get_cursor, serialize_row, serialize_rows

router = APIRouter(tags=["screener"])


def _resolve_trade_date(cur, trade_date: Optional[date]) -> date:
    """Return the requested trade_date or the latest trade_date in mv_stock_indicators."""
    if trade_date is not None:
        return trade_date
    cur.execute("SELECT MAX(trade_date) AS max_date FROM public.mv_stock_indicators")
    row = cur.fetchone()
    if not row or not row["max_date"]:
        raise HTTPException(status_code=404, detail="No indicator data available")
    return row["max_date"]


@router.get("/overview")
def get_overview(trade_date: Optional[date] = Query(default=None)):
    """Return Market Breadth summary and top momentum/volume leaders."""
    with get_cursor() as cur:
        cur.execute("SELECT MAX(trade_date) AS max_date FROM public.mv_stock_indicators")
        latest_row = cur.fetchone()
        latest_trade_date = latest_row["max_date"] if latest_row else None
        selected_date = _resolve_trade_date(cur, trade_date)

        # Trend counts
        cur.execute(
            """
            SELECT COALESCE(trend_status, 'unknown') AS key, COUNT(*) AS cnt
            FROM public.mv_stock_indicators
            WHERE trade_date = %s
            GROUP BY 1
            """,
            (selected_date,),
        )
        trend_counts = {r["key"]: int(r["cnt"]) for r in cur.fetchall()}

        # Market zone counts
        cur.execute(
            """
            SELECT COALESCE(market_zone, 'UNKNOWN') AS key, COUNT(*) AS cnt
            FROM public.mv_macd_advanced_analysis
            WHERE trade_date = %s
            GROUP BY 1
            """,
            (selected_date,),
        )
        zone_counts = {r["key"]: int(r["cnt"]) for r in cur.fetchall()}

        # Signal validation counts
        cur.execute(
            """
            SELECT COALESCE(signal_validation_status, 'UNKNOWN') AS key, COUNT(*) AS cnt
            FROM public.mv_macd_advanced_analysis
            WHERE trade_date = %s
            GROUP BY 1
            """,
            (selected_date,),
        )
        signal_counts = {r["key"]: int(r["cnt"]) for r in cur.fetchall()}

        # Bot buy opportunities count (only populated for latest_trade_date)
        cur.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM public.v_bot_buy_opportunities
            WHERE trade_date = %s
            """,
            (selected_date,),
        )
        bot_buy_count = int(cur.fetchone()["cnt"])

        # Top 5 Volume Surge (Uptrend + Turnover >= 3MB)
        cur.execute(
            """
            SELECT
                m.symbol,
                m.close,
                m.vol_surge_ratio,
                m.macd_12_26_9_hist_accel_pct,
                m.market_zone,
                m.signal_validation_status,
                ROUND((m.close * m.volume::numeric) / 1000000.0, 2) AS turnover_mb,
                i.rsi14
            FROM public.mv_macd_advanced_analysis m
            JOIN public.mv_stock_indicators i
              ON m.symbol = i.symbol AND m.trade_date = i.trade_date
            WHERE m.trade_date = %s
              AND i.trend_status = 'uptrend'
              AND (m.close * m.volume::numeric) >= 3000000
              AND m.vol_surge_ratio IS NOT NULL
            ORDER BY m.vol_surge_ratio DESC
            LIMIT 5
            """,
            (selected_date,),
        )
        top_vol_surge = serialize_rows(cur.fetchall())

        # Top 5 MACD Accel (Uptrend + Turnover >= 3MB)
        cur.execute(
            """
            SELECT
                m.symbol,
                m.close,
                m.vol_surge_ratio,
                m.macd_12_26_9_hist_accel_pct,
                m.market_zone,
                m.signal_validation_status,
                ROUND((m.close * m.volume::numeric) / 1000000.0, 2) AS turnover_mb,
                i.rsi14
            FROM public.mv_macd_advanced_analysis m
            JOIN public.mv_stock_indicators i
              ON m.symbol = i.symbol AND m.trade_date = i.trade_date
            WHERE m.trade_date = %s
              AND i.trend_status = 'uptrend'
              AND (m.close * m.volume::numeric) >= 3000000
              AND m.macd_12_26_9_hist_accel_pct IS NOT NULL
            ORDER BY m.macd_12_26_9_hist_accel_pct DESC
            LIMIT 5
            """,
            (selected_date,),
        )
        top_macd_accel = serialize_rows(cur.fetchall())

    total_stocks = sum(trend_counts.values())
    return {
        "latest_trade_date": latest_trade_date.isoformat() if latest_trade_date else None,
        "selected_date": selected_date.isoformat(),
        "total_stocks": total_stocks,
        "trend_counts": {
            "uptrend": trend_counts.get("uptrend", 0),
            "sideway": trend_counts.get("sideway", 0),
            "downtrend": trend_counts.get("downtrend", 0),
            "unknown": trend_counts.get("unknown", 0),
        },
        "zone_counts": zone_counts,
        "signal_counts": signal_counts,
        "bot_buy_count": bot_buy_count,
        "top_vol_surge": top_vol_surge,
        "top_macd_accel": top_macd_accel,
    }


@router.get("/screener")
def get_screener(
    trade_date: Optional[date] = Query(default=None),
    preset: str = Query(default="all", pattern="^(all|uptrend|golden_cross|bot_picks|strong_vol|ai_top)$"),
):
    """Return enriched screener rows for a given trade_date."""
    excluded_set = {s.upper() for s in get_excluded_symbols()}

    with get_cursor() as cur:
        selected_date = _resolve_trade_date(cur, trade_date)

        # Find previous trading date for chg_pct calculation
        cur.execute(
            """
            SELECT MAX(date) AS prev_date
            FROM public.stock_price_history
            WHERE date < %s
            """,
            (selected_date,),
        )
        prev_row = cur.fetchone()
        prev_date = prev_row["prev_date"] if prev_row else None

        preset_clause = ""
        if preset == "uptrend":
            preset_clause = "AND i.trend_status = 'uptrend'"
        elif preset == "golden_cross":
            preset_clause = (
                "AND m.last_signal_cross_type = 'GOLDEN_CROSS' "
                "AND i.trend_status = 'uptrend' "
                "AND m.macd_12_26_9 > 0"
            )
        elif preset == "bot_picks":
            preset_clause = "AND b.symbol IS NOT NULL"
        elif preset == "strong_vol":
            preset_clause = (
                "AND i.trend_status = 'uptrend' "
                "AND m.market_zone = 'STRONG_BUY_ZONE' "
                "AND m.signal_validation_status IN ('CONFIRMED_BY_VOLUME', 'EXPLOSIVE_VOLUME_SURGE')"
            )
        elif preset == "ai_top":
            preset_clause = "AND (ai.is_top_pick = TRUE OR (ai.decision = 'BUY' AND ai.confidence_score >= 75))"

        sql = f"""
            WITH prev_prices AS (
                SELECT DISTINCT ON (symbol) symbol, close AS prev_close
                FROM public.stock_price_history
                WHERE date = %s
                ORDER BY symbol, import_datetime DESC NULLS LAST
            ),
            latest_ai AS (
                SELECT DISTINCT ON (symbol)
                    symbol,
                    trade_date AS ai_trade_date,
                    decision AS ai_decision,
                    confidence_score AS ai_confidence,
                    is_top_pick AS ai_top_pick,
                    vi_grade AS ai_vi_grade,
                    momentum_verdict AS ai_momentum_verdict
                FROM public.bot_ai_evaluations
                WHERE trade_date <= %s
                  AND trade_date >= (%s::date - INTERVAL '7 days')
                ORDER BY symbol, trade_date DESC, created_at DESC
            ),
            open_ports AS (
                SELECT DISTINCT symbol
                FROM public.bot_active_positions
                WHERE status = 'OPEN'
            )
            SELECT
                i.symbol,
                i.trade_date,
                m.close,
                pp.prev_close,
                CASE
                    WHEN pp.prev_close IS NOT NULL AND pp.prev_close > 0
                    THEN ROUND(((m.close - pp.prev_close) / pp.prev_close) * 100.0, 2)
                    ELSE NULL
                END AS chg_pct,
                m.volume,
                ROUND((m.close * m.volume::numeric) / 1000000.0, 2) AS turnover_mb,
                m.vol_surge_ratio,
                i.trend_status,
                i.ema5,
                i.ema20,
                i.ema50,
                i.ema200,
                (m.close > i.ema20) AS close_above_ema20,
                (i.ema20 > i.ema50) AS ema20_above_ema50,
                (i.ema50 > i.ema200) AS ema50_above_ema200,
                i.rsi14,
                i.atr14,
                i.bb_upper,
                i.bb_mid,
                i.bb_lower,
                m.macd_12_26_9,
                m.macd_12_26_9_signal,
                m.macd_12_26_9_hist,
                m.macd_12_26_9_hist_accel_pct,
                m.market_zone,
                m.days_in_current_zone,
                m.signal_validation_status,
                m.last_signal_cross_type,
                m.days_since_signal_cross,
                m.dual_macd_confluence,
                m.rank_hist_accel_12,
                (b.symbol IS NOT NULL) AS is_bot_pick,
                b.priority AS bot_priority,
                b.strategy_name AS bot_strategy,
                b.reason AS bot_reason,
                c.short_name,
                c.quote_type,
                c.sector,
                c.industry,
                c.market_cap,
                v.value_score,
                v.rank AS vi_rank,
                v.pe_score,
                v.pbv_score,
                v.roe_score,
                v.yield_score,
                ai.ai_trade_date,
                ai.ai_decision,
                ai.ai_confidence,
                COALESCE(ai.ai_top_pick, FALSE) AS ai_top_pick,
                ai.ai_vi_grade,
                ai.ai_momentum_verdict,
                (op.symbol IS NOT NULL) AS in_portfolio
            FROM public.mv_stock_indicators i
            JOIN public.mv_macd_advanced_analysis m
              ON i.symbol = m.symbol AND i.trade_date = m.trade_date
            LEFT JOIN prev_prices pp
              ON i.symbol = pp.symbol
            LEFT JOIN public.v_bot_buy_opportunities b
              ON i.symbol = b.symbol AND i.trade_date = b.trade_date
            LEFT JOIN public.master_stock_classification c
              ON i.symbol = c.symbol
            LEFT JOIN public.stock_value_score v
              ON i.symbol = v.name AND v.name <> 'Average'
            LEFT JOIN latest_ai ai
              ON i.symbol = ai.symbol
            LEFT JOIN open_ports op
              ON i.symbol = op.symbol
            WHERE i.trade_date = %s
            {preset_clause}
            ORDER BY
                COALESCE(b.priority, 0) DESC,
                CASE WHEN i.trend_status = 'uptrend' THEN 0 ELSE 1 END,
                m.macd_12_26_9_hist_accel_pct DESC NULLS LAST,
                i.symbol ASC
        """

        cur.execute(sql, (prev_date, selected_date, selected_date, selected_date))
        rows = serialize_rows(cur.fetchall())

        for r in rows:
            r["is_excluded"] = (r["symbol"] or "").upper() in excluded_set

    return {
        "trade_date": selected_date.isoformat(),
        "prev_date": prev_date.isoformat() if prev_date else None,
        "preset": preset,
        "total": len(rows),
        "items": rows,
    }


@router.get("/filters/meta")
def get_filters_meta():
    """Return available dates, sectors, and enum options for filter dropdowns."""
    with get_cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT trade_date
            FROM public.mv_stock_indicators
            ORDER BY trade_date DESC
            LIMIT 30
            """
        )
        available_dates = [r["trade_date"].isoformat() for r in cur.fetchall() if r["trade_date"]]

        cur.execute(
            """
            SELECT DISTINCT sector
            FROM public.master_stock_classification
            WHERE sector IS NOT NULL AND TRIM(sector) <> ''
            ORDER BY sector ASC
            """
        )
        sectors = [r["sector"] for r in cur.fetchall()]

        cur.execute(
            """
            SELECT DISTINCT quote_type
            FROM public.master_stock_classification
            WHERE quote_type IS NOT NULL AND TRIM(quote_type) <> ''
            ORDER BY quote_type ASC
            """
        )
        quote_types = [r["quote_type"] for r in cur.fetchall()]

    return {
        "available_dates": available_dates,
        "sectors": sectors,
        "quote_types": quote_types,
        "trend_statuses": ["uptrend", "sideway", "downtrend"],
        "market_zones": ["STRONG_BUY_ZONE", "BUY_ZONE", "SELL_ZONE", "STRONG_SELL_ZONE"],
        "signal_statuses": [
            "EXPLOSIVE_VOLUME_SURGE",
            "CONFIRMED_BY_VOLUME",
            "NEUTRAL",
            "LOW_VOLUME_WARNING",
            "HIGH_VOLUME_SELLOFF",
        ],
        "dual_macd_options": ["DUAL_BULLISH", "MIXED_DIVERGENT", "DUAL_BEARISH"],
    }
