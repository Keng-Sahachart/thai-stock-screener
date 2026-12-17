"""Stock Detail, Chart OHLCV+Indicators, VI Score, and AI History endpoints."""

from fastapi import APIRouter, HTTPException, Query

from core.config_manager import get_excluded_symbols
from web.db import get_cursor, serialize_row, serialize_rows

router = APIRouter(tags=["stock_detail"])


@router.get("/stocks/{symbol}/chart")
def get_stock_chart(
    symbol: str,
    days: int = Query(default=200, ge=20, le=730),
):
    """Return deduplicated OHLCV + technical indicators ordered ascending by date."""
    sym = symbol.strip().upper()
    with get_cursor() as cur:
        cur.execute(
            """
            WITH recent_prices AS (
                SELECT DISTINCT ON (p.date)
                    p.date,
                    p.open,
                    p.high,
                    p.low,
                    p.close,
                    p.volume
                FROM public.stock_price_history p
                WHERE UPPER(p.symbol) = %s
                ORDER BY p.date DESC, p.import_datetime DESC NULLS LAST
                LIMIT %s
            )
            SELECT
                rp.date,
                rp.open,
                rp.high,
                rp.low,
                rp.close,
                rp.volume,
                i.ema5,
                i.ema20,
                i.ema50,
                i.ema200,
                i.bb_upper,
                i.bb_mid,
                i.bb_lower,
                i.rsi14,
                i.macd_12_26_9,
                i.macd_12_26_9_signal,
                i.macd_12_26_9_hist,
                i.atr14
            FROM recent_prices rp
            LEFT JOIN public.mv_stock_indicators i
              ON UPPER(i.symbol) = %s AND i.trade_date = rp.date
            ORDER BY rp.date ASC
            """,
            (sym, days, sym),
        )
        rows = serialize_rows(cur.fetchall())

    if not rows:
        raise HTTPException(status_code=404, detail=f"No price history found for {sym}")

    return {
        "symbol": sym,
        "count": len(rows),
        "candles": rows,
    }


@router.get("/stocks/{symbol}/detail")
def get_stock_detail(symbol: str):
    """Return full latest snapshot, VI scores, AI evaluation history, and portfolio state."""
    sym = symbol.strip().upper()
    excluded_set = {s.upper() for s in get_excluded_symbols()}

    with get_cursor() as cur:
        cur.execute(
            """
            SELECT
                i.*,
                m.close,
                pp.prev_close,
                CASE
                    WHEN pp.prev_close IS NOT NULL AND pp.prev_close > 0
                    THEN ROUND(((m.close - pp.prev_close) / pp.prev_close) * 100.0, 2)
                    ELSE NULL
                END AS chg_pct,
                m.volume,
                m.vol_surge_ratio,
                m.macd_12_26_9_hist_slope,
                m.macd_12_26_9_hist_accel_pct,
                m.macd_19_39_9_hist_slope,
                m.macd_19_39_9_hist_accel_pct,
                m.last_zero_cross_type,
                m.days_since_zero_cross,
                m.last_signal_cross_type,
                m.days_since_signal_cross,
                m.market_zone,
                m.days_in_current_zone,
                m.rank_hist_accel_12,
                m.signal_validation_status,
                m.macd_12_zero_status,
                m.dual_macd_confluence,
                m.hist_reversal_signal,
                ROUND((m.close * m.volume::numeric) / 1000000.0, 2) AS turnover_mb,
                (b.symbol IS NOT NULL) AS is_bot_pick,
                b.strategy_name AS bot_strategy,
                b.reason AS bot_reason,
                c.short_name,
                c.quote_type,
                c.sector,
                c.industry,
                c.market_cap,
                c.currency
            FROM public.mv_stock_indicators i
            LEFT JOIN public.mv_macd_advanced_analysis m
              ON i.symbol = m.symbol AND i.trade_date = m.trade_date
            LEFT JOIN LATERAL (
                SELECT p.close AS prev_close
                FROM public.stock_price_history p
                WHERE UPPER(p.symbol) = UPPER(i.symbol)
                  AND p.date < i.trade_date
                ORDER BY p.date DESC, p.import_datetime DESC NULLS LAST
                LIMIT 1
            ) pp ON TRUE
            LEFT JOIN public.v_bot_buy_opportunities b
              ON UPPER(b.symbol) = UPPER(i.symbol) AND i.trade_date = b.trade_date
            LEFT JOIN public.master_stock_classification c
              ON UPPER(c.symbol) = UPPER(i.symbol)
            WHERE UPPER(i.symbol) = %s
            ORDER BY i.trade_date DESC
            LIMIT 1
            """,
            (sym,),
        )
        snapshot = serialize_row(cur.fetchone())
        if not snapshot:
            raise HTTPException(status_code=404, detail=f"Stock '{sym}' not found in indicators")

        snapshot["is_excluded"] = sym in excluded_set

        # VI score breakdown
        cur.execute(
            """
            SELECT
                name, value_score, rank, cg_score, de_score, dps_score,
                eps_score, mg_score, npm_score, pbv_score, pe_score,
                peg_score, roa_score, roe_score, yield_score
            FROM public.stock_value_score
            WHERE UPPER(name) = %s AND name <> 'Average'
            LIMIT 1
            """,
            (sym,),
        )
        vi_score = serialize_row(cur.fetchone())

        # Latest 10 AI evaluations
        cur.execute(
            """
            SELECT
                id, trade_date, symbol, provider_used, decision,
                confidence_score, is_top_pick, momentum_verdict,
                vi_grade, risk_reward_verdict, verdict_text, created_at
            FROM public.bot_ai_evaluations
            WHERE UPPER(symbol) = %s
            ORDER BY trade_date DESC, created_at DESC
            LIMIT 10
            """,
            (sym,),
        )
        ai_history = serialize_rows(cur.fetchall())

        # Active portfolio position if any
        cur.execute(
            """
            SELECT *
            FROM public.v_portfolio_with_signals
            WHERE UPPER(symbol) = %s
            LIMIT 1
            """,
            (sym,),
        )
        portfolio_position = serialize_row(cur.fetchone())

    return {
        "symbol": sym,
        "snapshot": snapshot,
        "vi_score": vi_score,
        "ai_history": ai_history,
        "portfolio_position": portfolio_position,
    }
