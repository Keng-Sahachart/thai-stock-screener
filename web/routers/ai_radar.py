"""AI Evaluation History & Forward Return Win-Rate Tracker endpoints."""

from fastapi import APIRouter, Query

from web.db import get_cursor, serialize_rows

router = APIRouter(tags=["ai_radar"])


@router.get("/ai/history")
def get_ai_history(
    days: int = Query(default=30, ge=1, le=365),
    decision: str = Query(default="ALL", pattern="^(ALL|BUY|HOLD|SELL|SKIP)$"),
):
    """Return AI evaluations with +3D, +5D, +10D forward returns from stock_price_history."""
    with get_cursor() as cur:
        decision_filter = ""
        params = [days]
        if decision != "ALL":
            decision_filter = "AND UPPER(e.decision) = %s"
            params.append(decision)

        sql = f"""
            WITH evals AS (
                SELECT
                    e.id,
                    e.trade_date,
                    e.symbol,
                    e.provider_used,
                    UPPER(COALESCE(e.decision, 'UNKNOWN')) AS decision,
                    e.confidence_score,
                    COALESCE(e.is_top_pick, FALSE) AS is_top_pick,
                    e.momentum_verdict,
                    e.vi_grade,
                    e.risk_reward_verdict,
                    e.verdict_text,
                    e.created_at
                FROM public.bot_ai_evaluations e
                WHERE e.trade_date >= (CURRENT_DATE - (%s || ' days')::interval)
                {decision_filter}
                ORDER BY e.trade_date DESC, e.created_at DESC
                LIMIT 300
            )
            SELECT
                ev.*,
                entry_p.close AS entry_close,
                fwd.close_3d,
                fwd.close_5d,
                fwd.close_10d,
                CASE
                    WHEN entry_p.close IS NOT NULL AND entry_p.close > 0 AND fwd.close_3d IS NOT NULL
                    THEN ROUND(((fwd.close_3d - entry_p.close) / entry_p.close) * 100.0, 2)
                    ELSE NULL
                END AS ret_3d_pct,
                CASE
                    WHEN entry_p.close IS NOT NULL AND entry_p.close > 0 AND fwd.close_5d IS NOT NULL
                    THEN ROUND(((fwd.close_5d - entry_p.close) / entry_p.close) * 100.0, 2)
                    ELSE NULL
                END AS ret_5d_pct,
                CASE
                    WHEN entry_p.close IS NOT NULL AND entry_p.close > 0 AND fwd.close_10d IS NOT NULL
                    THEN ROUND(((fwd.close_10d - entry_p.close) / entry_p.close) * 100.0, 2)
                    ELSE NULL
                END AS ret_10d_pct
            FROM evals ev
            LEFT JOIN LATERAL (
                SELECT p.close
                FROM public.stock_price_history p
                WHERE UPPER(p.symbol) = UPPER(ev.symbol)
                  AND p.date >= ev.trade_date
                ORDER BY p.date ASC, p.import_datetime DESC NULLS LAST
                LIMIT 1
            ) entry_p ON TRUE
            LEFT JOIN LATERAL (
                WITH next_bars AS (
                    SELECT DISTINCT ON (p.date) p.date, p.close
                    FROM public.stock_price_history p
                    WHERE UPPER(p.symbol) = UPPER(ev.symbol)
                      AND p.date > ev.trade_date
                    ORDER BY p.date ASC, p.import_datetime DESC NULLS LAST
                    LIMIT 10
                ),
                numbered AS (
                    SELECT close, ROW_NUMBER() OVER (ORDER BY date ASC) AS rn
                    FROM next_bars
                )
                SELECT
                    MAX(CASE WHEN rn = 3 THEN close END) AS close_3d,
                    MAX(CASE WHEN rn = 5 THEN close END) AS close_5d,
                    MAX(CASE WHEN rn = 10 THEN close END) AS close_10d
                FROM numbered
            ) fwd ON TRUE
            ORDER BY ev.trade_date DESC, ev.created_at DESC
        """
        cur.execute(sql, tuple(params))
        rows = serialize_rows(cur.fetchall())

    buy_rows = [r for r in rows if r.get("decision") == "BUY"]
    ret5_vals = [r["ret_5d_pct"] for r in buy_rows if r.get("ret_5d_pct") is not None]
    ret10_vals = [r["ret_10d_pct"] for r in buy_rows if r.get("ret_10d_pct") is not None]

    win_rate_5d = (
        round((sum(1 for x in ret5_vals if x > 0) / len(ret5_vals)) * 100.0, 1)
        if ret5_vals
        else None
    )
    avg_ret_5d = round(sum(ret5_vals) / len(ret5_vals), 2) if ret5_vals else None

    win_rate_10d = (
        round((sum(1 for x in ret10_vals if x > 0) / len(ret10_vals)) * 100.0, 1)
        if ret10_vals
        else None
    )
    avg_ret_10d = round(sum(ret10_vals) / len(ret10_vals), 2) if ret10_vals else None

    return {
        "summary": {
            "total_evals": len(rows),
            "buy_count": len(buy_rows),
            "sample_5d": len(ret5_vals),
            "win_rate_5d_pct": win_rate_5d,
            "avg_return_5d_pct": avg_ret_5d,
            "sample_10d": len(ret10_vals),
            "win_rate_10d_pct": win_rate_10d,
            "avg_return_10d_pct": avg_ret_10d,
        },
        "items": rows,
    }
