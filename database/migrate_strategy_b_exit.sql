-- ============================================================================
-- Migration: Strategy B Exit Management
-- Adds state columns to bot_active_positions for:
--   1) 2-day confirmation breakeven stop (be_below_streak)
--   2) Partial take-profit 50% (partial_tp_done)
--   3) Dynamic trailing activation flag (trailing_active)
-- Also changes TRAILING_STOP_HIT comparison in v_bot_sell_triggers from <= to <
-- ============================================================================

ALTER TABLE public.bot_active_positions
    ADD COLUMN IF NOT EXISTS be_below_streak INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS partial_tp_done BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS trailing_active BOOLEAN NOT NULL DEFAULT FALSE;

CREATE OR REPLACE VIEW public.v_bot_sell_triggers AS
WITH combined_holdings AS (
    SELECT p.symbol,
           p.current_volume,
           p.average_price,
           p.market_price,
           p.percent_profit,
           COALESCE(p.initial_stop_loss::double precision, p.avg_stop_loss) AS stop_loss_price,
           p.trailing_stop_loss,
           p.signal_type,
           p.is_managed_by_bot,
           p.is_adopted,
           p.bot_entry_price,
           'REAL_PORTFOLIO'::text AS holding_source
    FROM public.v_portfolio_with_signals p
    WHERE p.current_volume > 0
    UNION ALL
    SELECT b.symbol,
           b.current_volume,
           b.entry_price AS average_price,
           COALESCE(sph.close, b.entry_price) AS market_price,
           round((COALESCE(sph.close, b.entry_price) - b.entry_price) / b.entry_price * 100::numeric, 2) AS percent_profit,
           b.initial_stop_loss AS stop_loss_price,
           b.trailing_stop_loss,
           s.signal_type,
           true AS is_managed_by_bot,
           COALESCE(b.is_adopted, false) AS is_adopted,
           b.entry_price AS bot_entry_price,
           'DRY_RUN_POSITION'::text AS holding_source
    FROM public.bot_active_positions b
    LEFT JOIN (
        SELECT stock_price_history.symbol,
               stock_price_history.close,
               row_number() OVER (PARTITION BY stock_price_history.symbol ORDER BY stock_price_history.date DESC) AS rn
        FROM public.stock_price_history
    ) sph ON b.symbol::text = sph.symbol::text AND sph.rn = 1
    LEFT JOIN public.stock_signal s
        ON b.symbol::text = s.symbol
       AND s.trade_date = (SELECT max(stock_signal.trade_date) FROM public.stock_signal)
    WHERE b.status::text = 'OPEN'::text
      AND NOT (b.symbol::text IN (
          SELECT portfolio_stock.symbol
          FROM public.portfolio_stock
          WHERE portfolio_stock.imported_at::text = (
              SELECT max(portfolio_stock_1.imported_at::text)
              FROM public.portfolio_stock portfolio_stock_1
          )
            AND portfolio_stock.current_volume > 0
      ))
)
SELECT c.symbol,
       c.holding_source,
       c.current_volume,
       c.average_price,
       c.market_price,
       c.percent_profit,
       c.stop_loss_price,
       c.trailing_stop_loss,
       c.signal_type,
       c.is_managed_by_bot,
       CASE
           WHEN c.is_adopted = false AND c.percent_profit <= '-10.0'::numeric::double precision THEN 'HARD_CUT_LOSS'::text
           WHEN c.is_adopted = true AND c.bot_entry_price IS NOT NULL AND c.market_price <= (c.bot_entry_price * 0.90)::double precision THEN 'HARD_CUT_LOSS'::text
           WHEN c.stop_loss_price IS NOT NULL AND c.market_price <= c.stop_loss_price THEN 'INITIAL_SL_HIT'::text
           WHEN c.trailing_stop_loss IS NOT NULL AND c.market_price < c.trailing_stop_loss::double precision THEN 'TRAILING_STOP_HIT'::text
           WHEN c.signal_type = ANY (ARRAY['SELL'::text, 'SELL-STRONG'::text]) THEN 'TECHNICAL_SELL_SIGNAL'::text
           ELSE NULL::text
       END AS exit_trigger_type,
       CASE
           WHEN c.is_adopted = false AND c.percent_profit <= '-10.0'::numeric::double precision
             OR c.is_adopted = true AND c.bot_entry_price IS NOT NULL AND c.market_price <= (c.bot_entry_price * 0.90)::double precision THEN 5
           WHEN c.stop_loss_price IS NOT NULL AND c.market_price <= c.stop_loss_price THEN 4
           WHEN c.trailing_stop_loss IS NOT NULL AND c.market_price < c.trailing_stop_loss::double precision THEN 3
           WHEN c.signal_type = ANY (ARRAY['SELL'::text, 'SELL-STRONG'::text]) THEN 2
           ELSE 0
       END AS exit_urgency_priority,
       c.is_adopted,
       c.bot_entry_price
FROM combined_holdings c
WHERE c.is_adopted = false AND c.percent_profit <= '-10.0'::numeric::double precision
   OR c.is_adopted = true AND c.bot_entry_price IS NOT NULL AND c.market_price <= (c.bot_entry_price * 0.90)::double precision
   OR c.stop_loss_price IS NOT NULL AND c.market_price <= c.stop_loss_price
   OR c.trailing_stop_loss IS NOT NULL AND c.market_price < c.trailing_stop_loss::double precision
   OR (c.signal_type = ANY (ARRAY['SELL'::text, 'SELL-STRONG'::text]));
