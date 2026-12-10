-- ==============================================================================
-- FILE NAME   : create_ai_autobuy_tables.sql
-- LOCATION    : database/
-- DESCRIPTION : ตารางสำหรับบันทึกผลการประเมินจาก AI และคิวรอซื้ออัตโนมัติ (2-Phase Auto-Buy)
-- ==============================================================================

-- 1. ตารางบันทึกผลการวิเคราะห์หุ้นด้วย AI ทุกรอบ (สำหรับติดตามผลและ Backtest AI Win Rate)
CREATE TABLE IF NOT EXISTS public.bot_ai_evaluations (
    id                  BIGSERIAL PRIMARY KEY,
    trade_date          DATE NOT NULL,
    symbol              VARCHAR(20) NOT NULL,
    provider_used       VARCHAR(100),
    decision            VARCHAR(20),
    confidence_score    INTEGER,
    is_top_pick         BOOLEAN DEFAULT FALSE,
    momentum_verdict    VARCHAR(50),
    vi_grade            VARCHAR(20),
    risk_reward_verdict VARCHAR(50),
    verdict_text        TEXT,
    raw_json            JSONB,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT timezone('Asia/Bangkok', now())
);

CREATE INDEX IF NOT EXISTS idx_bot_ai_eval_date_symbol
    ON public.bot_ai_evaluations(trade_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_bot_ai_eval_decision_score
    ON public.bot_ai_evaluations(decision, confidence_score DESC);

COMMENT ON TABLE public.bot_ai_evaluations IS 'ตารางบันทึกประวัติการประเมินหุ้นของ AI ทุกรอบ';


-- 2. ตารางคิวรอส่งคำสั่งซื้ออัตโนมัติ (Pre-Market Queue -> Market-Open Executor)
CREATE TABLE IF NOT EXISTS public.bot_auto_buy_queue (
    queue_id            BIGSERIAL PRIMARY KEY,
    signal_id           BIGINT,
    trade_date          DATE NOT NULL,
    symbol              VARCHAR(20) NOT NULL,
    source_type         VARCHAR(20) NOT NULL DEFAULT 'AI',
    recommended_shares  INTEGER NOT NULL,
    trigger_price       NUMERIC(12,4) NOT NULL,
    stop_loss_plan      NUMERIC(12,4) NOT NULL,
    atr14               NUMERIC(12,4),
    confidence_score    INTEGER,
    vi_grade            VARCHAR(20),
    ai_verdict          TEXT,
    status              VARCHAR(30) NOT NULL DEFAULT 'QUEUED',
    execute_after       TIMESTAMP WITH TIME ZONE NOT NULL,
    order_id            BIGINT,
    error_message       TEXT,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT timezone('Asia/Bangkok', now()),
    executed_at         TIMESTAMP WITH TIME ZONE
);

-- ป้องกันคิวซ้ำในวันเดียวกันสำหรับหุ้นที่ยังรอคิวหรือซื้อสำเร็จไปแล้ว
CREATE UNIQUE INDEX IF NOT EXISTS idx_bot_auto_buy_queue_active
    ON public.bot_auto_buy_queue(trade_date, symbol)
    WHERE status IN ('QUEUED', 'EXECUTED');

CREATE INDEX IF NOT EXISTS idx_bot_auto_buy_queue_status_due
    ON public.bot_auto_buy_queue(status, execute_after);

COMMENT ON TABLE public.bot_auto_buy_queue IS 'ตารางคิวรอส่งคำสั่งซื้ออัตโนมัติพร้อมเวลา Delay (execute_after)';
