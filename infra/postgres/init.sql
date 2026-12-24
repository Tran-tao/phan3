-- CryptoPulse: schema lưu trữ. Mọi mốc thời gian là UTC (TIMESTAMPTZ).
-- Không dùng khóa ngoại: các sink Flink ghi độc lập nên thứ tự giữa các bảng không được đảm bảo.

CREATE TABLE IF NOT EXISTS price_bars (
    symbol       TEXT             NOT NULL,
    timeframe    TEXT             NOT NULL CHECK (timeframe IN ('1s', '5s', '1m')),
    window_start TIMESTAMPTZ      NOT NULL,
    window_end   TIMESTAMPTZ      NOT NULL,
    mode         TEXT             NOT NULL DEFAULT 'live' CHECK (mode IN ('live', 'replay')),
    open         DOUBLE PRECISION NOT NULL,
    high         DOUBLE PRECISION NOT NULL,
    low          DOUBLE PRECISION NOT NULL,
    close        DOUBLE PRECISION NOT NULL,
    volume       DOUBLE PRECISION NOT NULL,
    trade_count  BIGINT           NOT NULL,
    bar_count    BIGINT           NOT NULL,                -- số nến 1s trong cửa sổ (đủ: 1 / 5 / 60)
    backfilled   BOOLEAN          NOT NULL DEFAULT FALSE,  -- có nến tải bù qua REST (BR-5)
    written_at   TIMESTAMPTZ      NOT NULL DEFAULT clock_timestamp(),  -- lần ghi đầu; độ trễ = written_at - window_end
    PRIMARY KEY (symbol, timeframe, mode, window_start),
    CHECK (window_end > window_start),
    CHECK (high >= GREATEST(open, close, low) AND low <= LEAST(open, close))
);

CREATE TABLE IF NOT EXISTS news (
    news_id      TEXT        PRIMARY KEY,
    mode         TEXT        NOT NULL DEFAULT 'live' CHECK (mode IN ('live', 'replay')),
    source       TEXT        NOT NULL,
    title        TEXT        NOT NULL,
    summary      TEXT,
    url          TEXT        NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    fetched_at   TIMESTAMPTZ NOT NULL,
    written_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS idx_news_published ON news (published_at DESC);

-- Một tin có thể nhắc nhiều đồng (BR-2); không nhắc đồng nào thì symbol = 'MARKET'.
CREATE TABLE IF NOT EXISTS news_symbols (
    news_id TEXT NOT NULL,
    symbol  TEXT NOT NULL,
    PRIMARY KEY (news_id, symbol)
);

-- Khóa gồm model để VADER và FinBERT cùng chấm một tin (FR-13).
CREATE TABLE IF NOT EXISTS news_sentiment (
    news_id   TEXT             NOT NULL,
    model     TEXT             NOT NULL,
    score     DOUBLE PRECISION NOT NULL CHECK (score BETWEEN -1 AND 1),
    label     TEXT             NOT NULL CHECK (label IN ('positive', 'neutral', 'negative')),
    scored_at TIMESTAMPTZ      NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (news_id, model)
);
