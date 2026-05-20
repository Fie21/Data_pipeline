-- ============================================================
-- Stock Market Pipeline — PostgreSQL Schema
-- init.sql runs once on first container start via
-- /docker-entrypoint-initdb.d/
-- ============================================================

-- Extensions
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- ============================================================
-- TABLE 1: raw_stock_data
-- Immutable append-only log of every event from Kafka.
-- Never update or delete — this is your source of truth.
-- Partitioned by month for efficient time-range queries.
-- ============================================================
CREATE TABLE raw_stock_data (
    id              BIGSERIAL,
    event_id        VARCHAR(64)     NOT NULL,
    symbol          VARCHAR(10)     NOT NULL,
    price           NUMERIC(12, 4)  NOT NULL CHECK (price > 0),
    open            NUMERIC(12, 4),
    high            NUMERIC(12, 4),
    low             NUMERIC(12, 4),
    volume          BIGINT          CHECK (volume >= 0),
    prev_close      NUMERIC(12, 4),
    change_pct      NUMERIC(8, 4),
    event_time      TIMESTAMPTZ     NOT NULL,
    source          VARCHAR(20)     DEFAULT 'unknown',
    ingested_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT raw_stock_data_pkey     PRIMARY KEY (id, event_time),
    CONSTRAINT raw_event_id_unique     UNIQUE (event_id, event_time),
    CONSTRAINT raw_high_gte_low        CHECK (high >= low OR high IS NULL),
    CONSTRAINT raw_valid_source        CHECK (source IN (
        'alpha_vantage', 'yahoo', 'simulator', 'unknown'
    ))
) PARTITION BY RANGE (event_time);

-- Monthly partitions — add more as needed, or automate with pg_partman
CREATE TABLE raw_stock_data_y2024m01
    PARTITION OF raw_stock_data
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE raw_stock_data_y2024m02
    PARTITION OF raw_stock_data
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

CREATE TABLE raw_stock_data_y2024m03
    PARTITION OF raw_stock_data
    FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');

CREATE TABLE raw_stock_data_y2024m04
    PARTITION OF raw_stock_data
    FOR VALUES FROM ('2024-04-01') TO ('2024-05-01');

CREATE TABLE raw_stock_data_y2024m05
    PARTITION OF raw_stock_data
    FOR VALUES FROM ('2024-05-01') TO ('2024-06-01');

CREATE TABLE raw_stock_data_y2024m06
    PARTITION OF raw_stock_data
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');

-- Default partition catches anything outside defined ranges
CREATE TABLE raw_stock_data_default
    PARTITION OF raw_stock_data DEFAULT;


-- ============================================================
-- TABLE 2: processed_stock_data
-- Enriched events with Spark-computed metrics.
-- Also partitioned by month for Streamlit query performance.
-- ============================================================
CREATE TABLE processed_stock_data (
    id                  BIGSERIAL,
    event_id            VARCHAR(64)     NOT NULL,
    symbol              VARCHAR(10)     NOT NULL,
    price               NUMERIC(12, 4)  NOT NULL,
    open                NUMERIC(12, 4),
    high                NUMERIC(12, 4),
    low                 NUMERIC(12, 4),
    volume              BIGINT,
    price_change_pct    NUMERIC(8, 4)   DEFAULT 0,
    volatility          NUMERIC(12, 6),
    rolling_avg_volume  BIGINT,
    is_volume_spike     BOOLEAN         DEFAULT FALSE,
    spike_magnitude     NUMERIC(8, 2)   DEFAULT 1.0,
    event_time          TIMESTAMPTZ     NOT NULL,
    source              VARCHAR(20),
    processed_at        TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT processed_stock_data_pkey  PRIMARY KEY (id, event_time),
    CONSTRAINT processed_event_id_unique  UNIQUE (event_id, event_time)
) PARTITION BY RANGE (event_time);

CREATE TABLE processed_stock_data_y2024m01
    PARTITION OF processed_stock_data
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE processed_stock_data_y2024m02
    PARTITION OF processed_stock_data
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

CREATE TABLE processed_stock_data_y2024m03
    PARTITION OF processed_stock_data
    FOR VALUES FROM ('2024-03-01') TO ('2024-04-01');

CREATE TABLE processed_stock_data_y2024m04
    PARTITION OF processed_stock_data
    FOR VALUES FROM ('2024-04-01') TO ('2024-05-01');

CREATE TABLE processed_stock_data_y2024m05
    PARTITION OF processed_stock_data
    FOR VALUES FROM ('2024-05-01') TO ('2024-06-01');

CREATE TABLE processed_stock_data_y2024m06
    PARTITION OF processed_stock_data
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');

CREATE TABLE processed_stock_data_default
    PARTITION OF processed_stock_data DEFAULT;


-- ============================================================
-- TABLE 3: moving_averages
-- Batch-level aggregations written by Spark foreachBatch.
-- Streamlit queries this for the MA overlay on charts.
-- ============================================================
CREATE TABLE moving_averages (
    id                  BIGSERIAL       PRIMARY KEY,
    symbol              VARCHAR(10)     NOT NULL,
    batch_avg_price     NUMERIC(12, 4),
    batch_avg_volume    BIGINT,
    event_count         INTEGER         DEFAULT 0,
    window_start        TIMESTAMPTZ     NOT NULL,
    window_end          TIMESTAMPTZ     NOT NULL,
    last_price          NUMERIC(12, 4),
    computed_at         TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT ma_window_check CHECK (window_end > window_start)
);


-- ============================================================
-- TABLE 4: moving_averages_windowed
-- Written by the separate Spark streaming window query.
-- More precise MA using Spark's stateful window aggregation.
-- ============================================================
CREATE TABLE moving_averages_windowed (
    id                  BIGSERIAL       PRIMARY KEY,
    symbol              VARCHAR(10)     NOT NULL,
    window_start        TIMESTAMPTZ     NOT NULL,
    window_end          TIMESTAMPTZ     NOT NULL,
    moving_avg_price    NUMERIC(12, 4),
    moving_avg_volume   BIGINT,
    window_low          NUMERIC(12, 4),
    window_high         NUMERIC(12, 4),
    last_price          NUMERIC(12, 4),
    event_count         INTEGER         DEFAULT 0,
    computed_at         TIMESTAMPTZ     NOT NULL DEFAULT NOW(),

    CONSTRAINT maw_window_check CHECK (window_end > window_start),
    CONSTRAINT maw_high_gte_low CHECK (
        window_high >= window_low
        OR window_high IS NULL
        OR window_low IS NULL
    )
);


-- ============================================================
-- TABLE 5: volume_spike_alerts
-- Persisted alerts for spikes — Streamlit polls this for
-- the anomaly alert panel on the dashboard.
-- ============================================================
CREATE TABLE volume_spike_alerts (
    id                  BIGSERIAL       PRIMARY KEY,
    event_id            VARCHAR(64)     NOT NULL UNIQUE,
    symbol              VARCHAR(10)     NOT NULL,
    price               NUMERIC(12, 4),
    volume              BIGINT,
    rolling_avg_volume  BIGINT,
    spike_magnitude     NUMERIC(8, 2),
    event_time          TIMESTAMPTZ     NOT NULL,
    alert_at            TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    acknowledged        BOOLEAN         DEFAULT FALSE,

    CONSTRAINT spike_magnitude_positive CHECK (spike_magnitude > 0)
);


-- ============================================================
-- INDEXES
-- Rule: index every column that appears in WHERE, ORDER BY,
-- or GROUP BY in your Streamlit queries.
-- ============================================================

-- raw_stock_data: primary query pattern is (symbol, time range)
CREATE INDEX idx_raw_symbol_time
    ON raw_stock_data (symbol, event_time DESC);

-- Streamlit "recent events" query
CREATE INDEX idx_raw_ingested_at
    ON raw_stock_data (ingested_at DESC);

-- processed_stock_data: dashboard queries by symbol + time
CREATE INDEX idx_proc_symbol_time
    ON processed_stock_data (symbol, event_time DESC);

-- Top gainers/losers: ORDER BY price_change_pct
CREATE INDEX idx_proc_change_pct
    ON processed_stock_data (price_change_pct DESC);

-- Volume spike filter
CREATE INDEX idx_proc_spike_flag
    ON processed_stock_data (is_volume_spike, event_time DESC)
    WHERE is_volume_spike = TRUE;

-- moving_averages: chart overlay queries by symbol + window
CREATE INDEX idx_ma_symbol_window
    ON moving_averages (symbol, window_start DESC);

CREATE INDEX idx_maw_symbol_window
    ON moving_averages_windowed (symbol, window_start DESC);

-- volume_spike_alerts: dashboard polls unacknowledged alerts
CREATE INDEX idx_alerts_symbol_time
    ON volume_spike_alerts (symbol, event_time DESC);

CREATE INDEX idx_alerts_unacked
    ON volume_spike_alerts (acknowledged, alert_at DESC)
    WHERE acknowledged = FALSE;


-- ============================================================
-- VIEWS
-- Pre-built queries that Streamlit imports directly.
-- Views are free — no storage cost, query is rewritten inline.
-- ============================================================

-- Latest price per symbol (Streamlit ticker cards)
CREATE OR REPLACE VIEW v_latest_prices AS
SELECT DISTINCT ON (symbol)
    symbol,
    price,
    price_change_pct,
    volume,
    is_volume_spike,
    event_time
FROM processed_stock_data
ORDER BY symbol, event_time DESC;


-- Top 5 gainers right now
CREATE OR REPLACE VIEW v_top_gainers AS
SELECT
    symbol,
    price,
    price_change_pct,
    volume,
    event_time
FROM v_latest_prices
ORDER BY price_change_pct DESC
LIMIT 5;


-- Top 5 losers right now
CREATE OR REPLACE VIEW v_top_losers AS
SELECT
    symbol,
    price,
    price_change_pct,
    volume,
    event_time
FROM v_latest_prices
ORDER BY price_change_pct ASC
LIMIT 5;


CREATE OR REPLACE VIEW v_active_alerts AS
SELECT
    id,
    symbol,
    price,
    volume,
    rolling_avg_volume,
    spike_magnitude,
    event_time,
    alert_at
FROM volume_spike_alerts
WHERE acknowledged = FALSE
ORDER BY alert_at DESC
LIMIT 20;


CREATE OR REPLACE FUNCTION check_data_quality(p_symbol VARCHAR DEFAULT NULL)
RETURNS TABLE (
    check_name      TEXT,
    total_rows      BIGINT,
    null_price      BIGINT,
    null_volume     BIGINT,
    negative_price  BIGINT,
    status          TEXT
) AS $$
BEGIN
    RETURN QUERY
    SELECT
        'processed_stock_data'::TEXT                                    AS check_name,
        COUNT(*)                                                        AS total_rows,
        COUNT(*) FILTER (WHERE price IS NULL)                          AS null_price,
        COUNT(*) FILTER (WHERE volume IS NULL)                         AS null_volume,
        COUNT(*) FILTER (WHERE price <= 0)                             AS negative_price,
        CASE
            WHEN COUNT(*) FILTER (WHERE price IS NULL) = 0
             AND COUNT(*) FILTER (WHERE price <= 0) = 0
            THEN 'PASS'
            ELSE 'FAIL'
        END::TEXT                                                       AS status
    FROM processed_stock_data
    WHERE (p_symbol IS NULL OR symbol = p_symbol)
      AND event_time >= NOW() - INTERVAL '1 hour';
END;
$$ LANGUAGE plpgsql;
