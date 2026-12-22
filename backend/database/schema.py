
# Order matters when one table references another.
TABLES: dict[str, str] = {
    "livestream": """
        CREATE UNLOGGED TABLE IF NOT EXISTS livestream (
            symbolid INTEGER NOT NULL REFERENCES active_symbols(symbolid),
            ts TIMESTAMPTZ NOT NULL,
            open NUMERIC(12,4),
            high NUMERIC(12,4),
            low NUMERIC(12,4),
            close NUMERIC(12,4),
            volume BIGINT,
            vwap NUMERIC(12,4),
            ema9 NUMERIC(12,4),
            rvol NUMERIC(12,4),
            relatr NUMERIC(12,4),
            day_atr_ext NUMERIC(12,4),
            speed NUMERIC(12,4),
            speed_bars INTEGER,
            PRIMARY KEY (symbolid, ts)
        )
    """,
    "intraday_bars": """
        CREATE TABLE IF NOT EXISTS intraday_bars (
            symbolid INTEGER NOT NULL REFERENCES active_symbols(symbolid),
            ts TIMESTAMPTZ NOT NULL,
            open NUMERIC(12,4),
            high NUMERIC(12,4),
            low NUMERIC(12,4),
            close NUMERIC(12,4),
            volume BIGINT,
            PRIMARY KEY (symbolid, ts)
        ) PARTITION BY RANGE (ts)
    """,
    "daily": """
        CREATE TABLE IF NOT EXISTS daily (
            symbolid INTEGER NOT NULL REFERENCES active_symbols(symbolid),
            date DATE NOT NULL,
            open NUMERIC(12,4),
            high NUMERIC(12,4),
            low NUMERIC(12,4),
            close NUMERIC(12,4),
            volume BIGINT,
            PRIMARY KEY (symbolid, date)
        ) PARTITION BY RANGE (date)
    """,
    "daily_indicators": """
        CREATE TABLE IF NOT EXISTS daily_indicators (
            symbolid INTEGER NOT NULL REFERENCES active_symbols(symbolid),
            date DATE NOT NULL,
            atr NUMERIC(12,4),
            sma200 NUMERIC(12,4),
            updated TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (symbolid, date)
        ) PARTITION BY RANGE (date)
    """,
    "rvol_baseline": """
        CREATE TABLE IF NOT EXISTS rvol_baseline (
            symbolid INTEGER NOT NULL REFERENCES active_symbols(symbolid),
            bar_time TIMETZ NOT NULL,
            avg_volume NUMERIC(16,2) NOT NULL,
            sample_days SMALLINT NOT NULL,
            updated TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (symbolid, bar_time)
        )
    """,
    "backfill_status": """
        CREATE TABLE IF NOT EXISTS backfill_status (
            id SERIAL PRIMARY KEY,
            daily_last_run TIMESTAMPTZ,
            intraday_last_run TIMESTAMPTZ
        )
    """,
}

INDEXES: dict[str, str] = {
    "idx_backfill_status_daily_last_run": """
        CREATE INDEX IF NOT EXISTS idx_backfill_status_daily_last_run
        ON backfill_status (daily_last_run DESC NULLS LAST)
    """,
    "idx_backfill_status_intraday_last_run": """
        CREATE INDEX IF NOT EXISTS idx_backfill_status_intraday_last_run
        ON backfill_status (intraday_last_run DESC NULLS LAST)
    """,
    "idx_livestream_symbolid_ts_desc": """
        CREATE INDEX IF NOT EXISTS idx_livestream_symbolid_ts_desc
        ON livestream (symbolid, ts DESC)
    """,
    "idx_daily_symbolid_date_desc": """
        CREATE INDEX IF NOT EXISTS idx_daily_symbolid_date_desc
        ON daily (symbolid, date DESC)
    """,
    "idx_daily_indicators_symbolid_date_desc": """
        CREATE INDEX IF NOT EXISTS idx_daily_indicators_symbolid_date_desc
        ON daily_indicators (symbolid, date DESC)
    """,
}


