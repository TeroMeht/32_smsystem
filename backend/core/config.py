"""
Central configuration for 32_smsystem.

Follows the same pattern as 22_WatchlistStreamer: pydantic-settings loads
from a centralized env-repo file so each project has one place for its
secrets, and local .env files stay out of the repo.

Every setting is REQUIRED -- no defaults live here. Startup fails loudly
if the env file is missing a key, which is preferable to silently
inheriting a value nobody wrote down.

Env file location:  C:/codebase/env-repo/32_smsystem.env
"""

from pathlib import Path

from pydantic_settings import BaseSettings
from data_sources.polygon._config import PolygonSourceConfig

class Settings(PolygonSourceConfig, BaseSettings):
    # --- Database ---
    DATABASE_URL: str

    INTRADAY_BACKFILL_DAYS: int
    DAILY_BACKFILL_DAYS:    int
    RVOL_SAMPLE_SESSIONS:   int
    ATR_SAMPLE_SESSIONS:    int
    SMA200_SAMPLE_SESSIONS: int

    # --- Alarms / Telegram ---

    TELEGRAM_BOT_TOKEN: str | None = None
    TELEGRAM_CHAT_ID:   str | None = None

    class Config:
        ENV_REPO = Path("C:/codebase/env-repo")
        env_file = ENV_REPO / "32_smsystem.env"
        env_file_encoding = "utf-8"
        case_sensitive = True



settings = Settings()
