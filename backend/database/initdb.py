from __future__ import annotations
from .schema import TABLES, INDEXES
from datetime import timedelta
from psycopg2 import sql


def create_schema(conn) -> dict[str, bool]:
    """Create monitoring tables and indexes; caller commits."""
    result: dict[str, bool] = {}
    with conn.cursor() as cur:
        for name, ddl in TABLES.items():
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (name,))
            existed = cur.fetchone()[0]
            cur.execute(ddl)
            result[name] = not existed
        for ddl in INDEXES.values():
            cur.execute(ddl)
    return result


def create_day_partitions(conn, day) -> None:
    """Create partitions for a date (datetime.date); caller commits.

    Call for each day needed by backfills and future writes. TIMESTAMPTZ
    partition bounds are midnight UTC, not the exchange-local session day.
    """

    next_day = day + timedelta(days=1)
    with conn.cursor() as cur:
        for parent in ("intraday_bars", "daily", "daily_indicators"):
            name = f"{parent}_{day:%Y%m%d}"
            cur.execute(
                sql.SQL(
                    "CREATE TABLE IF NOT EXISTS {} PARTITION OF {} "
                    "FOR VALUES FROM (%s) TO (%s)"
                ).format(sql.Identifier(name), sql.Identifier(parent)),
                (day.isoformat(), next_day.isoformat()),
            )
