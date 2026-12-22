from __future__ import annotations

from datetime import date
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from starlette.responses import Response
import uvicorn

# Database init
from backend.database.connection import connect
from backend.database.initdb import create_schema, create_day_partitions

from backend.alarms.dispatcher import build_alarm_sink
from backend.common.logging_config import setup_app_logging
from backend.datapipe import pipeline
from backend.dependencies import close_polygon, create_db_pool, create_polygon
from backend.alarms.alarm_generator import drain_pending as drain_alarms
from backend.routers import alarms as alarms_routes
from backend.routers import livestream as livestream_routes
from backend.routers import pages as pages_routes

setup_app_logging()
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Frontend directory -- resolved from this file's location so it works no
FRONTEND_DIR = Path(__file__).resolve().parent.parent / "frontend"


HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8001"))


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("=" * 72)
    logger.info("32_smsystem starting up")
    logger.info("=" * 72)

    # Initialize database schema
    with connect() as conn:
        result = create_schema(conn)
        create_day_partitions(conn, date.today())
        conn.commit()

    for name, created in result.items():
        logger.info(
            "Table %-20s %s",
            name,
            "CREATED" if created else "already exists"
        )

    pool = await create_db_pool()
    polygon = await create_polygon()
    app.state.pool = pool
    app.state.polygon = polygon


    alarm_sink = build_alarm_sink(pool)

    try:
        await pipeline.startup(app, pool, polygon, sink=alarm_sink)
        logger.info("UI ready: http://%s:%s/ui/relatr.html", HOST, PORT)
        yield
    finally:
        logger.info("32_smsystem shutting down")
        await pipeline.shutdown(app)   # cancels the background task only
        await drain_alarms(timeout=15)  # let in-flight Telegram sends finish
        await close_polygon(polygon)
        await pool.close()
        logger.info("32_smsystem shutdown complete")


app = FastAPI(title="32_smsystem", lifespan=lifespan)


class NoCacheStaticFiles(StaticFiles):
    """
    StaticFiles that sends ``Cache-Control: no-store`` on every response.

    We iterate on the UI files (relatr.html, chart.js) constantly; without
    this the browser silently serves the cached copy on reload, which
    makes CSS/JS tweaks look like they "didn't apply". Cost is negligible
    -- the files are small and only fetched by the dashboard tab.
    """

    async def get_response(self, path, scope):
        resp: Response = await super().get_response(path, scope)
        resp.headers["Cache-Control"] = "no-store"
        return resp


# Serve everything under frontend/ at /ui/ so relatr.html can reference
# sibling modules with an absolute path (e.g. /ui/chart.js) that survives
# whatever URL the page itself is served from.
app.mount("/ui", NoCacheStaticFiles(directory=FRONTEND_DIR), name="frontend")


# ---------------------------------------------------------------------------
# Route composition -- all endpoints live under backend/routers/.
# ---------------------------------------------------------------------------
app.include_router(livestream_routes.router)
app.include_router(alarms_routes.router)
app.include_router(pages_routes.router)


if __name__ == "__main__":
    # log_config=None: keep the logging that setup_app_logging() installed.
    uvicorn.run(app, host=HOST, port=PORT, log_config=None)