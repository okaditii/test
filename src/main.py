"""
FastAPI application entry-point for the AI Calling Platform backend.

Wires together:

* API routers (``/calls``, ``/webhooks``)
* Prisma database client
* Redis Pub/Sub service
* Asterisk ARI HTTP + WebSocket event loop
* Audiosocket TCP server for bi-directional audio

Run with::

    uvicorn src.main:app --host 0.0.0.0 --port 8000 --reload
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncGenerator

from fastapi import FastAPI

from src.api.calls import router as calls_router
from src.api.webhooks import router as webhooks_router
from src.config import settings
from src.database import connect_db, disconnect_db
from src.services.asterisk_service import asterisk_service
from src.services.audio_stream import audio_stream_server
from src.services.redis_service import redis_service

# ── Logging ──────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)
logger = logging.getLogger(__name__)


# ── Lifespan ─────────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Manage the startup / shutdown lifecycle of all subsystems."""
    logger.info("Starting AI Calling Platform backend …")

    # ── Startup ──────────────────────────────────────────────────────────
    # 1. Database
    await connect_db()

    # 2. Redis
    await redis_service.connect()

    # 3. Asterisk ARI HTTP client
    await asterisk_service.connect()

    # 4. Audiosocket TCP server (background)
    await audio_stream_server.start()
    logger.info("Audiosocket server started on port %d.", settings.AUDIOSOCKET_PORT)

    # 5. ARI WebSocket event loop (background task)
    ari_task = asyncio.create_task(
        asterisk_service.start_ari_event_loop(),
        name="ari-event-loop",
    )
    logger.info("ARI event loop task launched.")

    yield  # ← application is now serving requests

    # ── Shutdown ─────────────────────────────────────────────────────────
    logger.info("Shutting down AI Calling Platform backend …")

    # Cancel the ARI event loop
    ari_task.cancel()
    try:
        await ari_task
    except asyncio.CancelledError:
        pass

    await audio_stream_server.stop()
    await asterisk_service.disconnect()
    await redis_service.disconnect()
    await disconnect_db()

    logger.info("All subsystems shut down cleanly.")


# ── Application ──────────────────────────────────────────────────────────────

app = FastAPI(
    title="AI Calling Platform",
    description=(
        "Backend API for the AI Calling Platform MVP – manages outbound calls, "
        "recordings, and real-time audio streaming via Asterisk ARI."
    ),
    version="0.1.0",
    lifespan=lifespan,
)

# Register routers
app.include_router(calls_router)
app.include_router(webhooks_router)


# ── Root & health endpoints ─────────────────────────────────────────────────


@app.get("/", tags=["Meta"])
async def root() -> dict[str, str]:
    """Return basic API information."""
    return {
        "service": "AI Calling Platform",
        "version": "0.1.0",
        "docs": "/docs",
    }


@app.get("/health", tags=["Meta"])
async def health_check() -> dict[str, str]:
    """Liveness / readiness probe."""
    return {
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
