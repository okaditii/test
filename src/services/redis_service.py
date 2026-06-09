"""
Redis service for Pub/Sub call-event broadcasting.

Wraps ``redis.asyncio`` to provide a clean API for publishing call lifecycle
events and subscribing to the ``call_events`` channel.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, AsyncGenerator

import redis.asyncio as aioredis

from src.config import settings

logger = logging.getLogger(__name__)

CALL_EVENTS_CHANNEL = "call_events"


class RedisService:
    """Thin async wrapper around Redis for call-event Pub/Sub."""

    def __init__(self) -> None:
        self._client: aioredis.Redis | None = None

    # ── lifecycle ────────────────────────────────────────────────────────

    async def connect(self) -> None:
        """Initialise the Redis connection pool."""
        if self._client is not None:
            logger.debug("Redis client already connected – skipping.")
            return

        logger.info("Connecting to Redis at %s …", settings.REDIS_URL)
        try:
            self._client = aioredis.from_url(
                settings.REDIS_URL,
                decode_responses=True,
            )
            # Verify connectivity with a PING
            await self._client.ping()
            logger.info("Redis connection established.")
        except Exception:
            logger.exception("Failed to connect to Redis.")
            self._client = None
            raise

    async def disconnect(self) -> None:
        """Close the Redis connection pool gracefully."""
        if self._client is None:
            return
        logger.info("Closing Redis connection …")
        try:
            await self._client.aclose()
            logger.info("Redis connection closed.")
        except Exception:
            logger.exception("Error while closing Redis connection.")
        finally:
            self._client = None

    # ── helpers ──────────────────────────────────────────────────────────

    def _ensure_connected(self) -> aioredis.Redis:
        if self._client is None:
            raise RuntimeError("RedisService is not connected. Call connect() first.")
        return self._client

    # ── pub/sub API ─────────────────────────────────────────────────────

    async def publish_call_event(
        self,
        call_id: str,
        event_type: str,
        data: dict[str, Any] | None = None,
    ) -> None:
        """Publish a call lifecycle event to the ``call_events`` channel.

        Args:
            call_id: Unique identifier of the call.
            event_type: One of :class:`~src.schemas.CallEventType` values.
            data: Optional extra payload attached to the event.
        """
        client = self._ensure_connected()

        payload = {
            "call_id": call_id,
            "event_type": event_type,
            "data": data or {},
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

        message = json.dumps(payload)
        try:
            receivers = await client.publish(CALL_EVENTS_CHANNEL, message)
            logger.debug(
                "Published %s for call %s to %d subscriber(s).",
                event_type,
                call_id,
                receivers,
            )
        except Exception:
            logger.exception(
                "Failed to publish event %s for call %s.", event_type, call_id
            )
            raise

    async def subscribe_call_events(self) -> AsyncGenerator[dict[str, Any], None]:
        """Yield parsed call-event dicts as they arrive on the channel.

        Usage::

            async for event in redis_service.subscribe_call_events():
                print(event)

        The generator runs indefinitely until the caller breaks out or
        the Redis connection is lost.
        """
        client = self._ensure_connected()
        pubsub = client.pubsub()

        try:
            await pubsub.subscribe(CALL_EVENTS_CHANNEL)
            logger.info("Subscribed to Redis channel '%s'.", CALL_EVENTS_CHANNEL)

            async for raw_message in pubsub.listen():
                if raw_message["type"] != "message":
                    continue
                try:
                    event: dict[str, Any] = json.loads(raw_message["data"])
                    yield event
                except json.JSONDecodeError:
                    logger.warning(
                        "Ignoring non-JSON message on %s: %s",
                        CALL_EVENTS_CHANNEL,
                        raw_message["data"],
                    )
        except Exception:
            logger.exception("Error in call-events subscription loop.")
            raise
        finally:
            await pubsub.unsubscribe(CALL_EVENTS_CHANNEL)
            await pubsub.aclose()
            logger.info("Unsubscribed from Redis channel '%s'.", CALL_EVENTS_CHANNEL)


# Module-level singleton used throughout the application.
redis_service = RedisService()
