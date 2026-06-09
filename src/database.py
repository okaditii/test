"""
Prisma client lifecycle management.

Provides a singleton ``prisma_client`` instance and helpers to connect /
disconnect during application startup and shutdown.
"""

import logging

from prisma import Prisma

logger = logging.getLogger(__name__)

prisma_client = Prisma()


async def connect_db() -> None:
    """Open the Prisma connection pool.

    Safe to call multiple times – subsequent calls are no-ops when the
    client is already connected.
    """
    if prisma_client.is_connected():
        logger.debug("Prisma client already connected – skipping.")
        return

    logger.info("Connecting Prisma client to the database …")
    try:
        await prisma_client.connect()
        logger.info("Prisma client connected successfully.")
    except Exception:
        logger.exception("Failed to connect Prisma client.")
        raise


async def disconnect_db() -> None:
    """Close the Prisma connection pool gracefully."""
    if not prisma_client.is_connected():
        logger.debug("Prisma client already disconnected – skipping.")
        return

    logger.info("Disconnecting Prisma client …")
    try:
        await prisma_client.disconnect()
        logger.info("Prisma client disconnected.")
    except Exception:
        logger.exception("Error while disconnecting Prisma client.")
        raise
