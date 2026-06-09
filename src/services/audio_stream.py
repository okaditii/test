"""
Audiosocket TCP server for bi-directional audio streaming.

Asterisk's ``AudioSocket`` application connects to this server and
exchanges audio frames using a simple TLV (Type-Length-Value) protocol:

* **Type 0x01** – UUID frame (36-byte channel UUID)
* **Type 0x10** – Audio frame (signed-linear 16-bit 8 kHz PCM)
* **Type 0x00** – Hangup notification

Each frame on the wire is structured as::

    [1 byte type] [2 bytes big-endian length] [payload …]

The server maintains an :class:`AudioSession` per connected channel so
that higher layers (e.g. the AI engine) can read incoming audio and
enqueue outgoing audio for playback.
"""

from __future__ import annotations

import asyncio
import logging
import struct
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from src.config import settings

logger = logging.getLogger(__name__)

# ── Audiosocket frame types ─────────────────────────────────────────────────

FRAME_TYPE_HANGUP: int = 0x00
FRAME_TYPE_UUID: int = 0x01
FRAME_TYPE_AUDIO: int = 0x10

# Header size: 1 byte type + 2 bytes length
HEADER_SIZE: int = 3


# ── AudioSession ─────────────────────────────────────────────────────────────


@dataclass
class AudioSession:
    """Holds bi-directional audio queues for a single Audiosocket connection.

    Attributes:
        channel_id: The Asterisk channel UUID associated with this session.
        incoming_audio: Queue of raw PCM chunks received *from* the caller.
        outgoing_audio: Queue of raw PCM chunks to send *to* the caller.
    """

    channel_id: str
    incoming_audio: asyncio.Queue[bytes] = field(default_factory=asyncio.Queue)
    outgoing_audio: asyncio.Queue[bytes] = field(default_factory=asyncio.Queue)


# Type alias for the stream handler callback
AudioStreamCallback = Callable[[AudioSession], Awaitable[None]]


# ── AudioStreamServer ───────────────────────────────────────────────────────


class AudioStreamServer:
    """Asyncio TCP server implementing the Audiosocket protocol.

    Usage::

        server = AudioStreamServer()
        await server.start()
        # … later …
        await server.stop()
    """

    def __init__(self) -> None:
        self._server: asyncio.Server | None = None
        self._sessions: dict[str, AudioSession] = {}
        self._stream_handler: AudioStreamCallback | None = None

    # ── public API ───────────────────────────────────────────────────────

    def register_stream_handler(self, callback: AudioStreamCallback) -> None:
        """Register a coroutine that will be launched for each new session.

        The callback receives an :class:`AudioSession` and is expected to
        consume ``incoming_audio`` and optionally produce ``outgoing_audio``.
        """
        self._stream_handler = callback
        logger.info("Audio stream handler registered: %s", callback.__qualname__)

    def get_session(self, channel_id: str) -> AudioSession | None:
        """Return the :class:`AudioSession` for *channel_id*, or ``None``."""
        return self._sessions.get(channel_id)

    # ── lifecycle ────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Bind and start the TCP server."""
        self._server = await asyncio.start_server(
            self._handle_connection,
            host=settings.AUDIOSOCKET_HOST,
            port=settings.AUDIOSOCKET_PORT,
        )
        addrs = [str(s.getsockname()) for s in self._server.sockets]
        logger.info("Audiosocket TCP server listening on %s", addrs)

    async def stop(self) -> None:
        """Shut down the TCP server and clear all sessions."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            logger.info("Audiosocket TCP server stopped.")
        self._sessions.clear()

    # ── connection handler ───────────────────────────────────────────────

    async def _handle_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Handle a single Audiosocket TCP connection.

        1. Read the UUID frame to identify the channel.
        2. Spawn a writer task that drains the outgoing queue.
        3. Read incoming audio/hangup frames in a loop.
        """
        peer = writer.get_extra_info("peername")
        logger.info("Audiosocket connection from %s", peer)

        session: AudioSession | None = None
        writer_task: asyncio.Task[None] | None = None

        try:
            # ── Step 1: Read the UUID frame ──────────────────────────────
            channel_id = await self._read_uuid_frame(reader)
            if channel_id is None:
                logger.warning("No UUID frame received from %s – closing.", peer)
                return

            logger.info("Audiosocket session started for channel %s", channel_id)
            session = AudioSession(channel_id=channel_id)
            self._sessions[channel_id] = session

            # Launch the handler callback if registered
            handler_task: asyncio.Task[None] | None = None
            if self._stream_handler is not None:
                handler_task = asyncio.create_task(
                    self._stream_handler(session),
                    name=f"audio-handler-{channel_id}",
                )

            # ── Step 2: Writer task ──────────────────────────────────────
            writer_task = asyncio.create_task(
                self._write_loop(writer, session),
                name=f"audio-writer-{channel_id}",
            )

            # ── Step 3: Read loop ────────────────────────────────────────
            await self._read_loop(reader, session)

        except asyncio.CancelledError:
            logger.debug("Audiosocket connection cancelled for %s", peer)
        except ConnectionResetError:
            logger.info("Audiosocket peer %s reset the connection.", peer)
        except Exception:
            logger.exception("Unhandled error in Audiosocket handler (%s).", peer)
        finally:
            # Clean up
            if writer_task is not None and not writer_task.done():
                writer_task.cancel()
                try:
                    await writer_task
                except asyncio.CancelledError:
                    pass

            if session is not None:
                self._sessions.pop(session.channel_id, None)
                logger.info(
                    "Audiosocket session ended for channel %s", session.channel_id
                )

            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    # ── frame I/O helpers ────────────────────────────────────────────────

    async def _read_exact(self, reader: asyncio.StreamReader, n: int) -> bytes:
        """Read exactly *n* bytes or raise ``ConnectionError``."""
        data = await reader.readexactly(n)
        return data

    async def _read_uuid_frame(self, reader: asyncio.StreamReader) -> str | None:
        """Read the first frame and expect it to be a UUID (type 0x01)."""
        try:
            header = await self._read_exact(reader, HEADER_SIZE)
        except (asyncio.IncompleteReadError, ConnectionError):
            return None

        frame_type = header[0]
        payload_len = struct.unpack("!H", header[1:3])[0]

        if frame_type != FRAME_TYPE_UUID:
            logger.warning(
                "Expected UUID frame (0x01), got 0x%02x – discarding.", frame_type
            )
            if payload_len:
                await reader.readexactly(payload_len)
            return None

        try:
            payload = await self._read_exact(reader, payload_len)
        except (asyncio.IncompleteReadError, ConnectionError):
            return None

        channel_id = payload.decode("utf-8").strip()
        return channel_id

    async def _read_loop(
        self, reader: asyncio.StreamReader, session: AudioSession
    ) -> None:
        """Continuously read frames until hangup or EOF."""
        while True:
            try:
                header = await self._read_exact(reader, HEADER_SIZE)
            except (asyncio.IncompleteReadError, ConnectionError):
                logger.info(
                    "Audiosocket read stream ended for channel %s.",
                    session.channel_id,
                )
                break

            frame_type = header[0]
            payload_len = struct.unpack("!H", header[1:3])[0]

            if frame_type == FRAME_TYPE_HANGUP:
                logger.info(
                    "Hangup frame received for channel %s.", session.channel_id
                )
                break

            if frame_type == FRAME_TYPE_AUDIO:
                if payload_len > 0:
                    try:
                        audio_data = await self._read_exact(reader, payload_len)
                        await session.incoming_audio.put(audio_data)
                    except (asyncio.IncompleteReadError, ConnectionError):
                        break
            else:
                # Unknown frame type – skip payload
                logger.debug(
                    "Unknown Audiosocket frame type 0x%02x (len=%d) – skipping.",
                    frame_type,
                    payload_len,
                )
                if payload_len > 0:
                    try:
                        await reader.readexactly(payload_len)
                    except (asyncio.IncompleteReadError, ConnectionError):
                        break

    async def _write_loop(
        self, writer: asyncio.StreamWriter, session: AudioSession
    ) -> None:
        """Drain the outgoing queue and write audio frames back to Asterisk."""
        try:
            while True:
                audio_data: bytes = await session.outgoing_audio.get()

                # Build a type-0x10 audio frame
                header = struct.pack("!BH", FRAME_TYPE_AUDIO, len(audio_data))
                writer.write(header + audio_data)
                await writer.drain()
        except asyncio.CancelledError:
            return
        except ConnectionError:
            logger.info(
                "Audiosocket write stream lost for channel %s.",
                session.channel_id,
            )
        except Exception:
            logger.exception(
                "Error in Audiosocket write loop for channel %s.",
                session.channel_id,
            )


# Module-level singleton
audio_stream_server = AudioStreamServer()
