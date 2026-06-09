"""
Asterisk ARI service – REST + WebSocket integration.

Provides high-level helpers that map onto ARI REST endpoints (originate,
answer, hangup, record) and a long-running WebSocket event loop that
translates Stasis events into database updates and Redis broadcasts.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any

import httpx
import websockets
import websockets.asyncio.client

from src.config import settings
from src.database import prisma_client
from src.schemas import CallEventType, CallStatus, CallDirection
from src.services.redis_service import redis_service

logger = logging.getLogger(__name__)

# Mapping from ARI channel states to internal call statuses.
_ARI_STATE_MAP: dict[str, CallStatus] = {
    "Ring": CallStatus.RINGING,
    "Ringing": CallStatus.RINGING,
    "Up": CallStatus.ANSWERED,
    "Busy": CallStatus.BUSY,
}


class AsteriskService:
    """Async wrapper around the Asterisk ARI REST API and WebSocket events."""

    def __init__(self) -> None:
        self._http: httpx.AsyncClient | None = None
        self._ws_task: asyncio.Task[None] | None = None

    # ── lifecycle ────────────────────────────────────────────────────────

    async def connect(self) -> None:
        """Create the reusable ``httpx.AsyncClient`` for ARI calls."""
        if self._http is not None:
            return
        self._http = httpx.AsyncClient(
            base_url=settings.ARI_BASE_URL,
            auth=(settings.ARI_USERNAME, settings.ARI_PASSWORD),
            timeout=httpx.Timeout(30.0),
        )
        logger.info("ARI HTTP client initialised (base=%s).", settings.ARI_BASE_URL)

    async def disconnect(self) -> None:
        """Tear down the HTTP client and cancel the WS event loop."""
        if self._ws_task is not None and not self._ws_task.done():
            self._ws_task.cancel()
            try:
                await self._ws_task
            except asyncio.CancelledError:
                pass
            self._ws_task = None
            logger.info("ARI WebSocket task cancelled.")

        if self._http is not None:
            await self._http.aclose()
            self._http = None
            logger.info("ARI HTTP client closed.")

    def _ensure_http(self) -> httpx.AsyncClient:
        if self._http is None:
            raise RuntimeError("AsteriskService.connect() has not been called.")
        return self._http

    # ── REST helpers ─────────────────────────────────────────────────────

    async def originate_call(self, phone_number: str, call_id: str) -> dict[str, Any]:
        """Create an outbound channel via ``POST /channels``.

        The channel is placed directly into the Stasis application
        ``ai-calls`` so all subsequent events appear on the WebSocket.

        Args:
            phone_number: Destination in E.164 format.
            call_id: Internal call identifier stored as a channel variable.

        Returns:
            The ARI channel resource dict.
        """
        http = self._ensure_http()

        payload: dict[str, Any] = {
            "endpoint": f"PJSIP/{phone_number}",
            "app": settings.APP_NAME,
            "appArgs": call_id,
            "callerId": phone_number,
            "variables": {
                "CALL_ID": call_id,
            },
        }

        logger.info("Originating call %s to %s …", call_id, phone_number)
        response = await http.post("/channels", json=payload)
        response.raise_for_status()
        channel: dict[str, Any] = response.json()
        logger.info(
            "Channel %s created for call %s.", channel.get("id"), call_id
        )
        return channel

    async def answer_channel(self, channel_id: str) -> None:
        """Answer an active channel.

        Args:
            channel_id: ARI channel identifier.
        """
        http = self._ensure_http()
        logger.info("Answering channel %s …", channel_id)
        response = await http.post(f"/channels/{channel_id}/answer")
        response.raise_for_status()
        logger.info("Channel %s answered.", channel_id)

    async def hangup_channel(self, channel_id: str) -> None:
        """Hang up (delete) a channel.

        Args:
            channel_id: ARI channel identifier.
        """
        http = self._ensure_http()
        logger.info("Hanging up channel %s …", channel_id)
        response = await http.delete(f"/channels/{channel_id}")
        response.raise_for_status()
        logger.info("Channel %s hung up.", channel_id)

    async def start_recording(
        self, channel_id: str, call_id: str
    ) -> dict[str, Any]:
        """Begin recording a channel to a file named after *call_id*.

        Args:
            channel_id: ARI channel identifier.
            call_id: Used as the recording file name.

        Returns:
            The ARI LiveRecording resource dict.
        """
        http = self._ensure_http()
        params: dict[str, str] = {
            "name": call_id,
            "format": "wav",
            "ifExists": "overwrite",
        }

        logger.info(
            "Starting recording for channel %s (name=%s) …", channel_id, call_id
        )
        response = await http.post(
            f"/channels/{channel_id}/record", params=params
        )
        response.raise_for_status()
        recording: dict[str, Any] = response.json()
        logger.info("Recording started: %s", recording.get("name"))
        return recording

    async def stop_recording(
        self, channel_id: str, recording_name: str
    ) -> None:
        """Stop a live recording.

        Args:
            channel_id: ARI channel identifier (for logging context).
            recording_name: Name of the live recording to stop.
        """
        http = self._ensure_http()
        logger.info(
            "Stopping recording '%s' on channel %s …", recording_name, channel_id
        )
        response = await http.post(
            f"/recordings/live/{recording_name}/stop"
        )
        response.raise_for_status()
        logger.info("Recording '%s' stopped.", recording_name)

    async def connect_to_audiosocket(self, channel_id: str) -> None:
        """Bridge channel audio to the Audiosocket TCP server.

        Instructs Asterisk to continue the channel in the dialplan, which
        executes the AudioSocket application.

        Args:
            channel_id: ARI channel identifier.
        """
        http = self._ensure_http()
        import os
        backend_host = os.environ.get("AUDIOSOCKET_CONNECT_HOST", "backend")
        audiosocket_uri = f"{backend_host}:{settings.AUDIOSOCKET_PORT}"

        logger.info(
            "Connecting channel %s to Audiosocket at %s …",
            channel_id,
            audiosocket_uri,
        )

        try:
            # 1. Set channel variables for the AudioSocket application
            await http.post(
                f"/channels/{channel_id}/variable",
                params={"variable": "AUDIOSOCKET_ID", "value": channel_id},
            )
            await http.post(
                f"/channels/{channel_id}/variable",
                params={"variable": "AUDIOSOCKET_URI", "value": audiosocket_uri},
            )

            # 2. Redirect the channel to continue in the audiosocket-connect dialplan context
            await http.post(
                f"/channels/{channel_id}/continue",
                json={
                    "context": "audiosocket-connect",
                    "extension": "s",
                    "priority": 1,
                },
            )
            logger.info("Channel %s redirected to audiosocket-connect context.", channel_id)
        except Exception:
            logger.exception("Failed to connect channel %s to Audiosocket.", channel_id)
            raise

    # ── ARI WebSocket event loop ─────────────────────────────────────────

    async def start_ari_event_loop(self) -> None:
        """Launch the ARI WebSocket listener as a background coroutine.

        Automatically reconnects on connection loss using exponential
        back-off (capped at 30 s).
        """
        self._ws_task = asyncio.current_task()
        backoff = 1.0

        while True:
            try:
                logger.info(
                    "Connecting to ARI WebSocket at %s …", settings.ARI_WS_URL
                )
                async with websockets.asyncio.client.connect(
                    settings.ARI_WS_URL,
                    additional_headers={},
                    # ARI expects basic auth in the URI query-string or header.
                    # We inject credentials via the URI to keep it simple.
                    open_timeout=15,
                    close_timeout=10,
                ) as ws:
                    logger.info("ARI WebSocket connected.")
                    backoff = 1.0  # reset on success

                    async for raw in ws:
                        try:
                            event: dict[str, Any] = json.loads(raw)
                            await self._handle_ari_event(event)
                        except json.JSONDecodeError:
                            logger.warning("Non-JSON ARI message: %s", raw[:200])
                        except Exception:
                            logger.exception("Error handling ARI event.")

            except asyncio.CancelledError:
                logger.info("ARI event loop cancelled.")
                return
            except Exception:
                logger.exception(
                    "ARI WebSocket disconnected – retrying in %.0fs …", backoff
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    # ── internal event dispatcher ────────────────────────────────────────

    async def _handle_ari_event(self, event: dict[str, Any]) -> None:
        """Route an ARI event to the appropriate handler."""
        event_type = event.get("type", "")

        if event_type == "StasisStart":
            await self._on_stasis_start(event)
        elif event_type == "StasisEnd":
            await self._on_stasis_end(event)
        elif event_type == "ChannelStateChange":
            await self._on_channel_state_change(event)
        elif event_type == "ChannelDestroyed":
            await self._on_channel_destroyed(event)
        else:
            logger.debug("Unhandled ARI event type: %s", event_type)

    # ── per-event handlers ───────────────────────────────────────────────

    async def _resolve_call_id(self, channel: dict[str, Any]) -> str | None:
        """Extract the internal call ID from channel variables or app args."""
        chan_vars = channel.get("channelvars", {}) or {}
        call_id = chan_vars.get("CALL_ID")
        if call_id:
            return call_id

        # Fall back to Stasis app args stored at event level
        dialplan = channel.get("dialplan", {})
        app_data = dialplan.get("app_data", "")
        if app_data:
            return app_data

        return None

    async def _on_stasis_start(self, event: dict[str, Any]) -> None:
        channel = event.get("channel", {})
        channel_id = channel.get("id", "")
        call_id = await self._resolve_call_id(channel)
        args = event.get("args", [])
        
        # Check if args[0] is actually a call_id in our DB (for outbound calls)
        if not call_id and args:
            potential_id = args[0]
            try:
                call = await prisma_client.call.find_unique(where={"id": potential_id})
                if call:
                    call_id = potential_id
            except Exception:
                pass

        logger.info(
            "StasisStart: channel=%s  call_id=%s", channel_id, call_id
        )

        if call_id:
            # Outbound call flow: update status to RINGING
            try:
                await prisma_client.call.update(
                    where={"id": call_id},
                    data={
                        "sip_session_id": channel_id,
                        "status": CallStatus.RINGING.value,
                    },
                )
                await prisma_client.callevent.create(
                    data={
                        "call_id": call_id,
                        "event_type": CallEventType.CALL_RINGING.value,
                        "data": json.dumps({"channel_id": channel_id}),
                    }
                )
                await redis_service.publish_call_event(
                    call_id,
                    CallEventType.CALL_RINGING.value,
                    {"channel_id": channel_id},
                )
            except Exception:
                logger.exception(
                    "Failed to update DB/Redis for StasisStart outbound (call=%s).", call_id
                )
        else:
            # Inbound call flow: create call record, answer it
            caller_info = channel.get("caller", {})
            phone_number = caller_info.get("number", "unknown")
            try:
                call = await prisma_client.call.create(
                    data={
                        "phone_number": phone_number,
                        "direction": CallDirection.INBOUND.value,
                        "status": CallStatus.RINGING.value,
                        "sip_session_id": channel_id,
                        "asterisk_channel_id": channel.get("name"),
                    }
                )
                call_id = call.id
                
                await prisma_client.callevent.create(
                    data={
                        "call_id": call_id,
                        "event_type": CallEventType.CALL_CREATED.value,
                        "data": json.dumps({"channel_id": channel_id, "direction": "INBOUND"}),
                    }
                )
                await redis_service.publish_call_event(
                    call_id,
                    CallEventType.CALL_CREATED.value,
                    {"channel_id": channel_id, "direction": "INBOUND"},
                )
                
                # Answer the inbound call
                await self.answer_channel(channel_id)
            except Exception:
                logger.exception("Failed to handle inbound call StasisStart.")

    async def _on_stasis_end(self, event: dict[str, Any]) -> None:
        channel = event.get("channel", {})
        channel_id = channel.get("id", "")
        call_id = await self._resolve_call_id(channel)
        
        logger.info("StasisEnd: channel=%s  call_id=%s (leaving Stasis)", channel_id, call_id)

    async def _on_channel_state_change(self, event: dict[str, Any]) -> None:
        channel = event.get("channel", {})
        channel_id = channel.get("id", "")
        state = channel.get("state", "")
        call_id = await self._resolve_call_id(channel)

        if not call_id:
            try:
                call = await prisma_client.call.find_first(
                    where={"sip_session_id": channel_id}
                )
                if call:
                    call_id = call.id
            except Exception:
                pass

        new_status = _ARI_STATE_MAP.get(state)
        if not new_status or not call_id:
            return

        logger.info(
            "ChannelStateChange: channel=%s  state=%s  call_id=%s",
            channel_id,
            state,
            call_id,
        )

        try:
            update_data: dict[str, Any] = {"status": new_status.value}
            if new_status == CallStatus.ANSWERED:
                update_data["start_time"] = datetime.now(timezone.utc)

            await prisma_client.call.update(
                where={"id": call_id}, data=update_data
            )

            event_type = (
                CallEventType.CALL_ANSWERED
                if new_status == CallStatus.ANSWERED
                else CallEventType.CALL_RINGING
            )
            await prisma_client.callevent.create(
                data={
                    "call_id": call_id,
                    "event_type": event_type.value,
                    "data": json.dumps(
                        {"channel_id": channel_id, "state": state}
                    ),
                }
            )
            await redis_service.publish_call_event(
                call_id,
                event_type.value,
                {"channel_id": channel_id, "state": state},
            )

            # Auto-connect to Audiosocket when answered
            if new_status == CallStatus.ANSWERED:
                await self.connect_to_audiosocket(channel_id)

        except Exception:
            logger.exception(
                "Failed to handle ChannelStateChange for call=%s.", call_id
            )

    async def _on_channel_destroyed(self, event: dict[str, Any]) -> None:
        """Handle final channel destruction. This is the definitive end of the call."""
        channel = event.get("channel", {})
        channel_id = channel.get("id", "")
        cause = event.get("cause", 0)
        cause_txt = event.get("cause_txt", "Unknown")
        call_id = await self._resolve_call_id(channel)

        if not call_id:
            try:
                call = await prisma_client.call.find_first(
                    where={"sip_session_id": channel_id}
                )
                if call:
                    call_id = call.id
            except Exception:
                pass

        if not call_id:
            return

        logger.info(
            "ChannelDestroyed: channel=%s  cause=%s (%s)  call_id=%s",
            channel_id,
            cause,
            cause_txt,
            call_id,
        )

        try:
            call = await prisma_client.call.find_unique(where={"id": call_id})
            if not call:
                return

            if call.status in (
                CallStatus.COMPLETED.value,
                CallStatus.FAILED.value,
                CallStatus.BUSY.value,
                CallStatus.NO_ANSWER.value,
            ):
                return

            now = datetime.now(timezone.utc)
            duration = None

            # Determine final status from current state and hangup cause
            if call.status == CallStatus.ANSWERED.value:
                final_status = CallStatus.COMPLETED
                if call.start_time:
                    duration = int((now - call.start_time).total_seconds())
            else:
                if cause in (17, 21):
                    final_status = CallStatus.BUSY
                elif cause in (18, 19):
                    final_status = CallStatus.NO_ANSWER
                else:
                    final_status = CallStatus.FAILED

            await prisma_client.call.update(
                where={"id": call_id},
                data={
                    "status": final_status.value,
                    "end_time": now,
                    "duration": duration,
                },
            )

            event_type = (
                CallEventType.CALL_COMPLETED
                if final_status == CallStatus.COMPLETED
                else CallEventType.CALL_FAILED
            )

            await prisma_client.callevent.create(
                data={
                    "call_id": call_id,
                    "event_type": event_type.value,
                    "data": json.dumps(
                        {
                            "channel_id": channel_id,
                            "cause_code": cause,
                            "cause_txt": cause_txt,
                            "duration": duration,
                        }
                    ),
                }
            )
            await redis_service.publish_call_event(
                call_id,
                event_type.value,
                {
                    "channel_id": channel_id,
                    "cause_code": cause,
                    "cause_txt": cause_txt,
                    "duration": duration,
                },
            )
        except Exception:
            logger.exception(
                "Failed to handle ChannelDestroyed for call=%s.", call_id
            )


# Module-level singleton
asterisk_service = AsteriskService()
