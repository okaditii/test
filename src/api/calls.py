"""
Call management API endpoints.

Provides CRUD-style access to calls, plus operational actions such as
originating outbound calls, hanging up, and controlling recordings.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, HTTPException, Query
from prisma import Json

from src.database import prisma_client
from src.schemas import (
    CallDirection,
    CallEventType,
    CallResponse,
    CallStatus,
    HangupResponse,
    OutboundCallRequest,
    RecordingControlResponse,
)
from src.services.asterisk_service import asterisk_service
from src.services.redis_service import redis_service

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/calls", tags=["Calls"])


# ── POST /calls/outbound ────────────────────────────────────────────────────


@router.post("/outbound", response_model=CallResponse, status_code=201)
async def create_outbound_call(body: OutboundCallRequest) -> CallResponse:
    """Initiate a new outbound call.

    1. Creates a ``Call`` record in the database.
    2. Originates the call via the Asterisk ARI.
    3. Publishes a ``CALL_CREATED`` event to Redis.
    """
    logger.info("Outbound call requested to %s", body.phone_number)

    # 1. Persist call record
    try:
        call = await prisma_client.call.create(
            data={
                "phone_number": body.phone_number,
                "direction": CallDirection.OUTBOUND.value,
                "status": CallStatus.INITIATED.value,
            }
        )
    except Exception:
        logger.exception("Failed to create call record.")
        raise HTTPException(status_code=500, detail="Could not create call record.")

    # 2. Originate via ARI
    try:
        channel = await asterisk_service.originate_call(body.phone_number, call.id)
        # Persist the SIP session (channel) ID
        call = await prisma_client.call.update(
            where={"id": call.id},
            data={"sip_session_id": channel.get("id", "")},
        )
    except Exception:
        logger.exception("ARI originate failed for call %s.", call.id)
        await prisma_client.call.update(
            where={"id": call.id},
            data={"status": CallStatus.FAILED.value},
        )
        raise HTTPException(
            status_code=502,
            detail="Failed to originate call via Asterisk.",
        )

    # 3. Create event + Redis broadcast
    try:
        await prisma_client.callevent.create(
            data={
                "call_id": call.id,
                "event_type": CallEventType.CALL_CREATED.value,
                "data": Json({"phone_number": body.phone_number}),
            }
        )
        await redis_service.publish_call_event(
            call.id,
            CallEventType.CALL_CREATED.value,
            {"phone_number": body.phone_number},
        )
    except Exception:
        logger.warning("Event publication failed for call %s – non-fatal.", call.id)

    return CallResponse.model_validate(call)


# ── GET /calls ───────────────────────────────────────────────────────────────


@router.get("/", response_model=list[CallResponse])
async def list_calls(
    status: Optional[CallStatus] = Query(None, description="Filter by call status"),
    limit: int = Query(50, ge=1, le=200, description="Page size"),
    offset: int = Query(0, ge=0, description="Number of records to skip"),
) -> list[CallResponse]:
    """Return a paginated list of calls, optionally filtered by status."""
    where = {}
    if status is not None:
        where["status"] = status.value

    try:
        calls = await prisma_client.call.find_many(
            where=where,
            order={"created_at": "desc"},
            take=limit,
            skip=offset,
        )
    except Exception:
        logger.exception("Failed to list calls.")
        raise HTTPException(status_code=500, detail="Could not retrieve calls.")

    return [CallResponse.model_validate(c) for c in calls]


# ── GET /calls/{call_id} ────────────────────────────────────────────────────


@router.get("/{call_id}", response_model=CallResponse)
async def get_call(call_id: str) -> CallResponse:
    """Retrieve a single call by its ID, including events and recordings."""
    try:
        call = await prisma_client.call.find_unique(
            where={"id": call_id},
            include={"events": True, "recordings": True},
        )
    except Exception:
        logger.exception("DB error fetching call %s.", call_id)
        raise HTTPException(status_code=500, detail="Database error.")

    if call is None:
        raise HTTPException(status_code=404, detail=f"Call {call_id} not found.")

    return CallResponse.model_validate(call)


# ── POST /calls/{call_id}/hangup ─────────────────────────────────────────────


@router.post("/{call_id}/hangup", response_model=HangupResponse)
async def hangup_call(call_id: str) -> HangupResponse:
    """Hang up an active call."""
    call = await prisma_client.call.find_unique(where={"id": call_id})
    if call is None:
        raise HTTPException(status_code=404, detail=f"Call {call_id} not found.")

    if call.status in (CallStatus.COMPLETED.value, CallStatus.FAILED.value):
        raise HTTPException(
            status_code=409,
            detail=f"Call {call_id} is already in terminal state '{call.status}'.",
        )

    if not call.sip_session_id:
        raise HTTPException(
            status_code=409,
            detail=f"Call {call_id} has no active SIP session.",
        )

    try:
        await asterisk_service.hangup_channel(call.sip_session_id)
    except Exception:
        logger.exception("ARI hangup failed for call %s.", call_id)
        raise HTTPException(status_code=502, detail="Failed to hang up via Asterisk.")

    now = datetime.now(timezone.utc)
    duration = None
    if call.start_time:
        duration = int((now - call.start_time).total_seconds())

    await prisma_client.call.update(
        where={"id": call_id},
        data={
            "status": CallStatus.COMPLETED.value,
            "end_time": now,
            "duration": duration,
        },
    )

    return HangupResponse(
        call_id=call_id,
        status=CallStatus.COMPLETED,
        message="Call hung up successfully.",
    )


# ── POST /calls/{call_id}/recording/start ───────────────────────────────────


@router.post("/{call_id}/recording/start", response_model=RecordingControlResponse)
async def start_recording(call_id: str) -> RecordingControlResponse:
    """Start recording an active call."""
    call = await prisma_client.call.find_unique(where={"id": call_id})
    if call is None:
        raise HTTPException(status_code=404, detail=f"Call {call_id} not found.")

    if not call.sip_session_id:
        raise HTTPException(
            status_code=409, detail="Call has no active SIP session."
        )

    if call.status != CallStatus.ANSWERED.value:
        raise HTTPException(
            status_code=409,
            detail=f"Call must be ANSWERED to start recording (current: {call.status}).",
        )

    try:
        ari_rec = await asterisk_service.start_recording(
            call.sip_session_id, call_id
        )
    except Exception:
        logger.exception("ARI start_recording failed for call %s.", call_id)
        raise HTTPException(
            status_code=502, detail="Failed to start recording via Asterisk."
        )

    # Persist recording metadata
    from src.config import settings
    try:
        recording = await prisma_client.recording.create(
            data={
                "call_id": call_id,
                "file_path": f"{settings.RECORDINGS_DIR}{call_id}.wav",
                "file_name": f"{call_id}.wav",
                "status": "RECORDING",
                "asterisk_recording_name": ari_rec.get("name", call_id),
            }
        )
    except Exception:
        logger.exception("Failed to create Recording record for call %s.", call_id)
        raise HTTPException(status_code=500, detail="Could not save recording metadata.")

    return RecordingControlResponse(
        call_id=call_id,
        recording_id=recording.id,
        action="start",
        message="Recording started.",
    )


# ── POST /calls/{call_id}/recording/stop ────────────────────────────────────


@router.post("/{call_id}/recording/stop", response_model=RecordingControlResponse)
async def stop_recording(call_id: str) -> RecordingControlResponse:
    """Stop recording an active call."""
    call = await prisma_client.call.find_unique(where={"id": call_id})
    if call is None:
        raise HTTPException(status_code=404, detail=f"Call {call_id} not found.")

    if not call.sip_session_id:
        raise HTTPException(
            status_code=409, detail="Call has no active SIP session."
        )

    # Find the most recent recording for this call
    recording = await prisma_client.recording.find_first(
        where={"call_id": call_id},
        order={"created_at": "desc"},
    )
    if recording is None:
        raise HTTPException(
            status_code=404, detail=f"No active recording found for call {call_id}."
        )

    recording_name = recording.file_path or call_id

    try:
        await asterisk_service.stop_recording(call.sip_session_id, recording_name)
    except Exception:
        logger.exception("ARI stop_recording failed for call %s.", call_id)
        raise HTTPException(
            status_code=502, detail="Failed to stop recording via Asterisk."
        )

    # Update recording with final file path and status
    from src.config import settings

    now = datetime.now(timezone.utc)
    duration = int((now - recording.started_at).total_seconds()) if recording.started_at else None
    final_path = f"{settings.RECORDINGS_DIR}{recording_name}.wav"
    await prisma_client.recording.update(
        where={"id": recording.id},
        data={
            "file_path": final_path,
            "status": "COMPLETED",
            "completed_at": now,
            "duration": duration,
        },
    )

    # Also update the call's recording_url for convenience
    await prisma_client.call.update(
        where={"id": call_id},
        data={"recording_url": final_path},
    )

    return RecordingControlResponse(
        call_id=call_id,
        recording_id=recording.id,
        action="stop",
        message="Recording stopped.",
    )
