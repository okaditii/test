"""
Webhook endpoints for external integrations.

* ``/webhooks/call/status`` – Twilio-compatible status callback.
* ``/webhooks/call/events`` – Generic JSON event receiver.

Both endpoints translate incoming payloads into internal call updates,
persist them in the database, and broadcast via Redis.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Form, HTTPException, Request

from src.database import prisma_client
from src.schemas import CallEventType, CallStatus
from src.services.redis_service import redis_service

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/webhooks", tags=["Webhooks"])

# ── Twilio CallStatus → internal CallStatus mapping ─────────────────────────

_TWILIO_STATUS_MAP: dict[str, CallStatus] = {
    "queued": CallStatus.INITIATED,
    "ringing": CallStatus.RINGING,
    "in-progress": CallStatus.ANSWERED,
    "completed": CallStatus.COMPLETED,
    "busy": CallStatus.BUSY,
    "no-answer": CallStatus.NO_ANSWER,
    "failed": CallStatus.FAILED,
    "canceled": CallStatus.FAILED,
}

_TWILIO_EVENT_MAP: dict[CallStatus, CallEventType] = {
    CallStatus.INITIATED: CallEventType.CALL_CREATED,
    CallStatus.RINGING: CallEventType.CALL_RINGING,
    CallStatus.ANSWERED: CallEventType.CALL_ANSWERED,
    CallStatus.COMPLETED: CallEventType.CALL_COMPLETED,
    CallStatus.FAILED: CallEventType.CALL_FAILED,
    CallStatus.BUSY: CallEventType.CALL_FAILED,
    CallStatus.NO_ANSWER: CallEventType.CALL_FAILED,
}


# ── POST /webhooks/call/status ──────────────────────────────────────────────


@router.post("/call/status")
async def twilio_call_status(
    CallSid: str = Form(...),
    CallStatus_: str = Form(..., alias="CallStatus"),
    CallDuration: str | None = Form(None),
    To: str | None = Form(None),
    From: str | None = Form(None),
) -> dict[str, str]:
    """Receive Twilio-compatible call status webhook (``application/x-www-form-urlencoded``).

    The ``CallSid`` is matched against the call's ``sip_session_id`` to
    locate the internal record.
    """
    logger.info(
        "Twilio webhook: CallSid=%s  CallStatus=%s  Duration=%s",
        CallSid,
        CallStatus_,
        CallDuration,
    )

    internal_status = _TWILIO_STATUS_MAP.get(CallStatus_)
    if internal_status is None:
        logger.warning("Unknown Twilio CallStatus '%s' – ignoring.", CallStatus_)
        return {"status": "ignored"}

    # Locate call by SIP session ID
    call = await prisma_client.call.find_first(
        where={"sip_session_id": CallSid}
    )
    if call is None:
        logger.warning("No call found for CallSid '%s'.", CallSid)
        raise HTTPException(
            status_code=404, detail=f"No call found for CallSid {CallSid}."
        )

    # Build update payload
    update_data: dict[str, Any] = {"status": internal_status.value}

    if internal_status == CallStatus.ANSWERED:
        update_data["start_time"] = datetime.now(timezone.utc)
    elif internal_status in (
        CallStatus.COMPLETED,
        CallStatus.FAILED,
        CallStatus.BUSY,
        CallStatus.NO_ANSWER,
    ):
        update_data["end_time"] = datetime.now(timezone.utc)
        if CallDuration is not None:
            try:
                update_data["duration"] = int(CallDuration)
            except ValueError:
                pass

    try:
        await prisma_client.call.update(where={"id": call.id}, data=update_data)
    except Exception:
        logger.exception("Failed to update call %s from Twilio webhook.", call.id)
        raise HTTPException(status_code=500, detail="Database update failed.")

    # Persist event
    event_type = _TWILIO_EVENT_MAP.get(internal_status, CallEventType.CALL_FAILED)
    try:
        await prisma_client.callevent.create(
            data={
                "call_id": call.id,
                "event_type": event_type.value,
                "data": json.dumps(
                    {
                        "source": "twilio",
                        "call_sid": CallSid,
                        "twilio_status": CallStatus_,
                        "to": To,
                        "from": From,
                    }
                ),
            }
        )
        await redis_service.publish_call_event(
            call.id,
            event_type.value,
            {"source": "twilio", "twilio_status": CallStatus_},
        )
    except Exception:
        logger.warning(
            "Event publication failed for call %s – non-fatal.", call.id
        )

    return {"status": "ok"}


# ── POST /webhooks/call/events ──────────────────────────────────────────────


@router.post("/call/events")
async def generic_call_event(request: Request) -> dict[str, str]:
    """Receive a generic JSON call-event webhook from external integrations.

    Expected JSON body::

        {
            "call_id": "…",          // or "sip_session_id"
            "event_type": "…",
            "data": { … }            // optional extra payload
        }
    """
    try:
        body: dict[str, Any] = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body.")

    call_id: str | None = body.get("call_id")
    sip_session_id: str | None = body.get("sip_session_id")
    event_type_raw: str | None = body.get("event_type")
    extra_data: dict[str, Any] = body.get("data", {})

    if not call_id and not sip_session_id:
        raise HTTPException(
            status_code=400,
            detail="Either 'call_id' or 'sip_session_id' is required.",
        )

    # Resolve call
    if call_id:
        call = await prisma_client.call.find_unique(where={"id": call_id})
    else:
        call = await prisma_client.call.find_first(
            where={"sip_session_id": sip_session_id}
        )

    if call is None:
        raise HTTPException(status_code=404, detail="Call not found.")

    # Validate event type
    try:
        event_type = CallEventType(event_type_raw) if event_type_raw else None
    except ValueError:
        logger.warning("Unknown event_type '%s' in generic webhook.", event_type_raw)
        event_type = None

    if event_type is None:
        # Still persist as raw data even without a recognised type
        logger.info(
            "Generic webhook for call %s with unrecognised event_type '%s'.",
            call.id,
            event_type_raw,
        )
        return {"status": "ignored", "reason": "unrecognised event_type"}

    # Persist and broadcast
    try:
        await prisma_client.callevent.create(
            data={
                "call_id": call.id,
                "event_type": event_type.value,
                "data": json.dumps(extra_data),
            }
        )
        await redis_service.publish_call_event(call.id, event_type.value, extra_data)
    except Exception:
        logger.exception("Failed to persist/publish generic webhook event.")
        raise HTTPException(status_code=500, detail="Internal processing error.")

    return {"status": "ok"}
