"""
Pydantic request / response schemas and domain enums.

Every model that may be returned from the API uses ``from_attributes = True``
so it can be constructed directly from Prisma model instances.
"""

from __future__ import annotations

import re
from datetime import datetime
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator, model_config


# ── Enums ────────────────────────────────────────────────────────────────────


class CallStatus(str, Enum):
    """Lifecycle states of a call."""

    INITIATED = "INITIATED"
    RINGING = "RINGING"
    ANSWERED = "ANSWERED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    BUSY = "BUSY"
    NO_ANSWER = "NO_ANSWER"


class CallDirection(str, Enum):
    """Whether the call was placed or received."""

    INBOUND = "INBOUND"
    OUTBOUND = "OUTBOUND"


class CallEventType(str, Enum):
    """Discrete event types emitted during a call's lifecycle."""

    CALL_CREATED = "CALL_CREATED"
    CALL_RINGING = "CALL_RINGING"
    CALL_ANSWERED = "CALL_ANSWERED"
    CALL_COMPLETED = "CALL_COMPLETED"
    CALL_FAILED = "CALL_FAILED"


# ── Regex for E.164 phone numbers ───────────────────────────────────────────

_E164_RE = re.compile(r"^\+[1-9]\d{1,14}$")


# ── Request schemas ─────────────────────────────────────────────────────────


class OutboundCallRequest(BaseModel):
    """Payload for initiating a new outbound call."""

    phone_number: str = Field(
        ...,
        description="Destination phone number in E.164 format (e.g. +14155551234).",
        examples=["+14155551234"],
    )

    @field_validator("phone_number")
    @classmethod
    def _validate_e164(cls, v: str) -> str:
        if not _E164_RE.match(v):
            raise ValueError(
                f"Phone number must be in E.164 format (e.g. +14155551234), got: {v}"
            )
        return v


# ── Response schemas ─────────────────────────────────────────────────────────


class CallResponse(BaseModel):
    """Full representation of a call record."""

    model_config = model_config  # populated below

    id: str
    phone_number: str
    direction: CallDirection
    status: CallStatus
    sip_session_id: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration: Optional[int] = None
    recording_url: Optional[str] = None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class CallEventResponse(BaseModel):
    """A single lifecycle event attached to a call."""

    id: str
    call_id: str
    event_type: CallEventType
    data: Optional[dict[str, Any]] = None
    created_at: datetime

    model_config = {"from_attributes": True}


class RecordingResponse(BaseModel):
    """Metadata for a call recording."""

    id: str
    call_id: str
    file_path: Optional[str] = None
    duration: Optional[int] = None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class HangupResponse(BaseModel):
    """Acknowledgement returned after a hangup request."""

    call_id: str
    status: CallStatus
    message: str


class RecordingControlResponse(BaseModel):
    """Acknowledgement returned after a recording start/stop request."""

    call_id: str
    recording_id: Optional[str] = None
    action: str
    message: str
