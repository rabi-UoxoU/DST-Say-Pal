from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import hashlib
import json
import time
from typing import Any

from dst_say_pal.agent.events import CandidateEvent, ChatTriggeredEvent, PeriodicObservationEvent


CHAT_MESSAGE_EVENT = "chat.message"
SYSTEM_CHAT_EVENT_PREFIX = "chat.system"
SYSTEM_CHAT_JOIN_EVENT = "chat.system.join"
SYSTEM_CHAT_LEAVE_EVENT = "chat.system.leave"
SYSTEM_CHAT_DEATH_EVENT = "chat.system.death"
SYSTEM_CHAT_SKIN_EVENT = "chat.system.skin"
SYSTEM_CHAT_UNCATEGORIZED_EVENT = "chat.system.uncategorized"
SERVER_LOG_MESSAGE_EVENT = "server_log.message"
SERVER_LOG_CONDITION_EVENT = "server_log.condition"
OBSERVATION_CONDITION_EVENT = "observation.condition"
PLUGIN_EMITTED_EVENT = "plugin.emitted"
INTERNAL_DIAGNOSTIC_EVENT = "internal.diagnostic"

DEFAULT_MAX_PAYLOAD_TEXT_LENGTH = 500
DEFAULT_MAX_PAYLOAD_ITEMS = 50
DEFAULT_MAX_PAYLOAD_DEPTH = 6
TRUNCATION_MARKER = "...[truncated]"


def stable_agent_event_id(
    *,
    source: str,
    type: str,
    cursor: Mapping[str, Any] | None = None,
    payload: Mapping[str, Any] | None = None,
    subject: str | None = None,
    player: str | None = None,
    prefix: str = "event",
) -> str:
    identity = {
        "source": source,
        "type": type,
        "cursor": dict(cursor or {}),
        "payload": dict(payload or {}),
        "subject": subject,
        "player": player,
    }
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return f"{prefix}-{hashlib.sha256(encoded).hexdigest()[:24]}"


@dataclass(frozen=True, slots=True)
class AgentEvent:
    event_id: str
    correlation_id: str
    source: str
    type: str
    created_at: float
    payload: Mapping[str, Any]
    subject: str | None = None
    player: str | None = None
    cursor: Mapping[str, Any] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        source: str,
        type: str,
        payload: Mapping[str, Any] | None = None,
        cursor: Mapping[str, Any] | None = None,
        subject: str | None = None,
        player: str | None = None,
        event_id: str | None = None,
        correlation_id: str | None = None,
        created_at: float | None = None,
        max_payload_text_length: int = DEFAULT_MAX_PAYLOAD_TEXT_LENGTH,
        max_payload_items: int = DEFAULT_MAX_PAYLOAD_ITEMS,
        max_payload_depth: int = DEFAULT_MAX_PAYLOAD_DEPTH,
    ) -> AgentEvent:
        bounded_payload = bound_agent_event_payload(
            payload or {},
            max_text_length=max_payload_text_length,
            max_items=max_payload_items,
            max_depth=max_payload_depth,
        )
        bounded_cursor = bound_agent_event_payload(
            cursor or {},
            max_text_length=max_payload_text_length,
            max_items=max_payload_items,
            max_depth=max_payload_depth,
        )
        stable_id = event_id or stable_agent_event_id(
            source=source,
            type=type,
            cursor=bounded_cursor,
            payload=bounded_payload,
            subject=subject,
            player=player,
        )
        return cls(
            event_id=stable_id,
            correlation_id=correlation_id or f"corr-{stable_id}",
            source=source,
            type=type,
            created_at=time.time() if created_at is None else created_at,
            subject=subject,
            player=player,
            cursor=bounded_cursor,
            payload=bounded_payload,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "correlation_id": self.correlation_id,
            "source": self.source,
            "type": self.type,
            "created_at": self.created_at,
            "subject": self.subject,
            "player": self.player,
            "cursor": dict(self.cursor),
            "payload": dict(self.payload),
        }


def bound_agent_event_payload(
    payload: Mapping[str, Any],
    *,
    max_text_length: int = DEFAULT_MAX_PAYLOAD_TEXT_LENGTH,
    max_items: int = DEFAULT_MAX_PAYLOAD_ITEMS,
    max_depth: int = DEFAULT_MAX_PAYLOAD_DEPTH,
) -> dict[str, Any]:
    if max_text_length < 0:
        raise ValueError("max_text_length must be zero or greater")
    if max_items < 0:
        raise ValueError("max_items must be zero or greater")
    if max_depth < 0:
        raise ValueError("max_depth must be zero or greater")
    bounded = _bound_value(
        payload,
        max_text_length=max_text_length,
        max_items=max_items,
        max_depth=max_depth,
        depth=0,
    )
    if not isinstance(bounded, dict):
        raise ValueError("agent event payload must be an object")
    return bounded


def agent_event_from_candidate(event: CandidateEvent) -> AgentEvent:
    if event.source == "chat-triggered":
        return AgentEvent.create(
            event_id=event.event_id,
            correlation_id=event.correlation_id,
            source=event.source,
            type=CHAT_MESSAGE_EVENT,
            created_at=event.detected_at,
            subject=event.player,
            player=event.player,
            cursor={"event_id": event.event_id},
            payload={"message": event.message},
        )
    if event.source == "periodic-observation":
        return AgentEvent.create(
            event_id=event.event_id,
            correlation_id=event.correlation_id,
            source=event.source,
            type=OBSERVATION_CONDITION_EVENT,
            created_at=event.detected_at,
            subject=event.player,
            player=event.player,
            cursor={"event_id": event.event_id},
            payload={"observations": [dict(observation) for observation in event.observations]},
        )
    raise ValueError(f"unsupported candidate event source: {event.source}")


def candidate_event_from_agent(event: AgentEvent) -> CandidateEvent:
    if event.type == CHAT_MESSAGE_EVENT:
        message = event.payload.get("message")
        if not isinstance(message, str) or not message:
            raise ValueError("chat AgentEvent payload must include a non-empty message")
        return ChatTriggeredEvent(
            event_id=event.event_id,
            correlation_id=event.correlation_id,
            detected_at=event.created_at,
            player=event.player,
            message=message,
        )
    if event.type == OBSERVATION_CONDITION_EVENT:
        observations = event.payload.get("observations", ())
        if not isinstance(observations, Sequence) or isinstance(observations, str | bytes):
            raise ValueError("observation AgentEvent payload observations must be a sequence")
        if not all(isinstance(observation, Mapping) for observation in observations):
            raise ValueError("observation AgentEvent payload observations must contain objects")
        return PeriodicObservationEvent(
            event_id=event.event_id,
            correlation_id=event.correlation_id,
            detected_at=event.created_at,
            player=event.player,
            observations=tuple(dict(observation) for observation in observations),
        )
    raise ValueError(f"unsupported AgentEvent type for CandidateEvent conversion: {event.type}")


def _bound_value(
    value: Any,
    *,
    max_text_length: int,
    max_items: int,
    max_depth: int,
    depth: int,
) -> Any:
    if depth > max_depth:
        return TRUNCATION_MARKER
    if isinstance(value, Mapping):
        bounded: dict[str, Any] = {}
        items = list(value.items())
        for key, item in items[:max_items]:
            bounded[str(key)] = _bound_value(
                item,
                max_text_length=max_text_length,
                max_items=max_items,
                max_depth=max_depth,
                depth=depth + 1,
            )
        if len(items) > max_items:
            bounded["_truncated"] = True
            bounded["_omitted_items"] = len(items) - max_items
        return bounded
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        bounded_items = [
            _bound_value(
                item,
                max_text_length=max_text_length,
                max_items=max_items,
                max_depth=max_depth,
                depth=depth + 1,
            )
            for item in value[:max_items]
        ]
        if len(value) > max_items:
            bounded_items.append({"_truncated": True, "_omitted_items": len(value) - max_items})
        return bounded_items
    if isinstance(value, str):
        if len(value) > max_text_length:
            return f"{value[:max_text_length]}{TRUNCATION_MARKER}"
        return value
    if isinstance(value, bytes | bytearray):
        text = value.decode("utf-8", errors="replace")
        if len(text) > max_text_length:
            return f"{text[:max_text_length]}{TRUNCATION_MARKER}"
        return text
    if value is None or isinstance(value, bool | int | float):
        return value
    text = repr(value)
    if len(text) > max_text_length:
        return f"{text[:max_text_length]}{TRUNCATION_MARKER}"
    return text
