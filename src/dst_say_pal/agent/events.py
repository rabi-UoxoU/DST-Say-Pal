from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import time
from typing import Any, Literal


EventSource = Literal["chat-triggered"]
EventType = Literal["player-chat"]


def _stable_json_digest(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:24]


def stable_event_id(prefix: str, payload: Mapping[str, Any]) -> str:
    return f"{prefix}-{_stable_json_digest(payload)}"


@dataclass(frozen=True, slots=True)
class CandidateEvent:
    event_id: str
    correlation_id: str
    source: EventSource
    type: EventType
    detected_at: float = field(default_factory=time.time)
    player: str | None = None
    message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "correlation_id": self.correlation_id,
            "source": self.source,
            "type": self.type,
            "detected_at": self.detected_at,
            "player": self.player,
            "message": self.message,
        }


@dataclass(frozen=True, slots=True)
class ChatTriggeredEvent(CandidateEvent):
    source: Literal["chat-triggered"] = "chat-triggered"
    type: Literal["player-chat"] = "player-chat"

    @classmethod
    def create(
        cls,
        *,
        player: str | None,
        message: str,
        chat_event_id: str | None = None,
        detected_at: float | None = None,
    ) -> ChatTriggeredEvent:
        event_id = chat_event_id or stable_event_id("chat", {"player": player, "message": message})
        return cls(
            event_id=event_id,
            correlation_id=f"corr-{event_id}",
            detected_at=time.time() if detected_at is None else detected_at,
            player=player,
            message=message,
        )
