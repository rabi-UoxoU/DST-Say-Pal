from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any

from dst_say_pal.agent.event_model import (
    CHAT_MESSAGE_EVENT,
    SYSTEM_CHAT_DEATH_EVENT,
    SYSTEM_CHAT_JOIN_EVENT,
    SYSTEM_CHAT_LEAVE_EVENT,
    SYSTEM_CHAT_SKIN_EVENT,
    SYSTEM_CHAT_UNCATEGORIZED_EVENT,
    AgentEvent,
)
from dst_say_pal.chat_stream import (
    ChatMessageParser,
    normalize_log_line,
    normalize_log_path,
    stable_event_id,
    stable_line_hash,
)


CHAT_SYSTEM_SOURCE = "chat-system"
CHAT_TRIGGERED_SOURCE = "chat-triggered"
_TAG_RE = re.compile(r"^(?:\[[^\]]+\]:\s*)?\[(?P<tag>[^\]]+)\]\s*(?P<body>.*)$")
_DEATH_RE = re.compile(
    r"^(?P<victim>.+?)\s+was killed by\s+(?P<cause>.+?)(?:\.\s+(?P<ghost_text>.+))?$"
)


class RawChatLogClassifier:
    def __init__(self, parser: ChatMessageParser | None = None) -> None:
        self.parser = parser or ChatMessageParser()

    def classify(self, payload: Mapping[str, Any]) -> AgentEvent | None:
        source = payload.get("source")
        if source != "server_chat_log":
            return None

        line = payload.get("line")
        path = payload.get("path")
        offset = payload.get("offset")
        if not isinstance(line, str) or not isinstance(path, str) or not isinstance(offset, int):
            raise ValueError("raw chat log payload must include line, path, and offset")
        if offset < 0:
            raise ValueError("offset must be non-negative")
        normalized_path = normalize_log_path(path)

        detected_at = payload.get("detected_at")
        detected_at_float = float(detected_at) if isinstance(detected_at, int | float) else None

        parsed_chat = self.parser.parse(line, path, offset, detected_at=detected_at_float)
        if parsed_chat is not None:
            return _agent_event_from_player_chat(parsed_chat, payload)

        normalized_line = normalize_log_line(line)
        event_id = stable_event_id(path, offset, normalized_line)
        tag, body = _parse_tagged_body(normalized_line)
        cursor = _cursor_from_payload(
            payload,
            event_id=event_id,
            path=normalized_path,
            offset=offset,
            normalized_line=normalized_line,
        )

        if tag == "Join Announcement":
            player_name = _parse_player_announcement_name(body, "joined the game")
            return _system_event(
                event_id=event_id,
                created_at=detected_at_float,
                type=SYSTEM_CHAT_JOIN_EVENT,
                cursor=cursor,
                subject=player_name,
                player=player_name,
                payload={
                    "category": "join",
                    "tag": tag,
                    "line": line,
                    **({"player": {"name": player_name}} if player_name is not None else {}),
                },
            )

        if tag == "Leave Announcement":
            player_name = _parse_player_announcement_name(body, "left the game")
            return _system_event(
                event_id=event_id,
                created_at=detected_at_float,
                type=SYSTEM_CHAT_LEAVE_EVENT,
                cursor=cursor,
                subject=player_name,
                player=player_name,
                payload={
                    "category": "leave",
                    "tag": tag,
                    "line": line,
                    **({"player": {"name": player_name}} if player_name is not None else {}),
                },
            )

        if tag == "Death Announcement":
            payload_data: dict[str, Any] = {
                "category": "death",
                "tag": tag,
                "line": line,
            }
            victim_name = None
            match = _DEATH_RE.match(body.strip())
            if match is not None:
                victim_name = match.group("victim").strip() or None
                cause = match.group("cause").strip().removesuffix(".").strip()
                ghost_text = match.group("ghost_text")
                if victim_name is not None:
                    payload_data["victim"] = {"name": victim_name}
                if cause:
                    payload_data["cause"] = cause
                if ghost_text:
                    payload_data["ghost_text"] = ghost_text.strip()
            elif body.strip():
                victim_name = body.strip()
                payload_data["victim"] = {"name": victim_name}

            return _system_event(
                event_id=event_id,
                created_at=detected_at_float,
                type=SYSTEM_CHAT_DEATH_EVENT,
                cursor=cursor,
                subject=victim_name,
                player=victim_name,
                payload=payload_data,
            )

        if tag == "Skin Announcement":
            player_name, skin_item = _parse_skin_body(body)
            return _system_event(
                event_id=event_id,
                created_at=detected_at_float,
                type=SYSTEM_CHAT_SKIN_EVENT,
                cursor=cursor,
                subject=player_name,
                player=player_name,
                payload={
                    "category": "skin",
                    "tag": tag,
                    "line": line,
                    **({"player": {"name": player_name}} if player_name is not None else {}),
                    **({"skin_item": skin_item} if skin_item is not None else {}),
                },
            )

        return _system_event(
            event_id=event_id,
            created_at=detected_at_float,
            type=SYSTEM_CHAT_UNCATEGORIZED_EVENT,
            cursor=cursor,
            subject=None,
            player=None,
            payload={
                "category": "uncategorized",
                "tag": tag,
                "line": line,
                "source": _payload_source_from_cursor(cursor),
            },
        )


def _agent_event_from_player_chat(event: Any, payload: Mapping[str, Any]) -> AgentEvent:
    player_payload: dict[str, str] | None = None
    player_name = None
    if event.player is not None:
        if event.player.name:
            player_name = event.player.name
        elif event.player.userid:
            player_name = event.player.userid

        player_payload = {}
        if event.player.name:
            player_payload["name"] = event.player.name
        if event.player.userid:
            player_payload["userid"] = event.player.userid
        if not player_payload:
            player_payload = None

    cursor: dict[str, Any] = {
        "event_id": event.event_id,
        "path": event.source.path,
        "offset": event.source.offset,
        "line_hash": event.source.line_hash,
    }
    next_offset = payload.get("next_offset")
    if isinstance(next_offset, int):
        cursor["next_offset"] = next_offset
    line_hash = payload.get("line_hash")
    if isinstance(line_hash, str) and line_hash:
        cursor["line_hash"] = line_hash

    return AgentEvent.create(
        event_id=event.event_id,
        correlation_id=f"corr-{event.event_id}",
        source=CHAT_TRIGGERED_SOURCE,
        type=CHAT_MESSAGE_EVENT,
        created_at=event.detected_at,
        subject=player_name,
        player=player_name,
        cursor=cursor,
        payload={
            "message": event.message,
            "player": player_payload,
            "chat_event_id": event.event_id,
        },
    )


def _system_event(
    *,
    event_id: str,
    created_at: float | None,
    type: str,
    cursor: Mapping[str, Any],
    subject: str | None,
    player: str | None,
    payload: Mapping[str, Any],
) -> AgentEvent:
    kwargs: dict[str, Any] = {}
    if created_at is not None:
        kwargs["created_at"] = created_at
    return AgentEvent.create(
        event_id=event_id,
        correlation_id=f"corr-{event_id}",
        source=CHAT_SYSTEM_SOURCE,
        type=type,
        subject=subject,
        player=player,
        cursor=cursor,
        payload=payload,
        **kwargs,
    )


def _cursor_from_payload(
    payload: Mapping[str, Any],
    *,
    event_id: str,
    path: str,
    offset: int,
    normalized_line: str,
) -> dict[str, Any]:
    cursor: dict[str, Any] = {
        "event_id": event_id,
        "path": path,
        "offset": offset,
        "line_hash": stable_line_hash(normalized_line),
    }
    next_offset = payload.get("next_offset")
    if isinstance(next_offset, int):
        cursor["next_offset"] = next_offset
    return cursor


def _payload_source_from_cursor(cursor: Mapping[str, Any]) -> dict[str, Any]:
    source: dict[str, Any] = {}
    for key in ("event_id", "path", "offset", "next_offset", "line_hash"):
        value = cursor.get(key)
        if isinstance(value, str | int):
            source[key] = value
    return source


def _parse_tagged_body(normalized_line: str) -> tuple[str | None, str]:
    match = _TAG_RE.match(normalized_line)
    if match is None:
        return None, normalized_line
    return match.group("tag"), match.group("body")


def _parse_skin_body(body: str) -> tuple[str | None, str | None]:
    stripped = body.strip()
    if not stripped:
        return None, None
    parts = stripped.rsplit(maxsplit=1)
    if len(parts) == 1:
        return parts[0], None
    return parts[0] or None, parts[1] or None


def _parse_player_announcement_name(body: str, suffix: str) -> str | None:
    player_name = body.strip()
    if not player_name:
        return None
    if player_name.endswith(suffix):
        player_name = player_name[: -len(suffix)].strip()
    return player_name or None
