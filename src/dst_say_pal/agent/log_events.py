from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from dst_say_pal.agent.bus import AgentEventBus
from dst_say_pal.agent.event_model import SERVER_LOG_CONDITION_EVENT, SERVER_LOG_MESSAGE_EVENT, AgentEvent


SERVER_LOG_SOURCE = "server-log"
DEFAULT_MAX_LOG_EXCERPT_LENGTH = 500

LOBBY_DISCONNECT_CATEGORY = "lobby.disconnect"
SERVER_WARNING_CATEGORY = "server.warning"
SERVER_ERROR_CATEGORY = "server.error"
SERVER_LIFECYCLE_CATEGORY = "server.lifecycle"
SERVER_LOG_CATEGORY = "server.log"

_LOBBY_DISCONNECT_RE = re.compile(
    r"(?:lobby|klei|cluster).*?(?:disconnect|connection\s+lost|lost\s+connection|offline|unreachable)",
    re.IGNORECASE,
)
_WARNING_RE = re.compile(r"\b(?:warn|warning)\b", re.IGNORECASE)
_ERROR_RE = re.compile(r"\b(?:error|exception|traceback|fatal)\b", re.IGNORECASE)
_LIFECYCLE_RE = re.compile(r"\b(?:starting|started|stopping|stopped|shutdown|restart|save|rollback)\b", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class ServerLogRecord:
    message: str
    observed_at: float | None = None
    event_id: str | None = None
    offset: int | None = None
    line: int | None = None
    timestamp: str | None = None
    level: str | None = None
    source_name: str = SERVER_LOG_SOURCE


class ServerLogEventProvider(Protocol):
    async def events(self) -> AsyncIterator[ServerLogRecord]: ...


class FakeServerLogEventProvider:
    def __init__(self, records: Sequence[ServerLogRecord | str]) -> None:
        self.records = list(records)

    async def events(self) -> AsyncIterator[ServerLogRecord]:
        for index, record in enumerate(self.records):
            await asyncio.sleep(0)
            if isinstance(record, ServerLogRecord):
                yield record
            else:
                yield ServerLogRecord(message=record, line=index + 1)


class ServerLogEventSource:
    def __init__(
        self,
        *,
        provider: ServerLogEventProvider,
        bus: AgentEventBus,
        max_excerpt_length: int = DEFAULT_MAX_LOG_EXCERPT_LENGTH,
    ) -> None:
        if max_excerpt_length < 0:
            raise ValueError("max_excerpt_length must be zero or greater")
        self.provider = provider
        self.bus = bus
        self.max_excerpt_length = max_excerpt_length
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        self._stop_event.clear()
        async for record in self.provider.events():
            if self._stop_event.is_set():
                return
            await self.bus.publish(server_log_record_to_agent_event(record, max_excerpt_length=self.max_excerpt_length))

    async def stop(self) -> None:
        self._stop_event.set()


def server_log_record_to_agent_event(
    record: ServerLogRecord,
    *,
    max_excerpt_length: int = DEFAULT_MAX_LOG_EXCERPT_LENGTH,
) -> AgentEvent:
    if not isinstance(record.message, str) or not record.message:
        raise ValueError("server log record message must be a non-empty string")

    classification = classify_server_log_record(record)
    cursor = server_log_cursor(record)
    payload: dict[str, Any] = {
        "category": classification.category,
        "cursor": cursor,
        "message_excerpt": _bounded_excerpt(record.message, max_excerpt_length),
    }
    if classification.matched_pattern is not None:
        payload["matched_pattern"] = classification.matched_pattern
    if record.level is not None:
        payload["level"] = record.level

    event_type = (
        SERVER_LOG_MESSAGE_EVENT
        if classification.category == SERVER_LOG_CATEGORY
        else SERVER_LOG_CONDITION_EVENT
    )
    return AgentEvent.create(
        event_id=record.event_id,
        source=record.source_name,
        type=event_type,
        created_at=record.observed_at,
        cursor=cursor,
        payload=payload,
    )


@dataclass(frozen=True, slots=True)
class ServerLogClassification:
    category: str
    matched_pattern: str | None = None


def classify_server_log_record(record: ServerLogRecord) -> ServerLogClassification:
    level = (record.level or "").lower()
    message = record.message

    lobby_match = _LOBBY_DISCONNECT_RE.search(message)
    if lobby_match is not None:
        return ServerLogClassification(LOBBY_DISCONNECT_CATEGORY, lobby_match.group(0))
    if level in {"error", "fatal"} or _ERROR_RE.search(message) is not None:
        return ServerLogClassification(SERVER_ERROR_CATEGORY, "error")
    if level in {"warning", "warn"} or _WARNING_RE.search(message) is not None:
        return ServerLogClassification(SERVER_WARNING_CATEGORY, "warning")
    if _LIFECYCLE_RE.search(message) is not None:
        return ServerLogClassification(SERVER_LIFECYCLE_CATEGORY, "lifecycle")
    return ServerLogClassification(SERVER_LOG_CATEGORY)


def server_log_cursor(record: ServerLogRecord) -> dict[str, Any]:
    cursor: dict[str, Any] = {}
    if record.event_id is not None:
        cursor["event_id"] = record.event_id
    if record.offset is not None:
        cursor["offset"] = record.offset
    if record.line is not None:
        cursor["line"] = record.line
    if record.timestamp is not None:
        cursor["timestamp"] = record.timestamp
    if not cursor:
        cursor["message_hash_source"] = _bounded_excerpt(record.message, 120)
    return cursor


def _bounded_excerpt(message: str, max_length: int) -> str:
    if max_length < 0:
        raise ValueError("max_length must be zero or greater")
    if len(message) <= max_length:
        return message
    return f"{message[:max_length]}...[truncated]"
