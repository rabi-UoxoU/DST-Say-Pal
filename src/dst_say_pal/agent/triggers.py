from __future__ import annotations

import asyncio
import json
import logging
from contextlib import suppress
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Protocol
from urllib.parse import urlparse, urlunparse

from dst_say_pal.agent.bus import AgentEventBus, EventPublishResult
from dst_say_pal.agent.chat_events import RawChatLogClassifier
from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.events import ChatTriggeredEvent
from dst_say_pal.agent.state import InMemoryAgentState
from dst_say_pal.chat_stream import ChatEvent, ChatMessageParser


class ChatWebSocket(Protocol):
    async def recv(self) -> str | bytes: ...

    async def close(self) -> None: ...


ChatWebSocketConnector = Callable[[str], Awaitable[ChatWebSocket]]
AsyncSleeper = Callable[[float], Awaitable[None]]
EventSink = Callable[[ChatTriggeredEvent], Awaitable[dict[str, object]] | dict[str, object] | None]
CHAT_LOG_STREAM_PATH = "/server/stream/logs/chat"


def chat_websocket_url(api_base_url: str) -> str:
    parsed = urlparse(api_base_url.rstrip("/"))
    if parsed.scheme == "http":
        scheme = "ws"
    elif parsed.scheme == "https":
        scheme = "wss"
    else:
        raise ValueError("api_base_url must use http or https")
    if not parsed.netloc:
        raise ValueError("api_base_url must include a network location")
    return urlunparse((scheme, parsed.netloc, CHAT_LOG_STREAM_PATH, "", "", ""))


async def default_websocket_connector(url: str) -> ChatWebSocket:
    import websockets

    return await websockets.connect(url)


class ChatTrigger:
    def __init__(
        self,
        *,
        api_base_url: str,
        state: InMemoryAgentState,
        connector: ChatWebSocketConnector | None = None,
        initial_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        sleeper: AsyncSleeper = asyncio.sleep,
        logger: logging.Logger | None = None,
    ) -> None:
        if initial_backoff_seconds <= 0:
            raise ValueError("initial_backoff_seconds must be greater than zero")
        if max_backoff_seconds < initial_backoff_seconds:
            raise ValueError("max_backoff_seconds must be greater than or equal to initial_backoff_seconds")

        self.api_base_url = api_base_url
        self.url = chat_websocket_url(api_base_url)
        self.state = state
        self.connector = connector or default_websocket_connector
        self.initial_backoff_seconds = initial_backoff_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.sleeper = sleeper
        self.logger = logger or logging.getLogger("dst_say_pal.agent.triggers")
        self.parser = ChatMessageParser()
        self._event_metadata: dict[str, dict[str, Any]] = {}
        self._stop_event = asyncio.Event()
        self._active_websocket: ChatWebSocket | None = None

    async def start(self, emit: EventSink) -> None:
        self._stop_event.clear()
        backoff = self.initial_backoff_seconds
        while not self._stop_event.is_set():
            websocket: ChatWebSocket | None = None
            try:
                websocket = await self.connector(self.url)
                self._active_websocket = websocket
                await self._receive_events(websocket, emit)
                backoff = self.initial_backoff_seconds
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._stop_event.is_set():
                    self.logger.warning("chat trigger disconnected from %s: %s", self.url, redact_sensitive(str(exc)))
            finally:
                if self._active_websocket is websocket:
                    self._active_websocket = None
                if websocket is not None:
                    await self._close_websocket(websocket)

            if not self._stop_event.is_set():
                await self._sleep_until_reconnect(backoff)
                backoff = min(self.max_backoff_seconds, backoff * 2)

    async def stop(self) -> None:
        self._stop_event.set()
        websocket = self._active_websocket
        if websocket is not None:
            await self._close_websocket(websocket)

    async def _receive_events(self, websocket: ChatWebSocket, emit: EventSink) -> None:
        while not self._stop_event.is_set():
            receive_task = asyncio.create_task(websocket.recv())
            stop_task = asyncio.create_task(self._stop_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {receive_task, stop_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                if stop_task in done:
                    if receive_task in done:
                        with suppress(Exception):
                            receive_task.result()
                    return
                raw_message = receive_task.result()
            finally:
                for task in (receive_task, stop_task):
                    if not task.done():
                        task.cancel()
                        with suppress(asyncio.CancelledError):
                            await task

            parsed = chat_event_from_raw_log_message(raw_message, parser=self.parser)
            if parsed is None:
                continue
            event, metadata = parsed
            self._event_metadata[event.event_id] = metadata
            if self.state.has_processed(event.event_id):
                continue
            result = emit(event)
            if isinstance(result, Awaitable):
                await result

    def metadata_for_event(self, event_id: str) -> Mapping[str, Any] | None:
        return self._event_metadata.get(event_id)

    async def _sleep_until_reconnect(self, seconds: float) -> None:
        sleep_task = asyncio.create_task(self.sleeper(seconds))
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            await asyncio.wait({sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleep_task, stop_task):
                if not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

    async def _close_websocket(self, websocket: ChatWebSocket) -> None:
        try:
            await websocket.close()
        except Exception:
            self.logger.debug("chat websocket close failed", exc_info=True)


class ChatEventSource:
    def __init__(
        self,
        *,
        api_base_url: str,
        bus: AgentEventBus,
        state: InMemoryAgentState,
        connector: ChatWebSocketConnector | None = None,
        initial_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        sleeper: AsyncSleeper = asyncio.sleep,
        logger: logging.Logger | None = None,
    ) -> None:
        if initial_backoff_seconds <= 0:
            raise ValueError("initial_backoff_seconds must be greater than zero")
        if max_backoff_seconds < initial_backoff_seconds:
            raise ValueError("max_backoff_seconds must be greater than or equal to initial_backoff_seconds")

        self.bus = bus
        self.state = state
        self.api_base_url = api_base_url
        self.url = chat_websocket_url(api_base_url)
        self.connector = connector or default_websocket_connector
        self.initial_backoff_seconds = initial_backoff_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.sleeper = sleeper
        self.logger = logger or logging.getLogger("dst_say_pal.agent.triggers")
        self._stop_event = asyncio.Event()
        self._active_websocket: ChatWebSocket | None = None

    async def start(self) -> None:
        self._stop_event.clear()
        backoff = self.initial_backoff_seconds
        while not self._stop_event.is_set():
            websocket: ChatWebSocket | None = None
            try:
                websocket = await self.connector(self.url)
                self._active_websocket = websocket
                self.logger.info(
                    "agent chat event source connected",
                    extra={
                        "agent_event": "chat_event_source_connected",
                        "payload": {"url": self.url},
                    },
                )
                await self._receive_events(websocket)
                backoff = self.initial_backoff_seconds
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._stop_event.is_set():
                    self.logger.warning("chat event source disconnected from %s: %s", self.url, redact_sensitive(str(exc)))
            finally:
                if self._active_websocket is websocket:
                    self._active_websocket = None
                if websocket is not None:
                    await self._close_websocket(websocket)

            if not self._stop_event.is_set():
                await self._sleep_until_reconnect(backoff)
                backoff = min(self.max_backoff_seconds, backoff * 2)

    async def stop(self) -> None:
        self._stop_event.set()
        websocket = self._active_websocket
        if websocket is not None:
            await self._close_websocket(websocket)

    async def _receive_events(self, websocket: ChatWebSocket) -> None:
        while not self._stop_event.is_set():
            receive_task = asyncio.create_task(websocket.recv())
            stop_task = asyncio.create_task(self._stop_event.wait())
            try:
                done, pending = await asyncio.wait(
                    {receive_task, stop_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                if stop_task in done:
                    if receive_task in done:
                        with suppress(Exception):
                            receive_task.result()
                    return
                raw_message = receive_task.result()
            finally:
                for task in (receive_task, stop_task):
                    if not task.done():
                        task.cancel()
                        with suppress(asyncio.CancelledError):
                            await task

            agent_event = raw_chat_agent_event_from_websocket_message(raw_message)
            if agent_event is None:
                continue
            await self._publish_agent_event(agent_event)

    async def _sleep_until_reconnect(self, seconds: float) -> None:
        sleep_task = asyncio.create_task(self.sleeper(seconds))
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            await asyncio.wait({sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleep_task, stop_task):
                if not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task

    async def _close_websocket(self, websocket: ChatWebSocket) -> None:
        try:
            await websocket.close()
        except Exception:
            self.logger.debug("chat websocket close failed", exc_info=True)

    async def _publish_candidate(self, event: ChatTriggeredEvent) -> EventPublishResult:
        agent_event = agent_event_from_chat_triggered_event(
            event,
        )
        return await self._publish_agent_event(agent_event)

    async def _publish_agent_event(self, agent_event: AgentEvent) -> EventPublishResult:
        if self.state.has_processed(agent_event.event_id):
            result = EventPublishResult(False, agent_event.event_id, "duplicate")
        else:
            result = await self.bus.publish(agent_event)
        payload = redact_sensitive(
            {
                "event_id": agent_event.event_id,
                "correlation_id": agent_event.correlation_id,
                "event_type": agent_event.type,
                "category": _agent_event_category(agent_event),
                "player": agent_event.player,
                "accepted": result.accepted,
                "reason": result.reason,
            }
        )
        self.logger.info(
            "agent chat event published event_type=%s category=%s player=%s accepted=%s reason=%s",
            payload["event_type"],
            payload["category"],
            payload["player"],
            payload["accepted"],
            payload["reason"],
            extra={
                "agent_event": "chat_event_published",
                "payload": payload,
            },
        )
        return result


def agent_event_from_chat_triggered_event(
    event: ChatTriggeredEvent,
    *,
    metadata: Mapping[str, Any] | None = None,
) -> AgentEvent:
    player_payload: dict[str, str] | None = None
    if event.player is not None:
        player_payload = {"name": event.player}
    cursor: dict[str, Any] = {"event_id": event.event_id}
    if metadata is not None:
        source_payload = metadata.get("source")
        if isinstance(source_payload, Mapping):
            for key in ("path", "offset", "next_offset", "line_hash"):
                value = source_payload.get(key)
                if value is not None:
                    cursor[key] = value
        metadata_player = metadata.get("player")
        if isinstance(metadata_player, Mapping):
            bounded_player = _bounded_player_payload(metadata_player)
            if isinstance(bounded_player, dict):
                player_payload = bounded_player
    return AgentEvent.create(
        event_id=event.event_id,
        correlation_id=event.correlation_id,
        source=event.source,
        type=CHAT_MESSAGE_EVENT,
        created_at=event.detected_at,
        subject=event.player,
        player=event.player,
        cursor=cursor,
        payload={
            "message": event.message,
            "player": player_payload,
            "chat_event_id": event.event_id,
        },
    )


def chat_agent_event_from_websocket_message(raw_message: str | bytes | Mapping[str, Any]) -> AgentEvent:
    payload = _decode_chat_payload(raw_message)
    parsed = chat_event_from_raw_log_payload(payload)
    if parsed is None:
        raise ValueError("raw log line is not a chat message")
    candidate, metadata = parsed
    agent_payload: dict[str, Any] = {
        "message": candidate.message,
        "player": _bounded_player_payload(metadata.get("player")),
        "chat_event_id": candidate.event_id,
    }
    cursor: dict[str, Any] = {"event_id": candidate.event_id}
    source_payload = metadata.get("source")
    if isinstance(source_payload, Mapping):
        for key in ("path", "offset", "next_offset", "line_hash"):
            value = source_payload.get(key)
            if value is not None:
                cursor[key] = value
    return AgentEvent.create(
        event_id=candidate.event_id,
        correlation_id=candidate.correlation_id,
        source=candidate.source,
        type=CHAT_MESSAGE_EVENT,
        created_at=candidate.detected_at,
        subject=candidate.player,
        player=candidate.player,
        cursor=cursor,
        payload=agent_payload,
    )


def raw_chat_agent_event_from_websocket_message(raw_message: str | bytes | Mapping[str, Any]) -> AgentEvent | None:
    payload = _decode_chat_payload(raw_message)
    return RawChatLogClassifier().classify(payload)


def _agent_event_category(event: AgentEvent) -> str | None:
    category = event.payload.get("category")
    if isinstance(category, str) and category:
        return category
    if event.type == CHAT_MESSAGE_EVENT:
        return "player"
    return None


def chat_event_from_websocket_message(raw_message: str | bytes | Mapping[str, Any]) -> ChatTriggeredEvent:
    payload = _decode_chat_payload(raw_message)
    parsed = chat_event_from_raw_log_payload(payload)
    if parsed is None:
        raise ValueError("raw log line is not a chat message")
    event, _metadata = parsed
    return event


def chat_event_from_raw_log_message(
    raw_message: str | bytes | Mapping[str, Any],
    *,
    parser: ChatMessageParser | None = None,
) -> tuple[ChatTriggeredEvent, dict[str, Any]] | None:
    return chat_event_from_raw_log_payload(_decode_chat_payload(raw_message), parser=parser)


def chat_event_from_raw_log_payload(
    payload: Mapping[str, Any],
    *,
    parser: ChatMessageParser | None = None,
) -> tuple[ChatTriggeredEvent, dict[str, Any]] | None:
    source = payload.get("source")
    if source != "server_chat_log":
        return None
    line = payload.get("line")
    path = payload.get("path")
    offset = payload.get("offset")
    if not isinstance(line, str) or not isinstance(path, str) or not isinstance(offset, int):
        raise ValueError("raw chat log payload must include line, path, and offset")

    detected_at = payload.get("detected_at")
    detected_at_float = float(detected_at) if isinstance(detected_at, int | float) else None
    parsed = (parser or ChatMessageParser()).parse(line, path, offset, detected_at=detected_at_float)
    if parsed is None:
        return None

    event = _chat_triggered_event_from_chat_stream_event(parsed)
    metadata = _metadata_from_raw_chat_payload(payload, parsed)
    return event, metadata


def _chat_triggered_event_from_chat_stream_event(event: ChatEvent) -> ChatTriggeredEvent:
    return ChatTriggeredEvent.create(
        player=_player_name(event.player.model_dump(mode="python") if event.player is not None else None),
        message=event.message,
        chat_event_id=event.event_id,
        detected_at=event.detected_at,
    )


def _metadata_from_raw_chat_payload(payload: Mapping[str, Any], event: ChatEvent) -> dict[str, Any]:
    source_payload: dict[str, Any] = {
        "path": payload.get("path", event.source.path),
        "offset": payload.get("offset", event.source.offset),
        "line_hash": payload.get("line_hash", event.source.line_hash),
    }
    next_offset = payload.get("next_offset")
    if isinstance(next_offset, int):
        source_payload["next_offset"] = next_offset

    player_payload: dict[str, str] | None = None
    if event.player is not None:
        player_payload = {}
        if event.player.name:
            player_payload["name"] = event.player.name
        if event.player.userid:
            player_payload["userid"] = event.player.userid

    return {"source": source_payload, "player": player_payload}


def _decode_chat_payload(raw_message: str | bytes | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(raw_message, Mapping):
        return dict(raw_message)
    if isinstance(raw_message, bytes):
        raw_message = raw_message.decode("utf-8")
    decoded = json.loads(raw_message)
    if not isinstance(decoded, Mapping):
        raise ValueError("chat event payload must be an object")
    return dict(decoded)


def _player_name(player: Any) -> str | None:
    if isinstance(player, Mapping):
        name = player.get("name")
        userid = player.get("userid")
        if isinstance(name, str) and name:
            return name
        if isinstance(userid, str) and userid:
            return userid
        return None
    if isinstance(player, str) and player:
        return player
    return None


def _bounded_player_payload(player: Any) -> dict[str, Any] | str | None:
    if isinstance(player, Mapping):
        bounded: dict[str, Any] = {}
        for key in ("name", "userid", "prefab", "role"):
            value = player.get(key)
            if isinstance(value, str) and value:
                bounded[key] = value
        return bounded or None
    if isinstance(player, str) and player:
        return player
    return None
