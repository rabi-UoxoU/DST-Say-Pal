from __future__ import annotations

import asyncio
import json
import logging
import urllib.parse
from collections.abc import AsyncIterator, Mapping
from typing import Any
from urllib.parse import urlparse, urlunparse

from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.log_events import (
    DEFAULT_MAX_LOG_EXCERPT_LENGTH,
    ServerLogEventProvider,
    ServerLogRecord,
    server_log_record_to_agent_event,
)
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import AgentPluginBase, PluginStatus
from dst_say_pal.agent.triggers import ChatWebSocket, ChatWebSocketConnector, default_websocket_connector


SERVER_LOG_STREAM_PATH = "/server/stream/logs/server"


def server_log_websocket_url(api_base_url: str) -> str:
    parsed = urlparse(api_base_url.rstrip("/"))
    if parsed.scheme == "http":
        scheme = "ws"
    elif parsed.scheme == "https":
        scheme = "wss"
    else:
        raise ValueError("api_base_url must use http or https")
    if not parsed.netloc:
        raise ValueError("api_base_url must include a network location")
    return urlunparse((scheme, parsed.netloc, SERVER_LOG_STREAM_PATH, "", "", ""))


class ServerLogSourcePlugin(AgentPluginBase):
    type = "server_log_source"
    name = "server-log-source"

    def __init__(
        self,
        *,
        runtime: PluginRuntime,
        provider: ServerLogEventProvider | None = None,
        api_base_url: str | None = None,
        connector: ChatWebSocketConnector | None = None,
        initial_backoff_seconds: float | None = None,
        max_backoff_seconds: float | None = None,
        poll_interval_seconds: float = 1.0,
        limit: int = 100,
        max_excerpt_length: int = DEFAULT_MAX_LOG_EXCERPT_LENGTH,
        logger: logging.Logger | None = None,
    ) -> None:
        if initial_backoff_seconds is None:
            initial_backoff_seconds = poll_interval_seconds
        if max_backoff_seconds is None:
            max_backoff_seconds = initial_backoff_seconds
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be greater than zero")
        if initial_backoff_seconds <= 0:
            raise ValueError("initial_backoff_seconds must be greater than zero")
        if max_backoff_seconds < initial_backoff_seconds:
            raise ValueError("max_backoff_seconds must be greater than or equal to initial_backoff_seconds")
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        if max_excerpt_length < 0:
            raise ValueError("max_excerpt_length must be zero or greater")
        super().__init__(plugin_type=self.type, name=self.name)
        self.runtime = runtime
        self.provider = provider or WebSocketServerLogEventProvider(
            runtime=runtime,
            api_base_url=api_base_url,
            connector=connector,
        )
        self.poll_interval_seconds = poll_interval_seconds
        self.initial_backoff_seconds = initial_backoff_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.max_excerpt_length = max_excerpt_length
        self.logger = logger or runtime.logger.getChild("server_log_source")
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._state = "idle"
        self._diagnostics: dict[str, Any] = {}
        self._published = 0
        self._publish_failures = 0

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._state = "running"
        self._task = asyncio.create_task(self._run(), name="agent-server-log-source")
        await asyncio.sleep(0)

    async def stop(self) -> None:
        self._stop_event.set()
        task = self._task
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self._task = None
        self._state = "stopped"

    def status(self) -> PluginStatus:
        provider_status = getattr(self.provider, "status", None)
        details = dict(self._diagnostics)
        if callable(provider_status):
            provider_details = provider_status()
            details["provider"] = provider_details
            if isinstance(provider_details, Mapping):
                for key in ("url",):
                    value = provider_details.get(key)
                    if value is not None:
                        details[key] = value
        return PluginStatus(
            state=self._state,
            details={
                **details,
                "published": self._published,
                "publish_failures": self._publish_failures,
            },
        )

    async def _run(self) -> None:
        backoff = self.initial_backoff_seconds
        try:
            while not self._stop_event.is_set():
                saw_record = False
                try:
                    async for record in self.provider.events():
                        if self._stop_event.is_set():
                            return
                        saw_record = True
                        backoff = self.initial_backoff_seconds
                        await self._publish_record(record)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._record_error("provider_error", exc)
                if not self._stop_event.is_set():
                    wait_seconds = backoff if not saw_record else self.initial_backoff_seconds
                    self._diagnostics["reconnect_backoff_seconds"] = wait_seconds
                    await self._sleep_until_stop(wait_seconds)
                    backoff = min(self.max_backoff_seconds, backoff * 2)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive background task boundary
            self._state = "failed"
            self._record_error("background_error", exc)

    async def _publish_record(self, record: ServerLogRecord) -> None:
        event = server_log_record_to_agent_event(record, max_excerpt_length=self.max_excerpt_length)
        result = await self.runtime.publish(event)
        self._diagnostics["last_event_id"] = event.event_id
        self._diagnostics["last_category"] = event.payload.get("category")
        self._diagnostics["last_publish_reason"] = result.reason
        if result.accepted:
            self._published += 1
        else:
            self._publish_failures += 1
            self._diagnostics["last_publish_failure"] = {
                "event_id": event.event_id,
                "event_type": event.type,
                "reason": result.reason,
            }
        self.logger.info(
            "agent server log source published category=%s accepted=%s reason=%s",
            event.payload.get("category"),
            result.accepted,
            result.reason,
            extra={
                "agent_event": "server_log_source_published",
                "payload": redact_sensitive(
                    {
                        "event_id": event.event_id,
                        "correlation_id": event.correlation_id,
                        "event_type": event.type,
                        "category": event.payload.get("category"),
                        "accepted": result.accepted,
                        "reason": result.reason,
                    }
                ),
            },
        )

    async def _sleep_until_stop(self, seconds: float) -> None:
        sleep_task = asyncio.create_task(self.runtime.sleep(seconds))
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            await asyncio.wait({sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleep_task, stop_task):
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

    def _record_error(self, error_type: str, exc: Exception) -> None:
        message = redact_sensitive(str(exc))
        self._diagnostics["last_error"] = {"error_type": error_type, "message": message}
        self.logger.warning("server log source %s: %s", error_type, message)


class WebSocketServerLogEventProvider:
    def __init__(
        self,
        *,
        runtime: PluginRuntime,
        api_base_url: str | None = None,
        connector: ChatWebSocketConnector | None = None,
    ) -> None:
        if api_base_url is None:
            api_base_url = runtime.control_client_factory().base_url
        if not isinstance(api_base_url, str) or not api_base_url.strip():
            raise ValueError("api_base_url must be a non-empty string")
        self.runtime = runtime
        self.api_base_url = api_base_url
        self.url = server_log_websocket_url(api_base_url)
        self.connector = connector or default_websocket_connector
        self.last_path: str | None = None
        self.last_offset: int | None = None
        self._connected = False
        self._received = 0
        self._active_websocket: ChatWebSocket | None = None

    async def events(self) -> AsyncIterator[ServerLogRecord]:
        websocket: ChatWebSocket | None = None
        try:
            websocket = await self.connector(self.url)
            self._active_websocket = websocket
            self._connected = True
            while True:
                payload = _decode_server_log_payload(await websocket.recv())
                path = payload.get("path")
                if isinstance(path, str):
                    self.last_path = path
                record = server_log_record_from_payload(payload)
                self._received += 1
                self.last_offset = record.offset
                yield record
        finally:
            self._connected = False
            if self._active_websocket is websocket:
                self._active_websocket = None
            if websocket is not None:
                await self._close_websocket(websocket)

    async def _close_websocket(self, websocket: ChatWebSocket) -> None:
        try:
            await websocket.close()
        except Exception:
            pass

    def status(self) -> dict[str, Any]:
        return {
            "connected": self._connected,
            "url": self.url,
            "received": self._received,
            "last_offset": self.last_offset,
            "path": self.last_path,
        }


def server_log_record_from_websocket_message(raw_message: str | bytes | Mapping[str, Any]) -> ServerLogRecord:
    return server_log_record_from_payload(_decode_server_log_payload(raw_message))


def server_log_record_from_payload(payload: Mapping[str, Any]) -> ServerLogRecord:
    source = payload.get("source")
    if source != "server_log":
        raise ValueError("server log websocket payload source must be server_log")
    line = payload.get("line")
    offset = payload.get("offset")
    if not isinstance(line, str) or not isinstance(offset, int):
        raise ValueError("server log websocket payload must include line and offset")

    event_id = payload.get("event_id")
    line_hash = payload.get("line_hash")
    stable_id = event_id if isinstance(event_id, str) and event_id else None
    if stable_id is None and isinstance(line_hash, str) and line_hash:
        stable_id = f"server_log_{offset}_{line_hash}"

    detected_at = payload.get("detected_at")
    return ServerLogRecord(
        message=line,
        observed_at=float(detected_at) if isinstance(detected_at, int | float) else None,
        event_id=stable_id,
        offset=offset,
        source_name="server-log",
    )


def _decode_server_log_payload(raw_message: str | bytes | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(raw_message, Mapping):
        return dict(raw_message)
    if isinstance(raw_message, bytes):
        raw_message = raw_message.decode("utf-8")
    decoded = json.loads(raw_message)
    if not isinstance(decoded, Mapping):
        raise ValueError("server log websocket payload must be an object")
    return dict(decoded)


class ApiServerLogEventProvider:
    def __init__(self, *, runtime: PluginRuntime, limit: int = 100) -> None:
        self.runtime = runtime
        self.limit = limit
        self.next_offset = 0
        self.last_path: str | None = None
        self._initialized = False

    async def events(self) -> AsyncIterator[ServerLogRecord]:
        client = self.runtime.control_client_factory()
        if not self._initialized:
            await self._advance_to_latest(client)
            self._initialized = True
            return

        body = await self._read_log_page(client, limit=self.limit)
        for record in self._records_from_body(body):
            yield record

    async def _advance_to_latest(self, client: Any) -> None:
        while True:
            previous_offset = self.next_offset
            body = await self._read_log_page(client, limit=self.limit)
            lines = body.get("lines")
            if not isinstance(lines, list):
                raise ValueError("server log API response lines must be an array")
            if not lines or self.next_offset == previous_offset:
                return

    async def _read_log_page(self, client: Any, *, limit: int) -> Mapping[str, Any]:
        endpoint = "/server/logs/server?" + urllib.parse.urlencode({"offset": self.next_offset, "limit": limit})
        response = await self.runtime.run_blocking(client.request_success, "GET", endpoint)
        body = response.get("body")
        if not isinstance(body, Mapping):
            raise ValueError("server log API response body must be an object")
        source = body.get("source")
        if source != "server_log":
            raise ValueError("server log API response source must be server_log")
        path = body.get("path")
        self.last_path = path if isinstance(path, str) else None
        raw_next_offset = body.get("next_offset")
        if isinstance(raw_next_offset, int) and raw_next_offset >= 0:
            self.next_offset = raw_next_offset
        return body

    def _records_from_body(self, body: Mapping[str, Any]) -> list[ServerLogRecord]:
        lines = body.get("lines")
        if not isinstance(lines, list):
            raise ValueError("server log API response lines must be an array")
        records: list[ServerLogRecord] = []
        for raw_line in lines:
            if not isinstance(raw_line, Mapping):
                continue
            line = raw_line.get("line")
            offset = raw_line.get("offset")
            if not isinstance(line, str) or not isinstance(offset, int):
                continue
            event_id = raw_line.get("event_id")
            line_hash = raw_line.get("line_hash")
            stable_id = event_id if isinstance(event_id, str) and event_id else None
            if stable_id is None and isinstance(line_hash, str) and line_hash:
                stable_id = f"server_log_{offset}_{line_hash}"
            records.append(
                ServerLogRecord(
                    message=line,
                    observed_at=float(raw_line["detected_at"])
                    if isinstance(raw_line.get("detected_at"), int | float)
                    else None,
                    event_id=stable_id,
                    offset=offset,
                    source_name="server-log",
                )
            )
        return records

    def status(self) -> dict[str, Any]:
        return {
            "initialized": self._initialized,
            "next_offset": self.next_offset,
            "path": self.last_path,
        }
