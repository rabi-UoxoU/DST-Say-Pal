from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from typing import Any

from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import AgentPluginBase, PluginStatus
from dst_say_pal.agent.triggers import (
    ChatWebSocket,
    ChatWebSocketConnector,
    chat_websocket_url,
    default_websocket_connector,
    raw_chat_agent_event_from_websocket_message,
)


class ServerChatLogSourcePlugin(AgentPluginBase):
    type = "server_chat_log_source"
    name = "server-chat-log-source"

    def __init__(
        self,
        *,
        runtime: PluginRuntime,
        api_base_url: str,
        connector: ChatWebSocketConnector | None = None,
        initial_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        logger: logging.Logger | None = None,
    ) -> None:
        if initial_backoff_seconds <= 0:
            raise ValueError("initial_backoff_seconds must be greater than zero")
        if max_backoff_seconds < initial_backoff_seconds:
            raise ValueError("max_backoff_seconds must be greater than or equal to initial_backoff_seconds")
        super().__init__(plugin_type=self.type, name=self.name)
        self.runtime = runtime
        self.api_base_url = api_base_url
        self.url = chat_websocket_url(api_base_url)
        self.connector = connector or default_websocket_connector
        self.initial_backoff_seconds = initial_backoff_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.logger = logger or runtime.logger.getChild("server_chat_log_source")
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._active_websocket: ChatWebSocket | None = None
        self._state = "idle"
        self._diagnostics: dict[str, Any] = {"url": self.url}
        self._published = 0
        self._publish_failures = 0
        self._seen_event_ids: set[str] = set()

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self._state = "running"
        self._task = asyncio.create_task(self._run(), name="agent-server-chat-log-source")
        await asyncio.sleep(0)

    async def stop(self) -> None:
        self._stop_event.set()
        websocket = self._active_websocket
        if websocket is not None:
            await self._close_websocket(websocket)
        task = self._task
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self._task = None
        self._state = "stopped"

    def status(self) -> PluginStatus:
        return PluginStatus(
            state=self._state,
            details={
                **self._diagnostics,
                "published": self._published,
                "publish_failures": self._publish_failures,
            },
        )

    async def _run(self) -> None:
        backoff = self.initial_backoff_seconds
        try:
            while not self._stop_event.is_set():
                websocket: ChatWebSocket | None = None
                try:
                    websocket = await self.connector(self.url)
                    self._active_websocket = websocket
                    self._diagnostics["last_connection"] = "connected"
                    await self._receive_events(websocket)
                    backoff = self.initial_backoff_seconds
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if not self._stop_event.is_set():
                        self._record_error("connection_error", exc)
                finally:
                    if self._active_websocket is websocket:
                        self._active_websocket = None
                    if websocket is not None:
                        await self._close_websocket(websocket)

                if not self._stop_event.is_set():
                    self._diagnostics["reconnect_backoff_seconds"] = backoff
                    await self._sleep_until_stop(backoff)
                    backoff = min(self.max_backoff_seconds, backoff * 2)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive background task boundary
            self._state = "failed"
            self._record_error("background_error", exc)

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
                await asyncio.gather(receive_task, stop_task, return_exceptions=True)

            agent_event = raw_chat_agent_event_from_websocket_message(raw_message)
            if agent_event is None:
                continue
            await self._publish_agent_event(agent_event)

    async def _publish_agent_event(self, agent_event: AgentEvent) -> None:
        if agent_event.event_id in self._seen_event_ids:
            self._diagnostics["last_event_id"] = agent_event.event_id
            self._diagnostics["last_publish_reason"] = "duplicate_seen"
            return
        result = await self.runtime.publish(agent_event)
        self._diagnostics["last_event_id"] = agent_event.event_id
        self._diagnostics["last_event_type"] = agent_event.type
        self._diagnostics["last_publish_reason"] = result.reason
        if result.accepted:
            self._published += 1
            self._seen_event_ids.add(agent_event.event_id)
        else:
            self._publish_failures += 1
            self._diagnostics["last_publish_failure"] = {
                "event_id": agent_event.event_id,
                "event_type": agent_event.type,
                "reason": result.reason,
            }
        payload = redact_sensitive(
            {
                "event_id": agent_event.event_id,
                "correlation_id": agent_event.correlation_id,
                "event_type": agent_event.type,
                "category": "player" if agent_event.type == CHAT_MESSAGE_EVENT else agent_event.payload.get("category"),
                "player": agent_event.player,
                "accepted": result.accepted,
                "reason": result.reason,
            }
        )
        self.logger.info(
            "agent server chat log source published event_type=%s category=%s accepted=%s reason=%s",
            payload["event_type"],
            payload["category"],
            payload["accepted"],
            payload["reason"],
            extra={"agent_event": "server_chat_log_source_published", "payload": payload},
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
                    with suppress(asyncio.CancelledError):
                        await task

    async def _close_websocket(self, websocket: ChatWebSocket) -> None:
        try:
            await websocket.close()
        except Exception:
            self.logger.debug("server chat log websocket close failed", exc_info=True)

    def _record_error(self, error_type: str, exc: Exception) -> None:
        message = redact_sensitive(str(exc))
        self._diagnostics["last_error"] = {"error_type": error_type, "message": message}
        self.logger.warning("server chat log source %s: %s", error_type, message)
