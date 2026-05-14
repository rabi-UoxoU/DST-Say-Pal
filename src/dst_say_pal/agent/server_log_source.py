from __future__ import annotations

import asyncio
import logging
import urllib.parse
from collections.abc import AsyncIterator, Mapping
from typing import Any

from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.log_events import (
    DEFAULT_MAX_LOG_EXCERPT_LENGTH,
    ServerLogEventProvider,
    ServerLogRecord,
    server_log_record_to_agent_event,
)
from dst_say_pal.agent.plugin_runtime import PluginRuntime
from dst_say_pal.agent.plugins import AgentPluginBase, PluginStatus


class ServerLogSourcePlugin(AgentPluginBase):
    type = "server_log_source"
    name = "server-log-source"

    def __init__(
        self,
        *,
        runtime: PluginRuntime,
        provider: ServerLogEventProvider | None = None,
        poll_interval_seconds: float = 1.0,
        limit: int = 100,
        max_excerpt_length: int = DEFAULT_MAX_LOG_EXCERPT_LENGTH,
        logger: logging.Logger | None = None,
    ) -> None:
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be greater than zero")
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        if max_excerpt_length < 0:
            raise ValueError("max_excerpt_length must be zero or greater")
        super().__init__(plugin_type=self.type, name=self.name)
        self.runtime = runtime
        self.provider = provider or ApiServerLogEventProvider(runtime=runtime, limit=limit)
        self.poll_interval_seconds = poll_interval_seconds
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
            details["provider"] = provider_status()
        return PluginStatus(
            state=self._state,
            details={
                **details,
                "published": self._published,
                "publish_failures": self._publish_failures,
            },
        )

    async def _run(self) -> None:
        try:
            while not self._stop_event.is_set():
                saw_record = False
                try:
                    async for record in self.provider.events():
                        if self._stop_event.is_set():
                            return
                        saw_record = True
                        await self._publish_record(record)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self._record_error("provider_error", exc)
                if not saw_record:
                    await self._sleep_until_stop(self.poll_interval_seconds)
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


class ApiServerLogEventProvider:
    def __init__(self, *, runtime: PluginRuntime, limit: int = 100) -> None:
        self.runtime = runtime
        self.limit = limit
        self.offset = 0
        self.next_offset = 0
        self.last_path: str | None = None

    async def events(self) -> AsyncIterator[ServerLogRecord]:
        client = self.runtime.control_client_factory()
        endpoint = "/server/logs/server?" + urllib.parse.urlencode({"offset": self.next_offset, "limit": self.limit})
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
        lines = body.get("lines")
        if not isinstance(lines, list):
            raise ValueError("server log API response lines must be an array")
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
            yield ServerLogRecord(
                message=line,
                observed_at=float(raw_line["detected_at"]) if isinstance(raw_line.get("detected_at"), int | float) else None,
                event_id=stable_id,
                offset=offset,
                source_name="server-log",
            )

    def status(self) -> dict[str, Any]:
        return {
            "next_offset": self.next_offset,
            "path": self.last_path,
        }
