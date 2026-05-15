from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any
from typing import Protocol

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy, EventPublishResult
from dst_say_pal.agent.config import AgentHostConfig
from dst_say_pal.agent.context import ContextWindow
from dst_say_pal.agent.event_model import AgentEvent, agent_event_from_candidate
from dst_say_pal.agent.events import CandidateEvent
from dst_say_pal.agent.plugins_core import AgentPlugin, PluginStatus
from dst_say_pal.agent.state import InMemoryAgentState


TriggerEvent = AgentEvent | CandidateEvent
EventSink = Callable[[TriggerEvent], Awaitable[EventPublishResult] | EventPublishResult | None]


class AgentTrigger(Protocol):
    async def start(self, emit: EventSink) -> None: ...

    async def stop(self) -> None: ...


class AgentEventSource(Protocol):
    async def start(self) -> None: ...

    async def stop(self) -> None: ...


class AgentHost:
    def __init__(
        self,
        *,
        config: AgentHostConfig | None = None,
        state: InMemoryAgentState | None = None,
        context_window: ContextWindow | None = None,
        triggers: Sequence[AgentTrigger] = (),
        event_bus: AgentEventBus | None = None,
        plugins: Sequence[AgentPlugin] = (),
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config or AgentHostConfig()
        self.state = state or InMemoryAgentState()
        self.context_window = context_window
        self.triggers = tuple(triggers)
        self.plugins = tuple(plugins) if plugins else tuple(getattr(event_bus, "plugins", ()))
        if event_bus is not None and plugins:
            event_bus.plugins = self.plugins
        message_bus_config = self.config.message_bus
        self.event_bus = event_bus or AgentEventBus(
            plugins=self.plugins,
            state=self.state,
            config=AgentEventBusConfig(
                max_queue_size=message_bus_config.queue_size,
                overflow_policy=EventOverflowPolicy(message_bus_config.overflow_policy),
                plugin_timeout_seconds=message_bus_config.plugin_timeout_seconds,
                drain_on_shutdown=message_bus_config.drain_on_shutdown,
            ),
            context_window=self.context_window,
        )
        self.logger = logger or logging.getLogger("dst_say_pal.agent.host")
        self._tasks: list[asyncio.Task[None]] = []
        self._started_plugins: list[AgentPlugin] = []
        self._started = False
        self._stopping = False

    @property
    def started(self) -> bool:
        return self._started

    async def start(self) -> None:
        if self._started:
            return

        self._stopping = False
        try:
            await self.event_bus.start()
            for plugin in self.plugins:
                await plugin.start()
                self._started_plugins.append(plugin)
            self._started = True
            for trigger in self.triggers:
                task = asyncio.create_task(self._run_trigger(trigger))
                self._tasks.append(task)

            if self._tasks:
                await asyncio.sleep(0)
                failed = next((task for task in self._tasks if task.done() and task.exception() is not None), None)
                if failed is not None:
                    exc = failed.exception()
                    await self.shutdown()
                    if exc is not None:
                        raise exc
        except Exception:
            await self._cleanup_failed_start()
            raise

    async def _cleanup_failed_start(self) -> None:
        self._stopping = True
        for plugin in reversed(self._started_plugins):
            try:
                await plugin.stop()
            except Exception:
                self.logger.exception("agent plugin stop failed during startup cleanup")
        self._started_plugins.clear()
        try:
            await self.event_bus.shutdown()
        finally:
            self.state.flush()
            self._started = False
            self._stopping = False

    async def shutdown(self) -> None:
        if not self._started and not self._tasks and not self._started_plugins:
            return

        self._stopping = True
        for trigger in self.triggers:
            try:
                await trigger.stop()
            except Exception:
                self.logger.exception("agent trigger stop failed")

        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        for plugin in reversed(self._started_plugins):
            try:
                await plugin.stop()
            except Exception:
                self.logger.exception("agent plugin stop failed")
        self._started_plugins.clear()
        await self.event_bus.shutdown()
        self._tasks.clear()
        self.state.flush()
        self._started = False
        self._stopping = False

    async def run_until_cancelled(self) -> None:
        await self.start()
        try:
            while True:
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            await self.shutdown()
            raise

    async def submit_event(self, event: TriggerEvent) -> EventPublishResult:
        return await self.event_bus.publish(_agent_event_from_trigger_event(event))

    def status(self) -> dict[str, object]:
        context_snapshot: dict[str, object] | None = None
        if self.context_window is not None:
            built_context = self.context_window.build()
            context_snapshot = {
                "recent_chat_count": len(built_context["recent_chat"]),
                "recent_observation_count": len(built_context["recent_observations"]),
                "recent_audit_count": len(built_context["recent_audit"]),
            }
        return {
            "status": "running" if self._started else "ready",
            "mode": "long-running",
            "implementation": "host",
            "trigger_count": len(self.triggers),
            "active_trigger_count": sum(1 for task in self._tasks if not task.done()),
            "event_bus": self.event_bus.status(),
            "plugins": [self._plugin_status(plugin) for plugin in self.plugins],
            "config": self.config.to_safe_dict(),
            "state": self.state.snapshot(),
            "context": context_snapshot,
        }

    def _plugin_status(self, plugin: AgentPlugin) -> dict[str, Any]:
        status = plugin.status()
        if not isinstance(status, PluginStatus):
            status = PluginStatus(state="unknown", details={"raw": status})
        return {
            "type": getattr(plugin, "type", type(plugin).__name__),
            "name": getattr(plugin, "name", type(plugin).__name__),
            **status.to_dict(),
        }

    async def _run_trigger(self, trigger: AgentTrigger) -> None:
        try:
            await trigger.start(self.submit_event)
        except asyncio.CancelledError:
            raise
        except Exception:
            if not self._stopping:
                self.logger.exception("agent trigger failed")
            raise


def _agent_event_from_trigger_event(event: TriggerEvent) -> AgentEvent:
    if isinstance(event, AgentEvent):
        return event
    return agent_event_from_candidate(event)
