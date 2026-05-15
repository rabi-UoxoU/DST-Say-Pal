from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from dst_say_pal.agent.context import ContextWindow, redact_sensitive
from dst_say_pal.agent.decision import ModelDecision
from dst_say_pal.agent.event_model import AgentEvent, candidate_event_from_agent
from dst_say_pal.agent.events import CandidateEvent
from dst_say_pal.agent.executor import ControlClientActionExecutor, MCPActionExecutor, dry_run_result
from dst_say_pal.agent.policy import AgentPolicy
from dst_say_pal.agent.plugins_core import (
    AgentPlugin,
    EmitEvent,
    MalformedPluginResultError,
    PluginContext,
    ProposedAction,
    plugin_subscribes_to,
    serialize_plugin_result,
    validate_plugin_result,
)
from dst_say_pal.agent.state import InMemoryAgentState


class EventOverflowPolicy(StrEnum):
    REJECT = "reject"
    DROP_OLDEST = "drop_oldest"
    DROP_NEWEST = "drop_newest"


@dataclass(frozen=True, slots=True)
class AgentEventBusConfig:
    max_queue_size: int = 100
    overflow_policy: EventOverflowPolicy = EventOverflowPolicy.REJECT
    plugin_timeout_seconds: float = 5.0
    drain_on_shutdown: bool = True

    def __post_init__(self) -> None:
        if self.max_queue_size < 1:
            raise ValueError("max_queue_size must be one or greater")
        if self.plugin_timeout_seconds <= 0:
            raise ValueError("plugin_timeout_seconds must be greater than zero")


@dataclass(frozen=True, slots=True)
class EventPublishResult:
    accepted: bool
    event_id: str
    reason: str
    dropped_event_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "event_id": self.event_id,
            "reason": self.reason,
            "dropped_event_id": self.dropped_event_id,
        }


@dataclass(slots=True)
class AgentEventBusMetrics:
    published: int = 0
    queued: int = 0
    processed: int = 0
    dispatched: int = 0
    rejected: int = 0
    dropped: int = 0
    duplicate_dropped: int = 0
    dispatch_errors: int = 0
    plugin_errors: int = 0
    action_proposals: int = 0
    executed: int = 0
    execution_failed: int = 0
    emitted_events: int = 0

    def to_dict(self) -> dict[str, int]:
        return {
            "published": self.published,
            "queued": self.queued,
            "processed": self.processed,
            "dispatched": self.dispatched,
            "rejected": self.rejected,
            "dropped": self.dropped,
            "duplicate_dropped": self.duplicate_dropped,
            "dispatch_errors": self.dispatch_errors,
            "plugin_errors": self.plugin_errors,
            "action_proposals": self.action_proposals,
            "executed": self.executed,
            "execution_failed": self.execution_failed,
            "emitted_events": self.emitted_events,
        }


ContextFactory = Callable[[AgentEvent], Mapping[str, Any]]


class AgentEventBus:
    def __init__(
        self,
        *,
        plugins: Sequence[AgentPlugin] = (),
        state: InMemoryAgentState | None = None,
        config: AgentEventBusConfig | None = None,
        context_factory: ContextFactory | None = None,
        context_window: ContextWindow | None = None,
        policy: AgentPolicy | None = None,
        executor: MCPActionExecutor | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.plugins = tuple(plugins)
        self.state = state or InMemoryAgentState()
        self.config = config or AgentEventBusConfig()
        self.context_factory = context_factory or (lambda _event: {})
        self.context_window = context_window
        self.policy = policy or AgentPolicy()
        self.executor = executor or ControlClientActionExecutor()
        self.logger = logger or logging.getLogger("dst_say_pal.agent.bus")
        self.metrics = AgentEventBusMetrics()
        self._queue: asyncio.Queue[AgentEvent] = asyncio.Queue(maxsize=self.config.max_queue_size)
        self._accepted_event_ids: set[str] = set()
        self._dispatch_task: asyncio.Task[None] | None = None
        self._accepting = True
        self._stopping = False

    @property
    def started(self) -> bool:
        return self._dispatch_task is not None and not self._dispatch_task.done()

    async def start(self) -> None:
        if self.started:
            return
        self._accepting = True
        self._stopping = False
        self._dispatch_task = asyncio.create_task(self._dispatch_loop())
        await asyncio.sleep(0)

    async def shutdown(self) -> None:
        self._stopping = True
        if self.config.drain_on_shutdown:
            if self._dispatch_task is None:
                self._discard_pending_events("shutdown_before_start")
            else:
                await self._queue.join()
            self._accepting = False
        else:
            self._accepting = False

        if self._dispatch_task is not None:
            self._dispatch_task.cancel()
            await asyncio.gather(self._dispatch_task, return_exceptions=True)
            self._dispatch_task = None
        self.state.flush()
        self._stopping = False

    def _discard_pending_events(self, reason: str) -> None:
        while not self._queue.empty():
            event = self._queue.get_nowait()
            self._accepted_event_ids.discard(event.event_id)
            self.metrics.dropped += 1
            self.state.record_audit(
                correlation_id=event.correlation_id,
                event_id=event.event_id,
                stage="event_bus_shutdown",
                outcome={"status": "dropped", "reason": reason},
            )
            self._queue.task_done()
        self.metrics.queued = 0

    async def publish(self, event: AgentEvent) -> EventPublishResult:
        if not self._accepting:
            self.metrics.rejected += 1
            return EventPublishResult(False, event.event_id, "not_accepting")

        if self.state.has_processed(event.event_id) or event.event_id in self._accepted_event_ids:
            self.metrics.duplicate_dropped += 1
            self.metrics.dropped += 1
            return EventPublishResult(False, event.event_id, "duplicate")

        if self._queue.full():
            overflow_result = self._handle_overflow(event)
            if overflow_result is not None:
                return overflow_result

        self._accepted_event_ids.add(event.event_id)
        self._queue.put_nowait(event)
        self.metrics.published += 1
        self.metrics.queued = self._queue.qsize()
        return EventPublishResult(True, event.event_id, "queued")

    def status(self) -> dict[str, Any]:
        metrics = self.metrics.to_dict()
        metrics["queued"] = self._queue.qsize()
        return {
            "status": "running" if self.started else "stopped",
            "accepting": self._accepting,
            "plugin_count": len(self.plugins),
            "config": {
                "max_queue_size": self.config.max_queue_size,
                "overflow_policy": self.config.overflow_policy.value,
                "plugin_timeout_seconds": self.config.plugin_timeout_seconds,
                "drain_on_shutdown": self.config.drain_on_shutdown,
            },
            "metrics": metrics,
        }

    def _handle_overflow(self, event: AgentEvent) -> EventPublishResult | None:
        if self.config.overflow_policy == EventOverflowPolicy.REJECT:
            self.metrics.rejected += 1
            return EventPublishResult(False, event.event_id, "queue_full")

        if self.config.overflow_policy == EventOverflowPolicy.DROP_NEWEST:
            self.metrics.dropped += 1
            return EventPublishResult(False, event.event_id, "dropped_newest")

        dropped = self._queue.get_nowait()
        self._queue.task_done()
        self._accepted_event_ids.discard(dropped.event_id)
        self.metrics.dropped += 1
        self.state.record_audit(
            correlation_id=dropped.correlation_id,
            event_id=dropped.event_id,
            stage="event_bus_overflow",
            outcome={
                "status": "dropped",
                "reason": "drop_oldest",
                "replacement_event_id": event.event_id,
            },
        )
        return None

    async def _dispatch_loop(self) -> None:
        while True:
            event = await self._queue.get()
            try:
                await self._dispatch_event(event)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.metrics.dispatch_errors += 1
                if not self._stopping:
                    self.logger.exception("agent event dispatch failed")
                self.state.record_audit(
                    correlation_id=event.correlation_id,
                    event_id=event.event_id,
                    stage="event_bus_dispatch",
                    outcome={
                        "status": "error",
                        "error_type": type(exc).__name__,
                    },
                )
            finally:
                self._accepted_event_ids.discard(event.event_id)
                self.metrics.queued = self._queue.qsize()
                self._queue.task_done()

    async def _dispatch_event(self, event: AgentEvent) -> None:
        matching_plugins = [plugin for plugin in self.plugins if plugin_subscribes_to(plugin, event.type)]
        self.state.mark_processed(event.event_id, cursor_name=event.source)
        if self.context_window is not None:
            self.context_window.record_agent_event(event)
        self.metrics.processed += 1
        self.state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="event_bus_event",
            outcome={
                "status": "accepted",
                "event_type": event.type,
                "plugin_count": len(matching_plugins),
            },
        )

        for plugin in matching_plugins:
            await self._dispatch_to_plugin(plugin, event)

    async def _dispatch_to_plugin(self, plugin: AgentPlugin, event: AgentEvent) -> None:
        plugin_name = getattr(plugin, "name", type(plugin).__name__)
        plugin_context = PluginContext(
            correlation_id=event.correlation_id,
            context=self._plugin_context_payload(event),
            state=self.state.snapshot(),
            metadata={"plugin_timeout_seconds": self.config.plugin_timeout_seconds},
        )
        self._log_info(
            "plugin_dispatch_started",
            event,
            {
                "plugin_name": plugin_name,
                "event_type": event.type,
            },
        )
        try:
            raw_result = await asyncio.wait_for(
                plugin.on_message(event, plugin_context),
                timeout=self.config.plugin_timeout_seconds,
            )
            result = validate_plugin_result(raw_result)
            serialized = serialize_plugin_result(result)
        except (asyncio.TimeoutError, MalformedPluginResultError, Exception) as exc:
            self.metrics.plugin_errors += 1
            self._log_info(
                "plugin_dispatch_error",
                event,
                {
                    "plugin_name": plugin_name,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                },
            )
            self.state.record_audit(
                correlation_id=event.correlation_id,
                event_id=event.event_id,
                stage="plugin_dispatch",
                outcome=redact_sensitive({
                    "status": "error",
                    "plugin_name": plugin_name,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                }),
            )
            self._record_plugin_context(
                event,
                plugin_name,
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                },
            )
            return

        self.metrics.dispatched += 1
        if isinstance(result, ProposedAction):
            self.metrics.action_proposals += 1
            self._log_info(
                "plugin_dispatch_completed",
                event,
                {
                    "plugin_name": plugin_name,
                    "result_type": serialized.get("result_type"),
                },
            )
            self._handle_proposed_action(plugin_name, event, result, serialized)
            return
        if isinstance(result, EmitEvent):
            self.metrics.emitted_events += 1
            await self.publish(result.event)

        self.state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="plugin_dispatch",
            outcome=redact_sensitive({
                "status": "ok",
                "plugin_name": plugin_name,
                "result": serialized,
            }),
        )
        self._log_info(
            "plugin_dispatch_completed",
            event,
            {
                "plugin_name": plugin_name,
                "result_type": serialized.get("result_type"),
            },
        )
        self._record_plugin_context(event, plugin_name, {"status": "ok", "result": serialized})

    def _handle_proposed_action(
        self,
        plugin_name: str,
        event: AgentEvent,
        result: ProposedAction,
        serialized: Mapping[str, Any],
    ) -> None:
        candidate_event = candidate_event_for_policy(event)
        decision = ModelDecision(
            action_name=result.action_name,
            action_arguments=dict(result.arguments),
            rationale=result.rationale,
        )
        policy_outcome = self.policy.evaluate_decision(candidate_event, decision, self.state)
        if not policy_outcome.allowed:
            self._log_info(
                "plugin_action_denied",
                event,
                {
                    "plugin_name": plugin_name,
                    "action_name": result.action_name,
                    "policy_reason": policy_outcome.reason,
                    "dry_run": policy_outcome.dry_run,
                },
            )
            self.state.record_audit(
                correlation_id=event.correlation_id,
                event_id=event.event_id,
                stage="plugin_action",
                outcome=redact_sensitive({
                    "status": "denied",
                    "plugin_name": plugin_name,
                    "result": dict(serialized),
                    "policy": policy_outcome.to_dict(),
                }),
            )
            self._record_plugin_context(event, plugin_name, {"status": "denied", "result": serialized})
            return

        if policy_outcome.dry_run:
            execution_result = dry_run_result(result.action_name, result.arguments)
        else:
            execution_result = self.executor.execute(result.action_name, result.arguments)

        if execution_result.ok:
            self.metrics.executed += 1
            self.policy.mark_action_cooldown(candidate_event, decision, self.state)
        else:
            self.metrics.execution_failed += 1

        self._log_info(
            "plugin_action_completed",
            event,
            {
                "plugin_name": plugin_name,
                "action_name": result.action_name,
                "policy_reason": policy_outcome.reason,
                "execution_ok": execution_result.ok,
                "dry_run": execution_result.dry_run,
            },
        )

        self.state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="plugin_action",
            outcome=redact_sensitive({
                "status": "executed" if execution_result.ok else "execution_failed",
                "plugin_name": plugin_name,
                "result": dict(serialized),
                "policy": policy_outcome.to_dict(),
                "execution": execution_result.to_dict(),
            }),
        )
        self._record_plugin_context(
            event,
            plugin_name,
            {
                "status": "executed" if execution_result.ok else "execution_failed",
                "result": serialized,
            },
        )

    def _plugin_context_payload(self, event: AgentEvent) -> Mapping[str, Any]:
        extra = dict(self.context_factory(event))
        if self.context_window is None:
            return redact_sensitive(extra)
        return self.context_window.build(extra)

    def _record_plugin_context(self, event: AgentEvent, plugin_name: str, outcome: Mapping[str, Any]) -> None:
        if self.context_window is not None:
            self.context_window.record_plugin_outcome(
                correlation_id=event.correlation_id,
                event_id=event.event_id,
                plugin_name=plugin_name,
                outcome=redact_sensitive(outcome),
            )

    def _log_info(self, event_name: str, event: AgentEvent, payload: Mapping[str, Any]) -> None:
        redacted_payload = redact_sensitive(payload)
        self.logger.info(
            "agent event bus %s event_type=%s plugin=%s action=%s",
            event_name,
            event.type,
            redacted_payload.get("plugin_name"),
            redacted_payload.get("action_name"),
            extra={
                "agent_event": event_name,
                "correlation_id": event.correlation_id,
                "event_id": event.event_id,
                "event_type": event.type,
                "payload": redacted_payload,
            },
        )


def candidate_event_for_policy(event: AgentEvent) -> CandidateEvent:
    try:
        return candidate_event_from_agent(event)
    except ValueError:
        message = event.payload.get("message")
        if not isinstance(message, str):
            message = event.payload.get("message_excerpt")
        return CandidateEvent(
            event_id=event.event_id,
            correlation_id=event.correlation_id,
            source=event.source,  # type: ignore[arg-type]
            type=event.type,  # type: ignore[arg-type]
            detected_at=event.created_at,
            player=event.player,
            message=message if isinstance(message, str) else None,
            observations=(),
        )
