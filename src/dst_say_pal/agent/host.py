from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any
from typing import Protocol

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy
from dst_say_pal.agent.config import AgentHostConfig
from dst_say_pal.agent.context import ContextWindow, redact_sensitive
from dst_say_pal.agent.decision import MalformedDecisionError, ModelDecisionProvider
from dst_say_pal.agent.events import CandidateEvent
from dst_say_pal.agent.executor import ControlClientActionExecutor, MCPActionExecutor, dry_run_result
from dst_say_pal.agent.policy import AgentPolicy
from dst_say_pal.agent.plugins import AgentPlugin, PluginStatus
from dst_say_pal.agent.state import InMemoryAgentState, JsonFileAgentState


EventSink = Callable[[CandidateEvent], Awaitable[dict[str, object]] | dict[str, object] | None]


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
        decision_provider: ModelDecisionProvider,
        executor: MCPActionExecutor | None = None,
        policy: AgentPolicy | None = None,
        state: InMemoryAgentState | None = None,
        context_window: ContextWindow | None = None,
        triggers: Sequence[AgentTrigger] = (),
        event_bus: AgentEventBus | None = None,
        plugins: Sequence[AgentPlugin] = (),
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config or AgentHostConfig()
        self.decision_provider = decision_provider
        self.executor = executor or ControlClientActionExecutor()
        self.policy = policy or AgentPolicy(self.config.to_policy_config())
        self.state = state or (
            JsonFileAgentState.load(self.config.state_path)
            if self.config.state_path is not None
            else InMemoryAgentState()
        )
        self.context_window = context_window
        self.triggers = tuple(triggers)
        self.plugins = tuple(plugins) if plugins else tuple(getattr(event_bus, "plugins", ()))
        if event_bus is not None and plugins:
            event_bus.plugins = self.plugins
        self.event_bus = event_bus or AgentEventBus(
            plugins=self.plugins,
            state=self.state,
            config=AgentEventBusConfig(
                max_queue_size=self.config.event_queue_size,
                overflow_policy=EventOverflowPolicy(self.config.event_overflow_policy),
                plugin_timeout_seconds=self.config.plugin_timeout_seconds,
                drain_on_shutdown=self.config.drain_event_bus_on_shutdown,
            ),
            context_window=self.context_window,
            policy=self.policy,
            executor=self.executor,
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

    async def submit_event(
        self,
        event: CandidateEvent,
        *,
        context: Mapping[str, object] | None = None,
    ) -> dict[str, object]:
        return self.process_event(event, context=context)

    def process_event(
        self,
        event: CandidateEvent,
        *,
        context: Mapping[str, object] | None = None,
    ) -> dict[str, object]:
        request_context = context
        if self.context_window is not None:
            self.context_window.record_event(event)
            request_context = self.context_window.build(context)

        outcome = run_agent_pipeline(
            event,
            decision_provider=self.decision_provider,
            executor=self.executor,
            policy=self.policy,
            state=self.state,
            context=request_context,
            logger=self.logger,
        )
        if self.context_window is not None:
            self.context_window.record_audit(
                correlation_id=event.correlation_id,
                event_id=event.event_id,
                stage=str(outcome.get("status", "unknown")),
                outcome=outcome,
            )
        return outcome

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

def run_agent_pipeline(
    event: CandidateEvent,
    *,
    decision_provider: ModelDecisionProvider,
    executor: MCPActionExecutor,
    policy: AgentPolicy,
    state: InMemoryAgentState,
    context: Mapping[str, object] | None = None,
    logger: logging.Logger | None = None,
) -> dict[str, object]:
    audit_logger = logger or logging.getLogger("dst_say_pal.agent.host")
    _log_structured(
        audit_logger,
        "candidate_event",
        event.correlation_id,
        event.event_id,
        {"event": event.to_dict()},
    )
    event_policy = policy.evaluate_event(event, state)
    if not event_policy.allowed:
        outcome = {
            "status": "denied",
            "event": event.to_dict(),
            "policy": _policy_to_dict(event_policy, event.correlation_id),
        }
        _record_audit(state, audit_logger, event, "event_policy", outcome)
        return outcome

    state.mark_processed(event.event_id, cursor_name=event.source)
    _log_structured(
        audit_logger,
        "policy_outcome",
        event.correlation_id,
        event.event_id,
        {"stage": "event_policy", "policy": _policy_to_dict(event_policy, event.correlation_id)},
    )
    try:
        decision = decision_provider.decide(
            event,
            context=context or {},
            allowed_actions=policy.allowed_actions,
        )
    except MalformedDecisionError as exc:
        outcome = {
            "status": "rejected",
            "event": event.to_dict(),
            "error": {
                "correlation_id": event.correlation_id,
                "operation": "parse_model_decision",
                "category": "validation",
                "error_type": "malformed_decision",
                "message": str(exc),
            },
        }
        _record_audit(state, audit_logger, event, "decision", outcome)
        return outcome

    _log_structured(
        audit_logger,
        "model_decision",
        event.correlation_id,
        event.event_id,
        {"decision": _decision_to_dict(decision, event.correlation_id)},
    )
    decision_policy = policy.evaluate_decision(event, decision, state)
    _log_structured(
        audit_logger,
        "policy_outcome",
        event.correlation_id,
        event.event_id,
        {"stage": "decision_policy", "policy": _policy_to_dict(decision_policy, event.correlation_id)},
    )
    if not decision_policy.allowed:
        outcome = {
            "status": "denied",
            "event": event.to_dict(),
            "decision": _decision_to_dict(decision, event.correlation_id),
            "policy": _policy_to_dict(decision_policy, event.correlation_id),
        }
        _record_audit(state, audit_logger, event, "decision_policy", outcome)
        return outcome

    if not decision.has_action:
        outcome = {
            "status": "no_action",
            "event": event.to_dict(),
            "decision": _decision_to_dict(decision, event.correlation_id),
            "policy": _policy_to_dict(decision_policy, event.correlation_id),
        }
        _record_audit(state, audit_logger, event, "decision", outcome)
        return outcome

    if decision_policy.dry_run:
        execution_result = dry_run_result(decision.action_name or "", decision.action_arguments)
    else:
        execution_result = executor.execute(decision.action_name or "", decision.action_arguments)

    if execution_result.ok:
        policy.mark_action_cooldown(event, decision, state)
    outcome = {
        "status": "executed" if execution_result.ok else "execution_failed",
        "event": event.to_dict(),
        "decision": _decision_to_dict(decision, event.correlation_id),
        "policy": _policy_to_dict(decision_policy, event.correlation_id),
        "execution": _execution_to_dict(execution_result, event.correlation_id),
    }
    _record_audit(state, audit_logger, event, "execution", outcome)
    return outcome


def _decision_to_dict(decision: object, correlation_id: str) -> dict[str, object]:
    action_name = getattr(decision, "action_name", None)
    action_arguments = getattr(decision, "action_arguments", {})
    rationale = getattr(decision, "rationale", None)
    return {
        "correlation_id": correlation_id,
        "action_name": action_name,
        "action_arguments": dict(action_arguments),
        "rationale": rationale,
    }


def _policy_to_dict(policy_outcome: object, correlation_id: str) -> dict[str, object]:
    payload = policy_outcome.to_dict()
    payload["correlation_id"] = correlation_id
    return payload


def _execution_to_dict(execution_result: object, correlation_id: str) -> dict[str, object]:
    payload = execution_result.to_dict()
    payload["correlation_id"] = correlation_id
    return payload


def _record_audit(
    state: InMemoryAgentState,
    logger: logging.Logger,
    event: CandidateEvent,
    stage: str,
    outcome: Mapping[str, object],
) -> None:
    safe_outcome = redact_sensitive(outcome)
    state.record_audit(
        correlation_id=event.correlation_id,
        event_id=event.event_id,
        stage=stage,
        outcome=safe_outcome,
    )
    _log_structured(
        logger,
        "audit_record",
        event.correlation_id,
        event.event_id,
        {"stage": stage, "outcome": safe_outcome},
    )


def _log_structured(
    logger: logging.Logger,
    event_name: str,
    correlation_id: str,
    event_id: str,
    payload: Mapping[str, object],
) -> None:
    safe_payload = redact_sensitive(payload)
    logger.info(
        "agent %s",
        event_name,
        extra={
            "agent_event": event_name,
            "correlation_id": correlation_id,
            "event_id": event_id,
            "payload": safe_payload,
        },
    )
