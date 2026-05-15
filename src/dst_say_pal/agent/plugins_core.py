from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol, TypeAlias

from dst_say_pal.agent.event_model import AgentEvent, bound_agent_event_payload


WILDCARD_SUBSCRIPTION = "*"


class PluginResultType(StrEnum):
    NO_ACTION = "no_action"
    AUDIT_ONLY = "audit_only"
    PROPOSED_ACTION = "proposed_action"
    EMIT_EVENT = "emit_event"


class MalformedPluginResultError(ValueError):
    """Raised when a plugin result cannot be safely interpreted."""


@dataclass(frozen=True, slots=True)
class PluginStatus:
    state: str = "idle"
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "state": self.state,
            "details": dict(self.details),
        }


@dataclass(frozen=True, slots=True)
class PluginContext:
    correlation_id: str
    context: Mapping[str, Any] = field(default_factory=dict)
    state: Mapping[str, Any] = field(default_factory=dict)
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "correlation_id": self.correlation_id,
            "context": dict(self.context),
            "state": dict(self.state),
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True, slots=True)
class NoAction:
    reason: str

    @property
    def result_type(self) -> PluginResultType:
        return PluginResultType.NO_ACTION


@dataclass(frozen=True, slots=True)
class AuditOnly:
    payload: Mapping[str, Any]
    severity: str = "info"

    @property
    def result_type(self) -> PluginResultType:
        return PluginResultType.AUDIT_ONLY


@dataclass(frozen=True, slots=True)
class ProposedAction:
    action_name: str
    arguments: Mapping[str, Any] = field(default_factory=dict)
    rationale: str | None = None

    @property
    def result_type(self) -> PluginResultType:
        return PluginResultType.PROPOSED_ACTION


@dataclass(frozen=True, slots=True)
class EmitEvent:
    event: AgentEvent

    @property
    def result_type(self) -> PluginResultType:
        return PluginResultType.EMIT_EVENT


PluginResult: TypeAlias = NoAction | AuditOnly | ProposedAction | EmitEvent


class AgentPlugin(Protocol):
    type: str
    name: str
    subscriptions: frozenset[str]

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    def status(self) -> PluginStatus: ...

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginResult: ...


class AgentPluginBase:
    type = "agent_plugin"
    name = "agent_plugin"
    subscriptions: frozenset[str] = frozenset()

    def __init__(
        self,
        *,
        plugin_type: str | None = None,
        name: str | None = None,
        subscriptions: frozenset[str] | None = None,
    ) -> None:
        if plugin_type is not None:
            self.type = plugin_type
        if name is not None:
            self.name = name
        if subscriptions is not None:
            self.subscriptions = subscriptions

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    def status(self) -> PluginStatus:
        return PluginStatus(state="idle")

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginResult:
        return NoAction(reason="no_message_handler")


def plugin_subscribes_to(plugin: AgentPlugin, event_type: str) -> bool:
    return subscriptions_match(plugin.subscriptions, event_type)


def subscriptions_match(subscriptions: frozenset[str], event_type: str) -> bool:
    if WILDCARD_SUBSCRIPTION in subscriptions:
        return True
    if event_type in subscriptions:
        return True
    for subscription in subscriptions:
        if subscription.endswith(".*") and event_type.startswith(subscription[:-1]):
            return True
    return False


def validate_plugin_result(result: object) -> PluginResult:
    if isinstance(result, NoAction):
        if not isinstance(result.reason, str) or not result.reason.strip():
            raise MalformedPluginResultError("NoAction.reason must be a non-empty string")
        return result

    if isinstance(result, AuditOnly):
        if not isinstance(result.payload, Mapping):
            raise MalformedPluginResultError("AuditOnly.payload must be an object")
        if not isinstance(result.severity, str) or not result.severity.strip():
            raise MalformedPluginResultError("AuditOnly.severity must be a non-empty string")
        return result

    if isinstance(result, ProposedAction):
        if not isinstance(result.action_name, str) or not result.action_name.strip():
            raise MalformedPluginResultError("ProposedAction.action_name must be a non-empty string")
        if not isinstance(result.arguments, Mapping):
            raise MalformedPluginResultError("ProposedAction.arguments must be an object")
        if not all(isinstance(key, str) for key in result.arguments):
            raise MalformedPluginResultError("ProposedAction.arguments keys must be strings")
        if result.rationale is not None and not isinstance(result.rationale, str):
            raise MalformedPluginResultError("ProposedAction.rationale must be a string")
        return result

    if isinstance(result, EmitEvent):
        if not isinstance(result.event, AgentEvent):
            raise MalformedPluginResultError("EmitEvent.event must be an AgentEvent")
        return result

    raise MalformedPluginResultError(f"unsupported plugin result type: {type(result).__name__}")


def serialize_plugin_result(result: object) -> dict[str, Any]:
    validated = validate_plugin_result(result)
    if isinstance(validated, NoAction):
        return {
            "result_type": PluginResultType.NO_ACTION.value,
            "reason": validated.reason,
        }
    if isinstance(validated, AuditOnly):
        return {
            "result_type": PluginResultType.AUDIT_ONLY.value,
            "severity": validated.severity,
            "payload": bound_agent_event_payload(validated.payload),
        }
    if isinstance(validated, ProposedAction):
        return {
            "result_type": PluginResultType.PROPOSED_ACTION.value,
            "action_name": validated.action_name,
            "arguments": bound_agent_event_payload(validated.arguments),
            "rationale": validated.rationale,
        }
    return {
        "result_type": PluginResultType.EMIT_EVENT.value,
        "event": validated.event.to_dict(),
    }
