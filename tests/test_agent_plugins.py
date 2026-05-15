from __future__ import annotations

import asyncio

import pytest

from dst_say_pal.agent.event_model import (
    CHAT_MESSAGE_EVENT,
    SYSTEM_CHAT_DEATH_EVENT,
    SYSTEM_CHAT_EVENT_PREFIX,
    SYSTEM_CHAT_JOIN_EVENT,
    SYSTEM_CHAT_SKIN_EVENT,
    SYSTEM_CHAT_UNCATEGORIZED_EVENT,
    AgentEvent,
)
from dst_say_pal.agent.plugins_core import (
    AgentPluginBase,
    MalformedPluginAckError,
    AuditOnly,
    EmitEvent,
    MalformedPluginResultError,
    NoAction,
    PluginAck,
    PluginContext,
    PluginStatus,
    ProposedAction,
    plugin_subscribes_to,
    serialize_plugin_ack,
    serialize_plugin_result,
    subscriptions_match,
    validate_plugin_ack,
    validate_plugin_result,
)


class _Plugin:
    name = "test-plugin"
    subscriptions: frozenset[str]

    def __init__(self, subscriptions: frozenset[str]) -> None:
        self.subscriptions = subscriptions


def test_plugin_context_serializes_without_executor_boundary() -> None:
    context = PluginContext(
        correlation_id="corr-1",
        context={"recent_chat": []},
        state={"cursor": "abc"},
        metadata={"plugin_timeout_seconds": 1.0},
    )

    assert context.to_dict() == {
        "correlation_id": "corr-1",
        "context": {"recent_chat": []},
        "state": {"cursor": "abc"},
        "metadata": {"plugin_timeout_seconds": 1.0},
    }
    assert "executor" not in context.to_dict()
    assert "client" not in context.to_dict()


def test_agent_plugin_base_defaults_to_idle_noop_lifecycle_and_ignored_ack() -> None:
    async def scenario() -> tuple[AgentPluginBase, PluginStatus, PluginAck]:
        plugin = AgentPluginBase()
        event = AgentEvent.create(
            source="test",
            type="test.event",
            event_id="event-1",
            correlation_id="corr-1",
            payload={},
            created_at=1.0,
        )
        context = PluginContext(correlation_id="corr-1")

        await plugin.start()
        status = plugin.status()
        result = await plugin.accept_event(event, context)
        await plugin.stop()
        return plugin, status, result

    plugin, status, result = asyncio.run(scenario())

    assert plugin.type == "agent_plugin"
    assert plugin.name == "agent_plugin"
    assert plugin.subscriptions == frozenset()
    assert status == PluginStatus(state="idle")
    assert status.to_dict() == {"state": "idle", "details": {}}
    assert result == PluginAck.ignored(reason="no_event_handler")


def test_plugin_ack_validation_and_serialization() -> None:
    ack = validate_plugin_ack(
        PluginAck.accepted(
            reason="matched",
            work_id="work-1",
            details={"summary": "observed", "detail": "x" * 600},
        )
    )

    serialized = serialize_plugin_ack(ack)

    assert serialized["status"] == "accepted"
    assert serialized["reason"] == "matched"
    assert serialized["work_id"] == "work-1"
    assert serialized["details"]["summary"] == "observed"
    assert serialized["details"]["detail"].endswith("...[truncated]")


@pytest.mark.parametrize(
    ("ack", "message"),
    (
        ({"status": "accepted"}, "unsupported plugin ACK type"),
        (PluginAck.accepted(reason=""), "PluginAck.reason"),
        (PluginAck.accepted(reason="ok", work_id=""), "PluginAck.work_id"),
        (PluginAck.accepted(reason="ok", details=[]), "PluginAck.details"),
    ),
)
def test_malformed_plugin_acks_are_rejected(ack: object, message: str) -> None:
    with pytest.raises(MalformedPluginAckError, match=message):
        validate_plugin_ack(ack)


def test_subscriptions_match_exact_source_wildcard_and_global_wildcard() -> None:
    assert subscriptions_match(frozenset({"chat.message"}), "chat.message")
    assert subscriptions_match(frozenset({"server_log.*"}), "server_log.condition")
    assert subscriptions_match(frozenset({"*"}), "internal.diagnostic")
    assert not subscriptions_match(frozenset({"chat.message"}), "server_log.condition")


def test_system_chat_subscription_matches_only_system_chat_events() -> None:
    system_events = (
        SYSTEM_CHAT_JOIN_EVENT,
        SYSTEM_CHAT_DEATH_EVENT,
        SYSTEM_CHAT_SKIN_EVENT,
        SYSTEM_CHAT_UNCATEGORIZED_EVENT,
    )
    plugin = _Plugin(frozenset({f"{SYSTEM_CHAT_EVENT_PREFIX}.*"}))

    for event_type in system_events:
        assert subscriptions_match(frozenset({f"{SYSTEM_CHAT_EVENT_PREFIX}.*"}), event_type)
        assert plugin_subscribes_to(plugin, event_type)
        assert not subscriptions_match(frozenset({CHAT_MESSAGE_EVENT}), event_type)

    assert not subscriptions_match(frozenset({f"{SYSTEM_CHAT_EVENT_PREFIX}.*"}), CHAT_MESSAGE_EVENT)
    assert not plugin_subscribes_to(plugin, CHAT_MESSAGE_EVENT)


def test_no_action_validation_and_serialization() -> None:
    result = validate_plugin_result(NoAction(reason="not matched"))

    assert result == NoAction(reason="not matched")
    assert serialize_plugin_result(result) == {
        "result_type": "no_action",
        "reason": "not matched",
    }


def test_audit_only_serialization_bounds_payload() -> None:
    result = AuditOnly(
        payload={
            "summary": "observed",
            "detail": "x" * 600,
        },
        severity="warning",
    )

    serialized = serialize_plugin_result(result)

    assert serialized["result_type"] == "audit_only"
    assert serialized["severity"] == "warning"
    assert serialized["payload"]["summary"] == "observed"
    assert serialized["payload"]["detail"].endswith("...[truncated]")


def test_proposed_action_validation_and_serialization() -> None:
    result = ProposedAction(
        action_name="dst_announce",
        arguments={"message": "hello"},
        rationale="player requested it",
    )

    serialized = serialize_plugin_result(result)

    assert serialized == {
        "result_type": "proposed_action",
        "action_name": "dst_announce",
        "arguments": {"message": "hello"},
        "rationale": "player requested it",
    }


def test_emit_event_validation_and_serialization() -> None:
    event = AgentEvent.create(
        source="plugin:test",
        type="plugin.emitted",
        event_id="plugin-event-1",
        correlation_id="corr-parent",
        payload={"reason": "derived"},
        created_at=10.0,
    )

    serialized = serialize_plugin_result(EmitEvent(event))

    assert serialized["result_type"] == "emit_event"
    assert serialized["event"]["event_id"] == "plugin-event-1"
    assert serialized["event"]["correlation_id"] == "corr-parent"
    assert serialized["event"]["payload"] == {"reason": "derived"}


@pytest.mark.parametrize(
    ("result", "message"),
    (
        ({"result_type": "no_action"}, "unsupported plugin result type"),
        (NoAction(reason=""), "NoAction.reason"),
        (AuditOnly(payload={}, severity=""), "AuditOnly.severity"),
        (ProposedAction(action_name="", arguments={}), "ProposedAction.action_name"),
        (ProposedAction(action_name="dst_status", arguments={1: "bad"}), "arguments keys"),
        (ProposedAction(action_name="dst_status", arguments={}, rationale=123), "rationale"),
    ),
)
def test_malformed_plugin_results_are_rejected(result: object, message: str) -> None:
    with pytest.raises(MalformedPluginResultError, match=message):
        validate_plugin_result(result)
