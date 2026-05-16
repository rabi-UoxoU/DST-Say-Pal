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
    PluginAck,
    PluginContext,
    PluginStatus,
    plugin_subscribes_to,
    serialize_plugin_ack,
    subscriptions_match,
    validate_plugin_ack,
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
