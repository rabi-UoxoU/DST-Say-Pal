from __future__ import annotations

import asyncio
from typing import Any

from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, SERVER_LOG_CONDITION_EVENT, AgentEvent
from dst_say_pal.agent.log_events import LOBBY_DISCONNECT_CATEGORY
from dst_say_pal.agent.plugin_regex_rules import (
    ChatCommandRule,
    ChatCommandRulePlugin,
    ServerLogConditionRule,
    ServerLogConditionRulePlugin,
)
from dst_say_pal.agent.plugins_core import AuditOnly, NoAction, PluginContext, ProposedAction


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def plugin_context() -> PluginContext:
    return PluginContext(correlation_id="corr-test")


def chat_event(message: str) -> AgentEvent:
    return AgentEvent.create(
        source="chat-triggered",
        type=CHAT_MESSAGE_EVENT,
        event_id="chat-1",
        payload={"message": message},
        player="Wendy",
        created_at=1.0,
    )


def server_log_event(category: str = LOBBY_DISCONNECT_CATEGORY) -> AgentEvent:
    return AgentEvent.create(
        source="server-log",
        type=SERVER_LOG_CONDITION_EVENT,
        event_id="log-1",
        payload={"category": category, "message_excerpt": "lobby connection lost"},
        created_at=1.0,
    )


def test_chat_command_rule_plugin_returns_action_proposal_for_match() -> None:
    plugin = ChatCommandRulePlugin(
        [
            ChatCommandRule(
                command="status",
                action_name="dst_status",
                rationale="operator requested status",
            )
        ]
    )

    result = run(plugin.on_message(chat_event("!status please"), plugin_context()))

    assert result == ProposedAction(
        action_name="dst_status",
        arguments={},
        rationale="operator requested status",
    )


def test_chat_command_rule_plugin_returns_no_action_for_unmatched_message() -> None:
    plugin = ChatCommandRulePlugin([ChatCommandRule(command="status", action_name="dst_status")])

    result = run(plugin.on_message(chat_event("hello"), plugin_context()))

    assert result == NoAction(reason="no_chat_command_rule_matched")


def test_chat_command_rule_plugin_supports_static_action_arguments() -> None:
    plugin = ChatCommandRulePlugin(
        [
            ChatCommandRule(
                command="announce",
                action_name="dst_announce",
                arguments={"message": "Server maintenance soon"},
            )
        ]
    )

    result = run(plugin.on_message(chat_event("!announce"), plugin_context()))

    assert result == ProposedAction(
        action_name="dst_announce",
        arguments={"message": "Server maintenance soon"},
        rationale="matched chat command !announce",
    )


def test_server_log_condition_rule_plugin_returns_audit_only_for_lobby_disconnect() -> None:
    plugin = ServerLogConditionRulePlugin(
        [
            ServerLogConditionRule(
                category=LOBBY_DISCONNECT_CATEGORY,
                audit_payload={"summary": "lobby degraded"},
            )
        ]
    )

    result = run(plugin.on_message(server_log_event(), plugin_context()))

    assert isinstance(result, AuditOnly)
    assert result.severity == "warning"
    assert result.payload == {
        "category": LOBBY_DISCONNECT_CATEGORY,
        "message_excerpt": "lobby connection lost",
        "matched_rule": LOBBY_DISCONNECT_CATEGORY,
        "summary": "lobby degraded",
    }


def test_server_log_condition_rule_plugin_can_return_action_proposal() -> None:
    plugin = ServerLogConditionRulePlugin(
        [
            ServerLogConditionRule(
                category=LOBBY_DISCONNECT_CATEGORY,
                action_name="dst_announce",
                arguments={"message": "Lobby connection degraded"},
            )
        ]
    )

    result = run(plugin.on_message(server_log_event(), plugin_context()))

    assert result == ProposedAction(
        action_name="dst_announce",
        arguments={"message": "Lobby connection degraded"},
        rationale=f"matched server log category {LOBBY_DISCONNECT_CATEGORY}",
    )


def test_rule_plugins_do_not_hold_executor_or_client_objects() -> None:
    chat_plugin = ChatCommandRulePlugin([ChatCommandRule(command="status", action_name="dst_status")])
    log_plugin = ServerLogConditionRulePlugin([ServerLogConditionRule()])

    assert "executor" not in vars(chat_plugin)
    assert "client" not in vars(chat_plugin)
    assert "executor" not in vars(log_plugin)
    assert "client" not in vars(log_plugin)
