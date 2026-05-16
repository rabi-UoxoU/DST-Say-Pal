from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dst_say_pal.agent.config import PluginConfig
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, SERVER_LOG_CONDITION_EVENT, AgentEvent
from dst_say_pal.agent.log_events import LOBBY_DISCONNECT_CATEGORY
from dst_say_pal.agent.plugin_regex_rules import (
    ChatCommandRule,
    ChatCommandRulePlugin,
    ServerLogConditionRule,
    ServerLogConditionRulePlugin,
)
from dst_say_pal.agent.plugins_registry import create_chat_command_rules_plugin
from dst_say_pal.agent.plugins_core import PluginAckStatus, PluginContext
from dst_say_pal.agent.plugins_runtime import CapabilityResult


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def plugin_context() -> PluginContext:
    return PluginContext(correlation_id="corr-test")


class FakeChatCapabilities:
    def __init__(self) -> None:
        self.sends: list[dict[str, Any]] = []

    async def send(
        self,
        message: str,
        *,
        timeout: float = 10.0,
        context: object | None = None,
    ) -> CapabilityResult:
        self.sends.append({"message": message, "timeout": timeout, "context": context})
        return CapabilityResult(ok=True, capability="chat", operation="send", elapsed_ms=1.0)


class FakeServerCapabilities:
    def __init__(self) -> None:
        self.status_calls = 0

    async def status(self, *, context: object | None = None) -> CapabilityResult:
        self.status_calls += 1
        return CapabilityResult(
            ok=True,
            capability="server",
            operation="status",
            elapsed_ms=1.0,
            response={"body": {"lifecycle_state": "running"}},
        )


class FakeCapabilities:
    def __init__(self) -> None:
        self.chat = FakeChatCapabilities()
        self.server = FakeServerCapabilities()


class FakeRuntime:
    def __init__(self) -> None:
        self.capabilities = FakeCapabilities()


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


def test_chat_command_rule_plugin_accepts_status_match_and_calls_capabilities() -> None:
    runtime = FakeRuntime()
    plugin = ChatCommandRulePlugin(
        [
            ChatCommandRule(
                command="status",
                action_name="dst_status",
                rationale="operator requested status",
            )
        ],
        runtime=runtime,  # type: ignore[arg-type]
    )

    result = run(plugin.accept_event(chat_event("!status please"), plugin_context()))

    assert result.status is PluginAckStatus.ACCEPTED
    assert result.reason == "chat_command_rule_matched"
    assert runtime.capabilities.server.status_calls == 1
    assert result.details["chat_send_ok"] is True
    assert runtime.capabilities.chat.sends[0]["message"] == "Server status: running"


def test_chat_command_rule_plugin_returns_no_action_for_unmatched_message() -> None:
    plugin = ChatCommandRulePlugin([ChatCommandRule(command="status", action_name="dst_status")])

    result = run(plugin.accept_event(chat_event("hello"), plugin_context()))

    assert result.status is PluginAckStatus.IGNORED
    assert result.reason == "no_chat_command_rule_matched"


def test_chat_command_rule_plugin_supports_announce_via_capability() -> None:
    runtime = FakeRuntime()
    plugin = ChatCommandRulePlugin(
        [
            ChatCommandRule(
                command="announce",
                action_name="dst_announce",
                arguments={"message": "Server maintenance soon", "timeout": 3.5},
            )
        ],
        runtime=runtime,  # type: ignore[arg-type]
    )

    result = run(plugin.accept_event(chat_event("!announce"), plugin_context()))

    assert result.status is PluginAckStatus.ACCEPTED
    assert result.details["chat_send_ok"] is True
    assert runtime.capabilities.chat.sends[0]["message"] == "Server maintenance soon"
    assert "category" not in runtime.capabilities.chat.sends[0]
    assert runtime.capabilities.chat.sends[0]["timeout"] == 3.5


def test_chat_command_rule_plugin_rejects_announce_category_argument() -> None:
    config = PluginConfig(
        type="chat_command_rules",
        settings={
            "rules": [
                {
                    "command": "announce",
                    "action_name": "dst_announce",
                    "arguments": {"message": "Server maintenance soon", "category": "ops"},
                }
            ]
        },
    )

    with pytest.raises(ValueError, match=r"rules\[0\]\.arguments\.category"):
        create_chat_command_rules_plugin(config, runtime=FakeRuntime())  # type: ignore[arg-type]


def test_chat_command_rule_plugin_rejects_unsupported_action() -> None:
    plugin = ChatCommandRulePlugin([ChatCommandRule(command="start", action_name="dst_start")])

    result = run(plugin.accept_event(chat_event("!start"), plugin_context()))

    assert result.status is PluginAckStatus.REJECTED
    assert result.reason == "unsupported_chat_command_action"


def test_server_log_condition_rule_plugin_returns_audit_only_for_lobby_disconnect() -> None:
    plugin = ServerLogConditionRulePlugin(
        [
            ServerLogConditionRule(
                category=LOBBY_DISCONNECT_CATEGORY,
                audit_payload={"summary": "lobby degraded"},
            )
        ]
    )

    result = run(plugin.accept_event(server_log_event(), plugin_context()))

    assert result.status is PluginAckStatus.ACCEPTED
    assert result.details == {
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

    result = run(plugin.accept_event(server_log_event(), plugin_context()))

    assert result.status is PluginAckStatus.REJECTED
    assert result.reason == "unsupported_server_log_condition_action"
    assert result.details["action_name"] == "dst_announce"


def test_rule_plugins_do_not_hold_executor_or_client_objects() -> None:
    chat_plugin = ChatCommandRulePlugin([ChatCommandRule(command="status", action_name="dst_status")])
    log_plugin = ServerLogConditionRulePlugin([ServerLogConditionRule()])

    assert "executor" not in vars(chat_plugin)
    assert "client" not in vars(chat_plugin)
    assert "executor" not in vars(log_plugin)
    assert "client" not in vars(log_plugin)
