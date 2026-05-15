from __future__ import annotations

import asyncio
from typing import Any

from dst_say_pal.agent.decision import FakeDecisionProvider
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.plugin_llm_decision import LLMDecisionPlugin, build_llm_plugin_context
from dst_say_pal.agent.plugins_core import PluginAckStatus, PluginContext


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def chat_event() -> AgentEvent:
    return AgentEvent.create(
        source="chat-triggered",
        type=CHAT_MESSAGE_EVENT,
        event_id="chat-1",
        correlation_id="corr-chat-1",
        payload={"message": "help token=abc123", "raw_log": "x" * 1000},
        player="Wendy",
        created_at=1.0,
    )


def plugin_context() -> PluginContext:
    return PluginContext(
        correlation_id="corr-chat-1",
        context={"note": "path /home/agent/dst-say-pal/.env", "api_key": "secret"},
        state={"cursor": "chat-1"},
        metadata={"source": "test"},
    )


def test_llm_plugin_converts_model_no_action_to_ignored_ack() -> None:
    provider = FakeDecisionProvider([{"action": None, "rationale": "nothing useful"}])
    plugin = LLMDecisionPlugin(provider=provider, subscriptions=(CHAT_MESSAGE_EVENT,), allowed_actions=("dst_status",))

    result = run(plugin.accept_event(chat_event(), plugin_context()))

    assert result.status is PluginAckStatus.IGNORED
    assert result.reason == "nothing useful"
    assert provider.calls[0]["event"]["event_id"] == "chat-1"
    assert provider.calls[0]["allowed_actions"] == ["dst_status"]


def test_llm_plugin_converts_model_action_to_diagnostic_ack() -> None:
    provider = FakeDecisionProvider(
        [
            {
                "action": {"name": "dst_announce", "arguments": {"message": "hello"}},
                "rationale": "respond to player",
            }
        ]
    )
    plugin = LLMDecisionPlugin(provider=provider, allowed_actions=("dst_announce",))

    result = run(plugin.accept_event(chat_event(), plugin_context()))

    assert result.status is PluginAckStatus.ACCEPTED
    assert result.reason == "model_action_diagnostic_only"
    assert result.details["action_name"] == "dst_announce"
    assert result.details["argument_keys"] == ["message"]


def test_llm_plugin_converts_malformed_model_response_to_rejected_ack() -> None:
    provider = FakeDecisionProvider([{"rationale": "missing action"}])
    plugin = LLMDecisionPlugin(provider=provider)

    result = run(plugin.accept_event(chat_event(), plugin_context()))

    assert result.status is PluginAckStatus.REJECTED
    assert result.reason == "malformed_decision"
    assert result.details["error_type"] == "malformed_decision"


def test_llm_plugin_context_is_bounded_and_redacted() -> None:
    context = build_llm_plugin_context(chat_event(), plugin_context())

    assert context["correlation_id"] == "corr-chat-1"
    assert context["context"]["api_key"] == "[REDACTED]"
    assert "/home/agent" not in context["context"]["note"]
    assert "token=abc123" not in context["event"]["payload"]["message"]
    assert context["event"]["payload"]["raw_log"] == "[FILTERED_RAW_LOG]"


def test_llm_plugin_does_not_hold_executor_or_client_objects() -> None:
    plugin = LLMDecisionPlugin(provider=FakeDecisionProvider())

    assert "executor" not in vars(plugin)
    assert "client" not in vars(plugin)
