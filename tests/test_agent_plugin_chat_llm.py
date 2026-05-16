from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from dst_say_pal.agent.bus import EventPublishResult
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.plugin_chat_llm import (
    ChatLlmConfig,
    ChatLlmPlugin,
    ModelTextResult,
    RagRetrieveResult,
)
from dst_say_pal.agent.plugins_core import PluginAckStatus, PluginContext
from dst_say_pal.agent.plugins_runtime import AgentCapabilities, CapabilityResult, PluginRuntime


def run(coro: Any) -> Any:
    return asyncio.run(coro)


class FakeClock:
    def __init__(self, value: float = 100.0) -> None:
        self.value = value

    def time(self) -> float:
        return self.value

    def monotonic(self) -> float:
        return self.value


class FakeChatClient:
    def __init__(self, text: str = "知识库不可用，我只能提供通用建议。") -> None:
        self.text = text
        self.messages: list[Sequence[Mapping[str, str]]] = []

    async def complete(self, messages: Sequence[Mapping[str, str]]) -> ModelTextResult:
        self.messages.append(messages)
        return ModelTextResult(ok=True, text=self.text)


class FakeRagService:
    def __init__(self) -> None:
        self.prompts: list[str] = []

    async def retrieve(self, prompt: str) -> RagRetrieveResult:
        self.prompts.append(prompt)
        return RagRetrieveResult(fallback_text="当前 RAG 不可用或知识库为空。", reason="test_fallback")

    async def rebuild_if_needed(self) -> None:
        return None

    def status(self) -> dict[str, object]:
        return {"enabled": True, "degraded_reason": None}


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
        return CapabilityResult(ok=True, capability="chat", operation="send", elapsed_ms=0.0)


class FakeServerCapabilities:
    async def status(self, *, context: object | None = None) -> CapabilityResult:
        return CapabilityResult(ok=True, capability="server", operation="status", elapsed_ms=0.0)


def chat_event(message: str, *, player: str = "Wendy", event_id: str = "chat-1") -> AgentEvent:
    return AgentEvent.create(
        source="chat-triggered",
        type=CHAT_MESSAGE_EVENT,
        event_id=event_id,
        correlation_id=f"corr-{event_id}",
        payload={"message": message, "player": {"name": player, "userid": f"ku_{player.lower()}"}},
        player=player,
        created_at=1.0,
    )


async def fake_publish(event: AgentEvent) -> EventPublishResult:
    return EventPublishResult(True, event.event_id, "queued")


def make_runtime(clock: FakeClock, chat_capabilities: FakeChatCapabilities) -> PluginRuntime:
    return PluginRuntime(
        publish=fake_publish,
        clock=clock,
        capabilities=AgentCapabilities(chat=chat_capabilities, server=FakeServerCapabilities()),
    )


def base_config(*, cooldown: float = 0.0) -> ChatLlmConfig:
    return ChatLlmConfig.from_settings(
        {
            "activation_words": ["助手", "Pal", "帕鲁"],
            "activation_window_seconds": 60,
            "per_player_cooldown_seconds": cooldown,
            "chat": {
                "base_url": "https://api.example.test/v1",
                "model": "chat-model",
                "api_key": "secret-chat-key",
            },
            "rag": {"enabled": False},
        }
    )


def test_chat_llm_config_requires_activation_words_and_hides_keys() -> None:
    with pytest.raises(ValueError, match="activation_words"):
        ChatLlmConfig.from_settings({"chat": {"base_url": "https://api.example.test/v1", "model": "chat"}})

    config = ChatLlmConfig.from_settings(
        {
            "activation_words": ["助手"],
            "unknown": "ignored",
            "chat": {
                "base_url": "https://api.example.test/v1",
                "model": "chat-model",
                "api_key": "secret-chat-key",
                "credential_alias": "IGNORED_BY_SPEC",
            },
        }
    )

    safe = config.to_safe_dict()
    assert safe["chat"]["api_key_configured"] is True
    assert "secret-chat-key" not in str(safe)
    assert "credential_alias" not in str(safe)


def test_chat_llm_activation_window_is_per_player() -> None:
    async def scenario() -> tuple[PluginAckStatus, str, PluginAckStatus, str, list[str]]:
        clock = FakeClock()
        chat_capabilities = FakeChatCapabilities()
        chat_client = FakeChatClient()
        rag_service = FakeRagService()
        plugin = ChatLlmPlugin(
            base_config(),
            runtime=make_runtime(clock, chat_capabilities),
            chat_client=chat_client,
            rag_service=rag_service,  # type: ignore[arg-type]
        )

        first = await plugin.accept_event(chat_event("助手 你好", player="A", event_id="a-1"), PluginContext("corr-a-1"))
        await asyncio.gather(*list(plugin._tasks))
        second = await plugin.accept_event(chat_event("只是路过", player="B", event_id="b-1"), PluginContext("corr-b-1"))
        clock.value += 1.0
        third = await plugin.accept_event(chat_event("继续说", player="A", event_id="a-2"), PluginContext("corr-a-2"))
        await asyncio.gather(*list(plugin._tasks))
        return first.status, first.reason, second.status, third.reason, list(rag_service.prompts)

    first_status, first_reason, second_status, third_reason, prompts = run(scenario())

    assert first_status is PluginAckStatus.ACCEPTED
    assert first_reason == "activation_word_matched"
    assert second_status is PluginAckStatus.IGNORED
    assert third_reason == "active_conversation"
    assert prompts == ["助手 你好", "继续说"]


def test_chat_llm_cooldown_ignores_before_background_work() -> None:
    async def scenario() -> tuple[PluginAckStatus, PluginAckStatus, str, list[str], int]:
        clock = FakeClock()
        chat_capabilities = FakeChatCapabilities()
        rag_service = FakeRagService()
        plugin = ChatLlmPlugin(
            base_config(cooldown=10.0),
            runtime=make_runtime(clock, chat_capabilities),
            chat_client=FakeChatClient(),
            rag_service=rag_service,  # type: ignore[arg-type]
        )

        first = await plugin.accept_event(chat_event("Pal hi", event_id="chat-1"), PluginContext("corr-chat-1"))
        second = await plugin.accept_event(chat_event("Pal again", event_id="chat-2"), PluginContext("corr-chat-2"))
        await asyncio.gather(*list(plugin._tasks))
        return first.status, second.status, second.reason, list(rag_service.prompts), len(chat_capabilities.sends)

    first_status, second_status, second_reason, prompts, send_count = run(scenario())

    assert first_status is PluginAckStatus.ACCEPTED
    assert second_status is PluginAckStatus.IGNORED
    assert second_reason == "cooldown"
    assert prompts == ["Pal hi"]
    assert send_count == 1


def test_chat_llm_prompt_includes_fallback_and_current_player_history_only() -> None:
    async def scenario() -> str:
        clock = FakeClock()
        chat_capabilities = FakeChatCapabilities()
        chat_client = FakeChatClient()
        plugin = ChatLlmPlugin(
            base_config(),
            runtime=make_runtime(clock, chat_capabilities),
            chat_client=chat_client,
            rag_service=FakeRagService(),  # type: ignore[arg-type]
        )

        first = await plugin.accept_event(chat_event("助手 记住A", player="A", event_id="a-1"), PluginContext("corr-a-1"))
        assert first.status is PluginAckStatus.ACCEPTED
        await asyncio.gather(*list(plugin._tasks))
        await plugin.accept_event(chat_event("帕鲁 记住B", player="B", event_id="b-1"), PluginContext("corr-b-1"))
        await asyncio.gather(*list(plugin._tasks))
        await plugin.accept_event(chat_event("继续", player="A", event_id="a-2"), PluginContext("corr-a-2"))
        await asyncio.gather(*list(plugin._tasks))
        last_messages = chat_client.messages[-1]
        return "\n".join(item["content"] for item in last_messages)

    prompt = run(scenario())

    assert "当前 RAG 不可用或知识库为空" in prompt
    assert "记住A" in prompt
    assert "记住B" not in prompt
