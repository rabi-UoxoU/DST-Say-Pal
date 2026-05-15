from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import pytest

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig
from dst_say_pal.agent.context import ContextWindow
from dst_say_pal.agent.event_model import (
    CHAT_MESSAGE_EVENT,
    SYSTEM_CHAT_EVENT_PREFIX,
    SYSTEM_CHAT_JOIN_EVENT,
    SYSTEM_CHAT_LEAVE_EVENT,
    AgentEvent,
    TRUNCATION_MARKER,
)
from dst_say_pal.agent.executor import FakeMCPActionExecutor
from dst_say_pal.agent.plugin_regex_rules import ChatCommandRule, ChatCommandRulePlugin
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import NoAction, PluginContext
from dst_say_pal.agent.plugin_server_chat_log_source import ServerChatLogSourcePlugin
from dst_say_pal.agent.state import InMemoryAgentState
from dst_say_pal.agent.triggers import (
    chat_agent_event_from_websocket_message,
    chat_event_from_raw_log_message,
    chat_event_from_raw_log_payload,
    chat_event_from_websocket_message,
    raw_chat_agent_event_from_websocket_message,
)

CHAT_LOG_PATH = "/tmp/server_chat_log.txt"


class RecordingPlugin:
    name = "recording"
    subscriptions = frozenset({CHAT_MESSAGE_EVENT})

    def __init__(self) -> None:
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def on_message(self, event: AgentEvent, context: PluginContext) -> NoAction:
        self.calls.append((event, context))
        return NoAction(reason="recorded")


class SystemRecordingPlugin:
    name = "system-recording"
    subscriptions = frozenset({SYSTEM_CHAT_JOIN_EVENT})

    def __init__(self) -> None:
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def on_message(self, event: AgentEvent, context: PluginContext) -> NoAction:
        self.calls.append((event, context))
        return NoAction(reason="recorded")


class SystemWildcardRecordingPlugin:
    name = "system-wildcard-recording"
    subscriptions = frozenset({f"{SYSTEM_CHAT_EVENT_PREFIX}.*"})

    def __init__(self) -> None:
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def on_message(self, event: AgentEvent, context: PluginContext) -> NoAction:
        self.calls.append((event, context))
        return NoAction(reason="recorded")


class FakeWebSocket:
    def __init__(
        self,
        messages: list[object] | None = None,
        *,
        disconnect: Exception | None = None,
        disconnect_when_empty: bool = False,
    ) -> None:
        self.messages = list(messages or [])
        self.disconnect = disconnect or ConnectionError("fake disconnect")
        self.disconnect_when_empty = disconnect_when_empty
        self.closed = False
        self.recv_started = asyncio.Event()

    async def recv(self) -> str | bytes:
        self.recv_started.set()
        while not self.closed:
            if self.messages:
                message = self.messages.pop(0)
                if isinstance(message, bytes):
                    return message
                if isinstance(message, str):
                    return message
                return json.dumps(message)
            if self.disconnect_when_empty:
                raise self.disconnect
            await asyncio.sleep(0.01)
        raise self.disconnect

    async def close(self) -> None:
        self.closed = True


class FakeConnector:
    def __init__(self, outcomes: list[FakeWebSocket | Exception]) -> None:
        self.outcomes = list(outcomes)
        self.urls: list[str] = []

    async def __call__(self, url: str) -> FakeWebSocket:
        self.urls.append(url)
        if not self.outcomes:
            raise ConnectionError("no fake websocket configured")
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class PluginChatEventSource(ServerChatLogSourcePlugin):
    def __init__(
        self,
        *,
        api_base_url: str,
        bus: AgentEventBus,
        state: InMemoryAgentState,
        connector: FakeConnector,
        initial_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        sleeper=asyncio.sleep,
    ) -> None:
        async def publish(event: AgentEvent):
            return await bus.publish(event)

        super().__init__(
            runtime=PluginRuntime(
                publish=publish,
                sleep=sleeper,
                logger=logging.getLogger("dst_say_pal.agent.triggers"),
            ),
            api_base_url=api_base_url,
            connector=connector,
            initial_backoff_seconds=initial_backoff_seconds,
            max_backoff_seconds=max_backoff_seconds,
        )


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def raw_chat_line(
    line: str,
    *,
    offset: int,
    detected_at: float = 1.0,
    path: str = CHAT_LOG_PATH,
) -> dict[str, object]:
    encoded = line.encode("utf-8")
    return {
        "type": "log_line",
        "source": "server_chat_log",
        "path": path,
        "offset": offset,
        "next_offset": offset + len(encoded) + 1,
        "line": line,
        "line_hash": f"hash-{offset}",
        "detected_at": detected_at,
    }


def test_raw_chat_log_payload_converts_to_agent_event() -> None:
    event = chat_agent_event_from_websocket_message(
        raw_chat_line("[00:00:01]: [Say] (KU_abc) Wendy: help please", offset=10, detected_at=123.5)
    )

    assert event.event_id.startswith("chat_")
    assert event.correlation_id == f"corr-{event.event_id}"
    assert event.type == CHAT_MESSAGE_EVENT
    assert event.created_at == 123.5
    assert event.player == "Wendy"
    assert event.cursor == {
        "event_id": event.event_id,
        "path": CHAT_LOG_PATH,
        "offset": 10,
        "next_offset": 56,
        "line_hash": "hash-10",
    }
    assert event.payload == {
        "message": "help please",
        "player": {"name": "Wendy", "userid": "KU_abc"},
        "chat_event_id": event.event_id,
    }


@pytest.mark.parametrize(
    "raw_message",
    [
        raw_chat_line("[00:00:01]: [Say] (KU_abc) Wendy: help please", offset=10, detected_at=123.5),
        json.dumps(raw_chat_line("[00:00:01]: [Say] (KU_abc) Wendy: help please", offset=10, detected_at=123.5)),
        json.dumps(
            raw_chat_line("[00:00:01]: [Say] (KU_abc) Wendy: help please", offset=10, detected_at=123.5)
        ).encode("utf-8"),
    ],
)
def test_raw_chat_agent_event_helper_accepts_mapping_str_and_bytes(raw_message: object) -> None:
    event = raw_chat_agent_event_from_websocket_message(raw_message)  # type: ignore[arg-type]

    assert event is not None
    assert event.type == CHAT_MESSAGE_EVENT
    assert event.player == "Wendy"
    assert event.payload["message"] == "help please"


def test_raw_chat_agent_event_helper_returns_system_event() -> None:
    event = raw_chat_agent_event_from_websocket_message(
        raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20)
    )

    assert event is not None
    assert event.type == SYSTEM_CHAT_JOIN_EVENT
    assert event.player == "東風谷夜喵"
    assert event.payload["category"] == "join"


def test_raw_chat_agent_event_helper_returns_leave_system_event() -> None:
    event = raw_chat_agent_event_from_websocket_message(
        raw_chat_line("[00:03:30]: [Leave Announcement] Wendy left the game", offset=22)
    )

    assert event is not None
    assert event.type == SYSTEM_CHAT_LEAVE_EVENT
    assert event.player == "Wendy"
    assert event.payload["category"] == "leave"


def test_raw_chat_agent_event_helper_ignores_non_server_chat_log_source() -> None:
    event = raw_chat_agent_event_from_websocket_message(
        {
            "type": "log_line",
            "source": "server_log",
            "path": "/tmp/server_log.txt",
            "offset": 10,
            "line": "[00:00:01]: [Join Announcement] Wendy",
        }
    )

    assert event is None


def test_raw_chat_agent_event_helper_preserves_missing_field_value_error() -> None:
    with pytest.raises(ValueError, match="raw chat log payload must include line, path, and offset"):
        raw_chat_agent_event_from_websocket_message({"source": "server_chat_log", "line": "missing cursor"})


def test_existing_chat_helpers_remain_player_chat_only_for_system_events() -> None:
    payload = raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20)

    assert chat_event_from_raw_log_payload(payload) is None
    assert chat_event_from_raw_log_message(payload) is None
    with pytest.raises(ValueError, match="raw log line is not a chat message"):
        chat_event_from_websocket_message(payload)
    with pytest.raises(ValueError, match="raw log line is not a chat message"):
        chat_agent_event_from_websocket_message(payload)


def test_chat_event_source_publishes_chat_agent_event_to_bus() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [raw_chat_line("[00:00:01]: [Say] Wilson: hello", offset=10, detected_at=1.0)]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()
        return plugin, state, bus.status()["metrics"]

    plugin, state, metrics = run(scenario())

    assert [event.payload["message"] for event, _context in plugin.calls] == ["hello"]
    assert plugin.calls[0][0].type == CHAT_MESSAGE_EVENT
    assert plugin.calls[0][0].payload["message"] == "hello"
    assert state.get_cursor("chat-triggered") == plugin.calls[0][0].event_id
    assert metrics["processed"] == 1


def test_chat_event_source_publishes_raw_system_event_to_bus() -> None:
    async def scenario() -> tuple[SystemRecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        plugin = SystemRecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20, detected_at=2.0)]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()
        return plugin, state, bus.status()["metrics"]

    plugin, state, metrics = run(scenario())

    event = plugin.calls[0][0]
    assert event.type == SYSTEM_CHAT_JOIN_EVENT
    assert event.source == "chat-system"
    assert event.player == "東風谷夜喵"
    assert event.payload["category"] == "join"
    assert state.get_cursor("chat-system") == event.event_id
    assert metrics["processed"] == 1


def test_chat_event_source_does_not_publish_system_event_as_chat_message() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        raw_payload = raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20, detected_at=2.0)
        expected_event = raw_chat_agent_event_from_websocket_message(raw_payload)
        assert expected_event is not None
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket([raw_payload])
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_processed() -> None:
            while not state.has_processed(expected_event.event_id):
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_processed())
        await bus.shutdown()
        return plugin, state, bus.status()["metrics"]

    plugin, state, metrics = run(scenario())

    assert plugin.calls == []
    assert state.get_cursor("chat-system") is not None
    assert state.get_cursor("chat-triggered") is None
    assert metrics["processed"] == 1
    assert metrics["dispatched"] == 0


def test_chat_event_source_default_chat_command_rule_plugin_does_not_handle_system_event() -> None:
    async def scenario() -> tuple[FakeMCPActionExecutor, InMemoryAgentState, dict[str, Any]]:
        state = InMemoryAgentState()
        executor = FakeMCPActionExecutor()
        raw_payload = raw_chat_line("[00:01:30]: [Join Announcement] !status", offset=20, detected_at=2.0)
        expected_event = raw_chat_agent_event_from_websocket_message(raw_payload)
        assert expected_event is not None
        command_plugin = ChatCommandRulePlugin([ChatCommandRule(command="status", action_name="dst_status")])
        bus = AgentEventBus(plugins=(command_plugin,), state=state, executor=executor)
        websocket = FakeWebSocket([raw_payload])
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_processed() -> None:
            while not state.has_processed(expected_event.event_id):
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_processed())
        await bus.shutdown()
        return executor, state, bus.status()["metrics"]

    executor, state, metrics = run(scenario())

    assert executor.calls == []
    assert metrics["processed"] == 1
    assert metrics["dispatched"] == 0
    assert metrics["action_proposals"] == 0
    assert metrics["executed"] == 0
    assert not any(
        record.stage == "plugin_dispatch"
        and record.outcome.get("plugin_name") == ChatCommandRulePlugin.name
        for record in state.audit_log
    )


def test_chat_event_source_dispatches_system_event_to_wildcard_system_subscription() -> None:
    async def scenario() -> tuple[SystemWildcardRecordingPlugin, dict[str, Any]]:
        plugin = SystemWildcardRecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20, detected_at=2.0)]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()
        return plugin, bus.status()["metrics"]

    plugin, metrics = run(scenario())

    assert len(plugin.calls) == 1
    event = plugin.calls[0][0]
    assert event.type == SYSTEM_CHAT_JOIN_EVENT
    assert event.payload["category"] == "join"
    assert metrics["dispatched"] == 1


def test_chat_event_source_context_bounds_system_raw_line() -> None:
    async def scenario() -> SystemWildcardRecordingPlugin:
        plugin = SystemWildcardRecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(
            plugins=(plugin,),
            state=state,
            context_window=ContextWindow(max_observations=5, max_text_length=80),
        )
        websocket = FakeWebSocket(
            [raw_chat_line("[00:02:03]: [Shard Announcement] " + ("x" * 800), offset=20, detected_at=2.0)]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()
        return plugin

    plugin = run(scenario())

    event, context = plugin.calls[0]
    assert event.payload["line"].endswith(TRUNCATION_MARKER)
    recent_observation = context.context["recent_observations"][0]
    assert recent_observation["payload"]["line"].endswith(TRUNCATION_MARKER)
    assert "x" * 650 not in json.dumps(context.context, sort_keys=True)


def test_chat_event_source_skips_processed_raw_event_id() -> None:
    async def scenario() -> tuple[SystemRecordingPlugin, dict[str, Any]]:
        plugin = SystemRecordingPlugin()
        state = InMemoryAgentState()
        raw_event = raw_chat_agent_event_from_websocket_message(
            raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20, detected_at=2.0)
        )
        assert raw_event is not None
        state.mark_processed(raw_event.event_id, cursor_name=raw_event.source)
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20, detected_at=2.0)]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_message_consumed() -> None:
            while websocket.messages:
                await asyncio.sleep(0.01)
            await asyncio.sleep(0)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_message_consumed())
        await bus.shutdown()
        return plugin, bus.status()["metrics"]

    plugin, metrics = run(scenario())

    assert plugin.calls == []
    assert metrics["published"] == 0
    assert metrics["processed"] == 0


def test_chat_event_source_replay_same_system_offset_dispatches_once() -> None:
    async def scenario() -> tuple[SystemWildcardRecordingPlugin, dict[str, Any]]:
        plugin = SystemWildcardRecordingPlugin()
        state = InMemoryAgentState()
        raw_payload = raw_chat_line("[00:01:30]: [Join Announcement] 東風谷夜喵", offset=20, detected_at=2.0)
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket([raw_payload, dict(raw_payload)])
        source = PluginChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_replay_consumed() -> None:
            while websocket.messages:
                await asyncio.sleep(0.01)
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_replay_consumed())
        await bus.shutdown()
        return plugin, bus.status()["metrics"]

    plugin, metrics = run(scenario())

    assert len(plugin.calls) == 1
    assert plugin.calls[0][0].type == SYSTEM_CHAT_JOIN_EVENT
    assert metrics["published"] == 1
    assert metrics["processed"] == 1
    assert metrics["dispatched"] == 1


def test_chat_event_source_reconnects_and_suppresses_duplicates() -> None:
    async def scenario() -> tuple[list[float], list[str], RecordingPlugin, dict[str, Any]]:
        sleeps: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleeps.append(seconds)

        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        duplicate = raw_chat_line("[00:00:01]: [Say] Wendy: seen", offset=10)
        first_socket = FakeWebSocket(
            [duplicate],
            disconnect_when_empty=True,
        )
        second_socket = FakeWebSocket(
            [
                duplicate,
                raw_chat_line("[00:00:02]: [Say] Wendy: new", offset=55),
            ]
        )
        connector = FakeConnector([first_socket, ConnectionError("disconnect"), second_socket])
        source = PluginChatEventSource(
            api_base_url="https://api.example.test",
            bus=bus,
            state=state,
            connector=connector,
            initial_backoff_seconds=0.5,
            max_backoff_seconds=1.0,
            sleeper=fake_sleep,
        )
        await bus.start()

        async def stop_after_new_event() -> None:
            while [event.payload["message"] for event, _context in plugin.calls] != ["seen", "new"]:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_new_event())
        await bus.shutdown()
        return sleeps, connector.urls, plugin, bus.status()["metrics"]

    sleeps, urls, plugin, metrics = run(scenario())

    assert sleeps == [0.5, 1.0]
    assert urls == ["wss://api.example.test/server/stream/logs/chat"] * 3
    assert [event.payload["message"] for event, _context in plugin.calls] == ["seen", "new"]
    assert metrics["duplicate_dropped"] == 0


def test_chat_event_source_ignores_non_chat_raw_log_lines() -> None:
    async def scenario() -> RecordingPlugin:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [
                raw_chat_line("[00:00:01]: Token retrieved from cluster", offset=10),
                raw_chat_line("[00:00:02]: [Say] Wendy: actionable", offset=55),
            ]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()
        return plugin

    plugin = run(scenario())

    assert [event.payload["message"] for event, _context in plugin.calls] == ["actionable"]


def test_chat_event_source_stop_closes_active_websocket() -> None:
    async def scenario() -> FakeWebSocket:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket()
        source = PluginChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()
        task = asyncio.create_task(source.start())
        await websocket.recv_started.wait()
        await source.stop()
        await asyncio.wait_for(task, timeout=1.0)
        await bus.shutdown()
        return websocket

    websocket = run(scenario())

    assert websocket.closed is True


def test_chat_event_source_logs_published_event_without_message_secrets(caplog) -> None:
    async def scenario() -> None:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [
                raw_chat_line(
                    "[00:00:01]: [Say] Wendy: token=abc123 path /home/agent/dst-say-pal/.env",
                    offset=10,
                )
            ]
        )
        source = PluginChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not plugin.calls:
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()

    with caplog.at_level("INFO", logger="dst_say_pal.agent.triggers"):
        run(scenario())

    published = [
        record for record in caplog.records if getattr(record, "agent_event", None) == "server_chat_log_source_published"
    ]
    assert len(published) == 1
    assert published[0].payload["event_id"].startswith("chat_")
    assert published[0].payload["correlation_id"] == f"corr-{published[0].payload['event_id']}"
    assert published[0].payload["event_type"] == CHAT_MESSAGE_EVENT
    assert published[0].payload["category"] == "player"
    assert published[0].payload["player"] == "Wendy"
    assert "event_type=chat.message" in caplog.text
    assert "category=player" in caplog.text
    assert "token=abc123" not in caplog.text
    assert "/home/agent" not in caplog.text


def test_chat_event_source_exposes_connected_diagnostic() -> None:
    async def scenario() -> dict[str, Any]:
        state = InMemoryAgentState()
        bus = AgentEventBus(state=state)
        websocket = FakeWebSocket()
        source = PluginChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()
        task = asyncio.create_task(source.start())
        await websocket.recv_started.wait()
        status = source.status().to_dict()
        await source.stop()
        await asyncio.wait_for(task, timeout=1.0)
        await bus.shutdown()
        return status

    status = run(scenario())

    assert status["details"]["url"] == "ws://api.example.test/server/stream/logs/chat"
    assert status["details"]["last_connection"] == "connected"


def test_chat_event_source_logs_system_publish_diagnostics_with_correlation_and_category(caplog) -> None:
    async def scenario() -> AgentEvent:
        state = InMemoryAgentState()
        bus = AgentEventBus(state=state)
        source = PluginChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        event = raw_chat_agent_event_from_websocket_message(
            raw_chat_line("[00:01:30]: [Join Announcement] token=abc123 /home/agent/dst-say-pal/.env", offset=20)
        )
        assert event is not None
        await bus.start()
        await source._publish_agent_event(event)
        await bus.shutdown()
        return event

    with caplog.at_level("INFO", logger="dst_say_pal.agent.triggers"):
        event = run(scenario())

    published = [
        record for record in caplog.records if getattr(record, "agent_event", None) == "server_chat_log_source_published"
    ]
    assert len(published) == 1
    assert published[0].payload == {
        "event_id": event.event_id,
        "correlation_id": event.correlation_id,
        "event_type": SYSTEM_CHAT_JOIN_EVENT,
        "category": "join",
        "player": "token=[REDACTED] [REDACTED_PATH]",
        "accepted": True,
        "reason": "queued",
    }
    assert "event_type=chat.system.join" in caplog.text
    assert "category=join" in caplog.text
    assert "token=abc123" not in caplog.text
    assert "/home/agent" not in caplog.text


def test_chat_event_source_logs_publish_failure_with_redacted_diagnostics(caplog) -> None:
    async def scenario() -> AgentEvent:
        state = InMemoryAgentState()
        bus = AgentEventBus(state=state, config=AgentEventBusConfig(max_queue_size=1))
        source = PluginChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        first = raw_chat_agent_event_from_websocket_message(
            raw_chat_line("[00:01:30]: [Join Announcement] first", offset=20)
        )
        second = raw_chat_agent_event_from_websocket_message(
            raw_chat_line("[00:01:31]: [Join Announcement] token=abc123 /home/agent/dst-say-pal/.env", offset=80)
        )
        assert first is not None
        assert second is not None
        await source._publish_agent_event(first)
        await source._publish_agent_event(second)
        await bus.shutdown()
        return second

    with caplog.at_level("INFO", logger="dst_say_pal.agent.triggers"):
        event = run(scenario())

    published = [
        record for record in caplog.records if getattr(record, "agent_event", None) == "server_chat_log_source_published"
    ]
    assert [record.payload["accepted"] for record in published] == [True, False]
    assert published[-1].payload == {
        "event_id": event.event_id,
        "correlation_id": event.correlation_id,
        "event_type": SYSTEM_CHAT_JOIN_EVENT,
        "category": "join",
        "player": "token=[REDACTED] [REDACTED_PATH]",
        "accepted": False,
        "reason": "queue_full",
    }
    assert "token=abc123" not in caplog.text
    assert "/home/agent" not in caplog.text
