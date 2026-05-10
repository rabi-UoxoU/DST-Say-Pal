from __future__ import annotations

import asyncio
import json
from typing import Any

from dst_say_pal.agent.bus import AgentEventBus
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.plugins import NoAction, PluginContext
from dst_say_pal.agent.state import InMemoryAgentState
from dst_say_pal.agent.triggers import ChatEventSource, chat_agent_event_from_websocket_message


class RecordingPlugin:
    name = "recording"
    subscriptions = frozenset({CHAT_MESSAGE_EVENT})

    def __init__(self) -> None:
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def handle(self, event: AgentEvent, context: PluginContext) -> NoAction:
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


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_chat_websocket_payload_converts_to_agent_event() -> None:
    event = chat_agent_event_from_websocket_message(
        {
            "type": "chat",
            "event_id": "chat_123",
            "message": "help please",
            "detected_at": 123.5,
            "player": {"name": "Wendy", "userid": "KU_abc", "ignored": "not copied"},
            "source": {"offset": 10, "line": 4, "line_hash": "abc", "path": "/not/copied"},
        }
    )

    assert event.event_id == "chat_123"
    assert event.correlation_id == "corr-chat_123"
    assert event.type == CHAT_MESSAGE_EVENT
    assert event.created_at == 123.5
    assert event.player == "Wendy"
    assert event.cursor == {"event_id": "chat_123", "offset": 10, "line": 4, "line_hash": "abc"}
    assert event.payload == {
        "message": "help please",
        "player": {"name": "Wendy", "userid": "KU_abc"},
        "chat_event_id": "chat_123",
    }


def test_chat_event_source_publishes_chat_agent_event_to_bus() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket(
            [{"event_id": "chat_1", "message": "hello", "player": {"name": "Wilson"}, "detected_at": 1.0}]
        )
        source = ChatEventSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not state.has_processed("chat_1"):
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()
        return plugin, state, bus.status()["metrics"]

    plugin, state, metrics = run(scenario())

    assert [event.event_id for event, _context in plugin.calls] == ["chat_1"]
    assert plugin.calls[0][0].type == CHAT_MESSAGE_EVENT
    assert plugin.calls[0][0].payload["message"] == "hello"
    assert state.get_cursor("chat-triggered") == "chat_1"
    assert metrics["processed"] == 1


def test_chat_event_source_reconnects_and_suppresses_duplicates() -> None:
    async def scenario() -> tuple[list[float], list[str], RecordingPlugin, dict[str, Any]]:
        sleeps: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleeps.append(seconds)

        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        first_socket = FakeWebSocket(
            [{"event_id": "chat_duplicate", "message": "seen", "player": {"name": "Wendy"}}],
            disconnect_when_empty=True,
        )
        second_socket = FakeWebSocket(
            [
                {"event_id": "chat_duplicate", "message": "seen", "player": {"name": "Wendy"}},
                {"event_id": "chat_new", "message": "new", "player": {"name": "Wendy"}},
            ]
        )
        connector = FakeConnector([first_socket, ConnectionError("disconnect"), second_socket])
        source = ChatEventSource(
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
            while not state.has_processed("chat_new"):
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_new_event())
        await bus.shutdown()
        return sleeps, connector.urls, plugin, bus.status()["metrics"]

    sleeps, urls, plugin, metrics = run(scenario())

    assert sleeps == [0.5, 1.0]
    assert urls == ["wss://api.example.test/ws/chat"] * 3
    assert [event.event_id for event, _context in plugin.calls] == ["chat_duplicate", "chat_new"]
    assert metrics["duplicate_dropped"] == 0


def test_chat_event_source_stop_closes_active_websocket() -> None:
    async def scenario() -> FakeWebSocket:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        websocket = FakeWebSocket()
        source = ChatEventSource(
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
                {
                    "event_id": "chat_log",
                    "message": "token=abc123 path /home/agent/dst-say-pal/.env",
                    "player": {"name": "Wendy"},
                }
            ]
        )
        source = ChatEventSource(
            api_base_url="http://api.example.test",
            bus=bus,
            state=state,
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_publish() -> None:
            while not state.has_processed("chat_log"):
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_publish())
        await bus.shutdown()

    with caplog.at_level("INFO", logger="dst_say_pal.agent.triggers"):
        run(scenario())

    published = [record for record in caplog.records if getattr(record, "agent_event", None) == "chat_event_published"]
    assert len(published) == 1
    assert published[0].payload["event_id"] == "chat_log"
    assert published[0].payload["event_type"] == CHAT_MESSAGE_EVENT
    assert published[0].payload["player"] == "Wendy"
    assert "token=abc123" not in caplog.text
    assert "/home/agent" not in caplog.text
