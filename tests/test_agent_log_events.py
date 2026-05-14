from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dst_say_pal.agent.bus import AgentEventBus
from dst_say_pal.agent.event_model import SERVER_LOG_CONDITION_EVENT, SERVER_LOG_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.log_events import (
    LOBBY_DISCONNECT_CATEGORY,
    SERVER_ERROR_CATEGORY,
    SERVER_LIFECYCLE_CATEGORY,
    SERVER_LOG_CATEGORY,
    SERVER_WARNING_CATEGORY,
    FakeServerLogEventProvider,
    ServerLogRecord,
    classify_server_log_record,
    server_log_record_to_agent_event,
)
from dst_say_pal.agent.plugin_runtime import PluginRuntime
from dst_say_pal.agent.plugins import NoAction, PluginContext
from dst_say_pal.agent.server_log_source import ServerLogSourcePlugin
from dst_say_pal.agent.state import InMemoryAgentState


class RecordingPlugin:
    name = "recording"
    subscriptions = frozenset({"server_log.*"})

    def __init__(self) -> None:
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def on_message(self, event: AgentEvent, context: PluginContext) -> NoAction:
        self.calls.append((event, context))
        return NoAction(reason="recorded")


class PluginServerLogEventSource(ServerLogSourcePlugin):
    def __init__(self, *, provider: FakeServerLogEventProvider, bus: AgentEventBus) -> None:
        async def publish(event: AgentEvent):
            return await bus.publish(event)

        super().__init__(
            runtime=PluginRuntime(publish=publish),
            provider=provider,
            poll_interval_seconds=0.01,
        )


def run(coro: Any) -> Any:
    return asyncio.run(coro)


@pytest.mark.parametrize(
    ("record", "category"),
    (
        (
            ServerLogRecord(message="Cluster lobby connection lost; server is offline", level="info"),
            LOBBY_DISCONNECT_CATEGORY,
        ),
        (ServerLogRecord(message="Shard warning: high tick time", level="warning"), SERVER_WARNING_CATEGORY),
        (ServerLogRecord(message="Unhandled exception in simulation", level="info"), SERVER_ERROR_CATEGORY),
        (ServerLogRecord(message="Server started and ready for players"), SERVER_LIFECYCLE_CATEGORY),
        (ServerLogRecord(message="Player joined the world"), SERVER_LOG_CATEGORY),
    ),
)
def test_server_log_record_classification(record: ServerLogRecord, category: str) -> None:
    assert classify_server_log_record(record).category == category


def test_server_log_record_converts_lobby_disconnect_to_condition_event() -> None:
    event = server_log_record_to_agent_event(
        ServerLogRecord(
            message="Klei lobby connection lost after timeout",
            observed_at=25.5,
            event_id="log_123",
            offset=1200,
            line=44,
            timestamp="2026-05-10T12:00:00Z",
            level="warning",
        )
    )

    assert event.event_id == "log_123"
    assert event.correlation_id == "corr-log_123"
    assert event.source == "server-log"
    assert event.type == SERVER_LOG_CONDITION_EVENT
    assert event.created_at == 25.5
    assert event.cursor == {
        "event_id": "log_123",
        "offset": 1200,
        "line": 44,
        "timestamp": "2026-05-10T12:00:00Z",
    }
    assert event.payload["category"] == LOBBY_DISCONNECT_CATEGORY
    assert event.payload["cursor"] == event.cursor
    assert event.payload["message_excerpt"] == "Klei lobby connection lost after timeout"
    assert "raw_log" not in event.payload
    assert "raw_logs" not in event.payload


def test_server_log_default_message_event_has_stable_generated_id() -> None:
    record = ServerLogRecord(message="Player joined the world", line=10)
    first = server_log_record_to_agent_event(record)
    second = server_log_record_to_agent_event(record)

    assert first.event_id == second.event_id
    assert first.event_id.startswith("event-")
    assert first.type == SERVER_LOG_MESSAGE_EVENT
    assert first.payload["category"] == SERVER_LOG_CATEGORY
    assert first.cursor == {"line": 10}


def test_server_log_payload_uses_bounded_excerpt_not_unbounded_raw_log() -> None:
    event = server_log_record_to_agent_event(
        ServerLogRecord(message="x" * 80, offset=1),
        max_excerpt_length=12,
    )

    assert event.payload == {
        "category": SERVER_LOG_CATEGORY,
        "cursor": {"offset": 1},
        "message_excerpt": "x" * 12 + "...[truncated]",
    }


def test_fake_server_log_source_publishes_condition_events_to_bus() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        provider = FakeServerLogEventProvider(
            [
                ServerLogRecord(message="Cluster lobby connection lost", event_id="log_1", line=1),
                ServerLogRecord(message="Player joined", event_id="log_2", line=2),
            ]
        )
        source = PluginServerLogEventSource(provider=provider, bus=bus)
        await bus.start()
        await source.start()
        for _ in range(20):
            if len(plugin.calls) == 2:
                break
            await asyncio.sleep(0.01)
        await source.stop()
        await bus.shutdown()
        return plugin, state, bus.status()["metrics"]

    plugin, state, metrics = run(scenario())

    assert [event.event_id for event, _context in plugin.calls] == ["log_1", "log_2"]
    assert plugin.calls[0][0].type == SERVER_LOG_CONDITION_EVENT
    assert plugin.calls[0][0].payload["category"] == LOBBY_DISCONNECT_CATEGORY
    assert plugin.calls[1][0].type == SERVER_LOG_MESSAGE_EVENT
    assert state.get_cursor("server-log") == "log_2"
    assert metrics["processed"] == 2


def test_fake_server_log_provider_accepts_string_records() -> None:
    async def scenario() -> list[ServerLogRecord]:
        provider = FakeServerLogEventProvider(["Warning: shard is slow"])
        return [record async for record in provider.events()]

    records = run(scenario())

    assert records == [ServerLogRecord(message="Warning: shard is slow", line=1)]
