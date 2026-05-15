from __future__ import annotations

import asyncio
import json
import logging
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
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugins_core import PluginAck, PluginContext
from dst_say_pal.agent.plugin_server_log_source import ApiServerLogEventProvider, ServerLogSourcePlugin
from dst_say_pal.agent.state import InMemoryAgentState

SERVER_LOG_PATH = "/tmp/server.log"


class RecordingPlugin:
    name = "recording"
    subscriptions = frozenset({"server_log.*"})

    def __init__(self) -> None:
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        self.calls.append((event, context))
        return PluginAck.accepted(reason="recorded")


class PluginServerLogEventSource(ServerLogSourcePlugin):
    def __init__(self, *, provider: FakeServerLogEventProvider, bus: AgentEventBus) -> None:
        async def publish(event: AgentEvent):
            return await bus.publish(event)

        super().__init__(
            runtime=PluginRuntime(publish=publish),
            provider=provider,
            poll_interval_seconds=0.01,
        )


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


class PluginServerLogStreamSource(ServerLogSourcePlugin):
    def __init__(
        self,
        *,
        api_base_url: str,
        bus: AgentEventBus,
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
                logger=logging.getLogger("dst_say_pal.agent.server_log_source"),
            ),
            api_base_url=api_base_url,
            connector=connector,
            initial_backoff_seconds=initial_backoff_seconds,
            max_backoff_seconds=max_backoff_seconds,
        )


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def raw_server_line(
    line: str,
    *,
    offset: int,
    detected_at: float = 1.0,
    path: str = SERVER_LOG_PATH,
) -> dict[str, object]:
    encoded = line.encode("utf-8")
    return {
        "type": "log_line",
        "source": "server_log",
        "path": path,
        "offset": offset,
        "next_offset": offset + len(encoded) + 1,
        "line": line,
        "line_hash": f"hash-{offset}",
        "detected_at": detected_at,
    }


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


def test_server_log_source_default_stream_url_has_no_offset_query() -> None:
    async def publish(event: AgentEvent):
        raise AssertionError(f"unexpected publish: {event.event_id}")

    connector = FakeConnector([ConnectionError("stop")])
    source = ServerLogSourcePlugin(
        runtime=PluginRuntime(publish=publish),
        api_base_url="http://api.example.test:8765/root?ignored=true",
        connector=connector,
        initial_backoff_seconds=0.01,
        max_backoff_seconds=0.01,
    )

    assert source.status().details["url"] == "ws://api.example.test:8765/server/stream/logs/server"
    assert "?" not in source.status().details["url"]


def test_server_log_source_publishes_raw_websocket_payload_as_server_log_agent_event() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState, FakeConnector, dict[str, Any]]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        raw_payload = raw_server_line("Shard warning: high tick time", offset=20, detected_at=2.5)
        expected_event_id = "server_log_20_hash-20"
        websocket = FakeWebSocket([raw_payload])
        connector = FakeConnector([websocket])
        source = PluginServerLogStreamSource(
            api_base_url="http://api.example.test:8765",
            bus=bus,
            connector=connector,
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        await bus.start()

        async def stop_after_processed() -> None:
            while not state.has_processed(expected_event_id):
                await asyncio.sleep(0.01)
            await source.stop()

        await asyncio.gather(source.start(), stop_after_processed())
        await bus.shutdown()
        return plugin, state, connector, bus.status()["metrics"]

    plugin, state, connector, metrics = run(scenario())

    assert connector.urls == ["ws://api.example.test:8765/server/stream/logs/server"]
    event = plugin.calls[0][0]
    assert event.event_id == "server_log_20_hash-20"
    assert event.correlation_id == "corr-server_log_20_hash-20"
    assert event.source == "server-log"
    assert event.type == SERVER_LOG_CONDITION_EVENT
    assert event.created_at == 2.5
    assert event.cursor == {"event_id": "server_log_20_hash-20", "offset": 20}
    assert event.payload["category"] == SERVER_WARNING_CATEGORY
    assert event.payload["message_excerpt"] == "Shard warning: high tick time"
    assert event.payload["cursor"] == event.cursor
    assert "raw_log" not in event.payload
    assert "raw_logs" not in event.payload
    assert state.get_cursor("server-log") == "server_log_20_hash-20"
    assert metrics["processed"] == 1


def test_api_server_log_provider_starts_at_latest_offset() -> None:
    class FakeControlClient:
        def __init__(self) -> None:
            self.requests: list[str] = []

        def request_success(self, method: str, endpoint: str) -> dict[str, Any]:
            self.requests.append(endpoint)
            assert method == "GET"
            if endpoint == "/server/logs/server?offset=0&limit=1":
                return {
                    "body": {
                        "source": "server_log",
                        "path": "/tmp/server.log",
                        "next_offset": 4,
                        "lines": [{"line": "old", "offset": 0, "line_hash": "old-hash"}],
                    }
                }
            if endpoint == "/server/logs/server?offset=4&limit=1" and len(self.requests) == 2:
                return {
                    "body": {
                        "source": "server_log",
                        "path": "/tmp/server.log",
                        "next_offset": 4,
                        "lines": [],
                    }
                }
            if endpoint == "/server/logs/server?offset=4&limit=1":
                return {
                    "body": {
                        "source": "server_log",
                        "path": "/tmp/server.log",
                        "next_offset": 8,
                        "lines": [{"line": "new", "offset": 4, "line_hash": "new-hash"}],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

    async def publish(event: AgentEvent):
        raise AssertionError(f"unexpected publish: {event.event_id}")

    async def scenario() -> tuple[
        list[ServerLogRecord],
        list[ServerLogRecord],
        ApiServerLogEventProvider,
        FakeControlClient,
    ]:
        client = FakeControlClient()
        runtime = PluginRuntime(
            publish=publish,
            control_client_factory=lambda: client,
        )
        provider = ApiServerLogEventProvider(runtime=runtime, limit=1)
        initial_records = [record async for record in provider.events()]
        next_records = [record async for record in provider.events()]
        return initial_records, next_records, provider, client

    initial_records, next_records, provider, client = run(scenario())

    assert initial_records == []
    assert [record.message for record in next_records] == ["new"]
    assert provider.status()["initialized"] is True
    assert provider.status()["next_offset"] == 8
    assert client.requests == [
        "/server/logs/server?offset=0&limit=1",
        "/server/logs/server?offset=4&limit=1",
        "/server/logs/server?offset=4&limit=1",
    ]
