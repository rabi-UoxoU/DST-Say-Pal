from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

from dst_say_pal.agent.bus import AgentEventBus, AgentEventBusConfig, EventOverflowPolicy
from dst_say_pal.agent.event_model import AgentEvent, TRUNCATION_MARKER
from dst_say_pal.agent.plugins_core import PluginAck, PluginContext
from dst_say_pal.agent.state import InMemoryAgentState


class RecordingPlugin:
    def __init__(
        self,
        *,
        name: str = "recording",
        subscriptions: frozenset[str] = frozenset({"chat.message"}),
        ack: object | None = None,
        fail: Exception | None = None,
        wait_forever: bool = False,
    ) -> None:
        self.name = name
        self.subscriptions = subscriptions
        self.ack = ack or PluginAck.accepted(reason="recorded")
        self.fail = fail
        self.wait_forever = wait_forever
        self.calls: list[tuple[AgentEvent, PluginContext]] = []

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> object:
        self.calls.append((event, context))
        if self.wait_forever:
            await asyncio.Event().wait()
        if self.fail is not None:
            raise self.fail
        return self.ack


def make_event(event_id: str, *, type: str = "chat.message", source: str = "chat") -> AgentEvent:
    return AgentEvent.create(
        source=source,
        type=type,
        event_id=event_id,
        correlation_id=f"corr-{event_id}",
        payload={"message": event_id},
        created_at=10.0,
    )


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def test_publish_dispatches_to_matching_plugins_and_updates_state_cursor() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(plugin,), state=state)
        await bus.start()

        result = await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return plugin, state, result.to_dict()

    plugin, state, publish_result = run(scenario())

    assert publish_result["accepted"] is True
    assert [event.event_id for event, _context in plugin.calls] == ["event-1"]
    assert state.has_processed("event-1")
    assert state.get_cursor("chat") == "event-1"
    assert state.audit_log[-1].outcome["ack"]["status"] == "accepted"
    assert state.audit_log[-1].outcome["ack"]["reason"] == "recorded"


def test_dispatch_filters_plugins_by_subscription() -> None:
    async def scenario() -> tuple[RecordingPlugin, RecordingPlugin]:
        matching = RecordingPlugin(name="matching", subscriptions=frozenset({"server_log.*"}))
        skipped = RecordingPlugin(name="skipped", subscriptions=frozenset({"chat.message"}))
        bus = AgentEventBus(plugins=(matching, skipped))
        await bus.start()
        await bus.publish(make_event("event-1", type="server_log.condition", source="server-log"))
        await bus.shutdown()
        return matching, skipped

    matching, skipped = run(scenario())

    assert len(matching.calls) == 1
    assert skipped.calls == []


def test_dispatch_uses_accept_event_not_legacy_handle() -> None:
    class AcceptEventPlugin(RecordingPlugin):
        async def handle(self, event: AgentEvent, context: PluginContext) -> object:
            raise AssertionError("legacy handle should not be called")

    async def scenario() -> tuple[AcceptEventPlugin, dict[str, Any]]:
        plugin = AcceptEventPlugin()
        bus = AgentEventBus(plugins=(plugin,))
        await bus.start()
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return plugin, bus.status()["metrics"]

    plugin, metrics = run(scenario())

    assert [event.event_id for event, _context in plugin.calls] == ["event-1"]
    assert metrics["plugin_errors"] == 0
    assert metrics["dispatched"] == 1


def test_duplicate_events_are_dropped_before_dispatch() -> None:
    async def scenario() -> tuple[RecordingPlugin, list[dict[str, Any]], dict[str, Any]]:
        plugin = RecordingPlugin()
        bus = AgentEventBus(plugins=(plugin,))
        await bus.start()
        first = await bus.publish(make_event("event-1"))
        second = await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return plugin, [first.to_dict(), second.to_dict()], bus.status()["metrics"]

    plugin, results, metrics = run(scenario())

    assert results[0]["accepted"] is True
    assert results[1] == {
        "accepted": False,
        "event_id": "event-1",
        "reason": "duplicate",
        "dropped_event_id": None,
    }
    assert len(plugin.calls) == 1
    assert metrics["duplicate_dropped"] == 1


def test_reject_overflow_policy_rejects_when_queue_is_full() -> None:
    async def scenario() -> tuple[dict[str, Any], dict[str, Any]]:
        bus = AgentEventBus(
            config=AgentEventBusConfig(max_queue_size=1, overflow_policy=EventOverflowPolicy.REJECT)
        )
        first = await bus.publish(make_event("event-1"))
        second = await bus.publish(make_event("event-2"))
        return second.to_dict(), bus.status()["metrics"]

    result, metrics = run(scenario())

    assert result["accepted"] is False
    assert result["reason"] == "queue_full"
    assert metrics["rejected"] == 1


def test_drop_newest_overflow_policy_drops_incoming_event() -> None:
    async def scenario() -> tuple[dict[str, Any], dict[str, Any]]:
        bus = AgentEventBus(
            config=AgentEventBusConfig(max_queue_size=1, overflow_policy=EventOverflowPolicy.DROP_NEWEST)
        )
        await bus.publish(make_event("event-1"))
        second = await bus.publish(make_event("event-2"))
        return second.to_dict(), bus.status()["metrics"]

    result, metrics = run(scenario())

    assert result["accepted"] is False
    assert result["reason"] == "dropped_newest"
    assert metrics["dropped"] == 1


def test_drop_oldest_overflow_policy_replaces_queued_event() -> None:
    async def scenario() -> tuple[RecordingPlugin, InMemoryAgentState]:
        plugin = RecordingPlugin()
        state = InMemoryAgentState()
        bus = AgentEventBus(
            plugins=(plugin,),
            state=state,
            config=AgentEventBusConfig(max_queue_size=1, overflow_policy=EventOverflowPolicy.DROP_OLDEST),
        )
        await bus.publish(make_event("event-1"))
        await bus.publish(make_event("event-2"))
        await bus.start()
        await bus.shutdown()
        return plugin, state

    plugin, state = run(scenario())

    assert [event.event_id for event, _context in plugin.calls] == ["event-2"]
    assert not state.has_processed("event-1")
    assert state.has_processed("event-2")
    assert state.audit_log[0].stage == "event_bus_overflow"


def test_plugin_failure_is_isolated_from_other_plugins() -> None:
    async def scenario() -> tuple[RecordingPlugin, RecordingPlugin, InMemoryAgentState, dict[str, Any]]:
        failing = RecordingPlugin(name="failing", fail=RuntimeError("boom"))
        healthy = RecordingPlugin(name="healthy", ack=PluginAck.ignored(reason="healthy"))
        state = InMemoryAgentState()
        bus = AgentEventBus(plugins=(failing, healthy), state=state)
        await bus.start()
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return failing, healthy, state, bus.status()["metrics"]

    failing, healthy, state, metrics = run(scenario())

    assert len(failing.calls) == 1
    assert len(healthy.calls) == 1
    assert metrics["plugin_errors"] == 1
    assert metrics["dispatched"] == 1
    assert [record.outcome["status"] for record in state.audit_log if record.stage == "plugin_dispatch"] == [
        "error",
        "ok",
    ]


def test_plugin_timeout_is_recorded_as_error_and_dispatch_continues() -> None:
    async def scenario() -> tuple[RecordingPlugin, RecordingPlugin, dict[str, Any]]:
        slow = RecordingPlugin(name="slow", wait_forever=True)
        healthy = RecordingPlugin(name="healthy")
        bus = AgentEventBus(
            plugins=(slow, healthy),
            config=AgentEventBusConfig(plugin_timeout_seconds=0.01),
        )
        await bus.start()
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return slow, healthy, bus.status()["metrics"]

    slow, healthy, metrics = run(scenario())

    assert len(slow.calls) == 1
    assert len(healthy.calls) == 1
    assert metrics["plugin_errors"] == 1
    assert metrics["dispatched"] == 1


def test_malformed_plugin_ack_is_rejected_without_stopping_dispatch() -> None:
    async def scenario() -> tuple[RecordingPlugin, RecordingPlugin, dict[str, Any]]:
        malformed = RecordingPlugin(name="malformed", ack={"status": "accepted"})
        healthy = RecordingPlugin(name="healthy")
        bus = AgentEventBus(plugins=(malformed, healthy))
        await bus.start()
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return malformed, healthy, bus.status()["metrics"]

    malformed, healthy, metrics = run(scenario())

    assert len(malformed.calls) == 1
    assert len(healthy.calls) == 1
    assert metrics["plugin_errors"] == 1
    assert metrics["dispatched"] == 1


def test_ack_status_metrics_are_recorded() -> None:
    async def scenario() -> dict[str, Any]:
        bus = AgentEventBus(
            plugins=(
                RecordingPlugin(name="accepted", ack=PluginAck.accepted(reason="yes")),
                RecordingPlugin(name="ignored", ack=PluginAck.ignored(reason="no_match")),
                RecordingPlugin(name="rejected", ack=PluginAck.rejected(reason="unsupported")),
            )
        )
        await bus.start()
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return bus.status()["metrics"]

    metrics = run(scenario())

    assert metrics["ack_accepted"] == 1
    assert metrics["ack_ignored"] == 1
    assert metrics["ack_rejected"] == 1
    assert "action_proposals" not in metrics
    assert "executed" not in metrics
    assert "emitted_events" not in metrics


def test_ack_details_payload_bounds_raw_line_before_audit_storage() -> None:
    async def scenario() -> InMemoryAgentState:
        state = InMemoryAgentState()
        plugin = RecordingPlugin(
            ack=PluginAck.accepted(reason="recorded", details={"line": "x" * 800, "raw_log": "token=abc123"})
        )
        bus = AgentEventBus(plugins=(plugin,), state=state)
        await bus.start()
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return state

    state = run(scenario())

    audit_payload = repr([record.outcome for record in state.audit_log])
    assert TRUNCATION_MARKER in audit_payload
    assert "x" * 650 not in audit_payload
    assert "token=abc123" not in audit_payload


def test_event_bus_logs_plugin_dispatch_ack_without_sensitive_payload(caplog) -> None:
    async def scenario() -> None:
        plugin = RecordingPlugin(ack=PluginAck.accepted(reason="matched", details={"raw_log": "token=abc123"}))
        bus = AgentEventBus(plugins=(plugin,))
        await bus.start()
        await bus.publish(
            AgentEvent.create(
                source="chat-triggered",
                type="chat.message",
                event_id="event-log",
                payload={
                    "message": "token=abc123 path /home/agent/dst-say-pal/.env",
                    "raw_log": "token=abc123 /home/agent/dst-say-pal/server_log.txt",
                },
                created_at=1.0,
            )
        )
        await bus.shutdown()

    with caplog.at_level("INFO", logger="dst_say_pal.agent.bus"):
        run(scenario())

    agent_events = [getattr(record, "agent_event", None) for record in caplog.records]
    assert "plugin_dispatch_started" in agent_events
    assert "plugin_dispatch_completed" in agent_events
    completed_log = next(
        record for record in caplog.records if getattr(record, "agent_event", None) == "plugin_dispatch_completed"
    )
    assert completed_log.payload == {
        "plugin_name": "recording",
        "ack_status": "accepted",
        "reason": "matched",
        "work_id": None,
    }
    assert "token=abc123" not in caplog.text
    assert "/home/agent" not in caplog.text


def test_shutdown_without_drain_cancels_pending_slow_dispatch() -> None:
    async def scenario() -> Mapping[str, Any]:
        slow = RecordingPlugin(wait_forever=True)
        bus = AgentEventBus(
            plugins=(slow,),
            config=AgentEventBusConfig(plugin_timeout_seconds=10.0, drain_on_shutdown=False),
        )
        await bus.start()
        await bus.publish(make_event("event-1"))
        await asyncio.sleep(0)
        await bus.shutdown()
        return bus.status()

    status = run(scenario())

    assert status["status"] == "stopped"
    assert status["accepting"] is False


def test_shutdown_before_start_does_not_hang_with_pending_events() -> None:
    async def scenario() -> tuple[dict[str, Any], InMemoryAgentState]:
        state = InMemoryAgentState()
        bus = AgentEventBus(state=state)
        await bus.publish(make_event("event-1"))
        await bus.shutdown()
        return bus.status()["metrics"], state

    metrics, state = run(scenario())

    assert metrics["dropped"] == 1
    assert state.audit_log[-1].stage == "event_bus_shutdown"
