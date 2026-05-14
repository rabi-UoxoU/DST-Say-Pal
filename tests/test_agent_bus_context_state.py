from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from dst_say_pal.agent.bus import AgentEventBus
from dst_say_pal.agent.context import RAW_LOG_REPLACEMENT, SECRET_REPLACEMENT, ContextWindow
from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, SERVER_LOG_CONDITION_EVENT, AgentEvent
from dst_say_pal.agent.plugins import AuditOnly, NoAction, PluginContext
from dst_say_pal.agent.state import JsonFileAgentState


class AuditPlugin:
    name = "audit"
    subscriptions = frozenset({"*"})

    async def on_message(self, event: AgentEvent, context: PluginContext) -> AuditOnly:
        return AuditOnly(
            payload={
                "summary": "recorded",
                "raw_logs": "token=abc123 /home/agent/dst-say-pal/server_log.txt",
            }
        )


class NoActionPlugin:
    name = "noop"
    subscriptions = frozenset({"*"})

    async def on_message(self, event: AgentEvent, context: PluginContext) -> NoAction:
        return NoAction(reason="noop")


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def chat_event(event_id: str = "chat-1") -> AgentEvent:
    return AgentEvent.create(
        source="chat-triggered",
        type=CHAT_MESSAGE_EVENT,
        event_id=event_id,
        payload={"message": "token=abc123 path /home/agent/dst-say-pal/.env"},
        player="Wendy",
        created_at=1.0,
    )


def server_log_event(event_id: str = "log-1") -> AgentEvent:
    return AgentEvent.create(
        source="server-log",
        type=SERVER_LOG_CONDITION_EVENT,
        event_id=event_id,
        payload={
            "category": "lobby.disconnect",
            "message_excerpt": "token=abc123 path /home/agent/dst-say-pal/server_log.txt",
            "raw_log": "full token=abc123 /home/agent/dst-say-pal/server_log.txt",
        },
        cursor={"offset": 42},
        created_at=1.0,
    )


def test_event_bus_updates_context_window_with_events_and_plugin_outcomes() -> None:
    async def scenario() -> ContextWindow:
        context = ContextWindow(max_chats=5, max_observations=5, max_audit_records=5)
        bus = AgentEventBus(plugins=(NoActionPlugin(),), context_window=context)
        await bus.start()
        await bus.publish(chat_event())
        await bus.publish(server_log_event())
        await bus.shutdown()
        return context

    context = run(scenario())
    built = context.build()

    assert len(built["recent_chat"]) == 1
    assert built["recent_chat"][0]["message"] == f"token={SECRET_REPLACEMENT} path [REDACTED_PATH]"
    assert len(built["recent_observations"]) == 1
    assert built["recent_observations"][0]["event_type"] == SERVER_LOG_CONDITION_EVENT
    assert built["recent_observations"][0]["payload"]["raw_log"] == RAW_LOG_REPLACEMENT
    assert len(built["recent_audit"]) == 2
    assert built["recent_audit"][0]["plugin_name"] == "noop"
    assert built["recent_audit"][0]["result_type"] == "no_action"


def test_event_bus_state_and_context_do_not_leak_plugin_raw_logs() -> None:
    async def scenario() -> tuple[ContextWindow, list[dict[str, object]]]:
        context = ContextWindow()
        bus = AgentEventBus(plugins=(AuditPlugin(),), context_window=context)
        await bus.start()
        await bus.publish(server_log_event())
        await bus.shutdown()
        return context, [dict(record.outcome) for record in bus.state.audit_log]

    context, audit_outcomes = run(scenario())
    serialized = repr({"context": context.build(), "audit": audit_outcomes})

    assert "/home/agent" not in serialized
    assert "token=abc123" not in serialized
    assert RAW_LOG_REPLACEMENT in serialized


def test_event_bus_persistent_state_suppresses_duplicate_after_restart(tmp_path: Path) -> None:
    async def first_run(path: Path) -> None:
        state = JsonFileAgentState.load(path)
        bus = AgentEventBus(plugins=(NoActionPlugin(),), state=state)
        await bus.start()
        await bus.publish(chat_event("chat-persisted"))
        await bus.shutdown()

    async def second_run(path: Path) -> tuple[dict[str, object], JsonFileAgentState]:
        state = JsonFileAgentState.load(path)
        bus = AgentEventBus(plugins=(NoActionPlugin(),), state=state)
        result = await bus.publish(chat_event("chat-persisted"))
        await bus.shutdown()
        return result.to_dict(), state

    state_path = tmp_path / "agent-state.json"
    run(first_run(state_path))
    result, restored_state = run(second_run(state_path))

    assert result["accepted"] is False
    assert result["reason"] == "duplicate"
    assert restored_state.has_processed("chat-persisted")
    assert restored_state.get_cursor("chat-triggered") == "chat-persisted"
