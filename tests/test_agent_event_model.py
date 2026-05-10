from __future__ import annotations

import pytest

from dst_say_pal.agent.event_model import (
    CHAT_MESSAGE_EVENT,
    OBSERVATION_CONDITION_EVENT,
    TRUNCATION_MARKER,
    AgentEvent,
    agent_event_from_candidate,
    bound_agent_event_payload,
    candidate_event_from_agent,
    stable_agent_event_id,
)
from dst_say_pal.agent.events import ChatTriggeredEvent, PeriodicObservationEvent


def test_agent_event_id_is_stable_from_source_cursor_and_payload() -> None:
    first = stable_agent_event_id(
        source="server-log",
        type="server_log.condition",
        cursor={"offset": 123, "line": 9},
        payload={"category": "lobby.disconnect", "message_excerpt": "lost connection"},
    )
    second = stable_agent_event_id(
        source="server-log",
        type="server_log.condition",
        cursor={"line": 9, "offset": 123},
        payload={"message_excerpt": "lost connection", "category": "lobby.disconnect"},
    )

    assert first == second
    assert first.startswith("event-")


def test_agent_event_create_defaults_correlation_id_to_event_id() -> None:
    event = AgentEvent.create(
        source="chat-triggered",
        type=CHAT_MESSAGE_EVENT,
        cursor={"event_id": "chat_1"},
        payload={"message": "hello"},
        player="Wendy",
        created_at=10.0,
    )

    assert event.event_id.startswith("event-")
    assert event.correlation_id == f"corr-{event.event_id}"
    assert event.created_at == 10.0


def test_agent_event_create_preserves_explicit_correlation_id() -> None:
    event = AgentEvent.create(
        source="plugin",
        type="plugin.emitted",
        event_id="plugin-1",
        correlation_id="corr-parent",
        payload={"reason": "derived"},
    )

    assert event.event_id == "plugin-1"
    assert event.correlation_id == "corr-parent"


def test_agent_event_payload_is_bounded_and_structured() -> None:
    bounded = bound_agent_event_payload(
        {
            "message": "abcdef",
            "items": [1, 2, 3],
            "extra": {"first": "kept", "second": "omitted"},
        },
        max_text_length=3,
        max_items=1,
        max_depth=3,
    )

    assert bounded["message"] == f"abc{TRUNCATION_MARKER}"
    assert bounded["_truncated"] is True
    assert bounded["_omitted_items"] == 2


def test_agent_event_payload_bounds_nested_depth() -> None:
    bounded = bound_agent_event_payload({"a": {"b": {"c": "too deep"}}}, max_depth=1)

    assert bounded == {"a": {"b": TRUNCATION_MARKER}}


def test_agent_event_round_trips_chat_candidate_event() -> None:
    candidate = ChatTriggeredEvent.create(
        player="Wendy",
        message="help",
        chat_event_id="chat_123",
        detected_at=12.5,
    )

    event = agent_event_from_candidate(candidate)
    restored = candidate_event_from_agent(event)

    assert event.event_id == "chat_123"
    assert event.correlation_id == "corr-chat_123"
    assert event.source == "chat-triggered"
    assert event.type == CHAT_MESSAGE_EVENT
    assert event.cursor == {"event_id": "chat_123"}
    assert event.payload == {"message": "help"}
    assert restored == candidate


def test_agent_event_round_trips_observation_candidate_event() -> None:
    candidate = PeriodicObservationEvent.create(
        player="Wilson",
        observations=({"metric": "server.running", "value": False},),
        observation_id="observation_123",
        detected_at=20.0,
    )

    event = agent_event_from_candidate(candidate)
    restored = candidate_event_from_agent(event)

    assert event.event_id == "observation_123"
    assert event.type == OBSERVATION_CONDITION_EVENT
    assert event.payload == {"observations": [{"metric": "server.running", "value": False}]}
    assert restored == candidate


def test_candidate_conversion_rejects_chat_event_without_message() -> None:
    event = AgentEvent.create(
        source="chat-triggered",
        type=CHAT_MESSAGE_EVENT,
        event_id="chat_123",
        payload={},
    )

    with pytest.raises(ValueError, match="non-empty message"):
        candidate_event_from_agent(event)
