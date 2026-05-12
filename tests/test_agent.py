from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

from dst_say_pal.agent.config import AgentHostConfig, parse_action_allowlist, parse_player_roles
from dst_say_pal.agent.context import RAW_LOG_REPLACEMENT, SECRET_REPLACEMENT, ContextWindow
from dst_say_pal.agent.decision import FakeDecisionProvider, MalformedDecisionError, parse_model_decision
from dst_say_pal.agent.events import ChatTriggeredEvent, PeriodicObservationEvent
from dst_say_pal.agent.executor import ControlClientActionExecutor, FakeMCPActionExecutor
from dst_say_pal.agent.host import AgentHost
from dst_say_pal.agent.observation import (
    ObservationSnapshot,
    ObservationThresholds,
    ObservationTrigger,
    StatusObservationProvider,
    SustainedConditionDetector,
    normalize_status_response,
)
from dst_say_pal.agent.policy import AgentPolicy, AgentPolicyConfig
from dst_say_pal.agent.runner import main, run_once
from dst_say_pal.agent.state import InMemoryAgentState, JsonFileAgentState
from dst_say_pal.agent.triggers import ChatTrigger, chat_event_from_websocket_message, chat_websocket_url
from dst_say_pal.control_client import ControlClientError


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CHAT_LOG_PATH = "/tmp/server_chat_log.txt"


class FakeTrigger:
    def __init__(self, events: tuple[ChatTriggeredEvent, ...] = ()) -> None:
        self.events = events
        self.started = False
        self.stopped = False
        self.results: list[dict[str, object]] = []
        self._stop_event: asyncio.Event | None = None

    async def start(
        self,
        emit: Callable[[ChatTriggeredEvent], Awaitable[dict[str, object]] | dict[str, object] | None],
    ) -> None:
        self.started = True
        self._stop_event = asyncio.Event()
        for event in self.events:
            result = emit(event)
            if isinstance(result, Awaitable):
                result = await result
            if result is not None:
                self.results.append(result)
        await self._stop_event.wait()

    async def stop(self) -> None:
        self.stopped = True
        if self._stop_event is not None:
            self._stop_event.set()


class FakeWebSocket:
    def __init__(self, messages: list[object] | None = None, *, disconnect: Exception | None = None) -> None:
        self.messages = list(messages or [])
        self.disconnect = disconnect or ConnectionError("fake disconnect")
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


class FakeStatusClient:
    def __init__(self, responses: list[dict[str, object]]) -> None:
        self.responses = list(responses)

    def status(self) -> dict[str, object]:
        if not self.responses:
            raise AssertionError("no fake status response configured")
        return self.responses.pop(0)


class FakeExecutorControlClient:
    def __init__(self, *, fail: Exception | None = None) -> None:
        self.fail = fail
        self.calls: list[tuple[str, tuple[object, ...], dict[str, object]]] = []

    def _response(
        self,
        method: str,
        args: tuple[object, ...] = (),
        kwargs: dict[str, object] | None = None,
    ) -> dict[str, object]:
        if self.fail is not None:
            raise self.fail
        kwargs = kwargs or {}
        self.calls.append((method, args, kwargs))
        return {"http_status": 200, "body": {"method": method, "args": list(args), "kwargs": kwargs}}

    def status(self) -> dict[str, object]:
        return self._response("status")

    def start(self) -> dict[str, object]:
        return self._response("start")

    def announce(
        self,
        message: str,
        *,
        interval: float | None = None,
        category: str | None = None,
        timeout: float,
    ) -> dict[str, object]:
        return self._response(
            "announce",
            (message,),
            {"interval": interval, "category": category, "timeout": timeout},
        )

    def save(self, *, timeout: float) -> dict[str, object]:
        return self._response("save", kwargs={"timeout": timeout})

    def rollback(self, *, days: int, timeout: float) -> dict[str, object]:
        return self._response("rollback", kwargs={"days": days, "timeout": timeout})

    def regenerate_world(self, *, timeout: float) -> dict[str, object]:
        return self._response("regenerate_world", kwargs={"timeout": timeout})


class FakeObservationProvider:
    name = "fake"

    def __init__(self, outcomes: list[bool | Exception]) -> None:
        self.outcomes = list(outcomes)

    def collect(self, *, observed_at: float) -> tuple[ObservationSnapshot, ...]:
        if not self.outcomes:
            return ()
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return (
            ObservationSnapshot(
                provider=self.name,
                metric="server.running",
                value=not outcome,
                threshold=True,
                unhealthy=outcome,
                observed_at=observed_at,
            ),
        )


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


def test_chat_and_periodic_events_have_stable_ids_and_correlation_ids() -> None:
    first_chat = ChatTriggeredEvent.create(player="Wendy", message="help", detected_at=1.0)
    second_chat = ChatTriggeredEvent.create(player="Wendy", message="help", detected_at=2.0)
    observation = PeriodicObservationEvent.create(
        player="Wendy",
        observations=({"metric": "hunger", "value": 10, "threshold": 25},),
        detected_at=3.0,
    )

    assert first_chat.event_id == second_chat.event_id
    assert first_chat.correlation_id == f"corr-{first_chat.event_id}"
    assert first_chat.source == "chat-triggered"
    assert first_chat.type == "player-chat"
    assert first_chat.message == "help"
    assert observation.source == "periodic-observation"
    assert observation.type == "player-observation"
    assert observation.observations == ({"metric": "hunger", "value": 10, "threshold": 25},)


def test_chat_websocket_url_uses_api_authority_and_fixed_chat_path() -> None:
    assert chat_websocket_url("http://127.0.0.1:8765") == "ws://127.0.0.1:8765/server/stream/logs/chat"
    assert (
        chat_websocket_url("https://api.example.test/root?ignored=true")
        == "wss://api.example.test/server/stream/logs/chat"
    )


def test_chat_websocket_message_converts_nested_player_and_event_id() -> None:
    event = chat_event_from_websocket_message(
        raw_chat_line("[00:00:01]: [Say] (KU_abc) Wendy: help please", offset=10, detected_at=123.5)
    )

    assert event.event_id.startswith("chat_")
    assert event.correlation_id == f"corr-{event.event_id}"
    assert event.player == "Wendy"
    assert event.message == "help please"
    assert event.detected_at == 123.5


def test_chat_websocket_message_uses_stable_id_from_raw_log_cursor() -> None:
    raw_payload = raw_chat_line("[00:00:01]: [Say] (KU_only) : hello", offset=22)
    first = chat_event_from_websocket_message(json.dumps(raw_payload))
    second = chat_event_from_websocket_message(json.dumps(raw_payload))

    assert first.event_id == second.event_id
    assert first.event_id.startswith("chat_")
    assert first.player == "KU_only"


def test_chat_trigger_suppresses_processed_ids_before_emit() -> None:
    async def run() -> tuple[list[ChatTriggeredEvent], FakeConnector]:
        state = InMemoryAgentState()
        seen = chat_event_from_websocket_message(raw_chat_line("[00:00:01]: [Say] Wendy: duplicate", offset=10))
        state.mark_processed(seen.event_id)
        websocket = FakeWebSocket(
            [
                raw_chat_line("[00:00:01]: [Say] Wendy: duplicate", offset=10, detected_at=1.0),
                raw_chat_line("[00:00:02]: [Say] Wilson: new", offset=55, detected_at=2.0),
            ]
        )
        connector = FakeConnector([websocket])
        emitted: list[ChatTriggeredEvent] = []
        trigger = ChatTrigger(
            api_base_url="http://api.example.test:8765",
            state=state,
            connector=connector,
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )

        async def emit(event: ChatTriggeredEvent) -> None:
            emitted.append(event)
            state.mark_processed(event.event_id)
            await trigger.stop()

        await trigger.start(emit)
        return emitted, connector

    emitted, connector = asyncio.run(run())

    assert connector.urls == ["ws://api.example.test:8765/server/stream/logs/chat"]
    assert [event.message for event in emitted] == ["new"]
    assert [event.player for event in emitted] == ["Wilson"]


def test_chat_trigger_ignores_non_chat_raw_log_lines() -> None:
    async def run() -> list[ChatTriggeredEvent]:
        websocket = FakeWebSocket(
            [
                raw_chat_line("[00:00:01]: Registering master server", offset=10, detected_at=1.0),
                raw_chat_line("[00:00:02]: [Join Announcement] 東風谷夜喵", offset=55, detected_at=2.0),
                raw_chat_line(
                    "[00:00:03]: [Death Announcement] Wendy was killed by Pig Man...",
                    offset=100,
                    detected_at=3.0,
                ),
                raw_chat_line("[00:00:04]: [Say] Wendy: hello", offset=155, detected_at=4.0),
            ]
        )
        trigger = ChatTrigger(
            api_base_url="http://api.example.test",
            state=InMemoryAgentState(),
            connector=FakeConnector([websocket]),
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        emitted: list[ChatTriggeredEvent] = []

        async def emit(event: ChatTriggeredEvent) -> None:
            emitted.append(event)
            await trigger.stop()

        await trigger.start(emit)
        return emitted

    emitted = asyncio.run(run())

    assert all(isinstance(event, ChatTriggeredEvent) for event in emitted)
    assert [(event.player, event.message) for event in emitted] == [("Wendy", "hello")]


def test_chat_trigger_reconnects_with_bounded_backoff() -> None:
    async def run() -> tuple[list[float], list[str], list[ChatTriggeredEvent]]:
        sleeps: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleeps.append(seconds)

        connector = FakeConnector(
            [
                ConnectionError("first"),
                ConnectionError("second"),
                FakeWebSocket([raw_chat_line("[00:00:01]: [Say] Wendy: hi", offset=10)]),
            ]
        )
        state = InMemoryAgentState()
        trigger = ChatTrigger(
            api_base_url="https://api.example.test",
            state=state,
            connector=connector,
            initial_backoff_seconds=0.5,
            max_backoff_seconds=1.0,
            sleeper=fake_sleep,
        )
        emitted: list[ChatTriggeredEvent] = []

        async def emit(event: ChatTriggeredEvent) -> None:
            emitted.append(event)
            state.mark_processed(event.event_id)
            await trigger.stop()

        await trigger.start(emit)
        return sleeps, connector.urls, emitted

    sleeps, urls, emitted = asyncio.run(run())

    assert sleeps == [0.5, 1.0]
    assert urls == ["wss://api.example.test/server/stream/logs/chat"] * 3
    assert [event.message for event in emitted] == ["hi"]


def test_chat_trigger_shutdown_closes_active_websocket() -> None:
    async def run() -> FakeWebSocket:
        websocket = FakeWebSocket()
        connector = FakeConnector([websocket])
        trigger = ChatTrigger(
            api_base_url="http://api.example.test",
            state=InMemoryAgentState(),
            connector=connector,
            initial_backoff_seconds=0.01,
            max_backoff_seconds=0.01,
        )
        task = asyncio.create_task(trigger.start(lambda _event: None))
        await websocket.recv_started.wait()
        await trigger.stop()
        await asyncio.wait_for(task, timeout=1.0)
        return websocket

    websocket = asyncio.run(run())

    assert websocket.closed is True


def test_status_observation_normalizes_global_and_player_unhealthy_snapshots() -> None:
    snapshots = normalize_status_response(
        {
            "http_status": 200,
            "body": {
                "running": False,
                "desired_running": True,
                "lifecycle_state": "ready",
                "players": [{"name": "Wendy", "health": 29, "hunger": 25, "sanity": 10, "online": True}],
            },
        },
        observed_at=123.0,
        thresholds=ObservationThresholds(health_min=30, hunger_min=25, sanity_min=15),
    )

    unhealthy = {snapshot.metric: snapshot for snapshot in snapshots if snapshot.unhealthy}

    assert unhealthy["server.running"].value is False
    assert unhealthy["server.running"].threshold is True
    assert unhealthy["player.health"].player == "Wendy"
    assert unhealthy["player.health"].value == 29.0
    assert unhealthy["player.sanity"].threshold == 15
    assert "player.hunger" not in unhealthy
    assert "player.online" not in unhealthy


def test_sustained_condition_detector_does_not_emit_for_transient_unhealthy_condition() -> None:
    detector = SustainedConditionDetector(sustained_seconds=10, cooldown_seconds=0)
    unhealthy = ObservationSnapshot(
        provider="status",
        metric="server.running",
        value=False,
        threshold=True,
        unhealthy=True,
        observed_at=0.0,
    )
    recovered = ObservationSnapshot(
        provider="status",
        metric="server.running",
        value=True,
        threshold=True,
        unhealthy=False,
        observed_at=5.0,
    )

    assert detector.evaluate(unhealthy) is None
    assert detector.evaluate(recovered) is None
    assert detector.evaluate(
        ObservationSnapshot(
            provider="status",
            metric="server.running",
            value=False,
            threshold=True,
            unhealthy=True,
            observed_at=14.0,
        )
    ) is None


def test_sustained_condition_detector_emits_after_threshold_duration() -> None:
    detector = SustainedConditionDetector(sustained_seconds=10, cooldown_seconds=0)
    first = ObservationSnapshot(
        provider="status",
        metric="server.running",
        value=False,
        threshold=True,
        unhealthy=True,
        observed_at=1.0,
    )
    sustained = ObservationSnapshot(
        provider="status",
        metric="server.running",
        value=False,
        threshold=True,
        unhealthy=True,
        observed_at=11.0,
    )

    assert detector.evaluate(first) is None
    event = detector.evaluate(sustained)

    assert event is not None
    assert event.source == "periodic-observation"
    assert event.observations[0]["metric"] == "server.running"
    assert event.observations[0]["active_since"] == 1.0
    assert event.observations[0]["duration_seconds"] == 10.0


def test_sustained_condition_detector_applies_cooldown_between_candidate_events() -> None:
    detector = SustainedConditionDetector(sustained_seconds=0, cooldown_seconds=10)

    def snapshot(observed_at: float) -> ObservationSnapshot:
        return ObservationSnapshot(
            provider="status",
            metric="server.running",
            value=False,
            threshold=True,
            unhealthy=True,
            observed_at=observed_at,
        )

    first = detector.evaluate(snapshot(0.0))
    cooled_down = detector.evaluate(snapshot(5.0))
    second = detector.evaluate(snapshot(10.0))

    assert first is not None
    assert cooled_down is None
    assert second is not None
    assert first.event_id != second.event_id


def test_observation_trigger_uses_status_provider_and_emits_only_sustained_condition() -> None:
    async def run() -> list[PeriodicObservationEvent]:
        client = FakeStatusClient(
            [
                {"http_status": 200, "body": {"running": False, "desired_running": True}},
                {"http_status": 200, "body": {"running": True, "desired_running": True}},
                {"http_status": 200, "body": {"running": False, "desired_running": True}},
                {"http_status": 200, "body": {"running": False, "desired_running": True}},
            ]
        )
        times = [0.0, 5.0, 20.0, 31.0]
        trigger = ObservationTrigger(
            providers=(StatusObservationProvider(client),),
            state=InMemoryAgentState(),
            interval_seconds=1,
            detector=SustainedConditionDetector(sustained_seconds=10, cooldown_seconds=0),
            clock=lambda: times.pop(0),
        )
        emitted: list[PeriodicObservationEvent] = []
        for _ in range(4):
            await trigger.poll_once(lambda event: emitted.append(event))
        return emitted

    emitted = asyncio.run(run())

    assert len(emitted) == 1
    assert emitted[0].observations[0]["duration_seconds"] == 11.0


def test_observation_trigger_records_provider_failure_and_continues_other_sources() -> None:
    async def run() -> tuple[list[PeriodicObservationEvent], InMemoryAgentState]:
        state = InMemoryAgentState()
        trigger = ObservationTrigger(
            providers=(FakeObservationProvider([RuntimeError("status unavailable")]), FakeObservationProvider([True])),
            state=state,
            interval_seconds=1,
            detector=SustainedConditionDetector(sustained_seconds=0, cooldown_seconds=0),
            clock=lambda: 42.0,
        )
        emitted: list[PeriodicObservationEvent] = []
        await trigger.poll_once(lambda event: emitted.append(event))
        return emitted, state

    emitted, state = asyncio.run(run())

    assert len(emitted) == 1
    assert state.audit_log[-1].stage == "observation_failure"
    assert state.audit_log[-1].outcome["provider"] == "fake"
    assert state.audit_log[-1].outcome["error_type"] == "RuntimeError"


def test_malformed_decision_is_rejected_before_policy_or_execution() -> None:
    event = ChatTriggeredEvent.create(player="Wilson", message="please announce")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": "not-an-object"}}])
    executor = FakeMCPActionExecutor()
    state = InMemoryAgentState()

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=AgentPolicy(),
        state=state,
    )

    assert result["status"] == "rejected"
    assert result["error"] == {
        "correlation_id": event.correlation_id,
        "operation": "parse_model_decision",
        "category": "validation",
        "error_type": "malformed_decision",
        "message": "decision action.arguments must be an object",
    }
    assert executor.calls == []
    assert state.audit_log[-1].stage == "decision"


def test_parse_model_decision_rejects_missing_action_shape() -> None:
    try:
        parse_model_decision({"rationale": "missing action"})
    except MalformedDecisionError as exc:
        assert str(exc) == "decision payload must include action"
    else:  # pragma: no cover - keeps the assertion explicit without pytest.raises
        raise AssertionError("expected malformed decision rejection")


def test_policy_denies_action_outside_allowlist_without_calling_executor() -> None:
    event = ChatTriggeredEvent.create(player="Willow", message="rollback")
    provider = FakeDecisionProvider([{"action": {"name": "dst_rollback", "arguments": {"days": 1}}}])
    executor = FakeMCPActionExecutor()
    policy = AgentPolicy(AgentPolicyConfig(dry_run=False, action_allowlist=frozenset({"dst_announce"})))

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=policy,
        state=InMemoryAgentState(),
    )

    assert result["status"] == "denied"
    assert result["policy"]["reason"] == "action_not_allowlisted"
    assert result["policy"]["risk_level"] == "high"
    assert executor.calls == []


def test_policy_denies_dst_start_when_mutating_actions_are_disabled() -> None:
    event = ChatTriggeredEvent.create(player="Wilson", message="start server")
    provider = FakeDecisionProvider([{"action": {"name": "dst_start", "arguments": {}}}])
    executor = FakeMCPActionExecutor()
    policy = AgentPolicy(AgentPolicyConfig(dry_run=False, mutating_actions_disabled=True))

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=policy,
        state=InMemoryAgentState(),
    )

    assert result["status"] == "denied"
    assert result["policy"]["reason"] == "mutating_actions_disabled"
    assert result["policy"]["risk_level"] == "medium"
    assert executor.calls == []


def test_policy_denies_announcement_text_over_configured_boundary() -> None:
    event = ChatTriggeredEvent.create(player="Wickerbottom", message="say a lot")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "abcdef"}}}])
    policy = AgentPolicy(AgentPolicyConfig(max_announcement_length=5))

    result = run_once(
        event,
        decision_provider=provider,
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=InMemoryAgentState(),
    )

    assert result["status"] == "denied"
    assert result["policy"]["reason"] == "announcement_too_long"
    assert result["policy"]["details"] == {"max_length": 5, "actual_length": 6}


def test_policy_filters_ignored_players_messages_and_categories_before_model_call() -> None:
    policy = AgentPolicy(
        AgentPolicyConfig(
            ignored_players=frozenset({"wendy"}),
            ignored_messages=frozenset({"spoiler"}),
            ignored_categories=frozenset({"periodic-observation"}),
        )
    )
    state = InMemoryAgentState()

    ignored_player = run_once(
        ChatTriggeredEvent.create(player="Wendy", message="hello", chat_event_id="ignored-player"),
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "no"}}}]),
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=state,
    )
    ignored_message = run_once(
        ChatTriggeredEvent.create(player="Wilson", message="spoiler text", chat_event_id="ignored-message"),
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "no"}}}]),
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=state,
    )
    ignored_category = run_once(
        PeriodicObservationEvent.create(
            player=None,
            observations=({"metric": "server.running", "value": False},),
            observation_id="ignored-category",
        ),
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "no"}}}]),
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=state,
    )

    assert ignored_player["policy"]["reason"] == "ignored_player"
    assert ignored_message["policy"]["reason"] == "ignored_message"
    assert ignored_category["policy"]["reason"] == "ignored_category"


def test_policy_denies_high_risk_action_by_default_even_when_allowlisted() -> None:
    event = ChatTriggeredEvent.create(player="Wilson", message="rollback")
    provider = FakeDecisionProvider([{"action": {"name": "dst_rollback", "arguments": {"days": 1}}}])
    policy = AgentPolicy(AgentPolicyConfig(action_allowlist=frozenset({"dst_rollback"})))

    result = run_once(
        event,
        decision_provider=provider,
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=InMemoryAgentState(),
    )

    assert result["status"] == "denied"
    assert result["policy"]["reason"] == "high_risk_action_denied"
    assert result["policy"]["risk_level"] == "high"


def test_policy_requires_authorized_actor_for_sensitive_action_policy() -> None:
    provider = FakeDecisionProvider([{"action": {"name": "dst_save", "arguments": {}}}])
    executor = FakeMCPActionExecutor()
    policy = AgentPolicy(
        AgentPolicyConfig(
            dry_run=False,
            cooldown_seconds=0,
            action_allowlist=frozenset({"dst_save"}),
            sensitive_action_policy=frozenset({"dst_save"}),
            authorized_players=frozenset({"Wendy"}),
        )
    )

    denied = run_once(
        ChatTriggeredEvent.create(player="Wilson", message="save", chat_event_id="save-denied"),
        decision_provider=provider,
        executor=executor,
        policy=policy,
        state=InMemoryAgentState(),
    )
    allowed = run_once(
        ChatTriggeredEvent.create(player="Wendy", message="save", chat_event_id="save-allowed"),
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_save", "arguments": {}}}]),
        executor=executor,
        policy=policy,
        state=InMemoryAgentState(),
    )

    assert denied["policy"]["reason"] == "actor_not_authorized"
    assert allowed["status"] == "executed"
    assert executor.calls == [("dst_save", {})]


def test_policy_allows_sensitive_action_for_authorized_role() -> None:
    event = ChatTriggeredEvent.create(player="Wendy", message="save", chat_event_id="role-save")
    provider = FakeDecisionProvider([{"action": {"name": "dst_save", "arguments": {}}}])
    executor = FakeMCPActionExecutor()
    policy = AgentPolicy(
        AgentPolicyConfig(
            dry_run=False,
            cooldown_seconds=0,
            action_allowlist=frozenset({"dst_save"}),
            sensitive_action_policy=frozenset({"dst_save"}),
            player_roles={"Wendy": frozenset({"admin"})},
            authorized_roles=frozenset({"admin"}),
        )
    )

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=policy,
        state=InMemoryAgentState(),
    )

    assert result["status"] == "executed"
    assert executor.calls == [("dst_save", {})]


def test_policy_enforces_global_and_per_player_cooldowns() -> None:
    state = InMemoryAgentState()
    policy = AgentPolicy(AgentPolicyConfig(cooldown_seconds=10))
    event = ChatTriggeredEvent.create(player="Wendy", message="announce", chat_event_id="cooldown-1")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "hello"}}}])

    first = run_once(
        event,
        decision_provider=provider,
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=state,
    )
    same_player = policy.evaluate_event(
        ChatTriggeredEvent.create(player="Wendy", message="again", chat_event_id="cooldown-2"),
        state,
    )
    different_player = policy.evaluate_event(
        ChatTriggeredEvent.create(player="Wilson", message="again", chat_event_id="cooldown-3"),
        state,
    )

    assert first["status"] == "executed"
    assert same_player.reason == "per_player_cooldown"
    assert different_player.reason == "global_cooldown"


def test_policy_enforces_max_action_frequency_with_reason_details() -> None:
    state = InMemoryAgentState()
    policy = AgentPolicy(
        AgentPolicyConfig(
            cooldown_seconds=0,
            max_actions_per_window=1,
            action_frequency_window_seconds=60,
        )
    )

    first = run_once(
        ChatTriggeredEvent.create(player="Wendy", message="announce", chat_event_id="freq-1"),
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "one"}}}]),
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=state,
    )
    second = run_once(
        ChatTriggeredEvent.create(player="Wilson", message="announce", chat_event_id="freq-2"),
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "two"}}}]),
        executor=FakeMCPActionExecutor(),
        policy=policy,
        state=state,
    )

    assert first["status"] == "executed"
    assert second["status"] == "denied"
    assert second["policy"]["reason"] == "max_action_frequency_exceeded"
    assert second["policy"]["details"]["scope"] == "global"
    assert second["policy"]["risk_level"] == "medium"


def test_dry_run_records_structured_execution_without_calling_executor() -> None:
    event = ChatTriggeredEvent.create(player="WX-78", message="announce")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "hello"}}}])
    executor = FakeMCPActionExecutor()
    state = InMemoryAgentState()

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=AgentPolicy(AgentPolicyConfig(dry_run=True)),
        state=state,
    )

    assert result["status"] == "executed"
    assert result["execution"] == {
        "correlation_id": event.correlation_id,
        "action_name": "dst_announce",
        "arguments": {"message": "hello"},
        "ok": True,
        "dry_run": True,
        "response": {"status": "dry_run"},
        "error": None,
    }
    assert executor.calls == []
    assert state.has_processed(event.event_id)
    assert state.get_cursor("chat-triggered") == event.event_id


def test_json_file_agent_state_starts_when_file_is_missing(tmp_path: Path) -> None:
    path = tmp_path / "missing-agent-state.json"

    state = JsonFileAgentState.load(path)

    assert state.has_processed("anything") is False
    assert state.conservative_mode is False
    assert path.exists() is False


def test_json_file_agent_state_saves_and_loads_core_state(tmp_path: Path) -> None:
    path = tmp_path / "agent-state.json"
    state = JsonFileAgentState.load(path, clock=lambda: 100.0, max_audit_records=1)

    state.mark_processed("chat-1", cursor_name="chat-triggered")
    state.set_cooldown("action:dst_announce:global", 30)
    state.record_audit(correlation_id="corr-old", event_id="old", stage="decision", outcome={"status": "old"})
    state.record_audit(correlation_id="corr-new", event_id="chat-1", stage="execution", outcome={"status": "executed"})

    loaded = JsonFileAgentState.load(path, clock=lambda: 105.0)

    assert loaded.has_processed("chat-1") is True
    assert loaded.get_cursor("chat-triggered") == "chat-1"
    assert loaded.cooldown_remaining("action:dst_announce:global") == 25.0
    assert [(record.event_id, record.stage) for record in loaded.audit_log] == [("chat-1", "execution")]
    assert not list(tmp_path.glob("*.tmp"))


def test_agent_host_uses_persistent_state_across_restart(tmp_path: Path) -> None:
    path = tmp_path / "agent-state.json"
    event = ChatTriggeredEvent.create(player="Wendy", message="announce", chat_event_id="persistent-chat")
    config = AgentHostConfig(state_path=path, cooldown_seconds=0, dry_run=False)
    first_host = AgentHost(
        config=config,
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "first"}}}]),
        executor=FakeMCPActionExecutor(),
    )

    first_result = first_host.process_event(event)
    second_host = AgentHost(
        config=config,
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "duplicate"}}}]),
        executor=FakeMCPActionExecutor(),
    )
    second_result = second_host.process_event(event)

    assert first_result["status"] == "executed"
    assert second_result["status"] == "denied"
    assert second_result["policy"]["reason"] == "duplicate_event"


def test_json_file_agent_state_corrupt_file_enters_conservative_mode(tmp_path: Path) -> None:
    path = tmp_path / "agent-state.json"
    path.write_text("{not-json", encoding="utf-8")
    state = JsonFileAgentState.load(path)
    event = ChatTriggeredEvent.create(player="Wendy", message="announce", chat_event_id="corrupt-chat")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "blocked"}}}])
    executor = FakeMCPActionExecutor()

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=AgentPolicy(AgentPolicyConfig(dry_run=False, cooldown_seconds=0)),
        state=state,
    )

    assert state.conservative_mode is True
    assert state.load_error is not None
    assert state.audit_log[0].stage == "state_load"
    assert result["status"] == "denied"
    assert result["policy"]["reason"] == "conservative_mode"
    assert executor.calls == []


def test_agent_host_process_event_uses_existing_pipeline_entrypoint() -> None:
    event = ChatTriggeredEvent.create(player="Wendy", message="announce")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "hello"}}}])
    executor = FakeMCPActionExecutor()
    state = InMemoryAgentState()
    host = AgentHost(
        config=AgentHostConfig(cooldown_seconds=0, dry_run=False),
        decision_provider=provider,
        executor=executor,
        state=state,
    )

    result = host.process_event(event, context={"mode": "host-test"})

    assert result["status"] == "executed"
    assert provider.calls[0]["context"] == {"mode": "host-test"}
    assert executor.calls == [("dst_announce", {"message": "hello"})]
    assert state.has_processed(event.event_id)


def test_context_window_bounds_recent_context_and_preserves_oldest_to_newest_ordering() -> None:
    window = ContextWindow(max_chats=2, max_observations=1, max_audit_records=1)
    first_chat = ChatTriggeredEvent.create(player="Wendy", message="first", chat_event_id="chat-1", detected_at=1.0)
    second_chat = ChatTriggeredEvent.create(player="Wendy", message="second", chat_event_id="chat-2", detected_at=2.0)
    third_chat = ChatTriggeredEvent.create(player="Wendy", message="third", chat_event_id="chat-3", detected_at=3.0)
    first_observation = PeriodicObservationEvent.create(
        player="Wendy",
        observations=({"metric": "hunger", "value": 10},),
        observation_id="obs-1",
        detected_at=4.0,
    )
    second_observation = PeriodicObservationEvent.create(
        player="Wendy",
        observations=({"metric": "sanity", "value": 20},),
        observation_id="obs-2",
        detected_at=5.0,
    )

    for event in (first_chat, second_chat, first_observation, third_chat, second_observation):
        window.record_event(event)
    window.record_audit(correlation_id="corr-1", event_id="event-1", stage="decision", outcome={"status": "old"})
    window.record_audit(correlation_id="corr-2", event_id="event-2", stage="execution", outcome={"status": "new"})

    context = window.build()

    assert [item["event_id"] for item in context["recent_chat"]] == ["chat-2", "chat-3"]
    assert [item["event_id"] for item in context["recent_observations"]] == ["obs-2"]
    assert context["recent_audit"] == [
        {
            "correlation_id": "corr-2",
            "event_id": "event-2",
            "stage": "execution",
            "status": "new",
        }
    ]


def test_context_window_redacts_secrets_paths_raw_logs_and_truncates_long_text() -> None:
    window = ContextWindow(max_text_length=80)
    event = ChatTriggeredEvent.create(
        player="Wilson",
        message="token=abc123 path /home/agent/dst-say-pal/.env " + ("x" * 100),
        chat_event_id="chat-secret",
    )
    window.record_event(event)

    context = window.build(
        {
            "api_token": "abc123",
            "raw_logs": ["line one", "line two"],
            "summary": "server ok",
            "nested": {"password": "hunter2", "note": r"C:\Users\agent\secret.txt"},
        }
    )

    assert context["api_token"] == SECRET_REPLACEMENT
    assert context["raw_logs"] == RAW_LOG_REPLACEMENT
    assert context["summary"] == "server ok"
    assert context["nested"]["password"] == SECRET_REPLACEMENT
    assert "[REDACTED_PATH]" in context["nested"]["note"]
    message = context["recent_chat"][0]["message"]
    assert "abc123" not in message
    assert "/home/agent" not in message
    assert message.endswith("...[truncated]")


def test_agent_host_context_window_builds_bounded_context_for_decision_request() -> None:
    event = ChatTriggeredEvent.create(player="Wendy", message="announce", chat_event_id="chat-current")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "hello"}}}])
    executor = FakeMCPActionExecutor()
    host = AgentHost(
        config=AgentHostConfig(cooldown_seconds=0, dry_run=False),
        decision_provider=provider,
        executor=executor,
        context_window=ContextWindow(max_chats=5, max_audit_records=5),
    )

    result = host.process_event(event, context={"mode": "host-test", "secret": "do-not-leak"})

    assert result["status"] == "executed"
    request_context = provider.calls[0]["context"]
    assert request_context["mode"] == "host-test"
    assert request_context["secret"] == SECRET_REPLACEMENT
    assert request_context["recent_chat"] == [
        {
            "event_id": "chat-current",
            "correlation_id": "corr-chat-current",
            "detected_at": event.detected_at,
            "player": "Wendy",
            "message": "announce",
        }
    ]
    assert request_context["recent_observations"] == []
    assert request_context["recent_audit"] == []
    assert host.context_window is not None
    assert host.context_window.build()["recent_audit"][0]["status"] == "executed"
    assert executor.calls == [("dst_announce", {"message": "hello"})]


def test_agent_host_starts_fake_trigger_and_suppresses_duplicate_events() -> None:
    async def run() -> tuple[FakeTrigger, FakeDecisionProvider, FakeMCPActionExecutor, InMemoryAgentState]:
        event = ChatTriggeredEvent.create(player="Wilson", message="announce")
        trigger = FakeTrigger((event, event))
        provider = FakeDecisionProvider(
            [
                {"action": {"name": "dst_announce", "arguments": {"message": "first"}}},
                {"action": {"name": "dst_announce", "arguments": {"message": "duplicate"}}},
            ]
        )
        executor = FakeMCPActionExecutor()
        state = InMemoryAgentState()
        host = AgentHost(
            config=AgentHostConfig(cooldown_seconds=0, dry_run=False),
            decision_provider=provider,
            executor=executor,
            policy=AgentPolicy(AgentPolicyConfig(cooldown_seconds=0, dry_run=False)),
            state=state,
            triggers=(trigger,),
        )

        await host.start()
        for _ in range(20):
            if len(trigger.results) == 2:
                break
            await asyncio.sleep(0.01)
        await host.shutdown()
        return trigger, provider, executor, state

    trigger, provider, executor, state = asyncio.run(run())

    assert trigger.started is True
    assert trigger.stopped is True
    assert [result["status"] for result in trigger.results] == ["executed", "denied"]
    assert trigger.results[1]["policy"]["reason"] == "duplicate_event"
    assert len(provider.calls) == 1
    assert executor.calls == [("dst_announce", {"message": "first"})]
    assert len(state.audit_log) == 2


def test_agent_host_shutdown_cancels_idle_trigger() -> None:
    async def run() -> dict[str, object]:
        trigger = FakeTrigger()
        host = AgentHost(
            decision_provider=FakeDecisionProvider(),
            executor=FakeMCPActionExecutor(),
            triggers=(trigger,),
        )

        await host.start()
        started_status = host.status()
        await host.shutdown()
        stopped_status = host.status()
        return {
            "trigger_started": trigger.started,
            "trigger_stopped": trigger.stopped,
            "started_status": started_status,
            "stopped_status": stopped_status,
        }

    result = asyncio.run(run())

    assert result["trigger_started"] is True
    assert result["trigger_stopped"] is True
    assert result["started_status"]["status"] == "running"
    assert result["started_status"]["active_trigger_count"] == 1
    assert result["started_status"]["state"]["backend"] == "InMemoryAgentState"
    assert result["started_status"]["state"]["conservative_mode"] is False
    assert result["stopped_status"]["status"] == "ready"


def test_executor_failure_is_returned_as_structured_failure() -> None:
    event = ChatTriggeredEvent.create(player="Wolfgang", message="announce")
    provider = FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "hello"}}}])
    executor = FakeMCPActionExecutor(failures=("dst_announce",))

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=AgentPolicy(AgentPolicyConfig(dry_run=False)),
        state=InMemoryAgentState(),
    )

    assert result["status"] == "execution_failed"
    assert result["execution"]["error"] == {
        "operation": "mcp_execute",
        "category": "executor",
        "action_name": "dst_announce",
        "error_type": "fake_failure",
    }
    assert executor.calls == [("dst_announce", {"message": "hello"})]


def test_audit_records_include_correlation_ids_for_decision_policy_and_execution() -> None:
    state = InMemoryAgentState()
    first = ChatTriggeredEvent.create(player="Wendy", message="announce", chat_event_id="audit-exec")
    second = ChatTriggeredEvent.create(player="Wendy", message="rollback", chat_event_id="audit-denied")

    executed = run_once(
        first,
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_announce", "arguments": {"message": "hello"}}}]),
        executor=FakeMCPActionExecutor(),
        policy=AgentPolicy(AgentPolicyConfig(cooldown_seconds=0, dry_run=False)),
        state=state,
    )
    denied = run_once(
        second,
        decision_provider=FakeDecisionProvider([{"action": {"name": "dst_rollback", "arguments": {"days": 1}}}]),
        executor=FakeMCPActionExecutor(),
        policy=AgentPolicy(AgentPolicyConfig(cooldown_seconds=0, dry_run=False, action_allowlist=frozenset({"dst_rollback"}))),
        state=state,
    )

    assert executed["event"]["correlation_id"] == first.correlation_id
    assert executed["decision"]["correlation_id"] == first.correlation_id
    assert executed["policy"]["correlation_id"] == first.correlation_id
    assert executed["execution"]["correlation_id"] == first.correlation_id
    assert denied["policy"]["correlation_id"] == second.correlation_id
    for record in state.audit_log:
        assert record.correlation_id in {first.correlation_id, second.correlation_id}
        assert record.outcome["event"]["correlation_id"] == record.correlation_id
        if "decision" in record.outcome:
            assert record.outcome["decision"]["correlation_id"] == record.correlation_id
        if "policy" in record.outcome:
            assert record.outcome["policy"]["correlation_id"] == record.correlation_id
        if "execution" in record.outcome:
            assert record.outcome["execution"]["correlation_id"] == record.correlation_id


def test_audit_records_and_structured_logs_redact_sensitive_values(caplog) -> None:
    event = ChatTriggeredEvent.create(
        player="Wilson",
        message="please announce token=chat-secret",
        chat_event_id="audit-secret",
    )
    state = InMemoryAgentState()

    with caplog.at_level("INFO", logger="dst_say_pal.agent.host"):
        result = run_once(
            event,
            decision_provider=FakeDecisionProvider(
                [
                    {
                        "action": {
                            "name": "dst_announce",
                            "arguments": {
                                "message": "token=model-secret",
                                "credentials": "user:password",
                            },
                        },
                    }
                ]
            ),
            executor=FakeMCPActionExecutor(),
            policy=AgentPolicy(AgentPolicyConfig(cooldown_seconds=0, dry_run=False)),
            state=state,
        )

    assert result["status"] == "executed"
    audit_payload = json.dumps([record.outcome for record in state.audit_log], sort_keys=True)
    assert "chat-secret" not in audit_payload
    assert "model-secret" not in audit_payload
    assert "user:password" not in audit_payload
    assert SECRET_REPLACEMENT in audit_payload
    structured_payloads = [json.dumps(record.payload, sort_keys=True) for record in caplog.records if hasattr(record, "payload")]
    assert structured_payloads
    assert not any("chat-secret" in payload or "model-secret" in payload or "user:password" in payload for payload in structured_payloads)


@pytest.mark.parametrize(
    ("action_name", "arguments", "expected_call"),
    [
        ("dst_status", {}, ("status", (), {})),
        ("dst_start", {}, ("start", (), {})),
        (
            "dst_announce",
            {"message": "hello", "interval": 3.0, "category": "system", "timeout": 5.0},
            ("announce", ("hello",), {"interval": 3.0, "category": "system", "timeout": 5.0}),
        ),
        ("dst_save", {}, ("save", (), {"timeout": 30.0})),
        ("dst_rollback", {"days": 2, "timeout": 99.0}, ("rollback", (), {"days": 2, "timeout": 99.0})),
        ("dst_regenerate_world", {}, ("regenerate_world", (), {"timeout": 360.0})),
    ],
)
def test_control_client_action_executor_maps_approved_actions_to_control_client_methods(
    action_name: str,
    arguments: dict[str, object],
    expected_call: tuple[str, tuple[object, ...], dict[str, object]],
) -> None:
    fake_client = FakeExecutorControlClient()
    executor = ControlClientActionExecutor(client_factory=lambda: fake_client)

    result = executor.execute(action_name, arguments)

    assert result.ok is True
    assert result.to_dict() == {
        "action_name": action_name,
        "arguments": arguments,
        "ok": True,
        "dry_run": False,
        "response": {
            "http_status": 200,
            "body": {
                "method": expected_call[0],
                "args": list(expected_call[1]),
                "kwargs": expected_call[2],
            },
        },
        "error": None,
    }
    assert fake_client.calls == [expected_call]


@pytest.mark.parametrize(
    ("action_name", "arguments", "field", "error_type"),
    [
        ("dst_unknown", {}, "action_name", "unknown_action"),
        ("dst_status", {"unexpected": True}, "unexpected", "unexpected_argument"),
        ("dst_start", {"unexpected": True}, "unexpected", "unexpected_argument"),
        ("dst_announce", {"message": "   "}, "message", "blank_message"),
        ("dst_announce", {"message": "hello", "category": "bad/category"}, "category", "invalid_category"),
        ("dst_save", {"timeout": 0}, "timeout", "invalid_value"),
        ("dst_rollback", {"days": 1.5}, "days", "invalid_type"),
        ("dst_regenerate_world", {"timeout": "fast"}, "timeout", "invalid_type"),
    ],
)
def test_control_client_action_executor_validates_action_arguments_before_client_call(
    action_name: str,
    arguments: dict[str, object],
    field: str,
    error_type: str,
) -> None:
    fake_client = FakeExecutorControlClient()
    executor = ControlClientActionExecutor(client_factory=lambda: fake_client)

    result = executor.execute(action_name, arguments)

    assert result.ok is False
    assert result.error is not None
    assert result.error["operation"] == "validate_action_arguments"
    assert result.error["category"] == "validation"
    assert result.error["action_name"] == action_name
    assert result.error["field"] == field
    assert result.error["error_type"] == error_type
    assert fake_client.calls == []


def test_control_client_action_executor_returns_structured_transport_or_upstream_failure() -> None:
    failure = ControlClientError(
        operation="POST /save",
        category="transport",
        endpoint="/save",
        error_type="connection_failed",
    )
    executor = ControlClientActionExecutor(client_factory=lambda: FakeExecutorControlClient(fail=failure))

    result = executor.execute("dst_save", {})

    assert result.ok is False
    assert result.error == {
        "operation": "POST /save",
        "category": "transport",
        "endpoint": "/save",
        "error_type": "connection_failed",
        "action_name": "dst_save",
    }


def test_control_client_action_executor_returns_structured_execution_failure() -> None:
    executor = ControlClientActionExecutor(
        client_factory=lambda: FakeExecutorControlClient(fail=RuntimeError("boom"))
    )

    result = executor.execute("dst_status", {})

    assert result.ok is False
    assert result.error == {
        "operation": "execute_action",
        "category": "execution",
        "action_name": "dst_status",
        "error_type": "RuntimeError",
    }


def test_agent_host_config_defaults_map_to_policy_config() -> None:
    config = AgentHostConfig()
    policy_config = config.to_policy_config()

    assert config.api_base_url == "http://127.0.0.1:8765"
    assert config.enable_chat_trigger is True
    assert config.enable_periodic_observation is False
    assert config.enable_event_bus is False
    assert config.enable_chat_source is True
    assert config.event_queue_size == 100
    assert config.event_overflow_policy == "reject"
    assert policy_config.dry_run is True
    assert policy_config.cooldown_seconds == config.cooldown_seconds
    assert policy_config.action_allowlist == config.action_allowlist
    assert policy_config.ignored_players == frozenset()
    assert policy_config.sensitive_action_policy == frozenset()


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"api_base_url": "localhost:8765"}, "api_base_url"),
        ({"observation_interval_seconds": 0}, "observation_interval_seconds"),
        ({"sustained_unhealthy_seconds": -1}, "sustained_unhealthy_seconds"),
        ({"cooldown_seconds": -1}, "cooldown_seconds"),
        ({"enable_chat_trigger": False, "enable_periodic_observation": False}, "at least one trigger"),
        ({"action_allowlist": frozenset()}, "action_allowlist"),
        ({"max_actions_per_window": 0}, "max_actions_per_window"),
        ({"action_frequency_window_seconds": 0}, "action_frequency_window_seconds"),
        ({"event_queue_size": 0}, "event_queue_size"),
        ({"event_overflow_policy": "discard"}, "event_overflow_policy"),
        ({"plugin_timeout_seconds": 0}, "plugin_timeout_seconds"),
        (
            {"enable_event_bus": True, "enable_chat_source": False, "enable_server_log_source": False},
            "at least one event source",
        ),
    ],
)
def test_agent_host_config_rejects_invalid_settings(kwargs, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        AgentHostConfig(**kwargs)


def test_parse_action_allowlist_trims_comma_separated_values() -> None:
    assert parse_action_allowlist(" dst_status, dst_announce ,,") == frozenset({"dst_status", "dst_announce"})


def test_parse_player_roles_parses_comma_separated_role_mappings() -> None:
    assert parse_player_roles("Wendy=admin|moderator, Wilson=mod") == {
        "Wendy": frozenset({"admin", "moderator"}),
        "Wilson": frozenset({"mod"}),
    }


def test_runner_main_defaults_to_long_running_mode_and_outputs_safe_config(capsys) -> None:
    exit_code = main([], out=None)

    captured = capsys.readouterr()
    result = json.loads(captured.out)
    assert exit_code == 0
    assert result["status"] == "ready"
    assert result["mode"] == "long-running"
    assert result["implementation"] == "host"
    assert result["trigger_count"] == 1
    assert result["config"]["api_base_url"] == "http://127.0.0.1:8765"
    assert result["config"]["dry_run"] is True
    assert result["config"]["action_allowlist"] == ["dst_announce", "dst_start", "dst_status"]
    assert result["config"]["ignored_players"] == []
    assert result["config"]["sensitive_action_policy"] == []


def test_runner_main_applies_long_running_cli_config(capsys, tmp_path: Path) -> None:
    state_path = tmp_path / "agent-state.json"
    exit_code = main(
        [
            "--api-base-url",
            "http://api.example.test:9999/",
            "--disable-chat-trigger",
            "--enable-periodic-observation",
            "--observation-interval-seconds",
            "5",
            "--cooldown-seconds",
            "2",
            "--execute",
            "--disable-mutating-actions",
            "--state-path",
            str(state_path),
            "--action-allowlist",
            "dst_status",
            "--ignored-players",
            "Wendy,Wilson",
            "--ignored-messages",
            "spoiler",
            "--ignored-categories",
            "periodic-observation",
            "--sensitive-action-policy",
            "dst_save",
            "--authorized-players",
            "Wendy",
            "--player-roles",
            "Wendy=admin|moderator",
            "--authorized-roles",
            "admin",
            "--max-actions-per-window",
            "3",
            "--action-frequency-window-seconds",
            "120",
        ],
        out=None,
    )

    result = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert result["config"] == {
        "api_base_url": "http://api.example.test:9999",
        "enable_chat_trigger": False,
        "enable_periodic_observation": True,
        "observation_interval_seconds": 5.0,
        "sustained_unhealthy_seconds": 60.0,
        "cooldown_seconds": 2.0,
        "dry_run": False,
        "mutating_actions_disabled": True,
        "state_path": str(state_path),
        "action_allowlist": ["dst_status"],
        "ignored_players": ["Wendy", "Wilson"],
        "ignored_messages": ["spoiler"],
        "ignored_categories": ["periodic-observation"],
        "sensitive_action_policy": ["dst_save"],
        "authorized_players": ["Wendy"],
        "player_roles": {"Wendy": ["admin", "moderator"]},
        "authorized_roles": ["admin"],
        "max_actions_per_window": 3,
        "action_frequency_window_seconds": 120.0,
        "enable_event_bus": False,
        "enable_chat_source": True,
        "enable_server_log_source": False,
        "event_queue_size": 100,
        "event_overflow_policy": "reject",
        "plugin_timeout_seconds": 5.0,
        "drain_event_bus_on_shutdown": True,
        "enable_rule_plugins": True,
        "enable_llm_plugin": False,
    }


def test_runner_main_rejects_invalid_long_running_cli_config() -> None:
    with pytest.raises(ValueError, match="at least one trigger"):
        main(["--disable-chat-trigger"])


def test_runner_main_keeps_diagnostic_dry_run_mode_and_outputs_json(capsys) -> None:
    exit_code = main(["--mode", "diagnostic", "--player", "Wormwood", "--message", "hello"], out=None)

    captured = capsys.readouterr()
    result = json.loads(captured.out)
    assert exit_code == 0
    assert result["status"] == "executed"
    assert result["policy"]["dry_run"] is True
    assert result["execution"]["dry_run"] is True
    assert result["event"]["player"] == "Wormwood"


def test_agent_package_does_not_expose_arbitrary_lua_or_runtime_execution_paths() -> None:
    agent_dir = PROJECT_ROOT / "src/dst_say_pal/agent"
    source = "\n".join(path.read_text() for path in sorted(agent_dir.glob("*.py")))

    forbidden_fragments = [
        "send_lua",
        "run_lua",
        "raw_lua",
        "arbitrary_lua",
        "import pty",
        "DSTRuntime",
        "DSTManager",
        "from dst_say_pal.runtime",
        "from ..runtime",
    ]

    assert not any(fragment in source for fragment in forbidden_fragments)
