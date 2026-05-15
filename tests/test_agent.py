from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from dst_say_pal.agent.config import AgentHostConfig, MessageBusConfig, load_agent_config
from dst_say_pal.agent.context import RAW_LOG_REPLACEMENT, SECRET_REPLACEMENT, ContextWindow
from dst_say_pal.agent.decision import MalformedDecisionError, parse_model_decision
from dst_say_pal.agent.events import ChatTriggeredEvent, PeriodicObservationEvent
from dst_say_pal.agent.observation import (
    ObservationSnapshot,
    ObservationThresholds,
    ObservationTrigger,
    StatusObservationProvider,
    SustainedConditionDetector,
    normalize_status_response,
)
from dst_say_pal.agent.runner import parse_args
from dst_say_pal.agent.state import InMemoryAgentState
from dst_say_pal.agent.triggers import ChatTrigger, chat_event_from_websocket_message, chat_websocket_url


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CHAT_LOG_PATH = "/tmp/server_chat_log.txt"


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


def test_parse_model_decision_rejects_missing_action_shape() -> None:
    try:
        parse_model_decision({"rationale": "missing action"})
    except MalformedDecisionError as exc:
        assert str(exc) == "decision payload must include action"
    else:  # pragma: no cover - keeps the assertion explicit without pytest.raises
        raise AssertionError("expected malformed decision rejection")


def test_in_memory_agent_state_tracks_core_state_without_creating_files(tmp_path: Path) -> None:
    state = InMemoryAgentState(clock=lambda: 100.0)

    state.mark_processed("chat-1", cursor_name="chat-triggered")
    state.set_cooldown("action:dst_announce:global", 30)
    state.record_audit(correlation_id="corr-1", event_id="chat-1", stage="execution", outcome={"status": "executed"})
    state.flush()

    assert state.has_processed("chat-1") is True
    assert state.get_cursor("chat-triggered") == "chat-1"
    assert state.cooldown_remaining("action:dst_announce:global") == 30.0
    assert [(record.event_id, record.stage) for record in state.audit_log] == [("chat-1", "execution")]
    assert list(tmp_path.iterdir()) == []


def test_in_memory_agent_state_does_not_restore_runtime_state_across_instances() -> None:
    first = InMemoryAgentState(clock=lambda: 100.0)
    first.mark_processed("chat-1", cursor_name="chat-triggered")
    first.set_cooldown("action:dst_announce:global", 30)
    first.record_audit(correlation_id="corr-1", event_id="chat-1", stage="execution", outcome={"status": "executed"})

    restarted = InMemoryAgentState(clock=lambda: 105.0)

    assert restarted.has_processed("chat-1") is False
    assert restarted.get_cursor("chat-triggered") is None
    assert restarted.cooldown_remaining("action:dst_announce:global") == 0.0
    assert restarted.audit_log == []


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


def test_agent_host_config_defaults_cover_bus_runtime_settings() -> None:
    config = AgentHostConfig()

    assert config.api_base_url == "http://127.0.0.1:8765"
    assert config.plugins == ()
    assert config.message_bus is not None
    assert config.message_bus.queue_size == 100
    assert config.message_bus.overflow_policy == "reject"
    assert config.message_bus.plugin_timeout_seconds == 5.0
    assert config.message_bus.drain_on_shutdown is True


def test_agent_host_config_rejects_invalid_api_base_url() -> None:
    with pytest.raises(ValueError, match="api_base_url"):
        AgentHostConfig(api_base_url="localhost:8765")


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"queue_size": 0}, "message_bus.queue_size"),
        ({"overflow_policy": "discard"}, "message_bus.overflow_policy"),
        ({"plugin_timeout_seconds": 0}, "plugin_timeout_seconds"),
    ],
)
def test_message_bus_config_rejects_invalid_settings(kwargs, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        MessageBusConfig(**kwargs)


def test_load_agent_config_applies_json_config_path(tmp_path: Path) -> None:
    config_path = tmp_path / "agent.json"
    config_path.write_text(
        json.dumps(
            {
                "api_base_url": "http://api.example.test:9999/",
                "message_bus": {"queue_size": 3, "overflow_policy": "drop_newest"},
                "plugins": [],
            }
        ),
        encoding="utf-8",
    )

    config = load_agent_config(config_path)

    assert config.api_base_url == "http://api.example.test:9999"
    assert config.message_bus is not None
    assert config.message_bus.queue_size == 3
    assert config.message_bus.overflow_policy == "drop_newest"
    assert config.plugins == ()
    assert sorted(path.name for path in tmp_path.iterdir()) == ["agent.json"]


def test_parse_args_accepts_config_path_and_log_level(tmp_path: Path) -> None:
    config_path = tmp_path / "agent.json"

    args = parse_args(["--config", str(config_path), "--log-level", "DEBUG"])

    assert args.config == config_path
    assert args.log_level == "DEBUG"


def test_production_agent_code_does_not_reference_persistent_state_backend() -> None:
    agent_sources = sorted((PROJECT_ROOT / "src" / "dst_say_pal" / "agent").glob("*.py"))
    matches: dict[str, list[str]] = {}
    for source in agent_sources:
        text = source.read_text(encoding="utf-8")
        hits = [needle for needle in ("JsonFileAgentState", "state_path") if needle in text]
        if hits:
            matches[str(source.relative_to(PROJECT_ROOT))] = hits

    assert matches == {}


@pytest.mark.parametrize(
    "legacy_flag",
    ["--enable-event-bus", "--disable-event-bus", "--execute", "--dry-run", "--long-run"],
)
def test_agent_cli_rejects_legacy_flags(legacy_flag: str) -> None:
    with pytest.raises(SystemExit):
        parse_args([legacy_flag])


def test_agent_cli_rejects_plugin_specific_flags() -> None:
    with pytest.raises(SystemExit):
        parse_args(["--enable-llm-plugin"])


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
