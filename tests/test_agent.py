from __future__ import annotations

import importlib
import json
from pathlib import Path

import pytest

from dst_say_pal.agent.config import AgentHostConfig, MessageBusConfig, load_agent_config
from dst_say_pal.agent.context import RAW_LOG_REPLACEMENT, SECRET_REPLACEMENT, ContextWindow
from dst_say_pal.agent.event_model import SERVER_LOG_CONDITION_EVENT, AgentEvent
from dst_say_pal.agent.events import ChatTriggeredEvent
from dst_say_pal.agent.runner import parse_args
from dst_say_pal.agent.state import InMemoryAgentState


PROJECT_ROOT = Path(__file__).resolve().parents[1]
def test_chat_events_have_stable_ids_and_correlation_ids() -> None:
    first_chat = ChatTriggeredEvent.create(player="Wendy", message="help", detected_at=1.0)
    second_chat = ChatTriggeredEvent.create(player="Wendy", message="help", detected_at=2.0)

    assert first_chat.event_id == second_chat.event_id
    assert first_chat.correlation_id == f"corr-{first_chat.event_id}"
    assert first_chat.source == "chat-triggered"
    assert first_chat.type == "player-chat"
    assert first_chat.message == "help"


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
    first_condition = AgentEvent.create(
        source="server-log",
        type=SERVER_LOG_CONDITION_EVENT,
        event_id="condition-1",
        correlation_id="corr-condition-1",
        created_at=4.0,
        payload={"category": "server.warning"},
    )
    second_condition = AgentEvent.create(
        source="server-log",
        type=SERVER_LOG_CONDITION_EVENT,
        event_id="condition-2",
        correlation_id="corr-condition-2",
        created_at=5.0,
        payload={"category": "server.error"},
    )

    for event in (first_chat, second_chat):
        window.record_event(event)
    window.record_agent_event(first_condition)
    window.record_event(third_chat)
    window.record_agent_event(second_condition)
    window.record_audit(correlation_id="corr-1", event_id="event-1", stage="decision", outcome={"status": "old"})
    window.record_audit(correlation_id="corr-2", event_id="event-2", stage="execution", outcome={"status": "new"})

    context = window.build()

    assert [item["event_id"] for item in context["recent_chat"]] == ["chat-2", "chat-3"]
    assert [item["event_id"] for item in context["recent_observations"]] == ["condition-2"]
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


def test_agent_package_does_not_expose_removed_architecture_exports() -> None:
    agent_package = importlib.import_module("dst_say_pal.agent")
    removed_exports = {
        "LLMDecisionPlugin",
        "FakeDecisionProvider",
        "ModelDecision",
        "ModelDecisionProvider",
        "ChatTrigger",
        "ChatEventSource",
        "ObservationTrigger",
        "PeriodicObservationEvent",
        "StatusObservationProvider",
        "SustainedConditionDetector",
        "ApiServerLogEventProvider",
        "OBSERVATION_CONDITION_EVENT",
    }

    assert not removed_exports & set(agent_package.__all__)
    for name in removed_exports:
        assert not hasattr(agent_package, name)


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
