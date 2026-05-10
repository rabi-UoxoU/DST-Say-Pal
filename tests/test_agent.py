from __future__ import annotations

import json
from pathlib import Path

from dst_say_pal.agent.decision import FakeDecisionProvider, MalformedDecisionError, parse_model_decision
from dst_say_pal.agent.events import ChatTriggeredEvent, PeriodicObservationEvent
from dst_say_pal.agent.executor import FakeMCPActionExecutor
from dst_say_pal.agent.policy import AgentPolicy, AgentPolicyConfig
from dst_say_pal.agent.runner import main, run_once
from dst_say_pal.agent.state import InMemoryAgentState


PROJECT_ROOT = Path(__file__).resolve().parents[1]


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


def test_runner_main_starts_in_stub_dry_run_mode_and_outputs_json(capsys) -> None:
    exit_code = main(["--player", "Wormwood", "--message", "hello"], out=None)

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
