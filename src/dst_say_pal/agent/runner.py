from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Iterable, Mapping
from typing import TextIO

from dst_say_pal.agent.decision import FakeDecisionProvider, MalformedDecisionError, ModelDecisionProvider
from dst_say_pal.agent.events import CandidateEvent, ChatTriggeredEvent
from dst_say_pal.agent.executor import FakeMCPActionExecutor, MCPActionExecutor, dry_run_result
from dst_say_pal.agent.policy import AgentPolicy, AgentPolicyConfig
from dst_say_pal.agent.state import InMemoryAgentState


LOGGER_NAME = "dst_say_pal.agent"


def configure_logging() -> logging.Logger:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s", stream=sys.stderr)
    return logging.getLogger(LOGGER_NAME)


def run_once(
    event: CandidateEvent,
    *,
    decision_provider: ModelDecisionProvider,
    executor: MCPActionExecutor,
    policy: AgentPolicy,
    state: InMemoryAgentState,
    context: Mapping[str, object] | None = None,
) -> dict[str, object]:
    event_policy = policy.evaluate_event(event, state)
    if not event_policy.allowed:
        outcome = {
            "status": "denied",
            "event": event.to_dict(),
            "policy": event_policy.to_dict(),
        }
        state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="event_policy",
            outcome=outcome,
        )
        return outcome

    state.mark_processed(event.event_id, cursor_name=event.source)
    try:
        decision = decision_provider.decide(
            event,
            context=context or {},
            allowed_actions=policy.allowed_actions,
        )
    except MalformedDecisionError as exc:
        outcome = {
            "status": "rejected",
            "event": event.to_dict(),
            "error": {
                "operation": "parse_model_decision",
                "category": "validation",
                "error_type": "malformed_decision",
                "message": str(exc),
            },
        }
        state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="decision",
            outcome=outcome,
        )
        return outcome

    decision_policy = policy.evaluate_decision(event, decision, state)
    if not decision_policy.allowed:
        outcome = {
            "status": "denied",
            "event": event.to_dict(),
            "decision": _decision_to_dict(decision),
            "policy": decision_policy.to_dict(),
        }
        state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="decision_policy",
            outcome=outcome,
        )
        return outcome

    if not decision.has_action:
        outcome = {
            "status": "no_action",
            "event": event.to_dict(),
            "decision": _decision_to_dict(decision),
            "policy": decision_policy.to_dict(),
        }
        state.record_audit(
            correlation_id=event.correlation_id,
            event_id=event.event_id,
            stage="decision",
            outcome=outcome,
        )
        return outcome

    if decision_policy.dry_run:
        execution_result = dry_run_result(decision.action_name or "", decision.action_arguments)
    else:
        execution_result = executor.execute(decision.action_name or "", decision.action_arguments)

    if execution_result.ok:
        policy.mark_action_cooldown(event, decision, state)
    outcome = {
        "status": "executed" if execution_result.ok else "execution_failed",
        "event": event.to_dict(),
        "decision": _decision_to_dict(decision),
        "policy": decision_policy.to_dict(),
        "execution": execution_result.to_dict(),
    }
    state.record_audit(
        correlation_id=event.correlation_id,
        event_id=event.event_id,
        stage="execution",
        outcome=outcome,
    )
    return outcome


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the dst-say-pal Agent Host boundary.")
    parser.add_argument("--player", default="local-player")
    parser.add_argument("--message", default="hello from dst-say-pal-agent stub")
    parser.add_argument("--action", default="dst_announce", choices=["none", "dst_status", "dst_announce"])
    parser.add_argument("--announce-message", default="Agent dry-run announcement")
    parser.add_argument("--execute", action="store_true", help="Disable dry-run and call the configured executor.")
    parser.add_argument("--fail-executor", action="store_true", help="Make the stub executor return a structured failure.")
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Iterable[str] | None = None, *, out: TextIO | None = None) -> int:
    configure_logging().info("starting dst-say-pal Agent Host in stub mode")
    args = parse_args(argv)
    output = out or sys.stdout

    event = ChatTriggeredEvent.create(player=args.player, message=args.message)
    provider = FakeDecisionProvider([_stub_decision(args.action, args.announce_message)])
    executor = FakeMCPActionExecutor(failures=("dst_announce",) if args.fail_executor else ())
    policy = AgentPolicy(AgentPolicyConfig(dry_run=not args.execute))
    state = InMemoryAgentState()

    result = run_once(
        event,
        decision_provider=provider,
        executor=executor,
        policy=policy,
        state=state,
        context={"mode": "stub"},
    )
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), file=output)
    return 0


def _stub_decision(action_name: str, announce_message: str) -> dict[str, object]:
    if action_name == "none":
        return {"action": None, "rationale": "stub no-op"}
    if action_name == "dst_status":
        return {"action": {"name": "dst_status", "arguments": {}}, "rationale": "stub status check"}
    return {
        "action": {"name": "dst_announce", "arguments": {"message": announce_message}},
        "rationale": "stub announcement",
    }


def _decision_to_dict(decision: object) -> dict[str, object]:
    action_name = getattr(decision, "action_name", None)
    action_arguments = getattr(decision, "action_arguments", {})
    rationale = getattr(decision, "rationale", None)
    return {
        "action_name": action_name,
        "action_arguments": dict(action_arguments),
        "rationale": rationale,
    }


if __name__ == "__main__":
    raise SystemExit(main())
