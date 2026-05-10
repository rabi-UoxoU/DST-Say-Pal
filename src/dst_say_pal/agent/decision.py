from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from dst_say_pal.agent.events import CandidateEvent


class MalformedDecisionError(ValueError):
    """Raised when a model decision cannot be safely interpreted."""


@dataclass(frozen=True, slots=True)
class ModelDecision:
    action_name: str | None = None
    action_arguments: Mapping[str, Any] = field(default_factory=dict)
    rationale: str | None = None
    raw: Mapping[str, Any] | None = None

    @property
    def has_action(self) -> bool:
        return self.action_name is not None


class ModelDecisionProvider(Protocol):
    def decide(
        self,
        event: CandidateEvent,
        *,
        context: Mapping[str, Any],
        allowed_actions: Iterable[str],
    ) -> ModelDecision: ...


def parse_model_decision(payload: Mapping[str, Any]) -> ModelDecision:
    if not isinstance(payload, Mapping):
        raise MalformedDecisionError("decision payload must be an object")
    if "action" not in payload:
        raise MalformedDecisionError("decision payload must include action")

    rationale = payload.get("rationale")
    if rationale is not None and not isinstance(rationale, str):
        raise MalformedDecisionError("decision rationale must be a string")

    action = payload["action"]
    if action is None:
        return ModelDecision(action_name=None, rationale=rationale, raw=payload)
    if not isinstance(action, Mapping):
        raise MalformedDecisionError("decision action must be an object or null")

    name = action.get("name")
    if not isinstance(name, str) or not name.strip():
        raise MalformedDecisionError("decision action.name must be a non-empty string")

    arguments = action.get("arguments", {})
    if not isinstance(arguments, Mapping):
        raise MalformedDecisionError("decision action.arguments must be an object")
    if not all(isinstance(key, str) for key in arguments):
        raise MalformedDecisionError("decision action.arguments keys must be strings")

    return ModelDecision(
        action_name=name,
        action_arguments=dict(arguments),
        rationale=rationale,
        raw=payload,
    )


class FakeDecisionProvider:
    def __init__(self, decisions: Sequence[Mapping[str, Any] | ModelDecision] | None = None) -> None:
        self._decisions = list(decisions or [{"action": None, "rationale": "stub no-op"}])
        self.calls: list[dict[str, Any]] = []

    def decide(
        self,
        event: CandidateEvent,
        *,
        context: Mapping[str, Any],
        allowed_actions: Iterable[str],
    ) -> ModelDecision:
        self.calls.append(
            {
                "event": event.to_dict(),
                "context": dict(context),
                "allowed_actions": list(allowed_actions),
            }
        )
        if not self._decisions:
            return ModelDecision(rationale="fake provider exhausted")

        decision = self._decisions.pop(0)
        if isinstance(decision, ModelDecision):
            return decision
        return parse_model_decision(decision)
