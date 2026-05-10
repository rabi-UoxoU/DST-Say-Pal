from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from dst_say_pal.agent.decision import ModelDecision
from dst_say_pal.agent.events import CandidateEvent
from dst_say_pal.agent.state import InMemoryAgentState


DEFAULT_ACTION_ALLOWLIST = frozenset({"dst_status", "dst_announce"})
MUTATING_ACTIONS = frozenset({"dst_announce", "dst_save", "dst_rollback", "dst_regenerate_world"})


class RiskLevel(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


@dataclass(frozen=True, slots=True)
class AgentPolicyConfig:
    dry_run: bool = True
    cooldown_seconds: float = 30.0
    action_allowlist: frozenset[str] = DEFAULT_ACTION_ALLOWLIST
    max_announcement_length: int = 500
    mutating_actions_disabled: bool = False


@dataclass(frozen=True, slots=True)
class PolicyOutcome:
    allowed: bool
    reason: str
    dry_run: bool
    risk_level: RiskLevel
    action_name: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "allowed": self.allowed,
            "reason": self.reason,
            "dry_run": self.dry_run,
            "risk_level": self.risk_level.value,
            "action_name": self.action_name,
            "details": dict(self.details),
        }


class AgentPolicy:
    def __init__(self, config: AgentPolicyConfig | None = None) -> None:
        self.config = config or AgentPolicyConfig()

    @property
    def allowed_actions(self) -> tuple[str, ...]:
        return tuple(sorted(self.config.action_allowlist))

    def classify_risk(self, action_name: str | None) -> RiskLevel:
        if action_name in {"dst_rollback", "dst_regenerate_world"}:
            return RiskLevel.HIGH
        if action_name in {"dst_announce", "dst_save"}:
            return RiskLevel.MEDIUM
        return RiskLevel.LOW

    def evaluate_event(self, event: CandidateEvent, state: InMemoryAgentState) -> PolicyOutcome:
        if state.has_processed(event.event_id):
            return PolicyOutcome(False, "duplicate_event", self.config.dry_run, RiskLevel.LOW)

        cooldown_key = self.event_cooldown_key(event)
        remaining = state.cooldown_remaining(cooldown_key)
        if remaining > 0:
            return PolicyOutcome(
                False,
                "cooldown",
                self.config.dry_run,
                RiskLevel.LOW,
                details={"cooldown_key": cooldown_key, "remaining_seconds": remaining},
            )

        return PolicyOutcome(True, "allowed", self.config.dry_run, RiskLevel.LOW)

    def evaluate_decision(
        self,
        event: CandidateEvent,
        decision: ModelDecision,
        state: InMemoryAgentState,
    ) -> PolicyOutcome:
        action_name = decision.action_name
        risk_level = self.classify_risk(action_name)
        if action_name is None:
            return PolicyOutcome(True, "no_action", self.config.dry_run, risk_level)

        if action_name not in self.config.action_allowlist:
            return PolicyOutcome(False, "action_not_allowlisted", self.config.dry_run, risk_level, action_name)

        if self.config.mutating_actions_disabled and action_name in MUTATING_ACTIONS:
            return PolicyOutcome(False, "mutating_actions_disabled", self.config.dry_run, risk_level, action_name)

        cooldown_key = self.action_cooldown_key(event, action_name)
        remaining = state.cooldown_remaining(cooldown_key)
        if remaining > 0:
            return PolicyOutcome(
                False,
                "cooldown",
                self.config.dry_run,
                risk_level,
                action_name,
                {"cooldown_key": cooldown_key, "remaining_seconds": remaining},
            )

        if action_name == "dst_announce":
            message = decision.action_arguments.get("message")
            if not isinstance(message, str) or not message.strip():
                return PolicyOutcome(False, "invalid_announcement_text", self.config.dry_run, risk_level, action_name)
            if len(message) > self.config.max_announcement_length:
                return PolicyOutcome(
                    False,
                    "announcement_too_long",
                    self.config.dry_run,
                    risk_level,
                    action_name,
                    {"max_length": self.config.max_announcement_length, "actual_length": len(message)},
                )

        return PolicyOutcome(True, "allowed", self.config.dry_run, risk_level, action_name)

    def mark_action_cooldown(
        self,
        event: CandidateEvent,
        decision: ModelDecision,
        state: InMemoryAgentState,
    ) -> None:
        if decision.action_name is None:
            return
        state.set_cooldown(self.action_cooldown_key(event, decision.action_name), self.config.cooldown_seconds)
        state.set_cooldown(self.event_cooldown_key(event), self.config.cooldown_seconds)

    @staticmethod
    def event_cooldown_key(event: CandidateEvent) -> str:
        return f"event:{event.source}:{event.player or 'global'}"

    @staticmethod
    def action_cooldown_key(event: CandidateEvent, action_name: str) -> str:
        return f"action:{action_name}:{event.player or 'global'}"
