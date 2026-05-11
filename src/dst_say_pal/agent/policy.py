from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from dst_say_pal.agent.decision import ModelDecision
from dst_say_pal.agent.events import CandidateEvent
from dst_say_pal.agent.state import InMemoryAgentState


DEFAULT_ACTION_ALLOWLIST = frozenset({"dst_status", "dst_start", "dst_announce"})
MUTATING_ACTIONS = frozenset({"dst_start", "dst_announce", "dst_save", "dst_rollback", "dst_regenerate_world"})
HIGH_RISK_ACTIONS = frozenset({"dst_rollback", "dst_regenerate_world"})
SENSITIVE_ACTIONS = frozenset({"dst_save", "dst_rollback", "dst_regenerate_world"})


class RiskLevel(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


@dataclass(frozen=True, slots=True)
class AgentPolicyConfig:
    dry_run: bool = True
    cooldown_seconds: float = 30.0
    per_player_cooldown_seconds: float | None = None
    global_cooldown_seconds: float | None = None
    action_allowlist: frozenset[str] = DEFAULT_ACTION_ALLOWLIST
    max_announcement_length: int = 500
    mutating_actions_disabled: bool = False
    ignored_players: frozenset[str] = frozenset()
    ignored_messages: frozenset[str] = frozenset()
    ignored_categories: frozenset[str] = frozenset()
    sensitive_action_policy: frozenset[str] = frozenset()
    authorized_players: frozenset[str] = frozenset()
    player_roles: Mapping[str, frozenset[str]] = field(default_factory=dict)
    authorized_roles: frozenset[str] = frozenset()
    max_actions_per_window: int | None = None
    action_frequency_window_seconds: float = 60.0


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
        if action_name in HIGH_RISK_ACTIONS:
            return RiskLevel.HIGH
        if action_name in {"dst_start", "dst_announce", "dst_save"}:
            return RiskLevel.MEDIUM
        return RiskLevel.LOW

    def evaluate_event(self, event: CandidateEvent, state: InMemoryAgentState) -> PolicyOutcome:
        if state.has_processed(event.event_id):
            return PolicyOutcome(False, "duplicate_event", self.config.dry_run, RiskLevel.LOW)

        ignored_reason = self._ignored_event_reason(event)
        if ignored_reason is not None:
            reason, details = ignored_reason
            return PolicyOutcome(False, reason, self.config.dry_run, RiskLevel.LOW, details=details)

        cooldown_outcome = self._cooldown_outcome(
            state,
            keys=(
                (self.event_player_cooldown_key(event), "per_player"),
                (self.event_global_cooldown_key(event), "global"),
            ),
            risk_level=RiskLevel.LOW,
        )
        if cooldown_outcome is not None:
            return cooldown_outcome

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

        if state.conservative_mode and action_name in MUTATING_ACTIONS:
            return PolicyOutcome(False, "conservative_mode", self.config.dry_run, risk_level, action_name)

        sensitive_outcome = self._sensitive_action_outcome(event, action_name, risk_level)
        if sensitive_outcome is not None:
            return sensitive_outcome

        cooldown_outcome = self._cooldown_outcome(
            state,
            keys=(
                (self.action_player_cooldown_key(event, action_name), "per_player"),
                (self.action_global_cooldown_key(action_name), "global"),
            ),
            risk_level=risk_level,
            action_name=action_name,
        )
        if cooldown_outcome is not None:
            return cooldown_outcome

        frequency_outcome = self._action_frequency_outcome(event, action_name, state, risk_level)
        if frequency_outcome is not None:
            return frequency_outcome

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
        state.set_cooldown(
            self.action_player_cooldown_key(event, decision.action_name),
            self._per_player_cooldown_seconds(),
        )
        state.set_cooldown(self.action_global_cooldown_key(decision.action_name), self._global_cooldown_seconds())
        state.set_cooldown(self.event_player_cooldown_key(event), self._per_player_cooldown_seconds())
        state.set_cooldown(self.event_global_cooldown_key(event), self._global_cooldown_seconds())

    @staticmethod
    def event_cooldown_key(event: CandidateEvent) -> str:
        return AgentPolicy.event_player_cooldown_key(event)

    @staticmethod
    def event_player_cooldown_key(event: CandidateEvent) -> str:
        return f"event:{event.source}:{event.player or 'global'}"

    @staticmethod
    def action_cooldown_key(event: CandidateEvent, action_name: str) -> str:
        return AgentPolicy.action_player_cooldown_key(event, action_name)

    @staticmethod
    def event_global_cooldown_key(event: CandidateEvent) -> str:
        return f"event:{event.source}:global"

    @staticmethod
    def action_player_cooldown_key(event: CandidateEvent, action_name: str) -> str:
        return f"action:{action_name}:{event.player or 'global'}"

    @staticmethod
    def action_global_cooldown_key(action_name: str) -> str:
        return f"action:{action_name}:global"

    def _per_player_cooldown_seconds(self) -> float:
        if self.config.per_player_cooldown_seconds is not None:
            return self.config.per_player_cooldown_seconds
        return self.config.cooldown_seconds

    def _global_cooldown_seconds(self) -> float:
        if self.config.global_cooldown_seconds is not None:
            return self.config.global_cooldown_seconds
        return self.config.cooldown_seconds

    def _ignored_event_reason(self, event: CandidateEvent) -> tuple[str, dict[str, Any]] | None:
        if event.player is not None and self._norm(event.player) in self._norm_set(self.config.ignored_players):
            return "ignored_player", {"player": event.player}

        message = event.message or ""
        if message:
            normalized_message = self._norm(message)
            for ignored in self._norm_set(self.config.ignored_messages):
                if ignored and ignored in normalized_message:
                    return "ignored_message", {"message_pattern": ignored}

        categories = self._event_categories(event)
        ignored_categories = self._norm_set(self.config.ignored_categories)
        matched = sorted(categories & ignored_categories)
        if matched:
            return "ignored_category", {"categories": matched}
        return None

    def _event_categories(self, event: CandidateEvent) -> set[str]:
        categories = {self._norm(event.source), self._norm(event.type)}
        for observation in event.observations:
            metric = observation.get("metric")
            provider = observation.get("provider")
            if isinstance(metric, str):
                categories.add(self._norm(metric))
            if isinstance(provider, str):
                categories.add(self._norm(provider))
        return categories

    def _sensitive_action_outcome(
        self,
        event: CandidateEvent,
        action_name: str,
        risk_level: RiskLevel,
    ) -> PolicyOutcome | None:
        is_sensitive = action_name in SENSITIVE_ACTIONS or risk_level == RiskLevel.HIGH
        if not is_sensitive:
            return None

        if action_name not in self.config.sensitive_action_policy:
            reason = "high_risk_action_denied" if risk_level == RiskLevel.HIGH else "sensitive_action_policy_required"
            return PolicyOutcome(False, reason, self.config.dry_run, risk_level, action_name)

        if not self._is_actor_authorized(event):
            return PolicyOutcome(
                False,
                "actor_not_authorized",
                self.config.dry_run,
                risk_level,
                action_name,
                {"player": event.player, "authorized_roles": sorted(self.config.authorized_roles)},
            )
        return None

    def _is_actor_authorized(self, event: CandidateEvent) -> bool:
        if event.player is None:
            return False
        player = self._norm(event.player)
        if player in self._norm_set(self.config.authorized_players):
            return True
        player_roles = self.config.player_roles.get(event.player, frozenset())
        if not player_roles:
            player_roles = self.config.player_roles.get(player, frozenset())
        return bool(self._norm_set(player_roles) & self._norm_set(self.config.authorized_roles))

    def _cooldown_outcome(
        self,
        state: InMemoryAgentState,
        *,
        keys: tuple[tuple[str, str], ...],
        risk_level: RiskLevel,
        action_name: str | None = None,
    ) -> PolicyOutcome | None:
        for key, scope in keys:
            remaining = state.cooldown_remaining(key)
            if remaining > 0:
                return PolicyOutcome(
                    False,
                    f"{scope}_cooldown",
                    self.config.dry_run,
                    risk_level,
                    action_name,
                    {"cooldown_key": key, "remaining_seconds": remaining, "scope": scope},
                )
        return None

    def _action_frequency_outcome(
        self,
        event: CandidateEvent,
        action_name: str,
        state: InMemoryAgentState,
        risk_level: RiskLevel,
    ) -> PolicyOutcome | None:
        limit = self.config.max_actions_per_window
        if limit is None:
            return None
        if limit < 1:
            return PolicyOutcome(
                False,
                "max_action_frequency_exceeded",
                self.config.dry_run,
                risk_level,
                action_name,
                {"limit": limit, "window_seconds": self.config.action_frequency_window_seconds, "count": 0},
            )

        now = state.clock()
        window_started_at = now - self.config.action_frequency_window_seconds
        global_count = 0
        player_count = 0
        for record in state.audit_log:
            if record.recorded_at < window_started_at or record.stage != "execution":
                continue
            outcome = dict(record.outcome)
            if outcome.get("status") != "executed":
                continue
            decision = outcome.get("decision")
            if not isinstance(decision, Mapping) or decision.get("action_name") != action_name:
                continue
            global_count += 1
            executed_event = outcome.get("event")
            if isinstance(executed_event, Mapping) and executed_event.get("player") == event.player:
                player_count += 1

        if global_count >= limit:
            return PolicyOutcome(
                False,
                "max_action_frequency_exceeded",
                self.config.dry_run,
                risk_level,
                action_name,
                {
                    "scope": "global",
                    "limit": limit,
                    "window_seconds": self.config.action_frequency_window_seconds,
                    "count": global_count,
                },
            )
        if event.player is not None and player_count >= limit:
            return PolicyOutcome(
                False,
                "max_action_frequency_exceeded",
                self.config.dry_run,
                risk_level,
                action_name,
                {
                    "scope": "per_player",
                    "limit": limit,
                    "window_seconds": self.config.action_frequency_window_seconds,
                    "count": player_count,
                    "player": event.player,
                },
            )
        return None

    @staticmethod
    def _norm(value: str) -> str:
        return value.casefold()

    @classmethod
    def _norm_set(cls, values: frozenset[str] | set[str]) -> set[str]:
        return {cls._norm(value) for value in values}
