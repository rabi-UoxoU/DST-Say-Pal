from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, SERVER_LOG_CONDITION_EVENT, AgentEvent
from dst_say_pal.agent.log_events import LOBBY_DISCONNECT_CATEGORY
from dst_say_pal.agent.plugins_core import AgentPluginBase, AuditOnly, NoAction, PluginContext, PluginResult, ProposedAction


@dataclass(frozen=True, slots=True)
class ChatCommandRule:
    command: str
    action_name: str
    arguments: Mapping[str, Any] = field(default_factory=dict)
    rationale: str | None = None

    def __post_init__(self) -> None:
        if not self.command.strip():
            raise ValueError("command must be non-empty")
        if not self.command.startswith("!"):
            object.__setattr__(self, "command", f"!{self.command}")
        if not self.action_name.strip():
            raise ValueError("action_name must be non-empty")


class ChatCommandRulePlugin(AgentPluginBase):
    type = "chat_command_rules"
    name = "chat-command-rules"
    subscriptions = frozenset({CHAT_MESSAGE_EVENT})

    def __init__(self, rules: Sequence[ChatCommandRule], *, case_sensitive: bool = False) -> None:
        super().__init__(plugin_type=self.type, name=self.name, subscriptions=self.subscriptions)
        self.rules = tuple(rules)
        self.case_sensitive = case_sensitive

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginResult:
        message = event.payload.get("message")
        if not isinstance(message, str) or not message.strip():
            return NoAction(reason="chat_message_missing")

        token = message.strip().split(maxsplit=1)[0]
        normalized_token = token if self.case_sensitive else token.lower()
        for rule in self.rules:
            command = rule.command if self.case_sensitive else rule.command.lower()
            if normalized_token == command:
                return ProposedAction(
                    action_name=rule.action_name,
                    arguments=dict(rule.arguments),
                    rationale=rule.rationale or f"matched chat command {rule.command}",
                )
        return NoAction(reason="no_chat_command_rule_matched")


@dataclass(frozen=True, slots=True)
class ServerLogConditionRule:
    category: str = LOBBY_DISCONNECT_CATEGORY
    audit_payload: Mapping[str, Any] = field(default_factory=dict)
    action_name: str | None = None
    arguments: Mapping[str, Any] = field(default_factory=dict)
    rationale: str | None = None

    def __post_init__(self) -> None:
        if not self.category.strip():
            raise ValueError("category must be non-empty")
        if self.action_name is not None and not self.action_name.strip():
            raise ValueError("action_name must be non-empty when provided")


class ServerLogConditionRulePlugin(AgentPluginBase):
    type = "server_log_condition_rules"
    name = "server-log-condition-rules"
    subscriptions = frozenset({SERVER_LOG_CONDITION_EVENT})

    def __init__(self, rules: Sequence[ServerLogConditionRule]) -> None:
        super().__init__(plugin_type=self.type, name=self.name, subscriptions=self.subscriptions)
        self.rules = tuple(rules)

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginResult:
        category = event.payload.get("category")
        if not isinstance(category, str) or not category:
            return NoAction(reason="server_log_category_missing")

        for rule in self.rules:
            if category != rule.category:
                continue
            if rule.action_name is not None:
                return ProposedAction(
                    action_name=rule.action_name,
                    arguments=dict(rule.arguments),
                    rationale=rule.rationale or f"matched server log category {rule.category}",
                )
            return AuditOnly(
                payload={
                    "category": category,
                    "message_excerpt": event.payload.get("message_excerpt"),
                    "matched_rule": rule.category,
                    **dict(rule.audit_payload),
                },
                severity="warning",
            )
        return NoAction(reason="no_server_log_condition_rule_matched")
