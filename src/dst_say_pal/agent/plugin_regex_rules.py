from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, SERVER_LOG_CONDITION_EVENT, AgentEvent
from dst_say_pal.agent.log_events import LOBBY_DISCONNECT_CATEGORY
from dst_say_pal.agent.plugins_core import AgentPluginBase, PluginAck, PluginContext
from dst_say_pal.agent.plugins_runtime import CapabilityCallContext, CapabilityResult, PluginRuntime


SUPPORTED_CHAT_ACTIONS = frozenset({"dst_status", "dst_announce"})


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

    def __init__(
        self,
        rules: Sequence[ChatCommandRule],
        *,
        runtime: PluginRuntime | None = None,
        case_sensitive: bool = False,
    ) -> None:
        super().__init__(plugin_type=self.type, name=self.name, subscriptions=self.subscriptions)
        self.runtime = runtime
        self.rules = tuple(rules)
        self.case_sensitive = case_sensitive

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        message = event.payload.get("message")
        if not isinstance(message, str) or not message.strip():
            return PluginAck.ignored(reason="chat_message_missing")

        token = message.strip().split(maxsplit=1)[0]
        normalized_token = token if self.case_sensitive else token.lower()
        for rule in self.rules:
            command = rule.command if self.case_sensitive else rule.command.lower()
            if normalized_token == command:
                return await self._accept_matched_rule(rule, event, context)
        return PluginAck.ignored(reason="no_chat_command_rule_matched")

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        return await self.accept_event(event, context)

    async def _accept_matched_rule(
        self,
        rule: ChatCommandRule,
        event: AgentEvent,
        context: PluginContext,
    ) -> PluginAck:
        if rule.action_name not in SUPPORTED_CHAT_ACTIONS:
            return PluginAck.rejected(
                reason="unsupported_chat_command_action",
                details={"action_name": rule.action_name, "command": rule.command},
            )
        if self.runtime is None or self.runtime.capabilities is None:
            return PluginAck.rejected(
                reason="capabilities_unavailable",
                details={"action_name": rule.action_name, "command": rule.command},
            )

        capability_context = CapabilityCallContext(
            plugin_name=self.name,
            correlation_id=context.correlation_id,
            event_id=event.event_id,
        )
        if rule.action_name == "dst_status":
            status_result = await self.runtime.capabilities.server.status(context=capability_context)
            reply_result: CapabilityResult | None = None
            if status_result.ok:
                reply_result = await self.runtime.capabilities.chat.reply(
                    _status_reply_message(status_result.response),
                    context=capability_context,
                )
            return PluginAck.accepted(
                reason="chat_command_rule_matched",
                details={
                    "action_name": rule.action_name,
                    "command": rule.command,
                    "server_status_ok": status_result.ok,
                    "chat_reply_ok": reply_result.ok if reply_result is not None else None,
                },
            )

        message = rule.arguments.get("message")
        if not isinstance(message, str) or not message.strip():
            return PluginAck.rejected(
                reason="invalid_announce_message",
                details={"action_name": rule.action_name, "command": rule.command},
            )
        category = rule.arguments.get("category", "agent")
        if not isinstance(category, str) or not category.strip():
            return PluginAck.rejected(
                reason="invalid_announce_category",
                details={"action_name": rule.action_name, "command": rule.command},
            )
        timeout = rule.arguments.get("timeout", 10.0)
        if not isinstance(timeout, int | float) or isinstance(timeout, bool) or timeout <= 0:
            return PluginAck.rejected(
                reason="invalid_announce_timeout",
                details={"action_name": rule.action_name, "command": rule.command},
            )
        reply_result = await self.runtime.capabilities.chat.reply(
            message,
            category=category,
            timeout=float(timeout),
            context=capability_context,
        )
        return PluginAck.accepted(
            reason="chat_command_rule_matched",
            details={
                "action_name": rule.action_name,
                "command": rule.command,
                "chat_reply_ok": reply_result.ok,
            },
        )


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

    async def accept_event(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        category = event.payload.get("category")
        if not isinstance(category, str) or not category:
            return PluginAck.ignored(reason="server_log_category_missing")

        for rule in self.rules:
            if category != rule.category:
                continue
            if rule.action_name is not None:
                return PluginAck.rejected(
                    reason="unsupported_server_log_condition_action",
                    details={"action_name": rule.action_name, "category": rule.category},
                )
            return PluginAck.accepted(
                reason="server_log_condition_rule_matched",
                details={
                    "category": category,
                    "message_excerpt": event.payload.get("message_excerpt"),
                    "matched_rule": rule.category,
                    **dict(rule.audit_payload),
                },
            )
        return PluginAck.ignored(reason="no_server_log_condition_rule_matched")

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginAck:
        return await self.accept_event(event, context)


def _status_reply_message(response: Mapping[str, Any] | None) -> str:
    body = response.get("body") if isinstance(response, Mapping) else None
    if isinstance(body, Mapping):
        lifecycle_state = body.get("lifecycle_state")
        if isinstance(lifecycle_state, str) and lifecycle_state:
            return f"Server status: {lifecycle_state}"
        state = body.get("state")
        if isinstance(state, str) and state:
            return f"Server status: {state}"
    return "Server status received"
