from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.decision import MalformedDecisionError, ModelDecisionProvider
from dst_say_pal.agent.event_model import AgentEvent
from dst_say_pal.agent.events import CandidateEvent
from dst_say_pal.agent.plugins_core import AgentPluginBase, AuditOnly, NoAction, PluginContext, PluginResult, ProposedAction


class LLMDecisionPlugin(AgentPluginBase):
    type = "llm_decision"
    name = "llm-decision"

    def __init__(
        self,
        *,
        provider: ModelDecisionProvider,
        subscriptions: Iterable[str] = ("*",),
        allowed_actions: Iterable[str] = (),
    ) -> None:
        super().__init__(plugin_type=self.type, name=self.name, subscriptions=frozenset(subscriptions))
        self.provider = provider
        self.subscriptions = frozenset(subscriptions)
        self.allowed_actions = tuple(sorted(set(allowed_actions)))

    async def on_message(self, event: AgentEvent, context: PluginContext) -> PluginResult:
        try:
            decision = self.provider.decide(
                candidate_event_from_agent_event(event),
                context=build_llm_plugin_context(event, context),
                allowed_actions=self.allowed_actions,
            )
        except MalformedDecisionError as exc:
            return AuditOnly(
                payload={
                    "status": "rejected",
                    "error_type": "malformed_decision",
                    "message": str(exc),
                },
                severity="warning",
            )

        if not decision.has_action:
            return NoAction(reason=decision.rationale or "model_returned_no_action")
        return ProposedAction(
            action_name=decision.action_name or "",
            arguments=dict(decision.action_arguments),
            rationale=decision.rationale,
        )


def build_llm_plugin_context(event: AgentEvent, context: PluginContext) -> dict[str, Any]:
    return redact_sensitive(
        {
            "event": event.to_dict(),
            "context": dict(context.context),
            "state": dict(context.state),
            "metadata": dict(context.metadata),
            "correlation_id": context.correlation_id,
        }
    )


def candidate_event_from_agent_event(event: AgentEvent) -> CandidateEvent:
    message = event.payload.get("message")
    if not isinstance(message, str):
        message = event.payload.get("message_excerpt")
    observations = event.payload.get("observations", ())
    if not isinstance(observations, tuple):
        if isinstance(observations, list) and all(isinstance(item, Mapping) for item in observations):
            observations = tuple(dict(item) for item in observations)
        else:
            observations = ()
    return CandidateEvent(
        event_id=event.event_id,
        correlation_id=event.correlation_id,
        source=event.source,  # type: ignore[arg-type]
        type=event.type,  # type: ignore[arg-type]
        detected_at=event.created_at,
        player=event.player,
        message=message if isinstance(message, str) else None,
        observations=observations,  # type: ignore[arg-type]
    )
