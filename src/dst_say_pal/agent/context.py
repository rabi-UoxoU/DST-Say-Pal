from __future__ import annotations

from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
import re
from typing import Any

from dst_say_pal.agent.event_model import CHAT_MESSAGE_EVENT, AgentEvent
from dst_say_pal.agent.events import CandidateEvent


SECRET_REPLACEMENT = "[REDACTED]"
TRUNCATION_MARKER = "...[truncated]"
RAW_LOG_REPLACEMENT = "[FILTERED_RAW_LOG]"

_SECRET_KEY_RE = re.compile(r"(api[_-]?key|auth|credential|password|secret|token)", re.IGNORECASE)
_SECRET_VALUE_RE = re.compile(
    r"(?i)\b(api[_-]?key|authorization|bearer|password|secret|token)\b\s*[:=]\s*([^\s,;]+)"
)
_LOCAL_PATH_RE = re.compile(r"(?<![\w.-])(?:/[A-Za-z0-9._-][^\s,;:]*|[A-Za-z]:\\[^\s,;:]*)")
_RAW_LOG_KEY_RE = re.compile(r"(raw[_-]?logs?|server[_-]?logs?|log[_-]?lines?)", re.IGNORECASE)
_RELEVANT_LOG_KEY_RE = re.compile(r"(summary|error|reason|status)", re.IGNORECASE)


def redact_sensitive(value: Any, *, key: str | None = None, max_text_length: int = 500) -> Any:
    if key is not None and _RAW_LOG_KEY_RE.search(key) and not _RELEVANT_LOG_KEY_RE.search(key):
        return RAW_LOG_REPLACEMENT
    if key is not None and _SECRET_KEY_RE.search(key):
        return SECRET_REPLACEMENT
    if isinstance(value, Mapping):
        return {
            str(child_key): redact_sensitive(child_value, key=str(child_key), max_text_length=max_text_length)
            for child_key, child_value in value.items()
        }
    if isinstance(value, list):
        return [redact_sensitive(item, max_text_length=max_text_length) for item in value]
    if isinstance(value, tuple):
        return [redact_sensitive(item, max_text_length=max_text_length) for item in value]
    if isinstance(value, str):
        text = _SECRET_VALUE_RE.sub(lambda match: f"{match.group(1)}={SECRET_REPLACEMENT}", value)
        text = _LOCAL_PATH_RE.sub("[REDACTED_PATH]", text)
        if len(text) > max_text_length:
            text = f"{text[:max_text_length]}{TRUNCATION_MARKER}"
        return text
    return value


@dataclass(slots=True)
class ContextWindow:
    max_chats: int = 20
    max_observations: int = 20
    max_audit_records: int = 20
    max_text_length: int = 500
    _chats: deque[dict[str, Any]] = field(default_factory=deque, init=False, repr=False)
    _observations: deque[dict[str, Any]] = field(default_factory=deque, init=False, repr=False)
    _audit: deque[dict[str, Any]] = field(default_factory=deque, init=False, repr=False)

    def __post_init__(self) -> None:
        for name in ("max_chats", "max_observations", "max_audit_records", "max_text_length"):
            value = getattr(self, name)
            if value < 0:
                raise ValueError(f"{name} must be zero or greater")

    def record_event(self, event: CandidateEvent) -> None:
        if event.source == "chat-triggered":
            self._append_bounded(
                self._chats,
                {
                    "event_id": event.event_id,
                    "correlation_id": event.correlation_id,
                    "detected_at": event.detected_at,
                    "player": event.player,
                    "message": event.message,
                },
                self.max_chats,
            )
            return

        if event.source == "periodic-observation":
            self._append_bounded(
                self._observations,
                {
                    "event_id": event.event_id,
                    "correlation_id": event.correlation_id,
                    "detected_at": event.detected_at,
                    "player": event.player,
                    "observations": [dict(observation) for observation in event.observations],
                },
                self.max_observations,
            )

    def record_agent_event(self, event: AgentEvent) -> None:
        if event.type == CHAT_MESSAGE_EVENT:
            self._append_bounded(
                self._chats,
                {
                    "event_id": event.event_id,
                    "correlation_id": event.correlation_id,
                    "created_at": event.created_at,
                    "player": event.player,
                    "message": event.payload.get("message"),
                },
                self.max_chats,
            )
            return

        self._append_bounded(
            self._observations,
            {
                "event_id": event.event_id,
                "correlation_id": event.correlation_id,
                "created_at": event.created_at,
                "source": event.source,
                "event_type": event.type,
                "payload": dict(event.payload),
            },
            self.max_observations,
        )

    def record_plugin_outcome(
        self,
        *,
        correlation_id: str,
        event_id: str,
        plugin_name: str,
        outcome: Mapping[str, Any],
    ) -> None:
        summary: dict[str, Any] = {
            "correlation_id": correlation_id,
            "event_id": event_id,
            "stage": "plugin",
            "plugin_name": plugin_name,
            "status": outcome.get("status"),
        }
        result = outcome.get("result")
        if isinstance(result, Mapping):
            summary["result_type"] = result.get("result_type")
            summary["action_name"] = result.get("action_name")
        ack = outcome.get("ack")
        if isinstance(ack, Mapping):
            summary["ack_status"] = ack.get("status")
            summary["ack_reason"] = ack.get("reason")
        error_type = outcome.get("error_type")
        if error_type is not None:
            summary["error_type"] = error_type
        self._append_bounded(self._audit, summary, self.max_audit_records)

    def record_audit(
        self,
        *,
        correlation_id: str,
        event_id: str,
        stage: str,
        outcome: Mapping[str, Any],
    ) -> None:
        summary: dict[str, Any] = {
            "correlation_id": correlation_id,
            "event_id": event_id,
            "stage": stage,
            "status": outcome.get("status"),
        }
        policy = outcome.get("policy")
        if isinstance(policy, Mapping):
            summary["policy_reason"] = policy.get("reason")
            summary["action_name"] = policy.get("action_name")
        execution = outcome.get("execution")
        if isinstance(execution, Mapping):
            summary["execution_ok"] = execution.get("ok")
            summary["action_name"] = execution.get("action_name", summary.get("action_name"))
        error = outcome.get("error")
        if isinstance(error, Mapping):
            summary["error_type"] = error.get("error_type")
            summary["error_message"] = error.get("message")

        self._append_bounded(self._audit, summary, self.max_audit_records)

    def build(self, extra: Mapping[str, Any] | None = None) -> dict[str, Any]:
        context: dict[str, Any] = {
            "recent_chat": self._sanitize(list(self._chats)),
            "recent_observations": self._sanitize(list(self._observations)),
            "recent_audit": self._sanitize(list(self._audit)),
        }
        if extra:
            for key, value in extra.items():
                context[key] = self._sanitize(value, key=key)
        return context

    def _sanitize(self, value: Any, *, key: str | None = None) -> Any:
        return redact_sensitive(value, key=key, max_text_length=self.max_text_length)

    @staticmethod
    def _append_bounded(items: deque[dict[str, Any]], item: dict[str, Any], limit: int) -> None:
        if limit == 0:
            items.clear()
            return
        items.append(item)
        while len(items) > limit:
            items.popleft()
