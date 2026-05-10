from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import time
from typing import Any


@dataclass(frozen=True, slots=True)
class AuditRecord:
    correlation_id: str
    event_id: str
    stage: str
    outcome: Mapping[str, Any]
    recorded_at: float


@dataclass(slots=True)
class InMemoryAgentState:
    clock: Callable[[], float] = time.time
    processed_event_ids: set[str] = field(default_factory=set)
    cursors: dict[str, str] = field(default_factory=dict)
    cooldown_until: dict[str, float] = field(default_factory=dict)
    audit_log: list[AuditRecord] = field(default_factory=list)

    def has_processed(self, event_id: str) -> bool:
        return event_id in self.processed_event_ids

    def mark_processed(self, event_id: str, *, cursor_name: str | None = None) -> None:
        self.processed_event_ids.add(event_id)
        if cursor_name is not None:
            self.cursors[cursor_name] = event_id

    def get_cursor(self, cursor_name: str) -> str | None:
        return self.cursors.get(cursor_name)

    def set_cooldown(self, key: str, seconds: float) -> None:
        if seconds <= 0:
            self.cooldown_until.pop(key, None)
            return
        self.cooldown_until[key] = self.clock() + seconds

    def cooldown_remaining(self, key: str) -> float:
        remaining = self.cooldown_until.get(key, 0.0) - self.clock()
        return max(0.0, remaining)

    def is_on_cooldown(self, key: str) -> bool:
        return self.cooldown_remaining(key) > 0

    def record_audit(
        self,
        *,
        correlation_id: str,
        event_id: str,
        stage: str,
        outcome: Mapping[str, Any],
    ) -> AuditRecord:
        record = AuditRecord(
            correlation_id=correlation_id,
            event_id=event_id,
            stage=stage,
            outcome=dict(outcome),
            recorded_at=self.clock(),
        )
        self.audit_log.append(record)
        return record
