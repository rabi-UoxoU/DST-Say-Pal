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
    conservative_mode: bool = False
    load_error: str | None = None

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

    def snapshot(self) -> dict[str, Any]:
        now = self.clock()
        active_cooldowns = {
            key: max(0.0, expires_at - now)
            for key, expires_at in sorted(self.cooldown_until.items())
            if expires_at > now
        }
        return {
            "backend": type(self).__name__,
            "processed_event_count": len(self.processed_event_ids),
            "cursor_count": len(self.cursors),
            "cursors": dict(sorted(self.cursors.items())),
            "active_cooldown_count": len(active_cooldowns),
            "active_cooldowns": active_cooldowns,
            "audit_record_count": len(self.audit_log),
            "last_audit": None if not self.audit_log else _audit_record_summary(self.audit_log[-1]),
            "conservative_mode": self.conservative_mode,
            "load_error": self.load_error,
        }

    def flush(self) -> None:
        return None


def _audit_record_summary(record: AuditRecord) -> dict[str, Any]:
    return {
        "correlation_id": record.correlation_id,
        "event_id": record.event_id,
        "stage": record.stage,
        "status": record.outcome.get("status"),
        "recorded_at": record.recorded_at,
    }
