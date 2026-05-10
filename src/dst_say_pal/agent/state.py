from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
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


@dataclass(slots=True)
class JsonFileAgentState(InMemoryAgentState):
    path: Path = field(default_factory=Path)
    max_processed_event_ids: int = 1000
    max_audit_records: int = 200

    @classmethod
    def load(
        cls,
        path: str | Path,
        *,
        clock: Callable[[], float] = time.time,
        max_processed_event_ids: int = 1000,
        max_audit_records: int = 200,
    ) -> JsonFileAgentState:
        state = cls(
            clock=clock,
            path=Path(path),
            max_processed_event_ids=max_processed_event_ids,
            max_audit_records=max_audit_records,
        )
        if not state.path.exists():
            return state

        try:
            raw = json.loads(state.path.read_text(encoding="utf-8"))
            if not isinstance(raw, Mapping):
                raise ValueError("state file root must be an object")
            state.processed_event_ids = set(_string_list(raw.get("processed_event_ids", [])))
            state.cursors = _string_mapping(raw.get("cursors", {}))
            state.cooldown_until = _float_mapping(raw.get("cooldown_until", {}))
            state.audit_log = [_audit_record_from_json(item) for item in _object_list(raw.get("audit_log", []))]
            state._trim()
        except Exception as exc:
            state.processed_event_ids.clear()
            state.cursors.clear()
            state.cooldown_until.clear()
            state.audit_log.clear()
            state.conservative_mode = True
            state.load_error = f"{type(exc).__name__}: {exc}"
            state.record_audit(
                correlation_id="state-load",
                event_id="state-load",
                stage="state_load",
                outcome={
                    "status": "corrupt",
                    "state_path": str(state.path),
                    "error_type": type(exc).__name__,
                },
            )
        return state

    def mark_processed(self, event_id: str, *, cursor_name: str | None = None) -> None:
        InMemoryAgentState.mark_processed(self, event_id, cursor_name=cursor_name)
        self._trim()
        self.flush()

    def set_cooldown(self, key: str, seconds: float) -> None:
        InMemoryAgentState.set_cooldown(self, key, seconds)
        self.flush()

    def record_audit(
        self,
        *,
        correlation_id: str,
        event_id: str,
        stage: str,
        outcome: Mapping[str, Any],
    ) -> AuditRecord:
        record = InMemoryAgentState.record_audit(
            self,
            correlation_id=correlation_id,
            event_id=event_id,
            stage=stage,
            outcome=outcome,
        )
        self._trim()
        self.flush()
        return record

    def flush(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 1,
            "processed_event_ids": sorted(self.processed_event_ids),
            "cursors": dict(sorted(self.cursors.items())),
            "cooldown_until": dict(sorted(self.cooldown_until.items())),
            "audit_log": [_audit_record_to_json(record) for record in self.audit_log],
            "conservative_mode": self.conservative_mode,
        }
        temp_path = self.path.with_name(f".{self.path.name}.{os.getpid()}.tmp")
        temp_path.write_text(json.dumps(payload, ensure_ascii=False, sort_keys=True), encoding="utf-8")
        os.replace(temp_path, self.path)

    def _trim(self) -> None:
        if self.max_processed_event_ids > 0 and len(self.processed_event_ids) > self.max_processed_event_ids:
            self.processed_event_ids = set(sorted(self.processed_event_ids)[-self.max_processed_event_ids :])
        if self.max_audit_records > 0 and len(self.audit_log) > self.max_audit_records:
            self.audit_log = self.audit_log[-self.max_audit_records :]


def _audit_record_to_json(record: AuditRecord) -> dict[str, Any]:
    return {
        "correlation_id": record.correlation_id,
        "event_id": record.event_id,
        "stage": record.stage,
        "outcome": _json_safe(record.outcome),
        "recorded_at": record.recorded_at,
    }


def _audit_record_summary(record: AuditRecord) -> dict[str, Any]:
    return {
        "correlation_id": record.correlation_id,
        "event_id": record.event_id,
        "stage": record.stage,
        "status": record.outcome.get("status"),
        "recorded_at": record.recorded_at,
    }


def _audit_record_from_json(raw: Mapping[str, Any]) -> AuditRecord:
    return AuditRecord(
        correlation_id=str(raw["correlation_id"]),
        event_id=str(raw["event_id"]),
        stage=str(raw["stage"]),
        outcome=dict(raw.get("outcome", {})),
        recorded_at=float(raw["recorded_at"]),
    )


def _json_safe(value: Any) -> Any:
    try:
        json.dumps(value)
    except TypeError:
        if isinstance(value, Mapping):
            return {str(key): _json_safe(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [_json_safe(item) for item in value]
        return repr(value)
    return value


def _string_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        raise ValueError("expected list")
    return [str(item) for item in value]


def _object_list(value: Any) -> list[Mapping[str, Any]]:
    if not isinstance(value, list):
        raise ValueError("expected list")
    if not all(isinstance(item, Mapping) for item in value):
        raise ValueError("expected object list")
    return value


def _string_mapping(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise ValueError("expected object")
    return {str(key): str(item) for key, item in value.items()}


def _float_mapping(value: Any) -> dict[str, float]:
    if not isinstance(value, Mapping):
        raise ValueError("expected object")
    return {str(key): float(item) for key, item in value.items()}
