from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class ActionExecutionResult:
    action_name: str
    arguments: Mapping[str, Any]
    ok: bool
    dry_run: bool = False
    response: Mapping[str, Any] | None = None
    error: Mapping[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "action_name": self.action_name,
            "arguments": dict(self.arguments),
            "ok": self.ok,
            "dry_run": self.dry_run,
            "response": None if self.response is None else dict(self.response),
            "error": None if self.error is None else dict(self.error),
        }


class MCPActionExecutor(Protocol):
    def execute(self, action_name: str, arguments: Mapping[str, Any]) -> ActionExecutionResult: ...


class FakeMCPActionExecutor:
    def __init__(
        self,
        *,
        failures: Sequence[str] = (),
        responses: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self.failures = set(failures)
        self.responses = dict(responses or {})
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, action_name: str, arguments: Mapping[str, Any]) -> ActionExecutionResult:
        copied_arguments = dict(arguments)
        self.calls.append((action_name, copied_arguments))
        if action_name in self.failures:
            return ActionExecutionResult(
                action_name=action_name,
                arguments=copied_arguments,
                ok=False,
                error={
                    "operation": "mcp_execute",
                    "category": "executor",
                    "action_name": action_name,
                    "error_type": "fake_failure",
                },
            )

        return ActionExecutionResult(
            action_name=action_name,
            arguments=copied_arguments,
            ok=True,
            response=self.responses.get(action_name, {"status": "ok"}),
        )


def dry_run_result(action_name: str, arguments: Mapping[str, Any]) -> ActionExecutionResult:
    return ActionExecutionResult(
        action_name=action_name,
        arguments=dict(arguments),
        ok=True,
        dry_run=True,
        response={"status": "dry_run"},
    )
