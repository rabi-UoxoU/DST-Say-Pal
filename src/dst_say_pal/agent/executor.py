from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
import re
from typing import Any, Protocol

from dst_say_pal.control_client import ControlClient, ControlClientError, ControlSuccessResponse
from dst_say_pal.mcp.schemas import ANNOUNCE_CATEGORY_PATTERN


APPROVED_ACTIONS = frozenset(
    {
        "dst_status",
        "dst_start",
        "dst_announce",
        "dst_save",
        "dst_rollback",
        "dst_regenerate_world",
    }
)
DEFAULT_REGENERATE_TIMEOUT = 360.0
DEFAULT_ANNOUNCE_TIMEOUT = 10.0
DEFAULT_SAVE_TIMEOUT = 30.0
DEFAULT_ROLLBACK_DAYS = 1
DEFAULT_ROLLBACK_TIMEOUT = 180.0


class ActionValidationError(ValueError):
    def __init__(self, *, action_name: str, field: str, error_type: str, message: str) -> None:
        super().__init__(message)
        self.action_name = action_name
        self.field = field
        self.error_type = error_type
        self.message = message

    def to_error(self) -> dict[str, Any]:
        return {
            "operation": "validate_action_arguments",
            "category": "validation",
            "action_name": self.action_name,
            "field": self.field,
            "error_type": self.error_type,
            "message": self.message,
        }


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


class ControlClientActionExecutor:
    """MCP-equivalent executor for approved DST tools.

    The MCP server tools in this repository are thin wrappers over ControlClient.
    This adapter preserves the same controlled tool boundary for Agent execution
    without importing runtime code, constructing Lua, or accepting arbitrary API
    endpoints. Policy must still approve decisions before this executor is called.
    """

    def __init__(self, client_factory: Callable[[], ControlClient] | None = None) -> None:
        self._client_factory = client_factory or ControlClient

    def execute(self, action_name: str, arguments: Mapping[str, Any]) -> ActionExecutionResult:
        copied_arguments = dict(arguments)
        try:
            response = self._execute_validated(action_name, copied_arguments)
        except ActionValidationError as exc:
            return ActionExecutionResult(
                action_name=action_name,
                arguments=copied_arguments,
                ok=False,
                error=exc.to_error(),
            )
        except ControlClientError as exc:
            error = dict(exc.to_dict()["error"])
            error["action_name"] = action_name
            return ActionExecutionResult(
                action_name=action_name,
                arguments=copied_arguments,
                ok=False,
                error=error,
            )
        except Exception as exc:
            return ActionExecutionResult(
                action_name=action_name,
                arguments=copied_arguments,
                ok=False,
                error={
                    "operation": "execute_action",
                    "category": "execution",
                    "action_name": action_name,
                    "error_type": type(exc).__name__,
                },
            )

        return ActionExecutionResult(
            action_name=action_name,
            arguments=copied_arguments,
            ok=True,
            response=response,
        )

    def _execute_validated(self, action_name: str, arguments: Mapping[str, Any]) -> ControlSuccessResponse:
        if action_name not in APPROVED_ACTIONS:
            raise ActionValidationError(
                action_name=action_name,
                field="action_name",
                error_type="unknown_action",
                message="action is not an approved executor tool",
            )

        if action_name == "dst_status":
            self._forbid_extra_arguments(action_name, arguments, frozenset())
            return self._client_factory().status()

        if action_name == "dst_start":
            self._forbid_extra_arguments(action_name, arguments, frozenset())
            return self._client_factory().start()

        if action_name == "dst_announce":
            self._forbid_extra_arguments(
                action_name,
                arguments,
                frozenset({"message", "interval", "category", "timeout"}),
            )
            message = self._required_string(action_name, arguments, "message")
            if not message.strip():
                raise ActionValidationError(
                    action_name=action_name,
                    field="message",
                    error_type="blank_message",
                    message="message must contain non-whitespace characters",
                )
            if len(message) > 500:
                raise ActionValidationError(
                    action_name=action_name,
                    field="message",
                    error_type="message_too_long",
                    message="message must be 500 characters or fewer",
                )
            interval = self._optional_positive_number(action_name, arguments, "interval")
            category = self._optional_string(action_name, arguments, "category")
            if category is not None and re.fullmatch(ANNOUNCE_CATEGORY_PATTERN, category) is None:
                raise ActionValidationError(
                    action_name=action_name,
                    field="category",
                    error_type="invalid_category",
                    message="category must contain only letters, numbers, underscores, dots, or hyphens",
                )
            timeout = self._optional_positive_number(action_name, arguments, "timeout") or DEFAULT_ANNOUNCE_TIMEOUT
            return self._client_factory().announce(
                message,
                interval=interval,
                category=category,
                timeout=timeout,
            )

        if action_name == "dst_save":
            self._forbid_extra_arguments(action_name, arguments, frozenset({"timeout"}))
            timeout = self._optional_positive_number(action_name, arguments, "timeout") or DEFAULT_SAVE_TIMEOUT
            return self._client_factory().save(timeout=timeout)

        if action_name == "dst_rollback":
            self._forbid_extra_arguments(action_name, arguments, frozenset({"days", "timeout"}))
            days = self._optional_non_negative_integer(action_name, arguments, "days")
            timeout = self._optional_positive_number(action_name, arguments, "timeout") or DEFAULT_ROLLBACK_TIMEOUT
            return self._client_factory().rollback(
                days=DEFAULT_ROLLBACK_DAYS if days is None else days,
                timeout=timeout,
            )

        self._forbid_extra_arguments(action_name, arguments, frozenset({"timeout"}))
        timeout = self._optional_positive_number(action_name, arguments, "timeout") or DEFAULT_REGENERATE_TIMEOUT
        return self._client_factory().regenerate_world(timeout=timeout)

    @staticmethod
    def _forbid_extra_arguments(action_name: str, arguments: Mapping[str, Any], allowed: frozenset[str]) -> None:
        extras = sorted(set(arguments) - allowed)
        if extras:
            raise ActionValidationError(
                action_name=action_name,
                field=extras[0],
                error_type="unexpected_argument",
                message=f"unexpected argument: {extras[0]}",
            )

    @staticmethod
    def _required_string(action_name: str, arguments: Mapping[str, Any], field: str) -> str:
        value = arguments.get(field)
        if not isinstance(value, str):
            raise ActionValidationError(
                action_name=action_name,
                field=field,
                error_type="invalid_type",
                message=f"{field} must be a string",
            )
        return value

    @staticmethod
    def _optional_string(action_name: str, arguments: Mapping[str, Any], field: str) -> str | None:
        value = arguments.get(field)
        if value is None:
            return None
        if not isinstance(value, str):
            raise ActionValidationError(
                action_name=action_name,
                field=field,
                error_type="invalid_type",
                message=f"{field} must be a string",
            )
        return value

    @staticmethod
    def _optional_positive_number(action_name: str, arguments: Mapping[str, Any], field: str) -> float | None:
        value = arguments.get(field)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise ActionValidationError(
                action_name=action_name,
                field=field,
                error_type="invalid_type",
                message=f"{field} must be a positive number",
            )
        number = float(value)
        if number <= 0:
            raise ActionValidationError(
                action_name=action_name,
                field=field,
                error_type="invalid_value",
                message=f"{field} must be greater than zero",
            )
        return number

    @staticmethod
    def _optional_non_negative_integer(action_name: str, arguments: Mapping[str, Any], field: str) -> int | None:
        value = arguments.get(field)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ActionValidationError(
                action_name=action_name,
                field=field,
                error_type="invalid_type",
                message=f"{field} must be a non-negative integer",
            )
        if value < 0:
            raise ActionValidationError(
                action_name=action_name,
                field=field,
                error_type="invalid_value",
                message=f"{field} must be zero or greater",
            )
        return value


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
