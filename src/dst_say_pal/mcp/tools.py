from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Protocol

from mcp.server.fastmcp import FastMCP

from dst_say_pal.control_client import ControlSuccessResponse
from dst_say_pal.mcp.results import MCPErrorResponse, MCPToolResult, client_tool_result, error_tool_result
from dst_say_pal.mcp.schemas import (
    STRICT_EMPTY_OBJECT_SCHEMA,
    AnnounceCategory,
    AnnounceMessage,
    NonNegativeInteger,
    PositiveNumber,
)


class DSTControlClient(Protocol):
    def status(self) -> ControlSuccessResponse: ...

    def start(self) -> ControlSuccessResponse: ...

    def regenerate_world(self, *, timeout: float) -> ControlSuccessResponse: ...

    def announce(
        self,
        message: str,
        *,
        interval: float | None = None,
        category: str | None = None,
        timeout: float,
    ) -> ControlSuccessResponse: ...

    def save(self, *, timeout: float) -> ControlSuccessResponse: ...

    def rollback(self, *, days: int, timeout: float) -> ControlSuccessResponse: ...


ClientFactory = Callable[[], DSTControlClient]

DEFAULT_REGENERATE_TIMEOUT = 360.0
DEFAULT_ANNOUNCE_TIMEOUT = 10.0
DEFAULT_SAVE_TIMEOUT = 30.0
DEFAULT_ROLLBACK_DAYS = 1
DEFAULT_ROLLBACK_TIMEOUT = 180.0


def validate_tool_payload(
    tool_name: str,
    payload: Mapping[str, Any] | None,
) -> MCPErrorResponse | None:
    if tool_name == "dst_announce":
        message = None if payload is None else payload.get("message")
        if isinstance(message, str) and not message.strip():
            return {
                "error": {
                    "operation": "validate_tool_payload",
                    "category": "validation",
                    "tool_name": tool_name,
                    "field": "message",
                    "error_type": "blank_message",
                    "message": "message must contain non-whitespace characters",
                }
            }

    return None


def _forbid_extra_tool_arguments(server: FastMCP, tool_name: str) -> None:
    tool = server._tool_manager.get_tool(tool_name)
    if tool is None:
        raise RuntimeError(f"tool was not registered: {tool_name}")

    tool.fn_metadata.arg_model.model_config["extra"] = "forbid"
    tool.fn_metadata.arg_model.model_rebuild(force=True)
    tool.parameters = tool.fn_metadata.arg_model.model_json_schema(by_alias=True)


def _set_strict_empty_tool_schema(server: FastMCP, tool_name: str) -> None:
    _forbid_extra_tool_arguments(server, tool_name)

    tool = server._tool_manager.get_tool(tool_name)
    if tool is None:
        raise RuntimeError(f"tool was not registered: {tool_name}")

    tool.parameters.update(STRICT_EMPTY_OBJECT_SCHEMA)


def register_tools(server: FastMCP, client_factory: ClientFactory) -> FastMCP:
    @server.tool(name="dst_status", structured_output=False)
    def dst_status() -> MCPToolResult:
        return client_tool_result("dst_status", lambda: client_factory().status())

    _set_strict_empty_tool_schema(server, "dst_status")

    @server.tool(name="dst_start", structured_output=False)
    def dst_start() -> MCPToolResult:
        return client_tool_result("dst_start", lambda: client_factory().start())

    _set_strict_empty_tool_schema(server, "dst_start")

    @server.tool(name="dst_regenerate_world", structured_output=False)
    def dst_regenerate_world(
        timeout: PositiveNumber | None = None,
    ) -> MCPToolResult:
        return client_tool_result(
            "dst_regenerate_world",
            lambda: client_factory().regenerate_world(timeout=timeout or DEFAULT_REGENERATE_TIMEOUT),
        )

    _forbid_extra_tool_arguments(server, "dst_regenerate_world")

    @server.tool(name="dst_announce", structured_output=False)
    def dst_announce(
        message: AnnounceMessage,
        interval: PositiveNumber | None = None,
        category: AnnounceCategory | None = None,
        timeout: PositiveNumber | None = None,
    ) -> MCPToolResult:
        payload = {
            "message": message,
            "interval": interval,
            "category": category,
            "timeout": timeout,
        }
        validation_error = validate_tool_payload("dst_announce", payload)
        if validation_error is not None:
            return error_tool_result(validation_error)

        return client_tool_result(
            "dst_announce",
            lambda: client_factory().announce(
                message,
                interval=interval,
                category=category,
                timeout=timeout or DEFAULT_ANNOUNCE_TIMEOUT,
            ),
        )

    _forbid_extra_tool_arguments(server, "dst_announce")

    @server.tool(name="dst_save", structured_output=False)
    def dst_save(timeout: PositiveNumber | None = None) -> MCPToolResult:
        return client_tool_result(
            "dst_save",
            lambda: client_factory().save(timeout=timeout or DEFAULT_SAVE_TIMEOUT),
        )

    _forbid_extra_tool_arguments(server, "dst_save")

    @server.tool(name="dst_rollback", structured_output=False)
    def dst_rollback(
        days: NonNegativeInteger | None = None,
        timeout: PositiveNumber | None = None,
    ) -> MCPToolResult:
        return client_tool_result(
            "dst_rollback",
            lambda: client_factory().rollback(
                days=DEFAULT_ROLLBACK_DAYS if days is None else days,
                timeout=timeout or DEFAULT_ROLLBACK_TIMEOUT,
            ),
        )

    _forbid_extra_tool_arguments(server, "dst_rollback")

    return server
