from __future__ import annotations

from collections.abc import Callable
import json
import logging
from typing import Any

from mcp.types import CallToolResult, TextContent

from dst_say_pal.control_client import ControlClientError, ControlSuccessResponse


LOGGER_NAME = "dst_say_pal.mcp"

MCPErrorResponse = dict[str, Any]
MCPToolResult = CallToolResult


def success_tool_result(response: ControlSuccessResponse) -> MCPToolResult:
    return CallToolResult(
        content=[
            TextContent(
                type="text",
                text=json.dumps(response, ensure_ascii=False),
            )
        ],
        structuredContent=dict(response),
        isError=False,
    )


def error_tool_result(response: MCPErrorResponse) -> MCPToolResult:
    return CallToolResult(
        content=[
            TextContent(
                type="text",
                text=json.dumps(response, ensure_ascii=False),
            )
        ],
        structuredContent=dict(response),
        isError=True,
    )


def internal_error_payload(tool_name: str, exc: Exception) -> MCPErrorResponse:
    logging.getLogger(LOGGER_NAME).error(
        "internal error while handling %s: %s",
        tool_name,
        type(exc).__name__,
    )
    return {
        "error": {
            "operation": "call_tool",
            "category": "internal",
            "tool_name": tool_name,
            "error_type": "internal_error",
        }
    }


def client_tool_result(
    tool_name: str,
    operation: Callable[[], ControlSuccessResponse],
) -> MCPToolResult:
    try:
        return success_tool_result(operation())
    except ControlClientError as exc:
        return error_tool_result(exc.to_dict())
    except Exception as exc:
        return error_tool_result(internal_error_payload(tool_name, exc))
