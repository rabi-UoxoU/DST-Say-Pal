from __future__ import annotations

import asyncio
import anyio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import tempfile
import threading
from typing import Any

import pytest
from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.server.fastmcp.exceptions import ToolError
from mcp.types import CallToolResult

from dst_say_pal.control_client import ControlClientError
from dst_say_pal.mcp import server as mcp_server
from dst_say_pal.mcp.schemas import ANNOUNCE_CATEGORY_PATTERN
from dst_say_pal.mcp.server import MCPServerConfig, load_config, load_config_from_env, parse_args


EXPECTED_DST_TOOL_NAMES = [
    "dst_status",
    "dst_start",
    "dst_regenerate_world",
    "dst_announce",
    "dst_save",
    "dst_rollback",
]
PROJECT_ROOT = Path(__file__).resolve().parents[1]


def assert_success_tool_result(
    result: object,
    expected_payload: dict[str, object],
) -> None:
    assert isinstance(result, CallToolResult)
    assert result.isError is False
    assert result.structuredContent == expected_payload
    assert len(result.content) == 1
    content = result.content[0]
    assert content.type == "text"
    assert json.loads(content.text) == expected_payload


def assert_error_tool_result(
    result: object,
    expected_payload: dict[str, object],
) -> None:
    assert isinstance(result, CallToolResult)
    assert result.isError is True
    assert result.structuredContent == expected_payload
    assert len(result.content) == 1
    content = result.content[0]
    assert content.type == "text"
    assert json.loads(content.text) == expected_payload


def test_mcp_server_config_defaults_to_local_api_base_url() -> None:
    assert MCPServerConfig().base_url == "http://127.0.0.1:8765"


def test_load_config_from_env_uses_new_dst_say_pal_environment_variables() -> None:
    config = load_config_from_env(
        {
            "DST_SAY_PAL_MCP_BASE_URL": "http://api.example:9000",
            "DST_SAY_PAL_MCP_TIMEOUT": "12.5",
            "DSTD_MCP_BASE_URL": "http://old.example:9000",
            "DSTD_MCP_TIMEOUT": "1",
        }
    )

    assert config == MCPServerConfig(
        base_url="http://api.example:9000",
        request_timeout=12.5,
    )


def test_load_config_from_env_rejects_invalid_timeout() -> None:
    with pytest.raises(ValueError, match="DST_SAY_PAL_MCP_TIMEOUT must be a float"):
        load_config_from_env({"DST_SAY_PAL_MCP_TIMEOUT": "not-a-number"})


def test_parse_args_supports_base_url_and_timeout() -> None:
    args = parse_args(["--base-url", "http://api.example:9000", "--timeout", "3.5"])

    assert args.base_url == "http://api.example:9000"
    assert args.request_timeout == 3.5


def test_load_config_cli_overrides_environment() -> None:
    config = load_config(
        ["--base-url", "http://cli.example:9000", "--timeout", "2.5"],
        {
            "DST_SAY_PAL_MCP_BASE_URL": "http://env.example:9000",
            "DST_SAY_PAL_MCP_TIMEOUT": "9.25",
        },
    )

    assert config == MCPServerConfig(
        base_url="http://cli.example:9000",
        request_timeout=2.5,
    )


def test_create_server_registers_only_public_dst_tools_in_expected_order() -> None:
    server = mcp_server.create_server()

    tools = asyncio.run(server.list_tools())
    tool_names = [tool.name for tool in tools]

    assert tool_names == EXPECTED_DST_TOOL_NAMES
    assert not any(
        forbidden in tool_name
        for tool_name in tool_names
        for forbidden in ("lua", "raw", "command", "console")
    )


def test_all_registered_dst_tools_have_closed_input_schemas() -> None:
    server = mcp_server.create_server()

    tools = asyncio.run(server.list_tools())

    assert [tool.name for tool in tools] == EXPECTED_DST_TOOL_NAMES
    for tool in tools:
        assert isinstance(tool.inputSchema, dict)
        assert tool.inputSchema["type"] == "object"
        assert isinstance(tool.inputSchema["properties"], dict)
        assert tool.inputSchema["additionalProperties"] is False


@pytest.mark.parametrize("tool_name", ["dst_regenerate_world", "dst_save"])
def test_timeout_only_tool_input_schema_matches_contract(tool_name: str) -> None:
    server = mcp_server.create_server()

    tools = asyncio.run(server.list_tools())
    tool = next(tool for tool in tools if tool.name == tool_name)
    schema = tool.inputSchema
    properties = schema["properties"]

    assert "required" not in schema
    assert set(properties) == {"timeout"}
    assert {"type": "number", "exclusiveMinimum": 0} in properties["timeout"]["anyOf"]
    assert {"type": "null"} in properties["timeout"]["anyOf"]


@pytest.mark.parametrize("tool_name", ["dst_status", "dst_start"])
def test_empty_tool_input_schema_is_strict_empty_object(tool_name: str) -> None:
    server = mcp_server.create_server()

    tools = asyncio.run(server.list_tools())
    tool = next(tool for tool in tools if tool.name == tool_name)

    assert tool.inputSchema["type"] == "object"
    assert tool.inputSchema["properties"] == {}
    assert tool.inputSchema["additionalProperties"] is False


def test_dst_announce_tool_input_schema_matches_contract() -> None:
    server = mcp_server.create_server()

    tools = asyncio.run(server.list_tools())
    dst_announce_tool = next(tool for tool in tools if tool.name == "dst_announce")
    schema = dst_announce_tool.inputSchema
    properties = schema["properties"]

    assert schema["required"] == ["message"]
    assert set(properties) == {"message", "interval", "category", "timeout"}
    assert properties["message"]["type"] == "string"
    assert properties["message"]["maxLength"] == 500
    assert {"type": "number", "exclusiveMinimum": 0} in properties["interval"]["anyOf"]
    assert {"type": "null"} in properties["interval"]["anyOf"]
    assert {"type": "string", "pattern": ANNOUNCE_CATEGORY_PATTERN} in properties["category"]["anyOf"]
    assert {"type": "null"} in properties["category"]["anyOf"]
    assert {"type": "number", "exclusiveMinimum": 0} in properties["timeout"]["anyOf"]


def test_dst_rollback_tool_input_schema_matches_contract() -> None:
    server = mcp_server.create_server()

    tools = asyncio.run(server.list_tools())
    dst_rollback_tool = next(tool for tool in tools if tool.name == "dst_rollback")
    schema = dst_rollback_tool.inputSchema
    properties = schema["properties"]

    assert "required" not in schema
    assert set(properties) == {"days", "timeout"}
    assert {"type": "integer", "minimum": 0} in properties["days"]["anyOf"]
    assert {"type": "null"} in properties["days"]["anyOf"]
    assert {"type": "number", "exclusiveMinimum": 0} in properties["timeout"]["anyOf"]
    assert {"type": "null"} in properties["timeout"]["anyOf"]


class FakeControlClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...], dict[str, object]]] = []

    def _response(
        self,
        method_name: str,
        args: tuple[object, ...] = (),
        kwargs: dict[str, object] | None = None,
    ) -> dict[str, object]:
        observed_kwargs = kwargs or {}
        self.calls.append((method_name, args, observed_kwargs))
        return {
            "http_status": 200,
            "body": {
                "method": method_name,
                "args": list(args),
                "kwargs": observed_kwargs,
            },
        }

    def status(self) -> dict[str, object]:
        return self._response("status")

    def start(self) -> dict[str, object]:
        return self._response("start")

    def regenerate_world(self, *, timeout: float) -> dict[str, object]:
        return self._response("regenerate_world", kwargs={"timeout": timeout})

    def announce(
        self,
        message: str,
        *,
        interval: float | None = None,
        category: str | None = None,
        timeout: float,
    ) -> dict[str, object]:
        return self._response(
            "announce",
            args=(message,),
            kwargs={"interval": interval, "category": category, "timeout": timeout},
        )

    def save(self, *, timeout: float) -> dict[str, object]:
        return self._response("save", kwargs={"timeout": timeout})

    def rollback(self, *, days: int, timeout: float) -> dict[str, object]:
        return self._response("rollback", kwargs={"days": days, "timeout": timeout})


@pytest.mark.parametrize(
    ("tool_name", "arguments", "expected_call"),
    [
        ("dst_status", {}, ("status", (), {})),
        ("dst_start", {}, ("start", (), {})),
        ("dst_regenerate_world", {}, ("regenerate_world", (), {"timeout": 360.0})),
        ("dst_regenerate_world", {"timeout": 12.5}, ("regenerate_world", (), {"timeout": 12.5})),
        (
            "dst_announce",
            {"message": "hello", "interval": 3.0, "category": "system", "timeout": 5.0},
            ("announce", ("hello",), {"interval": 3.0, "category": "system", "timeout": 5.0}),
        ),
        ("dst_save", {}, ("save", (), {"timeout": 30.0})),
        ("dst_save", {"timeout": 30.5}, ("save", (), {"timeout": 30.5})),
        ("dst_rollback", {}, ("rollback", (), {"days": 1, "timeout": 180.0})),
        ("dst_rollback", {"days": 2, "timeout": 99.0}, ("rollback", (), {"days": 2, "timeout": 99.0})),
    ],
)
def test_registered_dst_tools_call_control_client_methods(
    tool_name: str,
    arguments: dict[str, object],
    expected_call: tuple[str, tuple[object, ...], dict[str, object]],
) -> None:
    fake_client = FakeControlClient()
    server = mcp_server.create_server(client_factory=lambda: fake_client)

    result = asyncio.run(server.call_tool(tool_name, arguments))

    assert fake_client.calls == [expected_call]
    assert_success_tool_result(
        result,
        {
            "http_status": 200,
            "body": {
                "method": expected_call[0],
                "args": list(expected_call[1]),
                "kwargs": expected_call[2],
            },
        },
    )


def test_blank_announce_message_returns_structured_validation_error_without_calling_client() -> None:
    fake_client = FakeControlClient()
    server = mcp_server.create_server(client_factory=lambda: fake_client)

    result = asyncio.run(server.call_tool("dst_announce", {"message": "   "}))

    assert fake_client.calls == []
    assert_error_tool_result(
        result,
        {
            "error": {
                "operation": "validate_tool_payload",
                "category": "validation",
                "tool_name": "dst_announce",
                "field": "message",
                "error_type": "blank_message",
                "message": "message must contain non-whitespace characters",
            }
        },
    )


def test_tool_returns_structured_control_client_error() -> None:
    class FailingClient(FakeControlClient):
        def status(self) -> dict[str, object]:
            raise ControlClientError(
                operation="GET /status",
                category="transport",
                endpoint="/status",
                error_type="connection_failed",
            )

    server = mcp_server.create_server(client_factory=FailingClient)

    result = asyncio.run(server.call_tool("dst_status", {}))

    assert_error_tool_result(
        result,
        {
            "error": {
                "operation": "GET /status",
                "category": "transport",
                "endpoint": "/status",
                "error_type": "connection_failed",
            }
        },
    )
    assert "Traceback" not in repr(result)


def test_tool_returns_internal_error_without_stack_trace_for_unexpected_exception() -> None:
    class ExplodingClient(FakeControlClient):
        def status(self) -> dict[str, object]:
            raise RuntimeError("sensitive failure detail")

    server = mcp_server.create_server(client_factory=ExplodingClient)

    result = asyncio.run(server.call_tool("dst_status", {}))

    assert_error_tool_result(
        result,
        {
            "error": {
                "operation": "call_tool",
                "category": "internal",
                "tool_name": "dst_status",
                "error_type": "internal_error",
            }
        },
    )
    assert "sensitive failure detail" not in repr(result)


@pytest.mark.parametrize("tool_name", ["dst_status", "dst_start"])
def test_empty_tool_rejects_extra_arguments_before_calling_client(tool_name: str) -> None:
    fake_client = FakeControlClient()
    server = mcp_server.create_server(client_factory=lambda: fake_client)

    with pytest.raises(ToolError):
        asyncio.run(server.call_tool(tool_name, {"unexpected": True}))

    assert fake_client.calls == []


def test_configure_logging_writes_diagnostics_to_stderr_only(capsys: pytest.CaptureFixture[str]) -> None:
    logger = mcp_server.configure_logging()

    logger.info("startup diagnostic")

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "startup diagnostic" in captured.err
    assert "dst_say_pal.mcp" in captured.err


class FakeDSTHTTPAPIHandler(BaseHTTPRequestHandler):
    calls: list[tuple[str, str, dict[str, object] | None]] = []

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _send_json(self, status: int, body: dict[str, object]) -> None:
        data = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        self.calls.append(("GET", self.path, None))
        if self.path == "/server/status":
            self._send_json(200, {"running": True})
            return
        self._send_json(404, {"detail": "not found"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length) if length else b""
        payload = json.loads(raw_body) if raw_body else None
        self.calls.append(("POST", self.path, payload))

        if self.path in {
            "/server/start",
            "/server/regenerate-world",
            "/server/announce",
            "/server/save",
            "/server/rollback",
        }:
            self._send_json(202, {"queued": True, "path": self.path})
            return
        self._send_json(404, {"detail": "not found"})


def test_stdio_protocol_lists_and_calls_all_dst_tools_against_fake_http_api() -> None:
    FakeDSTHTTPAPIHandler.calls = []
    http_server = ThreadingHTTPServer(("127.0.0.1", 0), FakeDSTHTTPAPIHandler)
    server_thread = threading.Thread(target=http_server.serve_forever, daemon=True)
    server_thread.start()

    async def exercise_stdio_adapter() -> None:
        base_url = f"http://127.0.0.1:{http_server.server_port}"
        parameters = StdioServerParameters(
            command="uv",
            args=[
                "run",
                "python",
                "-m",
                "dst_say_pal.mcp.server",
                "--base-url",
                base_url,
                "--timeout",
                "2",
            ],
            cwd=PROJECT_ROOT,
        )

        with tempfile.TemporaryFile("w+") as errlog:
            async with stdio_client(parameters, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    list_result = await session.list_tools()
                    assert [tool.name for tool in list_result.tools] == EXPECTED_DST_TOOL_NAMES

                    calls: list[tuple[str, dict[str, Any], int, dict[str, object]]] = [
                        ("dst_status", {}, 200, {"running": True}),
                        ("dst_start", {}, 202, {"queued": True, "path": "/server/start"}),
                        (
                            "dst_regenerate_world",
                            {"timeout": 1.0},
                            202,
                            {"queued": True, "path": "/server/regenerate-world"},
                        ),
                        (
                            "dst_announce",
                            {"message": "hello", "interval": 2.0, "category": "system", "timeout": 3.0},
                            202,
                            {"queued": True, "path": "/server/announce"},
                        ),
                        ("dst_save", {"timeout": 4.0}, 202, {"queued": True, "path": "/server/save"}),
                        (
                            "dst_rollback",
                            {"days": 2, "timeout": 5.0},
                            202,
                            {"queued": True, "path": "/server/rollback"},
                        ),
                    ]

                    for tool_name, arguments, http_status, body in calls:
                        result = await session.call_tool(tool_name, arguments)
                        assert_success_tool_result(result, {"http_status": http_status, "body": body})

            errlog.seek(0)
            stderr = errlog.read()
            assert "starting dst-say-pal MCP stdio adapter" in stderr

    try:
        anyio.run(exercise_stdio_adapter)
    finally:
        http_server.shutdown()
        http_server.server_close()
        server_thread.join(timeout=1)

    assert FakeDSTHTTPAPIHandler.calls == [
        ("GET", "/server/status", None),
        ("POST", "/server/start", {}),
        ("POST", "/server/regenerate-world", {"timeout": 1.0}),
        ("POST", "/server/announce", {"message": "hello", "interval": 2.0, "category": "system", "timeout": 3.0}),
        ("POST", "/server/save", {"timeout": 4.0}),
        ("POST", "/server/rollback", {"days": 2, "timeout": 5.0}),
    ]


def test_mcp_package_does_not_call_runtime_console_or_import_execution_paths() -> None:
    mcp_dir = PROJECT_ROOT / "src/dst_say_pal/mcp"
    source = "\n".join(path.read_text() for path in sorted(mcp_dir.glob("*.py")))

    forbidden_fragments = [
        "import pty",
        "send_lua",
        "run_lua",
        "DSTRuntime",
        "DSTManager",
        "from dst_say_pal.runtime",
        "from ..runtime",
        "chat_stream",
        "dst_say_pal.api.app",
    ]

    assert not any(fragment in source for fragment in forbidden_fragments)


def test_main_accepts_argv_without_starting_real_stdio(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    captured_config = None

    class FakeServer:
        def run(self, transport: str) -> None:
            assert transport == "stdio"

    def fake_create_server(config: MCPServerConfig) -> FakeServer:
        nonlocal captured_config
        captured_config = config
        return FakeServer()

    monkeypatch.setattr(mcp_server, "create_server", fake_create_server)

    exit_code = mcp_server.main(["--base-url", "http://cli.example:9000", "--timeout", "2.5"])

    assert exit_code == 0
    assert captured_config == MCPServerConfig(base_url="http://cli.example:9000", request_timeout=2.5)
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "starting dst-say-pal MCP stdio adapter" in captured.err
