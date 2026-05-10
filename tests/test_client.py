from __future__ import annotations

import io
import json
import socket
from pathlib import Path
from typing import Any
import urllib.error

import pytest

from dst_say_pal import control_client
from dst_say_pal.cli import client as client_cli
from dst_say_pal.control_client import ControlClient, ControlClientError, ControlHttpResponse


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class ConfigurableFakeHTTPResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def __enter__(self) -> ConfigurableFakeHTTPResponse:
        return self

    def __exit__(self, *args: object) -> None:
        pass

    def read(self) -> bytes:
        return self._body


class RecordingOpener:
    def __init__(self, response: ConfigurableFakeHTTPResponse) -> None:
        self.response = response
        self.requests: list[tuple[object, bytes | None, float | None]] = []

    def open(
        self,
        request: object,
        data: bytes | None = None,
        timeout: float | None = None,
    ) -> ConfigurableFakeHTTPResponse:
        self.requests.append((request, data, timeout))
        return self.response


class ErrorOpener:
    def __init__(self, exception: Exception) -> None:
        self.exception = exception

    def open(
        self,
        request: object,
        data: bytes | None = None,
        timeout: float | None = None,
    ) -> object:
        raise self.exception


def test_control_client_normalizes_base_url_and_builds_relative_urls() -> None:
    client = ControlClient(base_url="http://api.example:9000/root/", timeout=1.25)

    assert client.base_url == "http://api.example:9000/root"
    assert client.request_timeout == 1.25
    assert client.build_url("/status") == "http://api.example:9000/root/status"
    assert client.build_url("jobs/abc?include=detail") == "http://api.example:9000/root/jobs/abc?include=detail"


def test_control_client_rejects_invalid_url_and_request_shapes() -> None:
    client = ControlClient()

    with pytest.raises(ValueError, match="base_url must not be empty"):
        ControlClient(base_url="/")
    with pytest.raises(ValueError, match="endpoint must be a relative API path"):
        client.build_url("http://api.example:9000/status")
    with pytest.raises(ValueError, match="GET requests cannot include"):
        client.build_request("GET", "/status", {"unexpected": True})
    with pytest.raises(ValueError, match="unsupported HTTP method"):
        client.build_request("DELETE", "/status")


def test_control_client_builds_json_post_request_and_sends_configured_timeout() -> None:
    opener = RecordingOpener(ConfigurableFakeHTTPResponse(202, b'{"queued": true}'))
    client = ControlClient(base_url="http://api.example:9000", timeout=6.5, opener=opener)

    response = client.request_success("POST", "/announce", {"message": "hello", "timeout": 5})

    assert response == {"http_status": 202, "body": {"queued": True}}
    assert len(opener.requests) == 1
    request, data, timeout = opener.requests[0]
    assert data is None
    assert timeout == 6.5
    assert request.get_full_url() == "http://api.example:9000/announce"
    assert request.get_method() == "POST"
    assert request.get_header("Accept") == "application/json"
    assert request.get_header("Content-type") == "application/json"
    assert json.loads(request.data.decode("utf-8")) == {"message": "hello", "timeout": 5}


def test_control_client_maps_http_error_to_normalized_error() -> None:
    http_error = urllib.error.HTTPError(
        "http://api.example:9000/status",
        503,
        "Service Unavailable",
        hdrs={},
        fp=io.BytesIO(b'{"detail": "maintenance"}'),
    )
    client = ControlClient(base_url="http://api.example:9000", opener=ErrorOpener(http_error))

    with pytest.raises(ControlClientError) as exc_info:
        client.status()

    assert exc_info.value.to_dict() == {
        "error": {
            "operation": "GET /status",
            "category": "upstream",
            "endpoint": "/status",
            "error_type": "http_error",
            "http_status": 503,
            "body": {"detail": "maintenance"},
        }
    }


def test_control_client_maps_transport_error_without_leaking_exception_details() -> None:
    client = ControlClient(
        base_url="http://api.example:9000",
        opener=ErrorOpener(urllib.error.URLError(socket.timeout("timed out"))),
    )

    with pytest.raises(ControlClientError) as exc_info:
        client.save()

    error = exc_info.value.to_dict()
    assert error == {
        "error": {
            "operation": "POST /save",
            "category": "transport",
            "endpoint": "/save",
            "error_type": "timeout",
        }
    }
    assert "timed out" not in repr(error)


def test_control_client_rejects_invalid_success_json() -> None:
    client = ControlClient()

    with pytest.raises(ControlClientError) as exc_info:
        client.to_success_response(
            ControlHttpResponse(status=200, body=b'["ok"]'),
            operation="GET /status",
            endpoint="/status",
        )

    assert exc_info.value.to_dict() == {
        "error": {
            "operation": "GET /status",
            "category": "upstream",
            "endpoint": "/status",
            "error_type": "invalid_json_body",
            "http_status": 200,
            "body": ["ok"],
        }
    }


@pytest.mark.parametrize(
    ("method_name", "args", "kwargs", "expected_call"),
    [
        ("status", (), {}, ("GET", "/status", None)),
        ("clear_queue", (), {}, ("POST", "/queue/clear", {})),
        ("get_job", ("job/1",), {}, ("GET", "/jobs/job%2F1", None)),
        (
            "announce",
            ("hello",),
            {"interval": 60, "category": "system", "timeout": 9},
            ("POST", "/announce", {"message": "hello", "interval": 60, "category": "system", "timeout": 9}),
        ),
        ("save", (), {"timeout": 22}, ("POST", "/save", {"timeout": 22})),
        ("rollback", (), {"days": 2, "timeout": 44}, ("POST", "/rollback", {"days": 2, "timeout": 44})),
        ("reset", (), {"timeout": 55}, ("POST", "/reset", {"timeout": 55})),
        ("regenerate_world", (), {"timeout": 66}, ("POST", "/regenerate-world", {"timeout": 66})),
        (
            "stop",
            (),
            {"grace_timeout": 11, "kill_timeout": 4, "save": False},
            ("POST", "/stop", {"grace_timeout": 11, "kill_timeout": 4, "save": False}),
        ),
        ("skip", (), {"days": 1.5, "timeout": 33}, ("POST", "/skip", {"days": 1.5, "timeout": 33})),
        ("gather_players", (), {"timeout": 15}, ("POST", "/players/gather", {"timeout": 15})),
        (
            "count_prefabs",
            ("chester",),
            {"timeout": 9},
            ("POST", "/prefabs/count", {"prefab": "chester", "timeout": 9}),
        ),
        (
            "count_tagged",
            ("structure",),
            {"timeout": 8},
            ("POST", "/tags/count", {"tag": "structure", "timeout": 8}),
        ),
    ],
)
def test_control_client_methods_call_fixed_approved_api_operations(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    args: tuple[object, ...],
    kwargs: dict[str, object],
    expected_call: tuple[str, str, dict[str, object] | None],
) -> None:
    client = ControlClient()
    calls = []

    def fake_request_success(
        method: str,
        endpoint: str,
        payload: dict[str, object] | None = None,
    ) -> dict[str, object]:
        calls.append((method, endpoint, payload))
        return {"http_status": 200, "body": {"ok": True}}

    monkeypatch.setattr(client, "request_success", fake_request_success)

    response = getattr(client, method_name)(*args, **kwargs)

    assert response == {"http_status": 200, "body": {"ok": True}}
    assert calls == [expected_call]


def test_cli_status_command_outputs_success_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    calls: list[tuple[str, str, float]] = []

    class FakeControlClient:
        def __init__(self, base_url: str, timeout: float) -> None:
            calls.append(("init", base_url, timeout))

        def status(self) -> dict[str, object]:
            calls.append(("status", "", 0))
            return {"http_status": 200, "body": {"running": True}}

    monkeypatch.setattr(client_cli, "ControlClient", FakeControlClient)

    return_code = client_cli.main(["--base-url", "http://api", "--timeout", "3", "status"])

    assert return_code == 0
    assert calls == [("init", "http://api", 3.0), ("status", "", 0)]
    assert json.loads(capsys.readouterr().out) == {"http_status": 200, "body": {"running": True}}


def test_cli_subcommands_call_method_level_client_and_output_json(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[tuple[str, tuple[object, ...], dict[str, object]]] = []

    class FakeControlClient:
        def __init__(self, base_url: str, timeout: float) -> None:
            pass

        def announce(self, *args: object, **kwargs: object) -> dict[str, object]:
            calls.append(("announce", args, kwargs))
            return {"http_status": 202, "body": {"status": "queued"}}

        def count_prefabs(self, *args: object, **kwargs: object) -> dict[str, object]:
            calls.append(("count_prefabs", args, kwargs))
            return {"http_status": 200, "body": {"count": 1}}

    monkeypatch.setattr(client_cli, "ControlClient", FakeControlClient)

    assert client_cli.main(["announce", "hello", "--interval", "60", "--category", "system"]) == 0
    assert json.loads(capsys.readouterr().out) == {"http_status": 202, "body": {"status": "queued"}}
    assert client_cli.main(["count-prefabs", "chester", "--server-timeout", "9"]) == 0
    assert json.loads(capsys.readouterr().out) == {"http_status": 200, "body": {"count": 1}}
    assert calls == [
        ("announce", ("hello",), {"interval": 60.0, "category": "system", "timeout": 10.0}),
        ("count_prefabs", ("chester",), {"timeout": 9.0}),
    ]


def test_cli_outputs_normalized_http_error_json(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    class FakeControlClient:
        def __init__(self, base_url: str, timeout: float) -> None:
            pass

        def get_job(self, job_id: str) -> dict[str, object]:
            raise ControlClientError(
                operation="GET /jobs/missing",
                category="upstream",
                endpoint="/jobs/missing",
                error_type="http_error",
                http_status=404,
                body={"detail": {"error": "not found"}},
            )

    monkeypatch.setattr(client_cli, "ControlClient", FakeControlClient)

    return_code = client_cli.main(["job", "missing"])

    assert return_code == 1
    assert json.loads(capsys.readouterr().out) == {
        "error": {
            "operation": "GET /jobs/missing",
            "category": "upstream",
            "endpoint": "/jobs/missing",
            "error_type": "http_error",
            "http_status": 404,
            "body": {"detail": {"error": "not found"}},
        }
    }


def test_cli_help_uses_dst_say_pal_client_prog(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        client_cli.main(["--help"])

    assert exc_info.value.code == 0
    assert "dst-say-pal-client" in capsys.readouterr().out


def test_no_legacy_client_script_is_configured() -> None:
    legacy_name = "dstds-" + "api-client"
    assert legacy_name not in (PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8")


def test_mcp_and_agent_do_not_implement_their_own_http_client_while_placeholders() -> None:
    for relative_path in ("src/dst_say_pal/mcp/server.py", "src/dst_say_pal/agent/runner.py"):
        source = (PROJECT_ROOT / relative_path).read_text(encoding="utf-8")
        assert "urlopen" not in source
        assert "urllib" not in source
        assert "httpx" not in source
        assert "requests" not in source
