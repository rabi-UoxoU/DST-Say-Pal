from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import json
import socket
from types import MappingProxyType
from typing import Any, Protocol
import urllib.error
import urllib.parse
import urllib.request


DEFAULT_BASE_URL = "http://127.0.0.1:8765"
DEFAULT_TIMEOUT = 420.0


class HTTPOpener(Protocol):
    def open(
        self,
        fullurl: urllib.request.Request,
        data: bytes | None = None,
        timeout: float | None = None,
    ) -> Any: ...


@dataclass(frozen=True)
class ControlHttpResponse:
    status: int
    body: bytes


ControlSuccessResponse = dict[str, Any]
ControlErrorResponse = dict[str, Any]


@dataclass(frozen=True)
class ControlClientError(Exception):
    operation: str
    category: str
    endpoint: str
    error_type: str
    http_status: int | None = None
    body: object | None = None
    raw_body: str | None = None
    headers: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        Exception.__init__(self, f"{self.category}:{self.error_type} during {self.operation} {self.endpoint}")
        object.__setattr__(self, "headers", MappingProxyType(dict(self.headers)))

    def to_dict(self) -> ControlErrorResponse:
        error: dict[str, object] = {
            "operation": self.operation,
            "category": self.category,
            "endpoint": self.endpoint,
            "error_type": self.error_type,
        }
        if self.http_status is not None:
            error["http_status"] = self.http_status
        if self.body is not None:
            error["body"] = self.body
        if self.raw_body is not None:
            error["raw_body"] = self.raw_body
        if self.headers:
            error["headers"] = dict(self.headers)
        return {"error": error}


class ControlClient:
    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        opener: HTTPOpener | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        if not self.base_url:
            raise ValueError("base_url must not be empty")
        self.request_timeout = timeout
        self._opener = opener or urllib.request.build_opener()

    def build_url(self, endpoint: str) -> str:
        parsed_endpoint = urllib.parse.urlsplit(endpoint)
        if parsed_endpoint.scheme or parsed_endpoint.netloc:
            raise ValueError("endpoint must be a relative API path")

        path = endpoint if endpoint.startswith("/") else f"/{endpoint}"
        return f"{self.base_url}{path}"

    def build_request(
        self,
        method: str,
        endpoint: str,
        payload: Mapping[str, Any] | None = None,
    ) -> urllib.request.Request:
        normalized_method = method.upper()
        if normalized_method not in {"GET", "POST"}:
            raise ValueError(f"unsupported HTTP method: {method!r}")
        if normalized_method == "GET" and payload is not None:
            raise ValueError("GET requests cannot include a JSON payload")

        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(dict(payload)).encode("utf-8")
            headers["Content-Type"] = "application/json"

        return urllib.request.Request(
            self.build_url(endpoint),
            data=data,
            headers=headers,
            method=normalized_method,
        )

    @staticmethod
    def _operation(method: str, endpoint: str) -> str:
        return f"{method.upper()} {endpoint}"

    @staticmethod
    def _raw_body_text(body: bytes) -> str:
        return body.decode("utf-8", errors="replace")

    @classmethod
    def _decode_json_body(cls, body: bytes) -> tuple[bool, object | None, str | None]:
        if not body:
            return True, {}, None
        raw_body = cls._raw_body_text(body)
        try:
            return True, json.loads(raw_body), None
        except json.JSONDecodeError:
            return False, None, raw_body

    @staticmethod
    def _copy_headers(headers: object | None) -> dict[str, str]:
        if headers is None:
            return {}

        items = getattr(headers, "items", None)
        if items is None:
            return {}

        return {str(key): str(value) for key, value in items()}

    @classmethod
    def _upstream_error(
        cls,
        *,
        operation: str,
        endpoint: str,
        status: int,
        body: bytes,
        headers: object | None = None,
    ) -> ControlClientError:
        is_json, json_body, raw_body = cls._decode_json_body(body)
        return ControlClientError(
            operation=operation,
            category="upstream",
            endpoint=endpoint,
            error_type="http_error",
            http_status=status,
            body=json_body if is_json else None,
            raw_body=raw_body,
            headers=cls._copy_headers(headers),
        )

    @staticmethod
    def _transport_error(
        *,
        operation: str,
        endpoint: str,
        error_type: str,
    ) -> ControlClientError:
        return ControlClientError(
            operation=operation,
            category="transport",
            endpoint=endpoint,
            error_type=error_type,
        )

    def request(
        self,
        method: str,
        endpoint: str,
        payload: Mapping[str, Any] | None = None,
    ) -> ControlHttpResponse:
        request = self.build_request(method, endpoint, payload)
        operation = self._operation(method, endpoint)

        try:
            with self._opener.open(request, timeout=self.request_timeout) as response:
                status = int(response.status)
                body = response.read()
        except urllib.error.HTTPError as exc:
            raise self._upstream_error(
                operation=operation,
                endpoint=endpoint,
                status=int(exc.code),
                body=exc.read(),
                headers=exc.headers,
            ) from exc
        except (socket.timeout, TimeoutError) as exc:
            raise self._transport_error(operation=operation, endpoint=endpoint, error_type="timeout") from exc
        except urllib.error.URLError as exc:
            error_type = "timeout" if isinstance(exc.reason, (socket.timeout, TimeoutError)) else "connection_failed"
            raise self._transport_error(operation=operation, endpoint=endpoint, error_type=error_type) from exc
        except OSError as exc:
            raise self._transport_error(
                operation=operation,
                endpoint=endpoint,
                error_type="connection_failed",
            ) from exc

        if not 200 <= status <= 299:
            raise self._upstream_error(operation=operation, endpoint=endpoint, status=status, body=body)

        return ControlHttpResponse(status=status, body=body)

    def to_success_response(
        self,
        response: ControlHttpResponse,
        *,
        operation: str = "parse_response",
        endpoint: str = "",
    ) -> ControlSuccessResponse:
        if not 200 <= response.status <= 299:
            raise self._upstream_error(
                operation=operation,
                endpoint=endpoint,
                status=response.status,
                body=response.body,
            )

        is_json, body, raw_body = self._decode_json_body(response.body)
        if not is_json:
            raise ControlClientError(
                operation=operation,
                category="upstream",
                endpoint=endpoint,
                error_type="invalid_json",
                http_status=response.status,
                raw_body=raw_body,
            )
        if not isinstance(body, dict):
            raise ControlClientError(
                operation=operation,
                category="upstream",
                endpoint=endpoint,
                error_type="invalid_json_body",
                http_status=response.status,
                body=body,
            )

        return {"http_status": response.status, "body": body}

    def request_success(
        self,
        method: str,
        endpoint: str,
        payload: Mapping[str, Any] | None = None,
    ) -> ControlSuccessResponse:
        return self.to_success_response(
            self.request(method, endpoint, payload),
            operation=self._operation(method, endpoint),
            endpoint=endpoint,
        )

    def status(self) -> ControlSuccessResponse:
        return self.request_success("GET", "/server/status")

    def start(self) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/start", {})

    def clear_queue(self) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/jobs/clear", {})

    def get_job(self, job_id: str) -> ControlSuccessResponse:
        return self.request_success("GET", f"/server/jobs/{urllib.parse.quote(job_id, safe='')}")

    def server_version(self) -> ControlSuccessResponse:
        return self.request_success("GET", "/admin/server-version")

    def update_server(self) -> ControlSuccessResponse:
        return self.request_success("POST", "/admin/update-server")

    def announce(
        self,
        message: str,
        *,
        interval: float | None = None,
        category: str | None = None,
        timeout: float = 10.0,
    ) -> ControlSuccessResponse:
        return self.request_success(
            "POST",
            "/server/announce",
            _payload(message=message, interval=interval, category=category, timeout=timeout),
        )

    def save(self, *, timeout: float = 30.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/save", {"timeout": timeout})

    def rollback(self, *, days: int = 1, timeout: float = 180.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/rollback", {"days": days, "timeout": timeout})

    def reset(self, *, timeout: float = 180.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/reset", {"timeout": timeout})

    def regenerate_world(self, *, timeout: float = 360.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/regenerate-world", {"timeout": timeout})

    def stop(
        self,
        *,
        grace_timeout: float = 300.0,
        kill_timeout: float = 30.0,
        save: bool = True,
    ) -> ControlSuccessResponse:
        return self.request_success(
            "POST",
            "/server/stop",
            {"grace_timeout": grace_timeout, "kill_timeout": kill_timeout, "save": save},
        )

    def skip(self, *, days: float = 1.0, timeout: float = 60.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/skip", {"days": days, "timeout": timeout})

    def gather_players(self, *, timeout: float = 15.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/players/gather", {"timeout": timeout})

    def count_prefabs(self, prefab: str, *, timeout: float = 15.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/prefabs/count", {"prefab": prefab, "timeout": timeout})

    def count_tagged(self, tag: str, *, timeout: float = 15.0) -> ControlSuccessResponse:
        return self.request_success("POST", "/server/tags/count", {"tag": tag, "timeout": timeout})


def _payload(**values: Any) -> dict[str, Any]:
    return {key: value for key, value in values.items() if value is not None}
