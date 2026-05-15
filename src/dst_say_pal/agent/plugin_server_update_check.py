from __future__ import annotations

import asyncio
import json
import urllib.parse
import urllib.request
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal
from uuid import uuid4

from dst_say_pal.agent.context import redact_sensitive
from dst_say_pal.agent.event_model import AgentEvent, bound_agent_event_payload
from dst_say_pal.agent.plugins_runtime import PluginRuntime, default_run_blocking
from dst_say_pal.agent.plugins_core import AgentPluginBase, PluginStatus
from dst_say_pal.control_client import ControlClientError


DEFAULT_ONLINE_VERSION_URL = "https://api.steamcmd.net/v1/info/343050"
DEFAULT_CHECK_INTERVAL_SECONDS = 3600.0
DEFAULT_ANNOUNCE_INTERVAL_SECONDS = 300.0
DEFAULT_ONLINE_TIMEOUT_SECONDS = 15.0
DEFAULT_LOCAL_API_TIMEOUT_SECONDS = 30.0
DEFAULT_LOCK_RETRY_FALLBACK_BASE_SECONDS = 60.0
DEFAULT_LOCK_RETRY_JITTER_SECONDS = 15.0
MAX_DIAGNOSTIC_RECORDS = 20
SERVER_UPDATE_OUTDATED_EVENT = "server_update.outdated"
SERVER_UPDATE_UPDATED_EVENT = "server_update.updated"
SERVER_UPDATE_FAILED_EVENT = "server_update.failed"
SERVER_UPDATE_RETRY_SCHEDULED_EVENT = "server_update.retry_scheduled"
SERVER_UPDATE_ANNOUNCE_FAILED_EVENT = "server_update.announce_failed"
SERVER_UPDATE_CHECK_SOURCE = "server_update_check"
ALLOWED_UPDATE_POLICIES = frozenset({"announce_only", "when_stopped", "autorestart"})

RunBlocking = Callable[..., Awaitable[Any]]
BuildIdComparison = Literal["local_older", "same_or_newer", "not_numeric"]


@dataclass(frozen=True, slots=True)
class LockRetryConfig:
    fallback_base_seconds: float = DEFAULT_LOCK_RETRY_FALLBACK_BASE_SECONDS
    jitter_seconds: float = DEFAULT_LOCK_RETRY_JITTER_SECONDS

    @classmethod
    def from_settings(cls, settings: object) -> LockRetryConfig:
        if settings is None:
            return cls()
        if not isinstance(settings, Mapping):
            raise ValueError("lock_retry must be an object")
        return cls(
            fallback_base_seconds=_positive_float(
                settings.get("fallback_base_seconds", DEFAULT_LOCK_RETRY_FALLBACK_BASE_SECONDS),
                "lock_retry.fallback_base_seconds",
            ),
            jitter_seconds=_non_negative_float(
                settings.get("jitter_seconds", DEFAULT_LOCK_RETRY_JITTER_SECONDS),
                "lock_retry.jitter_seconds",
            ),
        )


@dataclass(frozen=True, slots=True)
class ServerUpdateCheckConfig:
    name: str
    online_version_url: str = DEFAULT_ONLINE_VERSION_URL
    check_interval_seconds: float = DEFAULT_CHECK_INTERVAL_SECONDS
    update_policy: Literal["announce_only", "when_stopped", "autorestart"] = "when_stopped"
    announce_interval_seconds: float = DEFAULT_ANNOUNCE_INTERVAL_SECONDS
    lock_retry: LockRetryConfig = field(default_factory=LockRetryConfig)
    online_timeout_seconds: float = DEFAULT_ONLINE_TIMEOUT_SECONDS
    local_api_timeout_seconds: float = DEFAULT_LOCAL_API_TIMEOUT_SECONDS

    @classmethod
    def from_settings(cls, *, name: str, settings: Mapping[str, object]) -> ServerUpdateCheckConfig:
        online_version_url = settings.get("online_version_url", DEFAULT_ONLINE_VERSION_URL)
        if not isinstance(online_version_url, str) or not online_version_url.strip():
            raise ValueError("online_version_url must be a non-empty string")
        online_version_url = online_version_url.strip()
        _validate_absolute_http_url(online_version_url, "online_version_url")

        update_policy = settings.get("update_policy", "when_stopped")
        if update_policy not in ALLOWED_UPDATE_POLICIES:
            raise ValueError("update_policy must be announce_only, when_stopped, or autorestart")

        return cls(
            name=name,
            online_version_url=online_version_url,
            check_interval_seconds=_positive_float(
                settings.get("check_interval_seconds", DEFAULT_CHECK_INTERVAL_SECONDS),
                "check_interval_seconds",
            ),
            update_policy=update_policy,  # type: ignore[arg-type]
            announce_interval_seconds=_positive_float(
                settings.get("announce_interval_seconds", DEFAULT_ANNOUNCE_INTERVAL_SECONDS),
                "announce_interval_seconds",
            ),
            lock_retry=LockRetryConfig.from_settings(settings.get("lock_retry")),
            online_timeout_seconds=_positive_float(
                settings.get("online_timeout_seconds", DEFAULT_ONLINE_TIMEOUT_SECONDS),
                "online_timeout_seconds",
            ),
            local_api_timeout_seconds=_positive_float(
                settings.get("local_api_timeout_seconds", DEFAULT_LOCAL_API_TIMEOUT_SECONDS),
                "local_api_timeout_seconds",
            ),
        )


@dataclass(slots=True)
class ServerUpdateCheckState:
    phase: str = "idle"
    target_build_id: str | None = None
    local_build_id: str | None = None
    outdated_since: float | None = None
    last_announce_at: float | None = None
    lock_retry_attempts: int = 0
    update_attempts: int = 0
    last_error: Mapping[str, object] | None = None
    diagnostics: list[Mapping[str, object]] = field(default_factory=list)
    outdated_correlation_id: str | None = None


class ServerUpdateCheckPlugin(AgentPluginBase):
    type = "server_update_check"
    name = "server-update-check"

    def __init__(self, *, config: ServerUpdateCheckConfig, runtime: PluginRuntime) -> None:
        super().__init__(plugin_type=self.type, name=config.name)
        self.config = config
        self.runtime = runtime
        self.logger = runtime.logger.getChild("server_update_check")
        self._state = ServerUpdateCheckState()
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._operation_lock = asyncio.Lock()
        self._published = 0
        self._publish_failures = 0

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self.logger.debug(
            "starting server update check plugin interval=%s policy=%s online_url=%s",
            self.config.check_interval_seconds,
            self.config.update_policy,
            self.config.online_version_url,
        )
        self._stop_event.clear()
        if self._state.phase == "stopped":
            self._state.phase = "idle"
        self._task = asyncio.create_task(self._run(), name="agent-server-update-check")
        await asyncio.sleep(0)

    async def stop(self) -> None:
        self.logger.debug("stopping server update check plugin phase=%s", self._state.phase)
        self._stop_event.set()
        task = self._task
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self._task = None
        if self._state.phase not in {"outdated", "failed"}:
            self._state.phase = "stopped"

    def status(self) -> PluginStatus:
        details: dict[str, Any] = {
            "target_build_id": self._state.target_build_id,
            "local_build_id": self._state.local_build_id,
            "outdated_since": self._state.outdated_since,
            "last_announce_at": self._state.last_announce_at,
            "lock_retry_attempts": self._state.lock_retry_attempts,
            "update_attempts": self._state.update_attempts,
            "last_error": self._state.last_error,
            "diagnostics": list(self._state.diagnostics),
            "online_version_url": self.config.online_version_url,
            "check_interval_seconds": self.config.check_interval_seconds,
            "update_policy": self.config.update_policy,
            "published": self._published,
            "publish_failures": self._publish_failures,
        }
        return PluginStatus(state=self._state.phase, details=details)

    async def check_once(self) -> None:
        async with self._operation_lock:
            if self._state.target_build_id is not None:
                self.logger.debug(
                    "check_once branch=outdated_reconcile phase=%s target=%s policy=%s",
                    self._state.phase,
                    self._state.target_build_id,
                    self.config.update_policy,
                )
                await self._reconcile_outdated()
            else:
                self.logger.debug(
                    "check_once branch=online_local_detection phase=%s policy=%s",
                    self._state.phase,
                    self.config.update_policy,
                )
                await self._check_online_then_local()

    async def _run(self) -> None:
        try:
            while not self._stop_event.is_set():
                await self.check_once()
                self.logger.debug(
                    "server update check sleeping seconds=%s phase=%s",
                    self.config.check_interval_seconds,
                    self._state.phase,
                )
                await self._sleep_until_stop(self.config.check_interval_seconds)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive background task boundary
            self._record_error("background_error", exc)
            self._state.phase = "failed"

    async def _check_online_then_local(self) -> None:
        self.logger.debug("starting online/local version check policy=%s", self.config.update_policy)
        self._state.phase = "checking"
        target_build_id = await self._fetch_target_build_id()
        if target_build_id is None:
            self._state.phase = "failed"
            return

        local_build_id = await self._read_local_build_id()
        if local_build_id is None:
            self._state.phase = "failed"
            return

        comparison = _compare_build_ids(local_build_id, target_build_id)
        if comparison == "not_numeric":
            self._state.target_build_id = None
            self._state.local_build_id = local_build_id
            self._state.outdated_since = None
            self._state.outdated_correlation_id = None
            self._state.phase = "idle"
            self.logger.debug(
                "build id comparison skipped because values are not numeric target=%s local=%s phase=idle",
                target_build_id,
                local_build_id,
            )
            return

        if comparison == "same_or_newer":
            self._state.target_build_id = None
            self._state.local_build_id = local_build_id
            self._state.outdated_since = None
            self._state.outdated_correlation_id = None
            self._state.phase = "idle"
            if target_build_id == local_build_id:
                self.logger.debug("versions match build=%s phase=idle", local_build_id)
            else:
                self.logger.debug(
                    "local build id is current or newer target=%s local=%s phase=idle",
                    target_build_id,
                    local_build_id,
                )
            return

        self._state.target_build_id = target_build_id
        self._state.local_build_id = local_build_id
        detected_at = self.runtime.clock.time()
        self._state.outdated_since = detected_at
        self._state.outdated_correlation_id = _server_update_correlation_id(target_build_id, detected_at)
        self._state.phase = "outdated"
        self._state.last_error = None
        self.logger.debug(
            "outdated detected target=%s local=%s policy=%s",
            target_build_id,
            local_build_id,
            self.config.update_policy,
        )
        await self._publish_update_event(
            SERVER_UPDATE_OUTDATED_EVENT,
            target_build_id,
            local_build_id,
            phase="outdated",
        )

    async def _reconcile_outdated(self) -> None:
        target_build_id = self._state.target_build_id
        if target_build_id is None:
            self._state.phase = "idle"
            return

        self.logger.debug("reconciling outdated server update target=%s", target_build_id)
        local_build_id = await self._read_local_build_id()
        if local_build_id is None:
            self._state.phase = "outdated"
            return

        self._state.local_build_id = local_build_id
        self.logger.debug("reconcile local build id target=%s local=%s", target_build_id, local_build_id)
        comparison = _compare_build_ids(local_build_id, target_build_id)
        if comparison == "not_numeric":
            self._state.phase = "outdated"
            self.logger.debug(
                "outdated reconcile skipped because build ids are not numeric target=%s local=%s",
                target_build_id,
                local_build_id,
            )
            return

        if comparison == "local_older":
            self._state.phase = "outdated"
            if self.config.update_policy == "announce_only":
                await self._announce_outdated_if_due(target_build_id, local_build_id)
            elif self.config.update_policy == "when_stopped":
                await self._handle_when_stopped_outdated(target_build_id, local_build_id)
            elif self.config.update_policy == "autorestart":
                await self._handle_autorestart_outdated(target_build_id, local_build_id)
            return

        await self._publish_update_event(
            SERVER_UPDATE_UPDATED_EVENT,
            target_build_id,
            local_build_id,
            phase="updated",
        )
        self._state.target_build_id = None
        self._state.outdated_since = None
        self._state.outdated_correlation_id = None
        self._state.lock_retry_attempts = 0
        self._state.phase = "idle"
        self._state.last_error = None
        self.logger.debug("outdated cleared target=%s local=%s phase=idle", target_build_id, local_build_id)

    async def _handle_when_stopped_outdated(self, target_build_id: str, local_build_id: str) -> None:
        lifecycle_state = await self._read_server_lifecycle_state()
        if lifecycle_state is None:
            self._state.phase = "outdated"
            return

        self.logger.debug(
            "when_stopped lifecycle state=%s target=%s local=%s",
            lifecycle_state,
            target_build_id,
            local_build_id,
        )
        if lifecycle_state == "ready":
            self.logger.debug(
                "server ready; announcing outdated target=%s local=%s state=%s",
                target_build_id,
                local_build_id,
                lifecycle_state,
            )
            await self._announce_outdated_if_due(target_build_id, local_build_id)
            self._state.phase = "outdated"
            return

        if lifecycle_state != "stopped":
            self.logger.debug(
                "server is neither ready nor stopped; waiting target=%s local=%s state=%s",
                target_build_id,
                local_build_id,
                lifecycle_state,
            )
            self._state.phase = "outdated"
            return

        self.logger.debug("server stopped; attempting update target=%s local=%s", target_build_id, local_build_id)
        await self._update_server_if_still_stopped(target_build_id, local_build_id)

    async def _update_server_if_still_stopped(self, target_build_id: str, local_build_id: str) -> None:
        lifecycle_state = await self._read_server_lifecycle_state()
        if lifecycle_state is None:
            self._state.phase = "outdated"
            return
        if lifecycle_state != "stopped":
            self.logger.debug(
                "update skipped because server is not stopped target=%s local=%s state=%s",
                target_build_id,
                local_build_id,
                lifecycle_state,
            )
            self._state.phase = "outdated"
            return

        self._state.phase = "updating"
        self._state.update_attempts += 1
        self.logger.debug(
            "attempting server update attempt=%s policy=%s target=%s local=%s",
            self._state.update_attempts,
            self.config.update_policy,
            target_build_id,
            local_build_id,
        )
        try:
            client = self.runtime.control_client_factory()
            response = await self.runtime.run_blocking(client.update_server)
        except ControlClientError as exc:
            if _is_server_not_stopped_conflict(exc):
                self.logger.debug("update skipped because server is not stopped conflict target=%s", target_build_id)
                self._state.phase = "outdated"
                return
            if exc.http_status == 423:
                await self._schedule_lock_retry(
                    target_build_id=target_build_id,
                    local_build_id=local_build_id,
                    error=exc,
                )
                return
            self._record_error("update_error", exc, phase="update")
            self._state.phase = "failed"
            await self._publish_failed_event(
                phase="update",
                error_type=exc.error_type,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                http_status=exc.http_status,
                detail=_control_error_failure_detail(exc),
            )
            return
        except Exception as exc:
            self._record_error("update_error", exc, phase="update")
            self._state.phase = "failed"
            await self._publish_failed_event(
                phase="update",
                error_type=type(exc).__name__,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                detail={"message": str(exc)},
            )
            return

        if _is_server_not_stopped_response(response):
            self.logger.debug("update response reported server not stopped target=%s", target_build_id)
            self._state.phase = "outdated"
            return

        refreshed_build_id = await self._read_local_build_id()
        if refreshed_build_id is None:
            self._state.phase = "outdated"
            return
        self._state.local_build_id = refreshed_build_id
        self.logger.debug(
            "post-update refreshed local build id target=%s local=%s",
            target_build_id,
            refreshed_build_id,
        )
        refreshed_comparison = _compare_build_ids(refreshed_build_id, target_build_id)
        if refreshed_comparison == "same_or_newer":
            await self._publish_update_event(
                SERVER_UPDATE_UPDATED_EVENT,
                target_build_id,
                refreshed_build_id,
                phase="updated",
            )
            self._state.target_build_id = None
            self._state.outdated_since = None
            self._state.outdated_correlation_id = None
            self._state.lock_retry_attempts = 0
            self._state.phase = "idle"
            self._state.last_error = None
            self.logger.debug("update reached target build target=%s phase=idle", target_build_id)
            return
        if refreshed_comparison == "not_numeric":
            self._state.phase = "outdated"
            self.logger.debug(
                "post-update reconciliation skipped because build ids are not numeric target=%s local=%s",
                target_build_id,
                refreshed_build_id,
            )
            return

        self._state.phase = "outdated"
        self.logger.debug(
            "update did not reach target build target=%s refreshed_local=%s phase=outdated",
            target_build_id,
            refreshed_build_id,
        )

    async def _handle_autorestart_outdated(self, target_build_id: str, local_build_id: str) -> None:
        lifecycle_state = await self._read_server_lifecycle_state()
        if lifecycle_state is None:
            self._state.phase = "outdated"
            return

        self.logger.debug(
            "autorestart lifecycle state=%s target=%s local=%s",
            lifecycle_state,
            target_build_id,
            local_build_id,
        )
        should_stop_server = True
        if lifecycle_state == "ready":
            should_stop_server = await self._send_restart_countdown_announcements(
                target_build_id,
                local_build_id,
            )

        self._state.phase = "stopping"
        if should_stop_server:
            self.logger.debug("autorestart stopping server target=%s local=%s", target_build_id, local_build_id)
            if not await self._stop_server_for_autorestart(target_build_id, local_build_id):
                return
        else:
            self.logger.debug(
                "autorestart skipping stop after countdown conflict target=%s local=%s",
                target_build_id,
                local_build_id,
            )

        stopped_or_ready = (
            await self._wait_for_server_stopped()
            if should_stop_server
            else await self._wait_for_server_stopped_or_ready()
        )
        if stopped_or_ready == "ready":
            self.logger.debug(
                "autorestart observed ready after countdown conflict; restarting version detection "
                "target=%s local=%s",
                target_build_id,
                local_build_id,
            )
            await self._restart_version_detection()
            return
        if stopped_or_ready != "stopped":
            self._state.phase = "outdated"
            self.logger.debug("autorestart server did not stop target=%s local=%s", target_build_id, local_build_id)
            await self._publish_failed_event(
                phase="stop",
                error_type="server_not_stopped",
                retryable=True,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                detail={"message": "server did not reach stopped state after stop request"},
            )
            return

        update_succeeded = await self._update_server_for_autorestart(target_build_id, local_build_id)
        if not update_succeeded:
            return

        refreshed_build_id = await self._read_local_build_id()
        refreshed_comparison = (
            _compare_build_ids(refreshed_build_id, target_build_id)
            if refreshed_build_id is not None
            else "not_numeric"
        )
        if refreshed_comparison == "same_or_newer":
            self._state.local_build_id = refreshed_build_id
            await self._publish_update_event(
                SERVER_UPDATE_UPDATED_EVENT,
                target_build_id,
                refreshed_build_id,
                phase="updated",
            )
            self._state.target_build_id = None
            self._state.outdated_since = None
            self._state.outdated_correlation_id = None
            self._state.lock_retry_attempts = 0
            self._state.phase = "idle"
            self._state.last_error = None
            self.logger.debug("autorestart update reached target build target=%s phase=idle", target_build_id)
        else:
            if refreshed_build_id is not None:
                self._state.local_build_id = refreshed_build_id
            self._state.phase = "outdated"
            if refreshed_comparison == "not_numeric":
                self.logger.debug(
                    "autorestart post-update reconciliation skipped because build ids are not numeric "
                    "target=%s local=%s",
                    target_build_id,
                    refreshed_build_id,
                )
            else:
                self.logger.debug(
                    "autorestart update did not reach target build target=%s refreshed_local=%s",
                    target_build_id,
                    refreshed_build_id,
                )

        await self._start_server_after_autorestart(target_build_id, self._state.local_build_id or local_build_id)

    async def _send_restart_countdown_announcements(self, target_build_id: str, local_build_id: str) -> bool:
        countdown_points = [
            (300.0, "5 分钟"),
            (180.0, "3 分钟"),
            (120.0, "2 分钟"),
            (60.0, "1 分钟"),
            (30.0, "30 秒"),
            (10.0, "10 秒"),
            (9.0, "9 秒"),
            (8.0, "8 秒"),
            (7.0, "7 秒"),
            (6.0, "6 秒"),
            (5.0, "5 秒"),
            (4.0, "4 秒"),
            (3.0, "3 秒"),
            (2.0, "2 秒"),
            (1.0, "1 秒"),
        ]
        self._state.phase = "restart_countdown"
        previous_remaining: float | None = None
        for remaining, label in countdown_points:
            if previous_remaining is not None:
                await self._sleep_until_stop(previous_remaining - remaining)
            previous_remaining = remaining
            should_continue = await self._announce_restart_countdown(
                target_build_id,
                local_build_id,
                label,
                remaining,
            )
            if not should_continue:
                return False
        await self._sleep_until_stop(1.0)
        return True

    async def _announce_restart_countdown(
        self,
        target_build_id: str,
        local_build_id: str,
        label: str,
        remaining_seconds: float,
    ) -> bool:
        message = (
            f"服务器将更新至构建 {target_build_id}，并在 {label}后自动重启。"
            f"当前构建：{local_build_id}。"
        )
        try:
            client = self.runtime.control_client_factory()
            await self.runtime.run_blocking(
                client.announce,
                message,
                interval=None,
            )
            return True
        except ControlClientError as exc:
            if exc.http_status == 409:
                self.logger.debug(
                    "restart countdown announce conflicted; continuing to status sequence "
                    "target=%s local=%s remaining=%s",
                    target_build_id,
                    local_build_id,
                    remaining_seconds,
                )
                return False
            self._record_expected_announce_failure(
                phase="restart_countdown",
                detail={
                    "message": str(redact_sensitive(str(exc))),
                    "target_build_id": target_build_id,
                    "local_build_id": local_build_id,
                    "remaining_seconds": remaining_seconds,
                },
            )
            return True
        except Exception as exc:
            self._record_expected_announce_failure(
                phase="restart_countdown",
                detail={
                    "message": str(redact_sensitive(str(exc))),
                    "target_build_id": target_build_id,
                    "local_build_id": local_build_id,
                    "remaining_seconds": remaining_seconds,
                },
            )
            return True

    async def _stop_server_for_autorestart(self, target_build_id: str, local_build_id: str) -> bool:
        try:
            client = self.runtime.control_client_factory()
            await self.runtime.run_blocking(client.stop)
            return True
        except ControlClientError as exc:
            self._record_error("stop_error", exc, phase="stop")
            self._state.phase = "outdated"
            await self._publish_failed_event(
                phase="stop",
                error_type=exc.error_type,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                http_status=exc.http_status,
                detail=_control_error_failure_detail(exc),
            )
            return False
        except Exception as exc:
            self._record_error("stop_error", exc, phase="stop")
            self._state.phase = "outdated"
            await self._publish_failed_event(
                phase="stop",
                error_type=type(exc).__name__,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                detail={"message": str(exc)},
            )
            return False

    async def _wait_for_server_stopped(self) -> str | None:
        max_attempts = max(1, int(self.config.local_api_timeout_seconds))
        for attempt in range(max_attempts):
            lifecycle_state = await self._read_server_lifecycle_state()
            if lifecycle_state == "stopped":
                return "stopped"
            if lifecycle_state is None:
                return None
            if attempt < max_attempts - 1:
                await self._sleep_until_stop(1.0)
        return None

    async def _wait_for_server_stopped_or_ready(self) -> str | None:
        max_attempts = max(1, int(self.config.local_api_timeout_seconds))
        for attempt in range(max_attempts):
            lifecycle_state = await self._read_server_lifecycle_state()
            if lifecycle_state in {"stopped", "ready"}:
                return lifecycle_state
            if lifecycle_state is None:
                return None
            if attempt < max_attempts - 1:
                await self._sleep_until_stop(1.0)
        return None

    async def _restart_version_detection(self) -> None:
        self._state.target_build_id = None
        self._state.outdated_since = None
        self._state.outdated_correlation_id = None
        self._state.lock_retry_attempts = 0
        self._state.phase = "idle"
        await self._check_online_then_local()

    async def _update_server_for_autorestart(self, target_build_id: str, local_build_id: str) -> bool:
        self._state.phase = "updating"
        self._state.update_attempts += 1
        self.logger.debug(
            "attempting server update attempt=%s policy=%s target=%s local=%s",
            self._state.update_attempts,
            self.config.update_policy,
            target_build_id,
            local_build_id,
        )
        try:
            client = self.runtime.control_client_factory()
            await self.runtime.run_blocking(client.update_server)
            return True
        except ControlClientError as exc:
            if exc.http_status == 423:
                await self._schedule_lock_retry(
                    target_build_id=target_build_id,
                    local_build_id=local_build_id,
                    error=exc,
                )
                return False
            self._record_error("update_error", exc, phase="update")
            self._state.phase = "failed"
            await self._publish_failed_event(
                phase="update",
                error_type=exc.error_type,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                http_status=exc.http_status,
                detail=_control_error_failure_detail(exc),
            )
            return False
        except Exception as exc:
            self._record_error("update_error", exc, phase="update")
            self._state.phase = "failed"
            await self._publish_failed_event(
                phase="update",
                error_type=type(exc).__name__,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                detail={"message": str(exc)},
            )
            return False

    async def _start_server_after_autorestart(self, target_build_id: str, local_build_id: str) -> None:
        try:
            self._state.phase = "starting"
            client = self.runtime.control_client_factory()
            await self.runtime.run_blocking(client.start)
            if self._state.target_build_id is not None:
                self._state.phase = "outdated"
            else:
                self._state.phase = "idle"
        except ControlClientError as exc:
            self._record_error("start_error", exc, phase="start")
            self._state.phase = "failed"
            await self._publish_failed_event(
                phase="start",
                error_type=exc.error_type,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                http_status=exc.http_status,
                detail=_control_error_failure_detail(exc),
            )
        except Exception as exc:
            self._record_error("start_error", exc, phase="start")
            self._state.phase = "failed"
            await self._publish_failed_event(
                phase="start",
                error_type=type(exc).__name__,
                retryable=False,
                target_build_id=target_build_id,
                local_build_id=local_build_id,
                detail={"message": str(exc)},
            )

    async def _announce_outdated_if_due(self, target_build_id: str, local_build_id: str) -> None:
        now = self.runtime.clock.time()
        last_announce_at = self._state.last_announce_at
        if (
            last_announce_at is not None
            and now - last_announce_at < self.config.announce_interval_seconds
        ):
            self.logger.debug(
                "outdated announce skipped target=%s local=%s elapsed=%s interval=%s",
                target_build_id,
                local_build_id,
                now - last_announce_at,
                self.config.announce_interval_seconds,
            )
            return

        message = (
            "服务器版本已过期。"
            f"目标构建：{target_build_id}；当前构建：{local_build_id}。"
        )
        try:
            self.logger.debug(
                "announcing outdated server update target=%s local=%s interval=%s",
                target_build_id,
                local_build_id,
                self.config.announce_interval_seconds,
            )
            client = self.runtime.control_client_factory()
            await self.runtime.run_blocking(
                client.announce,
                message,
                interval=self.config.announce_interval_seconds,
            )
        except Exception as exc:
            self._record_expected_announce_failure(
                detail={
                    "message": str(redact_sensitive(str(exc))),
                    "target_build_id": target_build_id,
                    "local_build_id": local_build_id,
                }
            )
            return

        self._state.last_announce_at = now
        self.logger.debug("outdated announce sent target=%s local=%s", target_build_id, local_build_id)

    async def _schedule_lock_retry(
        self,
        *,
        target_build_id: str,
        local_build_id: str,
        error: ControlClientError,
    ) -> None:
        base_delay = _retry_after_base_delay(error.headers, self.config.lock_retry.fallback_base_seconds)
        jitter_seconds = self.config.lock_retry.jitter_seconds
        jittered_delay = max(0.0, base_delay + self.runtime.random.uniform(-jitter_seconds, jitter_seconds))
        self._state.lock_retry_attempts += 1
        attempt_count = self._state.lock_retry_attempts
        locked_resource = _extract_locked_resource(error.body)
        detail: dict[str, Any] = {
            "base_delay_seconds": base_delay,
            "jittered_delay_seconds": jittered_delay,
            "jitter_seconds": jitter_seconds,
            "headers": dict(error.headers),
            "body": error.body,
            "raw_body": error.raw_body,
        }
        if locked_resource is not None:
            detail["locked_resource"] = locked_resource

        self.logger.debug(
            "server update lock retry scheduled attempt=%s base_delay=%s jittered_delay=%s locked_resource=%s",
            attempt_count,
            base_delay,
            jittered_delay,
            locked_resource,
        )
        self._record_lock_retry_diagnostic(attempt_count=attempt_count, detail=detail)
        await self._publish_retry_scheduled_event(
            phase="waiting_for_lock_retry",
            target_build_id=target_build_id,
            local_build_id=local_build_id,
            attempt_count=attempt_count,
            detail=detail,
        )
        self._state.phase = "waiting_for_lock_retry"
        await self._sleep_until_stop(jittered_delay)
        self._state.phase = "outdated"

    async def _fetch_target_build_id(self) -> str | None:
        try:
            self.logger.debug(
                "fetching online build id url=%s timeout=%s",
                self.config.online_version_url,
                self.config.online_timeout_seconds,
            )
            target_build_id = await fetch_target_build_id(
                self.config.online_version_url,
                self.config.online_timeout_seconds,
                run_blocking=self.runtime.run_blocking,
            )
            self.logger.debug("fetched online build id target=%s", target_build_id)
            return target_build_id
        except Exception as exc:
            self._record_error("online_version_error", exc)
            return None

    async def _read_local_build_id(self) -> str | None:
        try:
            self.logger.debug("reading local build id action=server_version timeout=%s", self.config.local_api_timeout_seconds)
            client = self.runtime.control_client_factory()
            previous_timeout = getattr(client, "request_timeout", None)
            can_restore_timeout = hasattr(client, "request_timeout")
            if can_restore_timeout:
                setattr(client, "request_timeout", self.config.local_api_timeout_seconds)
            try:
                response = await self.runtime.run_blocking(client.server_version)
            finally:
                if can_restore_timeout:
                    setattr(client, "request_timeout", previous_timeout)
            local_build_id = parse_local_build_id(response)
            self.logger.debug("read local build id local=%s", local_build_id)
            return local_build_id
        except Exception as exc:
            self._record_error("local_version_error", exc)
            return None

    async def _read_server_lifecycle_state(self) -> str | None:
        try:
            self.logger.debug("reading server lifecycle state action=status")
            client = self.runtime.control_client_factory()
            response = await self.runtime.run_blocking(client.status)
            lifecycle_state = parse_server_lifecycle_state(response)
            self.logger.debug("read server lifecycle state state=%s", lifecycle_state)
            return lifecycle_state
        except Exception as exc:
            self._record_error("server_status_error", exc)
            return None

    async def _publish_update_event(
        self,
        event_type: str,
        target_build_id: str,
        local_build_id: str,
        *,
        phase: str,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        await self._publish_server_update_event(
            event_type,
            phase=phase,
            target_build_id=target_build_id,
            local_build_id=local_build_id,
            attempt_count=self._state.update_attempts,
            detail=detail,
        )

    async def _publish_failed_event(
        self,
        *,
        phase: str,
        error_type: str,
        retryable: bool,
        target_build_id: str | None = None,
        local_build_id: str | None = None,
        attempt_count: int | None = None,
        http_status: int | None = None,
        detail: Mapping[str, Any] | None = None,
        stdout: str | None = None,
        stderr: str | None = None,
    ) -> None:
        diagnostic_detail = dict(detail or {})
        if stdout is not None:
            diagnostic_detail["stdout_excerpt"] = stdout
        if stderr is not None:
            diagnostic_detail["stderr_excerpt"] = stderr

        extra: dict[str, Any] = {
            "error_type": error_type,
            "retryable": retryable,
        }
        if http_status is not None:
            extra["http_status"] = http_status

        await self._publish_server_update_event(
            SERVER_UPDATE_FAILED_EVENT,
            phase=phase,
            target_build_id=target_build_id or self._state.target_build_id,
            local_build_id=local_build_id or self._state.local_build_id,
            attempt_count=self._state.update_attempts if attempt_count is None else attempt_count,
            detail=diagnostic_detail,
            extra_payload=extra,
        )

    def _record_expected_announce_failure(
        self,
        *,
        phase: str = "announce",
        error_type: str = "announce_failed",
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        self._record_diagnostic(
            {
                "error_type": error_type,
                "phase": phase,
                "expected": True,
                "detail": dict(detail or {}),
            }
        )

    def _record_lock_retry_diagnostic(
        self,
        *,
        phase: str = "update",
        http_status: int = 423,
        attempt_count: int | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        self._record_diagnostic(
            {
                "error_type": "lock_conflict",
                "phase": phase,
                "http_status": http_status,
                "retryable": True,
                "attempt_count": self._state.lock_retry_attempts if attempt_count is None else attempt_count,
                "detail": dict(detail or {}),
            }
        )

    async def _publish_retry_scheduled_event(
        self,
        *,
        phase: str,
        target_build_id: str | None = None,
        local_build_id: str | None = None,
        attempt_count: int | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        await self._publish_server_update_event(
            SERVER_UPDATE_RETRY_SCHEDULED_EVENT,
            phase=phase,
            target_build_id=target_build_id or self._state.target_build_id,
            local_build_id=local_build_id or self._state.local_build_id,
            attempt_count=self._state.lock_retry_attempts if attempt_count is None else attempt_count,
            detail=detail,
        )

    async def _publish_announce_failed_event(
        self,
        *,
        phase: str = "announce",
        target_build_id: str | None = None,
        local_build_id: str | None = None,
        attempt_count: int | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        await self._publish_server_update_event(
            SERVER_UPDATE_ANNOUNCE_FAILED_EVENT,
            phase=phase,
            target_build_id=target_build_id or self._state.target_build_id,
            local_build_id=local_build_id or self._state.local_build_id,
            attempt_count=self._state.update_attempts if attempt_count is None else attempt_count,
            detail=detail,
        )

    async def _publish_server_update_event(
        self,
        event_type: str,
        *,
        phase: str,
        target_build_id: str | None,
        local_build_id: str | None,
        attempt_count: int,
        detail: Mapping[str, Any] | None = None,
        extra_payload: Mapping[str, Any] | None = None,
    ) -> None:
        payload: dict[str, Any] = {
            "policy": self.config.update_policy,
            "phase": phase,
            "target_build_id": target_build_id,
            "local_build_id": local_build_id,
            "attempt_count": attempt_count,
            "detail": dict(detail or {}),
        }
        payload.update({key: value for key, value in dict(extra_payload or {}).items() if value is not None})
        safe_payload = self._diagnostic_payload(payload)
        event = AgentEvent.create(
            event_id=f"{SERVER_UPDATE_CHECK_SOURCE}:{event_type}:{uuid4()}",
            correlation_id=self._correlation_id_for_event(target_build_id),
            source=SERVER_UPDATE_CHECK_SOURCE,
            type=event_type,
            created_at=self.runtime.clock.time(),
            payload=safe_payload,
        )
        self.logger.debug(
            "publishing server update event type=%s phase=%s correlation_id=%s target=%s local=%s",
            event_type,
            phase,
            event.correlation_id,
            target_build_id,
            local_build_id,
        )
        result = await self.runtime.publish(event)
        if result.accepted:
            self._published += 1
            self.logger.debug(
                "server update event accepted type=%s event_id=%s reason=%s",
                event_type,
                result.event_id,
                result.reason,
            )
        else:
            self._publish_failures += 1
            self.logger.debug(
                "server update event rejected type=%s event_id=%s reason=%s",
                event_type,
                result.event_id,
                result.reason,
            )
            self._record_diagnostic(
                {
                    "error_type": "publish_failed",
                    "phase": "publish",
                    "event_type": event_type,
                    "reason": result.reason,
                }
            )

    def _correlation_id_for_event(self, target_build_id: str | None) -> str:
        if self._state.outdated_correlation_id is not None:
            return self._state.outdated_correlation_id
        detected_at = self.runtime.clock.time()
        return _server_update_correlation_id(target_build_id or "unknown", detected_at)

    def _diagnostic_payload(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        redacted = redact_sensitive(payload)
        if not isinstance(redacted, Mapping):
            return {}
        return bound_agent_event_payload(redacted)

    async def _sleep_until_stop(self, seconds: float) -> None:
        sleep_task = asyncio.create_task(self.runtime.sleep(seconds))
        stop_task = asyncio.create_task(self._stop_event.wait())
        try:
            await asyncio.wait({sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleep_task, stop_task):
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

    def _record_diagnostic(self, payload: Mapping[str, Any]) -> None:
        diagnostic = self._diagnostic_payload(payload)
        self._state.last_error = diagnostic
        self._state.diagnostics.append(diagnostic)
        del self._state.diagnostics[:-MAX_DIAGNOSTIC_RECORDS]

    def _record_error(self, error_type: str, exc: Exception, *, phase: str | None = None) -> None:
        message = redact_sensitive(str(exc))
        payload: dict[str, Any] = {"error_type": error_type, "message": message}
        if phase is not None:
            payload["phase"] = phase
        if isinstance(exc, ControlClientError):
            payload.update(
                {
                    "http_status": exc.http_status,
                    "control_error_type": exc.error_type,
                    "category": exc.category,
                    "detail": _control_error_failure_detail(exc),
                }
            )
        self._record_diagnostic(payload)
        self.logger.warning("server update check %s: %s", error_type, message)


async def fetch_target_build_id(
    url: str,
    timeout: float,
    *,
    run_blocking: RunBlocking = default_run_blocking,
) -> str:
    payload = await run_blocking(_fetch_json, url, timeout)
    return parse_target_build_id(payload)


def parse_target_build_id(payload: object) -> str:
    app_info = _find_app_info(payload)
    if app_info is None:
        raise ValueError("online version response missing app 343050")
    if isinstance(app_info, Mapping) and isinstance(app_info.get("data"), Mapping):
        app_info = app_info["data"]
    if not isinstance(app_info, Mapping):
        raise ValueError("online version app 343050 must be an object")

    depots = app_info.get("depots")
    if not isinstance(depots, Mapping):
        raise ValueError("online version response missing depots")
    branches = depots.get("branches")
    if not isinstance(branches, Mapping):
        raise ValueError("online version response missing branches")
    public = branches.get("public")
    if not isinstance(public, Mapping):
        raise ValueError("online version response missing public branch")
    return _normalize_build_id(public.get("buildid"), "online buildid")


def parse_local_build_id(response: object) -> str:
    if not isinstance(response, Mapping):
        raise ValueError("server-version response must be an object")
    body = response.get("body")
    if not isinstance(body, Mapping):
        raise ValueError("server-version response body must be an object")
    return _normalize_build_id(body.get("build_id"), "local build_id")


def parse_server_lifecycle_state(response: object) -> str:
    if not isinstance(response, Mapping):
        raise ValueError("server status response must be an object")
    body = response.get("body")
    if isinstance(body, Mapping):
        response = body
    if not isinstance(response, Mapping):
        raise ValueError("server status response body must be an object")
    lifecycle_state = response.get("lifecycle_state", response.get("state"))
    if not isinstance(lifecycle_state, str) or not lifecycle_state.strip():
        raise ValueError("server status lifecycle_state must be a non-empty string")
    return lifecycle_state.strip().lower()


def _fetch_json(url: str, timeout: float) -> object:
    request = urllib.request.Request(url, headers={"Accept": "application/json"}, method="GET")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def _find_app_info(payload: object) -> object | None:
    if not isinstance(payload, Mapping):
        return None
    direct = payload.get("343050")
    if direct is not None:
        return direct

    app_id = payload.get("appid", payload.get("app_id"))
    if str(app_id) == "343050":
        return payload

    for key in ("data", "response", "apps"):
        child = payload.get(key)
        found = _find_app_info(child)
        if found is not None:
            return found

    for value in payload.values():
        found = _find_app_info(value)
        if found is not None:
            return found
    return None


def _normalize_build_id(value: object, field_name: str) -> str:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be a non-empty string or integer")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str) and value.strip():
        return value.strip()
    raise ValueError(f"{field_name} must be a non-empty string or integer")


def _compare_build_ids(local_build_id: str, target_build_id: str) -> BuildIdComparison:
    try:
        local = int(local_build_id)
        target = int(target_build_id)
    except ValueError:
        return "not_numeric"
    if local < target:
        return "local_older"
    return "same_or_newer"


def _server_update_correlation_id(target_build_id: str, detected_at: float) -> str:
    return f"server_update:{target_build_id}:{int(detected_at * 1_000_000_000)}"


def _is_server_not_stopped_conflict(exc: ControlClientError) -> bool:
    return exc.http_status == 409 and _has_server_not_stopped_error(exc.body)


def _is_server_not_stopped_response(response: object) -> bool:
    if not isinstance(response, Mapping):
        return False
    http_status = response.get("http_status")
    return http_status == 409 and _has_server_not_stopped_error(response)


def _control_error_failure_detail(error: ControlClientError) -> dict[str, Any]:
    detail: dict[str, Any] = {
        "category": error.category,
        "operation": error.operation,
        "endpoint": error.endpoint,
    }
    message = _extract_diagnostic_text(error.body, ("message", "detail", "error", "reason"))
    stdout = _extract_diagnostic_text(error.body, ("stdout", "steamcmd_stdout", "output"))
    stderr = _extract_diagnostic_text(error.body, ("stderr", "steamcmd_stderr"))
    timeout = _extract_diagnostic_text(error.body, ("timeout", "timed_out"))
    if message is not None:
        detail["message"] = message
    if stdout is not None:
        detail["stdout_excerpt"] = stdout
    if stderr is not None:
        detail["stderr_excerpt"] = stderr
    if timeout is not None:
        detail["timeout"] = timeout
    if error.raw_body is not None:
        detail["raw_body_excerpt"] = error.raw_body
    if not any(key in detail for key in ("message", "stdout_excerpt", "stderr_excerpt", "raw_body_excerpt")):
        detail["body"] = error.body
    return detail


def _extract_diagnostic_text(payload: object, keys: tuple[str, ...]) -> str | None:
    if isinstance(payload, Mapping):
        for key in keys:
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
            if value is not None and not isinstance(value, Mapping | list):
                return str(value)
        for key in ("detail", "body", "error", "result"):
            found = _extract_diagnostic_text(payload.get(key), keys)
            if found is not None:
                return found
    return None


def _has_server_not_stopped_error(payload: object) -> bool:
    if not isinstance(payload, Mapping):
        return False
    if payload.get("error") == "server_not_stopped":
        return True
    return _has_server_not_stopped_error(payload.get("detail")) or _has_server_not_stopped_error(
        payload.get("body")
    )


def _retry_after_base_delay(headers: Mapping[str, str], fallback_base_seconds: float) -> float:
    retry_after = _header_value(headers, "Retry-After")
    if retry_after is None:
        return fallback_base_seconds
    try:
        parsed = float(retry_after.strip())
    except ValueError:
        return fallback_base_seconds
    if parsed <= 0:
        return fallback_base_seconds
    return parsed


def _header_value(headers: Mapping[str, str], name: str) -> str | None:
    lowered_name = name.lower()
    for key, value in headers.items():
        if key.lower() == lowered_name:
            return value
    return None


def _extract_locked_resource(payload: object) -> object | None:
    if not isinstance(payload, Mapping):
        return None
    for key in ("locked_resource", "resource", "lockedResource"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
        if value is not None and not isinstance(value, Mapping | list):
            return value
    for key in ("detail", "body", "error"):
        found = _extract_locked_resource(payload.get(key))
        if found is not None:
            return found
    return None


def _positive_float(value: object, field_name: str) -> float:
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be a number")
    parsed = float(value)
    if parsed <= 0:
        raise ValueError(f"{field_name} must be greater than zero")
    return parsed


def _non_negative_float(value: object, field_name: str) -> float:
    if not isinstance(value, int | float) or isinstance(value, bool):
        raise ValueError(f"{field_name} must be a number")
    parsed = float(value)
    if parsed < 0:
        raise ValueError(f"{field_name} must be zero or greater")
    return parsed


def _validate_absolute_http_url(url: str, field_name: str) -> None:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{field_name} must be an absolute http or https URL")
