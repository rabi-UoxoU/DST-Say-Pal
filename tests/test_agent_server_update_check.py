from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any

import pytest

from dst_say_pal.agent.bus import EventPublishResult
from dst_say_pal.agent.plugins_runtime import PluginRuntime
from dst_say_pal.agent.plugin_server_update_check import (
    DEFAULT_ONLINE_VERSION_URL,
    LockRetryConfig,
    ServerUpdateCheckConfig,
    ServerUpdateCheckPlugin,
    _compare_build_ids,
    fetch_target_build_id,
    parse_target_build_id,
)
from dst_say_pal.control_client import ControlClientError


class FakeControlClient:
    def __init__(
        self,
        build_ids: list[object] | None = None,
        status_states: list[object] | None = None,
        update_results: list[object] | None = None,
        stop_results: list[object] | None = None,
        start_results: list[object] | None = None,
        announce_results: list[object] | None = None,
        error: Exception | None = None,
        announce_error: Exception | None = None,
    ) -> None:
        self.build_ids = build_ids or []
        self.status_states = status_states or []
        self.update_results = update_results or []
        self.stop_results = stop_results or []
        self.start_results = start_results or []
        self.announce_results = announce_results or []
        self.error = error
        self.announce_error = announce_error
        self.server_version_calls = 0
        self.status_calls = 0
        self.announce_calls = 0
        self.stop_calls = 0
        self.update_server_calls = 0
        self.start_calls = 0
        self.announcements: list[dict[str, Any]] = []
        self.operations: list[str] = []
        self.request_timeout = 420.0
        self.seen_timeouts: list[float] = []

    def server_version(self) -> dict[str, Any]:
        self.operations.append("server_version")
        self.server_version_calls += 1
        self.seen_timeouts.append(self.request_timeout)
        if self.error is not None:
            raise self.error
        if not self.build_ids:
            raise AssertionError("unexpected server_version call")
        value = self.build_ids.pop(0)
        return {"body": {"build_id": value}}

    def announce(
        self,
        message: str,
        *,
        interval: float | None = None,
        category: str | None = None,
        timeout: float = 10.0,
    ) -> dict[str, Any]:
        self.operations.append("announce")
        self.announce_calls += 1
        self.announcements.append(
            {
                "message": message,
                "interval": interval,
                "category": category,
                "timeout": timeout,
            }
        )
        if self.announce_error is not None:
            raise self.announce_error
        if self.announce_results:
            value = self.announce_results.pop(0)
            if isinstance(value, Exception):
                raise value
            if isinstance(value, dict):
                return value
        return {"body": {"announced": True}}

    def status(self) -> dict[str, Any]:
        self.operations.append("status")
        self.status_calls += 1
        if not self.status_states:
            raise AssertionError("unexpected status call")
        value = self.status_states.pop(0)
        if isinstance(value, Exception):
            raise value
        return {"body": {"lifecycle_state": value}}

    def stop(self) -> dict[str, Any]:
        self.operations.append("stop")
        self.stop_calls += 1
        if self.stop_results:
            value = self.stop_results.pop(0)
            if isinstance(value, Exception):
                raise value
            if isinstance(value, dict):
                return value
        return {"body": {"state": "stopped"}}

    def update_server(self) -> dict[str, Any]:
        self.operations.append("update_server")
        self.update_server_calls += 1
        if self.update_results:
            value = self.update_results.pop(0)
            if isinstance(value, Exception):
                raise value
            if isinstance(value, dict):
                return value
        return {"body": {"updated": True}}

    def start(self) -> dict[str, Any]:
        self.operations.append("start")
        self.start_calls += 1
        if self.start_results:
            value = self.start_results.pop(0)
            if isinstance(value, Exception):
                raise value
            if isinstance(value, dict):
                return value
        return {"body": {"state": "running"}}


class OnlineVersionSource:
    def __init__(self, build_ids: list[object]) -> None:
        self.build_ids = build_ids
        self.calls = 0

    def fetch(self) -> object:
        self.calls += 1
        if not self.build_ids:
            raise AssertionError("unexpected online version call")
        value = self.build_ids.pop(0)
        if isinstance(value, Exception):
            raise value
        return {"data": {"343050": {"depots": {"branches": {"public": {"buildid": value}}}}}}


class ManualClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now = now

    def time(self) -> float:
        return self.now


async def noop_sleep(seconds: float) -> None:
    return None


class SleepRecorder:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.calls.append(seconds)


class FixedRandom:
    def __init__(self, value: float) -> None:
        self.value = value
        self.calls: list[tuple[float, float]] = []

    def uniform(self, lower: float, upper: float) -> float:
        self.calls.append((lower, upper))
        return self.value


class SequenceRandom:
    def __init__(self, values: list[float]) -> None:
        self.values = values
        self.calls: list[tuple[float, float]] = []

    def uniform(self, lower: float, upper: float) -> float:
        self.calls.append((lower, upper))
        if not self.values:
            raise AssertionError("unexpected random.uniform call")
        return self.values.pop(0)


def run(coro):
    return asyncio.run(coro)


def runtime_for(
    *,
    online: OnlineVersionSource,
    client: FakeControlClient,
    events: list[Any] | None = None,
    reject_reason: str | None = None,
    reject_event_type: str | None = None,
) -> PluginRuntime:
    published = events if events is not None else []

    async def publish(event) -> EventPublishResult:
        published.append(event)
        if reject_reason is not None and (reject_event_type is None or event.type == reject_event_type):
            return EventPublishResult(False, event.event_id, reject_reason)
        return EventPublishResult(True, event.event_id, "queued")

    async def run_blocking(function: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        if function.__name__ == "_fetch_json":
            return online.fetch()
        return function(*args, **kwargs)

    return PluginRuntime(
        publish=publish,
        sleep=noop_sleep,
        control_client_factory=lambda: client,
        run_blocking=run_blocking,
    )


def make_plugin(
    *,
    online_builds: list[object],
    local_builds: list[object] | None = None,
    client: FakeControlClient | None = None,
    events: list[Any] | None = None,
    config_settings: dict[str, object] | None = None,
    clock: ManualClock | None = None,
) -> tuple[ServerUpdateCheckPlugin, OnlineVersionSource, FakeControlClient, list[Any]]:
    online = OnlineVersionSource(online_builds)
    fake_client = client or FakeControlClient(local_builds)
    published = events if events is not None else []
    settings: dict[str, object] = {"check_interval_seconds": 1}
    settings.update(config_settings or {})
    config = ServerUpdateCheckConfig.from_settings(name="server-update-check", settings=settings)
    runtime = runtime_for(online=online, client=fake_client, events=published)
    if clock is not None:
        runtime.clock = clock
    plugin = ServerUpdateCheckPlugin(config=config, runtime=runtime)
    return plugin, online, fake_client, published


def test_config_defaults_and_validation() -> None:
    config = ServerUpdateCheckConfig.from_settings(name="updates", settings={})

    assert config.name == "updates"
    assert config.online_version_url == DEFAULT_ONLINE_VERSION_URL
    assert config.check_interval_seconds == 3600.0
    assert config.update_policy == "when_stopped"
    assert config.announce_interval_seconds == 300.0
    assert config.lock_retry == LockRetryConfig()
    assert config.online_timeout_seconds == 15.0
    assert config.local_api_timeout_seconds == 30.0

    invalid_settings = [
        {"online_version_url": "/relative"},
        {"online_version_url": "ftp://example.test/app"},
        {"check_interval_seconds": 0},
        {"announce_interval_seconds": -1},
        {"online_timeout_seconds": 0},
        {"local_api_timeout_seconds": False},
        {"update_policy": "restart_now"},
        {"lock_retry": {"fallback_base_seconds": 0}},
        {"lock_retry": {"jitter_seconds": -0.1}},
    ]
    for settings in invalid_settings:
        with pytest.raises(ValueError):
            ServerUpdateCheckConfig.from_settings(name="updates", settings=settings)


def test_parse_target_build_id_accepts_steamcmd_shapes_and_normalizes() -> None:
    assert (
        parse_target_build_id(
            {
                "response": {
                    "data": {
                        "343050": {
                            "data": {
                                "depots": {
                                    "branches": {
                                        "public": {
                                            "buildid": 12345,
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        )
        == "12345"
    )
    assert (
        parse_target_build_id(
            {
                "343050": {
                    "depots": {
                        "branches": {
                            "public": {
                                "buildid": " 67890 ",
                            }
                        }
                    }
                }
            }
        )
        == "67890"
    )

    with pytest.raises(ValueError):
        parse_target_build_id({"343050": {"depots": {"branches": {"public": {"buildid": ""}}}}})


def test_fetch_target_build_id_uses_run_blocking_and_timeout() -> None:
    calls: list[tuple[str, float]] = []

    async def run_blocking(function: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        calls.append((args[0], args[1]))
        return {"343050": {"depots": {"branches": {"public": {"buildid": 42}}}}}

    assert run(fetch_target_build_id("https://example.test/version", 7.5, run_blocking=run_blocking)) == "42"
    assert calls == [("https://example.test/version", 7.5)]


@pytest.mark.parametrize(
    ("local_build_id", "target_build_id", "expected"),
    [
        ("100", "200", "local_older"),
        ("200", "200", "same_or_newer"),
        ("250", "200", "same_or_newer"),
        ("local-dev", "200", "not_numeric"),
        ("200", "target-dev", "not_numeric"),
    ],
)
def test_compare_build_ids_uses_integer_ordering(
    local_build_id: str,
    target_build_id: str,
    expected: str,
) -> None:
    assert _compare_build_ids(local_build_id, target_build_id) == expected


def test_matching_versions_remain_non_outdated_without_event() -> None:
    online = OnlineVersionSource(["100"])
    client = FakeControlClient(["100"])
    events: list[Any] = []
    config = ServerUpdateCheckConfig.from_settings(
        name="server-update-check",
        settings={"check_interval_seconds": 1, "local_api_timeout_seconds": 12.5},
    )
    plugin = ServerUpdateCheckPlugin(config=config, runtime=runtime_for(online=online, client=client, events=events))

    run(plugin.check_once())

    assert plugin.status().state == "idle"
    assert plugin.status().details["target_build_id"] is None
    assert plugin.status().details["local_build_id"] == "100"
    assert online.calls == 1
    assert client.server_version_calls == 1
    assert client.seen_timeouts == [12.5]
    assert client.request_timeout == 420.0
    assert events == []


def test_matching_versions_emit_debug_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    plugin, _, _, _ = make_plugin(online_builds=["100"], local_builds=["100"])

    run(plugin.check_once())

    messages = [record.getMessage() for record in caplog.records]
    assert any("starting online/local version check" in message for message in messages)
    assert any("fetching online build id" in message and DEFAULT_ONLINE_VERSION_URL in message for message in messages)
    assert any("reading local build id" in message for message in messages)
    assert any("versions match" in message and "100" in message for message in messages)


def test_local_older_than_online_enters_outdated_and_publish_event() -> None:
    plugin, online, client, events = make_plugin(online_builds=[200], local_builds=["100"])

    run(plugin.check_once())

    status = plugin.status()
    assert status.state == "outdated"
    assert status.details["target_build_id"] == "200"
    assert status.details["local_build_id"] == "100"
    assert status.details["outdated_since"] is not None
    assert online.calls == 1
    assert client.server_version_calls == 1
    assert [event.type for event in events] == ["server_update.outdated"]
    assert events[0].event_id.startswith("server_update_check:server_update.outdated:")
    assert events[0].correlation_id.startswith("server_update:200:")
    assert events[0].payload == {
        "policy": "when_stopped",
        "phase": "outdated",
        "target_build_id": "200",
        "local_build_id": "100",
        "attempt_count": 0,
        "detail": {},
    }


def test_local_older_than_online_emits_outdated_debug_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    plugin, _, _, _ = make_plugin(online_builds=["200"], local_builds=["100"])

    run(plugin.check_once())

    messages = [record.getMessage() for record in caplog.records]
    assert any("outdated detected" in message and "target=200" in message and "local=100" in message for message in messages)
    assert any("publishing server update event" in message and "server_update.outdated" in message for message in messages)
    assert any("server update event accepted" in message and "server_update.outdated" in message for message in messages)


def test_local_newer_than_online_remains_non_outdated_and_logs_debug(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    plugin, online, client, events = make_plugin(online_builds=["23119522"], local_builds=["23206748"])

    run(plugin.check_once())

    status = plugin.status()
    assert status.state == "idle"
    assert status.details["target_build_id"] is None
    assert status.details["local_build_id"] == "23206748"
    assert status.details["outdated_since"] is None
    assert online.calls == 1
    assert client.server_version_calls == 1
    assert client.announce_calls == 0
    assert client.update_server_calls == 0
    assert client.stop_calls == 0
    assert client.start_calls == 0
    assert events == []
    messages = [record.getMessage() for record in caplog.records]
    assert any(
        "local build id is current or newer" in message
        and "target=23119522" in message
        and "local=23206748" in message
        for message in messages
    )


@pytest.mark.parametrize(
    ("online_build", "local_build"),
    [
        ("target-dev", "100"),
        ("200", "local-dev"),
    ],
)
def test_non_numeric_build_id_skips_outdated_and_policy_actions(
    online_build: str,
    local_build: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    plugin, online, client, events = make_plugin(
        online_builds=[online_build],
        local_builds=[local_build],
        config_settings={"update_policy": "autorestart"},
    )

    run(plugin.check_once())

    status = plugin.status()
    assert status.state == "idle"
    assert status.details["target_build_id"] is None
    assert status.details["local_build_id"] == local_build
    assert status.details["outdated_since"] is None
    assert online.calls == 1
    assert client.server_version_calls == 1
    assert client.announce_calls == 0
    assert client.update_server_calls == 0
    assert client.stop_calls == 0
    assert client.start_calls == 0
    assert events == []
    messages = [record.getMessage() for record in caplog.records]
    assert any(
        "build id comparison skipped because values are not numeric" in message
        and f"target={online_build}" in message
        and f"local={local_build}" in message
        for message in messages
    )


def test_invalid_online_response_records_diagnostic_without_outdated() -> None:
    plugin, online, client, events = make_plugin(online_builds=[ValueError("invalid shape")], local_builds=["100"])

    run(plugin.check_once())

    status = plugin.status()
    assert status.state == "failed"
    assert status.details["target_build_id"] is None
    assert status.details["last_error"]["error_type"] == "online_version_error"
    assert online.calls == 1
    assert client.server_version_calls == 0
    assert events == []


def test_local_version_failure_records_diagnostic_without_outdated() -> None:
    client = FakeControlClient(error=RuntimeError("api unavailable"))
    plugin, online, _, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())

    status = plugin.status()
    assert status.state == "failed"
    assert status.details["target_build_id"] is None
    assert status.details["last_error"]["error_type"] == "local_version_error"
    assert online.calls == 1
    assert client.server_version_calls == 1
    assert events == []


def test_outdated_stops_online_polling_and_reconciles_manual_update() -> None:
    client = FakeControlClient(["100", "150", "200"], status_states=["ready"])
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 3
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert events[0].event_id.startswith("server_update_check:server_update.outdated:")
    assert events[1].event_id.startswith("server_update_check:server_update.updated:")
    assert events[0].correlation_id == events[1].correlation_id
    assert events[1].payload == {
        "policy": "when_stopped",
        "phase": "updated",
        "target_build_id": "200",
        "local_build_id": "200",
        "attempt_count": 0,
        "detail": {},
    }
    assert plugin.status().state == "idle"
    assert plugin.status().details["target_build_id"] is None
    assert plugin.status().details["local_build_id"] == "200"


def test_outdated_reconcile_clears_when_local_newer_than_target() -> None:
    client = FakeControlClient(["100", "250"])
    plugin, online, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.status_calls == 0
    assert client.announce_calls == 0
    assert client.stop_calls == 0
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert events[1].payload == {
        "policy": "autorestart",
        "phase": "updated",
        "target_build_id": "200",
        "local_build_id": "250",
        "attempt_count": 0,
        "detail": {},
    }
    assert plugin.status().state == "idle"
    assert plugin.status().details["target_build_id"] is None
    assert plugin.status().details["local_build_id"] == "250"


def test_outdated_reconcile_non_numeric_keeps_outdated_and_skips_policy_actions(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    client = FakeControlClient(["100", "local-dev"])
    plugin, online, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    status = plugin.status()
    assert status.state == "outdated"
    assert status.details["target_build_id"] == "200"
    assert status.details["local_build_id"] == "local-dev"
    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.status_calls == 0
    assert client.announce_calls == 0
    assert client.stop_calls == 0
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert [event.type for event in events] == ["server_update.outdated"]
    messages = [record.getMessage() for record in caplog.records]
    assert any(
        "outdated reconcile skipped because build ids are not numeric" in message
        and "target=200" in message
        and "local=local-dev" in message
        for message in messages
    )


def test_when_stopped_announces_when_server_is_ready() -> None:
    clock = ManualClock()
    client = FakeControlClient(["100", "100", "100"], status_states=["ready", "ready"])
    plugin, online, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"announce_interval_seconds": 60},
        clock=clock,
    )

    run(plugin.check_once())
    run(plugin.check_once())
    clock.now += 30
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 3
    assert client.status_calls == 2
    assert client.announce_calls == 1
    assert client.update_server_calls == 0
    assert [event.type for event in events] == ["server_update.outdated"]
    assert plugin.status().state == "outdated"


def test_when_stopped_waits_without_announce_when_server_is_not_ready_or_stopped() -> None:
    client = FakeControlClient(["100", "100"], status_states=["starting"])
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.status_calls == 1
    assert client.announce_calls == 0
    assert client.update_server_calls == 0
    assert [event.type for event in events] == ["server_update.outdated"]
    assert plugin.status().state == "outdated"


def test_when_stopped_updates_when_server_is_stopped_and_reconciled() -> None:
    client = FakeControlClient(["100", "100", "200"], status_states=["stopped", "stopped"])
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 3
    assert client.status_calls == 2
    assert client.update_server_calls == 1
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert events[1].payload == {
        "policy": "when_stopped",
        "phase": "updated",
        "target_build_id": "200",
        "local_build_id": "200",
        "attempt_count": 1,
        "detail": {},
    }
    assert plugin.status().state == "idle"
    assert plugin.status().details["target_build_id"] is None


def test_when_stopped_server_not_stopped_conflict_does_not_publish_failed() -> None:
    conflict = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=409,
        body={"detail": {"error": "server_not_stopped"}},
    )
    client = FakeControlClient(
        ["100", "100"],
        status_states=["stopped", "stopped"],
        update_results=[conflict],
    )
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.status_calls == 2
    assert client.update_server_calls == 1
    assert [event.type for event in events] == ["server_update.outdated"]
    assert plugin.status().state == "outdated"
    assert plugin.status().details["target_build_id"] == "200"


def test_when_stopped_update_success_waits_for_matching_reconciliation_before_updated() -> None:
    client = FakeControlClient(
        ["100", "100", "150", "200"],
        status_states=["stopped", "stopped"],
    )
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    assert client.update_server_calls == 1
    assert [event.type for event in events] == ["server_update.outdated"]
    assert plugin.status().state == "outdated"
    assert plugin.status().details["local_build_id"] == "150"

    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 4
    assert client.update_server_calls == 1
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert plugin.status().state == "idle"


def test_when_stopped_rechecks_status_immediately_before_update() -> None:
    client = FakeControlClient(["100", "100"], status_states=["stopped", "ready"])
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.status_calls == 2
    assert client.update_server_calls == 0
    assert [event.type for event in events] == ["server_update.outdated"]
    assert plugin.status().state == "outdated"


def test_when_stopped_423_retry_after_schedules_lock_retry_without_failed_event() -> None:
    locked = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=423,
        headers={"Retry-After": "42"},
        body={"detail": {"locked_resource": "manifest.lock"}},
    )
    sleep = SleepRecorder()
    random = FixedRandom(3.0)
    client = FakeControlClient(["100", "100"], status_states=["stopped", "stopped"], update_results=[locked])
    plugin, online, client, events = make_plugin(online_builds=["200"], client=client)
    plugin.runtime.sleep = sleep.sleep
    plugin.runtime.random = random

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.status_calls == 2
    assert client.update_server_calls == 1
    assert random.calls == [(-15.0, 15.0)]
    assert sleep.calls == [45.0]
    assert [event.type for event in events] == ["server_update.outdated", "server_update.retry_scheduled"]
    retry = events[1].payload
    assert retry["phase"] == "waiting_for_lock_retry"
    assert retry["attempt_count"] == 1
    assert retry["detail"]["locked_resource"] == "manifest.lock"
    assert retry["detail"]["base_delay_seconds"] == 42.0
    assert retry["detail"]["jittered_delay_seconds"] == 45.0
    status = plugin.status()
    assert status.state == "outdated"
    assert status.details["target_build_id"] == "200"
    assert status.details["lock_retry_attempts"] == 1
    assert status.details["last_error"]["error_type"] == "lock_conflict"


def test_when_stopped_update_path_emits_debug_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    client = FakeControlClient(["100", "100"], status_states=["stopped", "stopped"], update_results=[{"body": {"updated": True}}])
    plugin, _, _, _ = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    messages = [record.getMessage() for record in caplog.records]
    assert any("reconciling outdated server update" in message and "target=200" in message for message in messages)
    assert any("read server lifecycle state" in message and "stopped" in message for message in messages)
    assert any("attempting server update" in message and "attempt=1" in message for message in messages)


def test_lock_retry_emits_debug_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    locked = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=423,
        headers={"Retry-After": "42"},
        body={"detail": {"locked_resource": "manifest.lock"}},
    )
    sleep = SleepRecorder()
    random = FixedRandom(3.0)
    client = FakeControlClient(["100", "100"], status_states=["stopped", "stopped"], update_results=[locked])
    plugin, _, _, _ = make_plugin(online_builds=["200"], client=client)
    plugin.runtime.sleep = sleep.sleep
    plugin.runtime.random = random

    run(plugin.check_once())
    run(plugin.check_once())

    messages = [record.getMessage() for record in caplog.records]
    assert any(
        "server update lock retry scheduled" in message
        and "attempt=1" in message
        and "base_delay=42.0" in message
        and "jittered_delay=45.0" in message
        and "manifest.lock" in message
        for message in messages
    )


@pytest.mark.parametrize("headers", [{}, {"retry-after": "not seconds"}, {"Retry-After": "0"}])
def test_423_missing_or_invalid_retry_after_uses_fallback_and_clamps_delay(
    headers: dict[str, str],
) -> None:
    locked = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=423,
        headers=headers,
        body={"detail": "locked"},
    )
    sleep = SleepRecorder()
    random = FixedRandom(-8.0)
    client = FakeControlClient(["100", "100"], status_states=["stopped", "stopped"], update_results=[locked])
    plugin, _, _, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"lock_retry": {"fallback_base_seconds": 5, "jitter_seconds": 10}},
    )
    plugin.runtime.sleep = sleep.sleep
    plugin.runtime.random = random

    run(plugin.check_once())
    run(plugin.check_once())

    assert random.calls == [(-10.0, 10.0)]
    assert sleep.calls == [0.0]
    assert [event.type for event in events] == ["server_update.outdated", "server_update.retry_scheduled"]
    assert events[1].payload["detail"]["base_delay_seconds"] == 5.0
    assert events[1].payload["detail"]["jittered_delay_seconds"] == 0.0
    assert plugin.status().details["lock_retry_attempts"] == 1


def test_lock_retry_centered_jitter_average_matches_base_with_deterministic_samples() -> None:
    errors = [
        ControlClientError(
            operation="POST /admin/update-server",
            category="upstream",
            endpoint="/admin/update-server",
            error_type="http_error",
            http_status=423,
            headers={"Retry-After": "30"},
        )
        for _ in range(5)
    ]
    sleep = SleepRecorder()
    random = SequenceRandom([-4.0, -2.0, 0.0, 2.0, 4.0])
    client = FakeControlClient(
        ["100", "100", "100", "100", "100", "100"],
        status_states=["stopped"] * 10,
        update_results=errors,
    )
    plugin, _, _, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"lock_retry": {"fallback_base_seconds": 60, "jitter_seconds": 4}},
    )
    plugin.runtime.sleep = sleep.sleep
    plugin.runtime.random = random

    run(plugin.check_once())
    for _ in range(5):
        run(plugin.check_once())

    assert random.calls == [(-4.0, 4.0)] * 5
    assert sleep.calls == [26.0, 28.0, 30.0, 32.0, 34.0]
    assert sum(sleep.calls) / len(sleep.calls) == pytest.approx(30.0)
    assert [event.type for event in events] == ["server_update.outdated"] + [
        "server_update.retry_scheduled"
    ] * 5
    assert [event.payload["attempt_count"] for event in events[1:]] == [1, 2, 3, 4, 5]
    assert plugin.status().details["lock_retry_attempts"] == 5


def test_423_then_non_lock_update_failure_only_publishes_failed_for_non_lock() -> None:
    locked = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=423,
        headers={"Retry-After": "1"},
    )
    failed = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=500,
        body={"detail": "boom"},
    )
    client = FakeControlClient(
        ["100", "100", "100"],
        status_states=["stopped", "stopped", "stopped", "stopped"],
        update_results=[locked, failed],
    )
    plugin, _, _, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"lock_retry": {"fallback_base_seconds": 60, "jitter_seconds": 0}},
    )

    run(plugin.check_once())
    run(plugin.check_once())
    run(plugin.check_once())

    assert client.update_server_calls == 2
    assert [event.type for event in events] == [
        "server_update.outdated",
        "server_update.retry_scheduled",
        "server_update.failed",
    ]
    assert events[1].payload["attempt_count"] == 1
    assert events[2].payload["phase"] == "update"
    assert events[2].payload["http_status"] == 500
    assert events[2].payload["attempt_count"] == 2
    status = plugin.status()
    assert status.state == "failed"
    assert status.details["last_error"]["phase"] == "update"
    assert status.details["last_error"]["http_status"] == 500


def test_non_lock_update_failure_publishes_structured_failed_payload() -> None:
    failed = ControlClientError(
        operation="POST /admin/update-server",
        category="upstream",
        endpoint="/admin/update-server",
        error_type="http_error",
        http_status=500,
        body={
            "detail": {
                "message": "steamcmd failed password=secret",
                "stdout": "token=abc " + ("x" * 800),
                "stderr": "api_key=abc " + ("y" * 800),
                "timeout": "420s",
            }
        },
        raw_body="raw " + ("z" * 800),
    )
    client = FakeControlClient(["100", "100"], status_states=["stopped", "stopped"], update_results=[failed])
    plugin, _, _, events = make_plugin(online_builds=["200"], client=client)

    run(plugin.check_once())
    run(plugin.check_once())

    assert [event.type for event in events] == ["server_update.outdated", "server_update.failed"]
    payload = events[1].payload
    assert payload["policy"] == "when_stopped"
    assert payload["phase"] == "update"
    assert payload["target_build_id"] == "200"
    assert payload["local_build_id"] == "100"
    assert payload["http_status"] == 500
    assert payload["error_type"] == "http_error"
    assert payload["retryable"] is False
    assert payload["attempt_count"] == 1
    assert payload["detail"]["message"] == "steamcmd failed password=[REDACTED]"
    assert "token=[REDACTED]" in payload["detail"]["stdout_excerpt"]
    assert "api_key=[REDACTED]" in payload["detail"]["stderr_excerpt"]
    assert payload["detail"]["stdout_excerpt"].endswith("...[truncated]")
    assert payload["detail"]["stderr_excerpt"].endswith("...[truncated]")
    assert payload["detail"]["raw_body_excerpt"].endswith("...[truncated]")
    assert plugin.status().state == "failed"


def test_announce_only_announces_outdated_at_configured_interval_without_online_polling() -> None:
    clock = ManualClock()
    plugin, online, client, events = make_plugin(
        online_builds=["200"],
        local_builds=["100", "100", "100", "100"],
        config_settings={"update_policy": "announce_only", "announce_interval_seconds": 60},
        clock=clock,
    )

    run(plugin.check_once())
    run(plugin.check_once())
    clock.now += 30
    run(plugin.check_once())
    clock.now += 30
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 4
    assert client.announce_calls == 2
    assert client.stop_calls == 0
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert [event.type for event in events] == ["server_update.outdated"]
    assert client.announcements == [
        {
            "message": "服务器版本已过期。目标构建：200；当前构建：100。",
            "interval": 60.0,
            "category": None,
            "timeout": 10.0,
        },
        {
            "message": "服务器版本已过期。目标构建：200；当前构建：100。",
            "interval": 60.0,
            "category": None,
            "timeout": 10.0,
        },
    ]
    assert plugin.status().state == "outdated"


def test_announce_only_announce_failure_records_diagnostic_without_failed_event_or_update_actions() -> None:
    client = FakeControlClient(["100", "100"], announce_error=RuntimeError("server unavailable"))
    plugin, online, _, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "announce_only", "announce_interval_seconds": 60},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    status = plugin.status()
    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.announce_calls == 1
    assert client.stop_calls == 0
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert [event.type for event in events] == ["server_update.outdated"]
    assert status.state == "outdated"
    assert status.details["last_error"] == {
        "error_type": "announce_failed",
        "phase": "announce",
        "expected": True,
        "detail": {
            "message": "server unavailable",
            "target_build_id": "200",
            "local_build_id": "100",
        },
    }


def test_announce_only_reconciles_manual_update_and_clears_outdated() -> None:
    plugin, online, client, events = make_plugin(
        online_builds=["200"],
        local_builds=["100", "200"],
        config_settings={"update_policy": "announce_only", "announce_interval_seconds": 60},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 2
    assert client.announce_calls == 0
    assert client.stop_calls == 0
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert events[1].payload == {
        "policy": "announce_only",
        "phase": "updated",
        "target_build_id": "200",
        "local_build_id": "200",
        "attempt_count": 0,
        "detail": {},
    }
    assert plugin.status().state == "idle"
    assert plugin.status().details["target_build_id"] is None
    assert plugin.status().details["local_build_id"] == "200"


def test_autorestart_counts_down_stops_updates_reconciles_and_starts() -> None:
    sleep = SleepRecorder()
    client = FakeControlClient(
        ["100", "100", "200"],
        status_states=["ready", "ready", "stopped"],
    )
    plugin, online, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )
    plugin.runtime.sleep = sleep.sleep

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 1
    assert client.server_version_calls == 3
    assert client.status_calls == 3
    assert client.announce_calls == 15
    assert client.stop_calls == 1
    assert client.update_server_calls == 1
    assert client.start_calls == 1
    assert sleep.calls == [120.0, 60.0, 60.0, 30.0, 20.0] + ([1.0] * 10) + [1.0]
    assert {announcement["category"] for announcement in client.announcements} == {None}
    assert "5 分钟" in client.announcements[0]["message"]
    assert "10 秒" in client.announcements[5]["message"]
    assert "1 秒" in client.announcements[-1]["message"]
    assert client.operations[-5:] == ["status", "status", "update_server", "server_version", "start"]
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert events[1].payload == {
        "policy": "autorestart",
        "phase": "updated",
        "target_build_id": "200",
        "local_build_id": "200",
        "attempt_count": 1,
        "detail": {},
    }
    assert plugin.status().state == "idle"
    assert plugin.status().details["target_build_id"] is None


def test_autorestart_countdown_announce_conflict_enters_status_sequence() -> None:
    sleep = SleepRecorder()
    announce_conflict = ControlClientError(
        operation="POST /server/announce",
        category="upstream",
        endpoint="/server/announce",
        error_type="http_error",
        http_status=409,
        body={"detail": {"error": "server_unavailable"}},
    )
    client = FakeControlClient(
        ["100", "100", "200"],
        status_states=["ready", "stopped"],
        announce_results=[
            {"body": {"announced": True}},
            announce_conflict,
        ],
    )
    plugin, _, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )
    plugin.runtime.sleep = sleep.sleep

    run(plugin.check_once())
    run(plugin.check_once())

    assert client.announce_calls == 2
    assert sleep.calls == [120.0]
    assert client.status_calls == 2
    assert client.stop_calls == 0
    assert client.update_server_calls == 1
    assert client.start_calls == 1
    assert [event.type for event in events] == ["server_update.outdated", "server_update.updated"]
    assert plugin.status().state == "idle"


def test_autorestart_countdown_announce_conflict_ready_restarts_version_detection() -> None:
    sleep = SleepRecorder()
    announce_conflict = ControlClientError(
        operation="POST /server/announce",
        category="upstream",
        endpoint="/server/announce",
        error_type="http_error",
        http_status=409,
        body={"detail": {"error": "server_unavailable"}},
    )
    client = FakeControlClient(
        ["100", "100", "100"],
        status_states=["ready", "restarting", "ready"],
        announce_results=[
            {"body": {"announced": True}},
            announce_conflict,
        ],
    )
    plugin, online, client, events = make_plugin(
        online_builds=["200", "200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )
    plugin.runtime.sleep = sleep.sleep

    run(plugin.check_once())
    run(plugin.check_once())

    assert online.calls == 2
    assert client.server_version_calls == 3
    assert client.status_calls == 3
    assert client.announce_calls == 2
    assert client.stop_calls == 0
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert sleep.calls == [120.0, 1.0]
    assert [event.type for event in events] == ["server_update.outdated", "server_update.outdated"]
    assert plugin.status().state == "outdated"
    assert plugin.status().details["target_build_id"] == "200"
    assert plugin.status().details["local_build_id"] == "100"


def test_autorestart_starts_even_when_reconciliation_does_not_match_target() -> None:
    client = FakeControlClient(
        ["100", "100", "150"],
        status_states=["ready", "stopped"],
    )
    plugin, _, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    assert client.stop_calls == 1
    assert client.update_server_calls == 1
    assert client.start_calls == 1
    assert [event.type for event in events] == ["server_update.outdated"]
    assert plugin.status().state == "outdated"
    assert plugin.status().details["target_build_id"] == "200"
    assert plugin.status().details["local_build_id"] == "150"

    stopped_client = FakeControlClient(
        ["100", "100", "150"],
        status_states=["stopped", "stopped"],
    )
    stopped_plugin, _, stopped_client, _ = make_plugin(
        online_builds=["200"],
        client=stopped_client,
        config_settings={"update_policy": "autorestart"},
    )

    run(stopped_plugin.check_once())
    run(stopped_plugin.check_once())

    assert stopped_client.announce_calls == 0
    assert stopped_client.stop_calls == 1
    assert stopped_client.update_server_calls == 1
    assert stopped_client.start_calls == 1


def test_autorestart_stop_failure_publishes_failed_event() -> None:
    stop_error = ControlClientError(
        operation="POST /server/stop",
        category="upstream",
        endpoint="/server/stop",
        error_type="http_error",
        http_status=500,
        body={"detail": "stop failed"},
    )
    client = FakeControlClient(
        ["100", "100"],
        status_states=["ready"],
        stop_results=[stop_error],
    )
    plugin, _, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    assert client.stop_calls == 1
    assert client.update_server_calls == 0
    assert client.start_calls == 0
    assert [event.type for event in events] == ["server_update.outdated", "server_update.failed"]
    assert events[1].payload["policy"] == "autorestart"
    assert events[1].payload["phase"] == "stop"
    assert events[1].payload["http_status"] == 500
    assert plugin.status().state == "outdated"


def test_autorestart_start_failure_publishes_failed_event_after_reconciliation_attempt() -> None:
    start_error = ControlClientError(
        operation="POST /server/start",
        category="upstream",
        endpoint="/server/start",
        error_type="http_error",
        http_status=503,
        body={"detail": "start failed"},
    )
    client = FakeControlClient(
        ["100", "100", "150"],
        status_states=["ready", "stopped"],
        start_results=[start_error],
    )
    plugin, _, client, events = make_plugin(
        online_builds=["200"],
        client=client,
        config_settings={"update_policy": "autorestart"},
    )

    run(plugin.check_once())
    run(plugin.check_once())

    assert client.update_server_calls == 1
    assert client.start_calls == 1
    assert [event.type for event in events] == ["server_update.outdated", "server_update.failed"]
    assert events[1].payload["policy"] == "autorestart"
    assert events[1].payload["phase"] == "start"
    assert events[1].payload["local_build_id"] == "150"
    assert events[1].payload["http_status"] == 503
    assert plugin.status().state == "failed"


def test_autorestart_check_once_allows_only_one_active_restart_workflow() -> None:
    async def scenario() -> tuple[int, int, list[str]]:
        first_sleep_started = asyncio.Event()
        release_sleep = asyncio.Event()
        sleep_calls = 0

        async def blocking_sleep(seconds: float) -> None:
            nonlocal sleep_calls
            sleep_calls += 1
            first_sleep_started.set()
            await release_sleep.wait()

        client = FakeControlClient(
            ["100", "100", "100", "100", "200"],
            status_states=["ready", "stopped"],
        )
        plugin, _, client, _ = make_plugin(
            online_builds=["200"],
            client=client,
            config_settings={"update_policy": "autorestart"},
        )
        plugin.runtime.sleep = blocking_sleep

        await plugin.check_once()
        first = asyncio.create_task(plugin.check_once())
        await asyncio.wait_for(first_sleep_started.wait(), timeout=1)
        second = asyncio.create_task(plugin.check_once())
        await asyncio.sleep(0)

        assert client.stop_calls == 0
        assert client.announce_calls == 1

        release_sleep.set()
        await asyncio.gather(first, second)
        return sleep_calls, client.stop_calls, client.operations

    sleep_calls, stop_calls, operations = run(scenario())

    assert stop_calls == 1
    assert operations.count("stop") == 1
    assert sleep_calls >= 15


def test_failed_event_payload_is_bounded_redacted_and_reuses_correlation() -> None:
    plugin, _, _, events = make_plugin(online_builds=["200"], local_builds=["100"])

    run(plugin.check_once())
    run(
        plugin._publish_failed_event(
            phase="update",
            error_type="http_error",
            retryable=False,
            attempt_count=2,
            http_status=500,
            detail={"message": "password=secret /home/agent/server failed"},
            stdout="token=abc " + ("x" * 800),
            stderr="api_key=abc " + ("y" * 800),
        )
    )

    assert [event.type for event in events] == ["server_update.outdated", "server_update.failed"]
    failed = events[1]
    assert failed.event_id.startswith("server_update_check:server_update.failed:")
    assert failed.correlation_id == events[0].correlation_id
    assert failed.payload["policy"] == "when_stopped"
    assert failed.payload["phase"] == "update"
    assert failed.payload["target_build_id"] == "200"
    assert failed.payload["local_build_id"] == "100"
    assert failed.payload["attempt_count"] == 2
    assert failed.payload["http_status"] == 500
    assert failed.payload["error_type"] == "http_error"
    assert failed.payload["retryable"] is False
    detail = failed.payload["detail"]
    assert detail["message"] == "password=[REDACTED] [REDACTED_PATH] failed"
    assert "token=[REDACTED]" in detail["stdout_excerpt"]
    assert "api_key=[REDACTED]" in detail["stderr_excerpt"]
    assert len(detail["stdout_excerpt"]) <= 514
    assert len(detail["stderr_excerpt"]) <= 514
    assert detail["stdout_excerpt"].endswith("...[truncated]")
    assert detail["stderr_excerpt"].endswith("...[truncated]")


def test_failure_event_publish_rejection_records_diagnostic_without_crashing() -> None:
    events: list[Any] = []
    online = OnlineVersionSource(["200"])
    client = FakeControlClient(["100"])
    config = ServerUpdateCheckConfig.from_settings(name="server-update-check", settings={"check_interval_seconds": 1})
    runtime = runtime_for(
        online=online,
        client=client,
        events=events,
        reject_reason="queue_full password=secret",
        reject_event_type="server_update.failed",
    )
    plugin = ServerUpdateCheckPlugin(config=config, runtime=runtime)

    run(plugin.check_once())
    run(plugin._publish_failed_event(phase="update", error_type="http_error", retryable=False, http_status=500))

    status = plugin.status()
    assert [event.type for event in events] == ["server_update.outdated", "server_update.failed"]
    assert status.details["publish_failures"] == 1
    assert status.details["last_error"] == {
        "error_type": "publish_failed",
        "phase": "publish",
        "event_type": "server_update.failed",
        "reason": "queue_full password=[REDACTED]",
    }
    assert status.details["diagnostics"][-1] == status.details["last_error"]


def test_publish_rejection_emits_debug_diagnostics(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="dst_say_pal.agent.plugins.server_update_check")
    events: list[Any] = []
    online = OnlineVersionSource(["200"])
    client = FakeControlClient(["100"])
    config = ServerUpdateCheckConfig.from_settings(name="server-update-check", settings={"check_interval_seconds": 1})
    runtime = runtime_for(
        online=online,
        client=client,
        events=events,
        reject_reason="queue_full",
        reject_event_type="server_update.failed",
    )
    plugin = ServerUpdateCheckPlugin(config=config, runtime=runtime)

    run(plugin.check_once())
    run(plugin._publish_failed_event(phase="update", error_type="http_error", retryable=False, http_status=500))

    messages = [record.getMessage() for record in caplog.records]
    assert any("publishing server update event" in message and "server_update.failed" in message for message in messages)
    assert any(
        "server update event rejected" in message
        and "server_update.failed" in message
        and "queue_full" in message
        for message in messages
    )


def test_expected_announce_failure_and_lock_retry_diagnostics_do_not_publish_failed() -> None:
    plugin, _, _, events = make_plugin(online_builds=["200"], local_builds=["100"])

    run(plugin.check_once())
    plugin._record_expected_announce_failure(detail={"message": "server unavailable"})
    announce_error = plugin.status().details["last_error"]
    plugin._record_lock_retry_diagnostic(attempt_count=3, detail={"locked_resource": "cluster"})
    lock_error = plugin.status().details["last_error"]

    assert [event.type for event in events] == ["server_update.outdated"]
    assert announce_error["expected"] is True
    assert announce_error["error_type"] == "announce_failed"
    assert lock_error["error_type"] == "lock_conflict"
    assert lock_error["retryable"] is True
    assert lock_error["http_status"] == 423
    assert lock_error["attempt_count"] == 3


def test_new_plugin_instance_does_not_restore_outdated_memory() -> None:
    events: list[Any] = []
    plugin, online, _, _ = make_plugin(
        online_builds=["200"],
        local_builds=["100"],
        events=events,
        config_settings={"update_policy": "autorestart"},
    )
    run(plugin.check_once())
    assert plugin.status().state == "outdated"

    restarted, restarted_online, restarted_client, _ = make_plugin(
        online_builds=["200"],
        local_builds=["200"],
        events=events,
        config_settings={"update_policy": "autorestart"},
    )
    assert restarted.status().state == "idle"
    assert restarted.status().details["target_build_id"] is None

    run(restarted.check_once())

    assert restarted_online.calls == 1
    assert restarted_client.server_version_calls == 1
    assert restarted.status().state == "idle"
    assert [event.type for event in events] == ["server_update.outdated"]


def test_lifecycle_start_creates_background_task_and_stop_cancels_sleep() -> None:
    async def scenario() -> tuple[str, bool]:
        sleep_started = asyncio.Event()
        sleep_cancelled = asyncio.Event()

        async def sleep(seconds: float) -> None:
            sleep_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                sleep_cancelled.set()
                raise

        events: list[Any] = []
        online = OnlineVersionSource(["100"])
        client = FakeControlClient(["100"])
        runtime = runtime_for(online=online, client=client, events=events)
        runtime.sleep = sleep
        config = ServerUpdateCheckConfig.from_settings(name="server-update-check", settings={"check_interval_seconds": 60})
        plugin = ServerUpdateCheckPlugin(config=config, runtime=runtime)

        await plugin.start()
        await asyncio.wait_for(sleep_started.wait(), timeout=1)
        await plugin.stop()
        return plugin.status().state, sleep_cancelled.is_set()

    state, cancelled = run(scenario())

    assert state == "stopped"
    assert cancelled
