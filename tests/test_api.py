from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import dst_say_pal.api.app as api_module
import dst_say_pal.api.cli as api_cli
from dst_say_pal.config import DSTApiConfig
from dst_say_pal.log_stream import RawLogEventHub, RawLogLine
from dst_say_pal.maintenance import (
    DST_DEDICATED_SERVER_APP_ID,
    DST_DEDICATED_SERVER_MANIFEST_FILENAME,
    STEAMCMD_LOCK_FILENAME,
    UPDATE_LOCK_FILENAME,
    acquire_maintenance_lock,
)


class FakeManager:
    def __init__(
        self,
        install_dir: Path,
        klei_dir: Path,
        cluster: str,
        shard: str,
        steamcmd_dir: Path | None = None,
        fix_server_workshop: bool = True,
        setup_mods: bool = True,
    ) -> None:
        self.install_dir = install_dir
        self.klei_dir = klei_dir
        self.cluster = cluster
        self.shard = shard
        self.steamcmd_dir = steamcmd_dir
        self.fix_server_workshop = fix_server_workshop
        self.setup_mods_enabled = setup_mods
        self.start_snapshots: list[dict[str, Any]] = []

    @property
    def shard_log(self) -> Path:
        return self.klei_dir / self.cluster / self.shard / "server_log.txt"

    @property
    def shard_chat_log(self) -> Path:
        return self.klei_dir / self.cluster / self.shard / "server_chat_log.txt"

    def apply_runtime_config(self, *, fix_server_workshop: bool | None = None, setup_mods: bool | None = None) -> None:
        if fix_server_workshop is not None:
            self.fix_server_workshop = fix_server_workshop
        if setup_mods is not None:
            self.setup_mods_enabled = setup_mods

    def start(self) -> None:
        self.start_snapshots.append(
            {
                "fix_server_workshop": self.fix_server_workshop,
                "setup_mods": self.setup_mods_enabled,
            }
        )


class FakeRuntime:
    instances: list["FakeRuntime"] = []
    lifecycle_events: list[str] = []

    def __init__(self, manager: FakeManager, initial_desired_running: bool = True) -> None:
        self.manager = manager
        self.desired_running = initial_desired_running
        self.started = False
        self.stopped = False
        self.log_cursor = 987
        self.lifecycle_state = "ready"
        self.can_execute = True
        self.stop_calls: list[dict[str, Any]] = []
        self.regenerate_calls: list[float] = []
        self.console_calls: list[dict[str, Any]] = []
        self.regenerate_result: dict[str, Any] = {"completed": True, "new_session": "ABCDEF0123456789"}
        self.jobs = {
            "job_1": {
                "job_id": "job_1",
                "command": "stop",
                "status": "queued",
                "params": {"grace_timeout": 30},
            }
        }
        FakeRuntime.instances.append(self)

    def start(self) -> None:
        FakeRuntime.lifecycle_events.append("runtime.start")
        self.started = True

    def stop(self) -> None:
        FakeRuntime.lifecycle_events.append("runtime.stop")
        self.stopped = True

    def status(self) -> dict[str, Any]:
        return {
            "running": self.lifecycle_state != "stopped",
            "pid": 1234 if self.lifecycle_state != "stopped" else None,
            "desired_running": self.desired_running,
            "cluster": self.manager.cluster,
            "shard": self.manager.shard,
            "lifecycle_state": self.lifecycle_state,
            "queued_jobs": sum(1 for job in self.jobs.values() if job["status"] == "queued"),
            "running_jobs": 0,
        }

    def can_execute_now(self, command: str) -> bool:
        return self.can_execute

    def enqueue(self, command: str, params: dict[str, Any]) -> dict[str, Any]:
        job_id = f"job_{len(self.jobs) + 1}"
        self.jobs[job_id] = {"job_id": job_id, "command": command, "status": "queued", "params": params}
        return {"status": "queued", "job_id": job_id, "command": command, "lifecycle_state": self.lifecycle_state}

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        return self.jobs.get(job_id)

    def clear_queue(self) -> dict[str, Any]:
        canceled = []
        for job in self.jobs.values():
            if job["status"] == "queued":
                job["status"] = "canceled"
                canceled.append(job["job_id"])
        return {"status": "cleared", "canceled": len(canceled), "canceled_job_ids": canceled}

    def start_dst(self) -> dict[str, Any]:
        start_requested = self.lifecycle_state == "stopped"
        self.desired_running = True
        if start_requested:
            self.manager.start()
        self.lifecycle_state = "starting" if start_requested else self.lifecycle_state
        return {
            "start_requested": start_requested,
            "running": self.lifecycle_state != "stopped",
            "desired_running": self.desired_running,
            "lifecycle_state": self.lifecycle_state,
            "pid": 1234,
        }

    def stop_dst(self, grace_timeout: float, kill_timeout: float, save: bool = True) -> dict[str, Any]:
        self.stop_calls.append({"grace_timeout": grace_timeout, "kill_timeout": kill_timeout, "save": save})
        self.desired_running = False
        self.lifecycle_state = "stopped"
        return {
            "was_running": True,
            "completed": True,
            "running": False,
            "desired_running": False,
            "lifecycle_state": self.lifecycle_state,
        }

    def regenerate_world(self, timeout: float) -> dict[str, Any]:
        self.regenerate_calls.append(timeout)
        return self.regenerate_result

    def run_console_command(self, command: str, params: dict[str, Any]) -> dict[str, Any]:
        if self.lifecycle_state == "stopped" and not self.desired_running:
            raise api_module.ServerUnavailableError(command, self.lifecycle_state, self.desired_running)
        self.console_calls.append({"command": command, "params": params})
        return {"completed": True, "command": command, "params": params}


@pytest.fixture
def fake_runtime(monkeypatch: pytest.MonkeyPatch):
    FakeRuntime.instances.clear()
    FakeRuntime.lifecycle_events.clear()
    monkeypatch.setattr(api_module, "DSTManager", FakeManager)
    monkeypatch.setattr(api_module, "DSTRuntime", FakeRuntime)
    return FakeRuntime


def make_app(tmp_path: Path, *, auto_start_server: bool = True):
    return api_module.create_app(make_api_config(tmp_path, auto_start_server=auto_start_server))


def make_api_config(tmp_path: Path, *, auto_start_server: bool = True) -> DSTApiConfig:
    return DSTApiConfig(
        install_dir=tmp_path / "server",
        klei_dir=tmp_path / "klei",
        cluster="Cluster_1",
        shard="Master",
        host="127.0.0.1",
        port=8765,
        auto_start_server=auto_start_server,
        steamcmd_dir=tmp_path / "steamcmd",
        fix_server_workshop=True,
        setup_mods=True,
    )


def write_server_manifest(path: Path, build_id: str = "18241536") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(
            [
                '"AppState"',
                "{",
                f'    "appid" "{DST_DEDICATED_SERVER_APP_ID}"',
                '    "name" "Don\'t Starve Together Dedicated Server"',
                f'    "buildid" "{build_id}"',
                "}",
                "",
            ]
        ),
        encoding="utf-8",
    )


def make_executable_steamcmd(steamcmd_dir: Path) -> Path:
    steamcmd_path = steamcmd_dir / "steamcmd.sh"
    steamcmd_path.parent.mkdir(parents=True, exist_ok=True)
    steamcmd_path.write_text("#!/bin/sh\n", encoding="utf-8")
    steamcmd_path.chmod(0o755)
    return steamcmd_path


def write_config(path: Path, config: DSTApiConfig, **updates: Any) -> None:
    payload = {
        "install_dir": str(config.install_dir),
        "klei_dir": str(config.klei_dir),
        "cluster": config.cluster,
        "shard": config.shard,
        "host": config.host,
        "port": config.port,
        "auto_start_server": config.auto_start_server,
        "steamcmd_dir": str(config.steamcmd_dir),
        "fix_server_workshop": config.fix_server_workshop,
        "setup_mods": config.setup_mods,
    }
    payload.update(updates)
    path.write_text(json.dumps(payload), encoding="utf-8")


def make_raw_log_line(
    tmp_path: Path,
    *,
    source: str = "server_chat_log",
    line: str = "hello",
    offset: int = 10,
) -> RawLogLine:
    encoded = f"{line}\n".encode("utf-8")
    return RawLogLine(
        source=source,
        path=str(tmp_path / f"{source}.txt"),
        offset=offset,
        next_offset=offset + len(encoded),
        line=line,
        line_hash=f"hash_{offset}",
        detected_at=1234.5,
    )


def test_lifespan_starts_and_stops_runtime(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        assert runtime.started is True
        assert all(tailer.is_running for tailer in app.state.raw_log_tailers)
        response = client.get("/admin/health")

    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert response.json()["status"]["lifecycle_state"] == "ready"
    assert all(not tailer.is_running for tailer in app.state.raw_log_tailers)
    assert runtime.stopped is True


def test_create_app_passes_auto_start_server_to_runtime(tmp_path: Path, fake_runtime) -> None:
    make_app(tmp_path, auto_start_server=False)

    runtime = FakeRuntime.instances[-1]
    assert runtime.desired_running is False
    assert runtime.manager.steamcmd_dir == tmp_path / "steamcmd"


def test_admin_health_stays_ok_when_server_is_stopped(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"

    with TestClient(app) as client:
        response = client.get("/admin/health")

    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert response.json()["status"]["running"] is False
    assert response.json()["status"]["desired_running"] is False


def test_admin_reload_applies_auto_start_without_implicit_start(tmp_path: Path, fake_runtime) -> None:
    config = make_api_config(tmp_path, auto_start_server=False)
    config_path = tmp_path / "dst_api_config.json"
    write_config(config_path, config, auto_start_server=True)
    app = api_module.create_app(config, config_path=config_path, overrides={})
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"

    with TestClient(app) as client:
        response = client.post("/admin/reload")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["result"] == "reloaded"
    assert body["applied"]["auto_start_server"] == {
        "previous": False,
        "requested": True,
        "current": True,
    }
    assert body["requires_start"] is True
    assert body["effective"]["auto_start_server"] is True
    assert app.state.config_runtime.effective.auto_start_server is True
    assert runtime.desired_running is False
    assert runtime.lifecycle_state == "stopped"


def test_admin_reload_invalid_config_is_atomic(tmp_path: Path, fake_runtime) -> None:
    config = make_api_config(tmp_path, auto_start_server=False)
    config_path = tmp_path / "dst_api_config.json"
    config_path.write_text(json.dumps({"auto_start_server": "maybe"}), encoding="utf-8")
    app = api_module.create_app(config, config_path=config_path, overrides={})
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    previous_effective = app.state.config_runtime.effective
    previous_desired_running = runtime.desired_running

    with TestClient(app) as client:
        response = client.post("/admin/reload")

    assert response.status_code == 422
    assert response.json()["detail"]["error"] == "invalid_config"
    assert app.state.config_runtime.effective == previous_effective
    assert runtime.desired_running is previous_desired_running
    assert runtime.lifecycle_state == "stopped"


def test_admin_reload_reports_api_restart_required_fields(tmp_path: Path, fake_runtime) -> None:
    config = make_api_config(tmp_path)
    config_path = tmp_path / "dst_api_config.json"
    write_config(config_path, config, host="0.0.0.0", port=9999)
    app = api_module.create_app(config, config_path=config_path, overrides={})

    with TestClient(app) as client:
        response = client.post("/admin/reload")

    assert response.status_code == 200
    body = response.json()
    assert body["applied"] == {}
    assert body["requires_restart"]["host"] == {
        "previous": "127.0.0.1",
        "requested": "0.0.0.0",
        "current": "127.0.0.1",
    }
    assert body["requires_restart"]["port"] == {
        "previous": 8765,
        "requested": 9999,
        "current": 8765,
    }
    assert body["effective"]["host"] == "127.0.0.1"
    assert body["effective"]["port"] == 8765
    assert app.state.config_runtime.effective.host == "127.0.0.1"
    assert app.state.config_runtime.effective.port == 8765


def test_admin_reload_reports_server_restart_required_fields(tmp_path: Path, fake_runtime) -> None:
    config = make_api_config(tmp_path)
    config_path = tmp_path / "dst_api_config.json"
    write_config(
        config_path,
        config,
        install_dir=str(tmp_path / "server_v2"),
        klei_dir=str(tmp_path / "klei_v2"),
        cluster="Cluster_2",
        shard="Caves",
        steamcmd_dir=str(tmp_path / "steamcmd_v2"),
    )
    app = api_module.create_app(config, config_path=config_path, overrides={})
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        response = client.post("/admin/reload")

    assert response.status_code == 200
    body = response.json()
    assert body["applied"] == {}
    assert set(body["requires_server_restart"]) == {
        "install_dir",
        "klei_dir",
        "cluster",
        "shard",
        "steamcmd_dir",
    }
    assert body["requires_server_restart"]["cluster"] == {
        "previous": "Cluster_1",
        "requested": "Cluster_2",
        "current": "Cluster_1",
    }
    assert body["requires_server_restart"]["steamcmd_dir"] == {
        "previous": str((tmp_path / "steamcmd").resolve()),
        "requested": str((tmp_path / "steamcmd_v2").resolve()),
        "current": str((tmp_path / "steamcmd").resolve()),
    }
    assert body["effective"]["cluster"] == "Cluster_1"
    assert body["effective"]["shard"] == "Master"
    assert body["effective"]["steamcmd_dir"] == str((tmp_path / "steamcmd").resolve())
    assert app.state.config_runtime.effective.cluster == "Cluster_1"
    assert runtime.manager.cluster == "Cluster_1"


def test_admin_reload_applies_runtime_maintenance_flags(tmp_path: Path, fake_runtime) -> None:
    config = make_api_config(tmp_path)
    config_path = tmp_path / "dst_api_config.json"
    write_config(config_path, config, fix_server_workshop=False, setup_mods=False)
    app = api_module.create_app(config, config_path=config_path, overrides={})

    with TestClient(app) as client:
        response = client.post("/admin/reload")

    assert response.status_code == 200
    body = response.json()
    assert body["applied"]["fix_server_workshop"] == {
        "previous": True,
        "requested": False,
        "current": False,
    }
    assert body["applied"]["setup_mods"] == {
        "previous": True,
        "requested": False,
        "current": False,
    }
    assert body["requires_restart"] == {}
    assert body["requires_server_restart"] == {}
    assert body["effective"]["fix_server_workshop"] is False
    assert body["effective"]["setup_mods"] is False
    assert app.state.config_runtime.effective.fix_server_workshop is False
    assert app.state.config_runtime.effective.setup_mods is False
    runtime = FakeRuntime.instances[-1]
    assert runtime.manager.fix_server_workshop is False
    assert runtime.manager.setup_mods_enabled is False


def test_admin_reload_runtime_maintenance_flags_affect_next_start(tmp_path: Path, fake_runtime) -> None:
    config = make_api_config(tmp_path, auto_start_server=False)
    config_path = tmp_path / "dst_api_config.json"
    write_config(config_path, config, fix_server_workshop=False, setup_mods=False)
    app = api_module.create_app(config, config_path=config_path, overrides={})
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"

    with TestClient(app) as client:
        reload_response = client.post("/admin/reload")
        start_response = client.post("/server/start")

    assert reload_response.status_code == 200
    assert start_response.status_code == 200
    assert runtime.manager.start_snapshots == [
        {
            "fix_server_workshop": False,
            "setup_mods": False,
        }
    ]


def test_server_status_returns_runtime_status_snapshot(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)

    with TestClient(app) as client:
        response = client.get("/server/status")

    assert response.status_code == 200
    assert response.json()["cluster"] == "Cluster_1"
    assert response.json()["shard"] == "Master"
    assert response.json()["desired_running"] is True


def test_create_app_attaches_raw_log_hub_and_tailers(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    assert app.state.raw_log_hub is not None
    assert [tailer.log_path for tailer in app.state.raw_log_tailers] == [
        runtime.manager.shard_log,
        runtime.manager.shard_chat_log,
    ]
    assert [tailer.source for tailer in app.state.raw_log_tailers] == ["server_log", "server_chat_log"]
    assert all(tailer.hub is app.state.raw_log_hub for tailer in app.state.raw_log_tailers)


def test_lifespan_starts_and_stops_raw_log_tailers_around_runtime(
    tmp_path: Path, fake_runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    lifecycle_events: list[str] = []
    tailers: list[FakeRawLogTailer] = []

    class FakeRawLogTailer:
        def __init__(self, log_path: Path, source: str, hub: Any) -> None:
            self.log_path = log_path
            self.source = source
            self.hub = hub
            self.cursor = 0
            self.started = False
            self.stopped = False
            tailers.append(self)

        async def start(self, *, offset: int | None = None) -> None:
            lifecycle_events.append(f"{self.source}.start")
            self.started = True

        async def stop(self) -> None:
            lifecycle_events.append(f"{self.source}.stop")
            self.stopped = True

    monkeypatch.setattr(api_module, "RawLogTailer", FakeRawLogTailer)
    fake_runtime.lifecycle_events = lifecycle_events
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    subscriber = app.state.raw_log_hub.register()

    with TestClient(app) as client:
        assert [tailer.started for tailer in tailers] == [True, True]
        assert app.state.raw_log_hub.subscriber_count == 1
        response = client.get("/admin/health")

    assert response.status_code == 200
    assert [tailer.stopped for tailer in tailers] == [True, True]
    assert runtime.stopped is True
    assert subscriber.active is False
    assert app.state.raw_log_hub.subscriber_count == 0
    assert lifecycle_events == [
        "runtime.start",
        "server_log.start",
        "server_chat_log.start",
        "server_log.stop",
        "server_chat_log.stop",
        "runtime.stop",
    ]


def test_parsed_chat_websocket_route_is_not_registered(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)

    assert not hasattr(app.state, "chat_hub")
    assert not hasattr(app.state, "chat_tailer")
    assert all(getattr(route, "path", None) != "/ws/chat" for route in app.routes)
    assert all(getattr(route, "path", None) != "/server/stream/chat" for route in app.routes)

    with TestClient(app) as client:
        response = client.get("/ws/chat")

    assert response.status_code == 404


def test_raw_log_websocket_routes_send_backlog_from_requested_offset(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.shard_log.parent.mkdir(parents=True, exist_ok=True)
    runtime.manager.shard_log.write_text("server line\n", encoding="utf-8")
    runtime.manager.shard_chat_log.write_text("[Join Announcement] 東風谷夜喵\n", encoding="utf-8")

    with TestClient(app) as client:
        with client.websocket_connect("/server/stream/logs/server?offset=0") as websocket:
            server_payload = websocket.receive_json()
        with client.websocket_connect("/server/stream/logs/chat?offset=0") as websocket:
            chat_payload = websocket.receive_json()

    assert server_payload["source"] == "server_log"
    assert server_payload["path"] == str(runtime.manager.shard_log.resolve(strict=False))
    assert server_payload["line"] == "server line"
    assert "message" not in server_payload
    assert "player" not in server_payload

    assert chat_payload["source"] == "server_chat_log"
    assert chat_payload["path"] == str(runtime.manager.shard_chat_log.resolve(strict=False))
    assert chat_payload["line"] == "[Join Announcement] 東風谷夜喵"
    assert {
        "message",
        "player",
        "category",
        "tag",
        "event_id",
        "event_type",
        "payload",
    }.isdisjoint(chat_payload)


def test_raw_log_websocket_without_offset_skips_existing_lines(tmp_path: Path) -> None:
    class RecordingWebSocket:
        def __init__(self) -> None:
            self.accepted = False
            self.closed = False
            self.sent_payloads: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

        async def accept(self) -> None:
            self.accepted = True

        async def send_json(self, payload: dict[str, Any]) -> None:
            await self.sent_payloads.put(payload)

        async def receive_text(self) -> str:
            await asyncio.Event().wait()
            return ""

        async def close(self) -> None:
            self.closed = True

    async def run() -> None:
        log_path = tmp_path / "server_chat_log.txt"
        log_path.write_text("old\n", encoding="utf-8")
        hub = RawLogEventHub()
        websocket = RecordingWebSocket()
        task = asyncio.create_task(
            api_module._stream_raw_log_websocket(websocket, hub, log_path, "server_chat_log")
        )
        try:
            for _ in range(20):
                if websocket.accepted and hub.subscriber_count == 1:
                    break
                await asyncio.sleep(0.01)
            assert websocket.accepted is True

            old_line = make_raw_log_line(tmp_path, line="old", offset=0)
            hub.broadcast(old_line)
            new_line = make_raw_log_line(tmp_path, line="new", offset=len(b"old\n"))
            hub.broadcast(new_line)

            assert await asyncio.wait_for(websocket.sent_payloads.get(), timeout=0.5) == new_line.model_dump(
                mode="json"
            )
            assert websocket.sent_payloads.empty()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert websocket.closed is True
        assert hub.subscriber_count == 0

    asyncio.run(run())


def test_raw_log_stream_slow_websocket_sender_does_not_block_fast_websocket_sender(tmp_path: Path) -> None:
    class BlockingSendWebSocket:
        def __init__(self, block_send: bool) -> None:
            self.block_send = block_send
            self.accepted = False
            self.closed = False
            self.entered_send = asyncio.Event()
            self.release_send = asyncio.Event()
            self.sent_payloads: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

        async def accept(self) -> None:
            self.accepted = True

        async def send_json(self, payload: dict[str, Any]) -> None:
            if self.block_send:
                self.entered_send.set()
                await self.release_send.wait()
            await self.sent_payloads.put(payload)

        async def receive_text(self) -> str:
            await asyncio.Event().wait()
            return ""

        async def close(self) -> None:
            self.closed = True

    async def run() -> None:
        hub = RawLogEventHub()
        slow = BlockingSendWebSocket(block_send=True)
        fast = BlockingSendWebSocket(block_send=False)
        log_path = tmp_path / "server_chat_log.txt"
        slow_task = asyncio.create_task(
            api_module._stream_raw_log_websocket(slow, hub, log_path, "server_chat_log", offset=0)
        )
        fast_task = asyncio.create_task(
            api_module._stream_raw_log_websocket(fast, hub, log_path, "server_chat_log", offset=0)
        )
        try:
            for _ in range(20):
                if slow.accepted and fast.accepted and hub.subscriber_count == 2:
                    break
                await asyncio.sleep(0.01)
            assert slow.accepted is True
            assert fast.accepted is True
            assert hub.subscriber_count == 2

            line = make_raw_log_line(tmp_path, line="fast still receives", offset=33)
            hub.broadcast(line)

            await asyncio.wait_for(slow.entered_send.wait(), timeout=0.5)
            assert await asyncio.wait_for(fast.sent_payloads.get(), timeout=0.5) == line.model_dump(mode="json")
        finally:
            slow.release_send.set()
            for task in (slow_task, fast_task):
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

        assert slow.closed is True
        assert fast.closed is True
        assert hub.subscriber_count == 0

    asyncio.run(run())


def test_raw_log_websocket_send_failure_cleans_up_only_failed_subscriber(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    class FailingSendWebSocket:
        def __init__(self) -> None:
            self.accepted = False
            self.closed = False

        async def accept(self) -> None:
            self.accepted = True

        async def send_json(self, _payload: dict[str, Any]) -> None:
            raise RuntimeError("send failed")

        async def receive_text(self) -> str:
            await asyncio.Event().wait()
            return ""

        async def close(self) -> None:
            self.closed = True

    async def run() -> None:
        hub = RawLogEventHub()
        healthy = hub.register()
        websocket = FailingSendWebSocket()
        caplog.set_level(logging.WARNING, logger="dst_say_pal.api.app")
        log_path = tmp_path / "server_chat_log.txt"
        task = asyncio.create_task(
            api_module._stream_raw_log_websocket(websocket, hub, log_path, "server_chat_log", offset=0)
        )

        for _ in range(20):
            if websocket.accepted and hub.subscriber_count == 2:
                break
            await asyncio.sleep(0.01)
        assert websocket.accepted is True
        assert hub.subscriber_count == 2

        failed_line = make_raw_log_line(tmp_path, line="send failure", offset=31)
        hub.broadcast(failed_line)
        await asyncio.wait_for(task, timeout=0.5)

        assert websocket.closed is True
        assert hub.subscriber_count == 1
        assert healthy.active is True
        assert await asyncio.wait_for(healthy.queue.get(), timeout=0.1) == failed_line

        next_line = make_raw_log_line(tmp_path, line="hub still works", offset=32)
        hub.broadcast(next_line)
        assert await asyncio.wait_for(healthy.queue.get(), timeout=0.1) == next_line

    asyncio.run(run())
    assert "Raw log WebSocket stream failed" in caplog.text
    assert "send failed" in caplog.text


def test_start_executes_immediately_when_runtime_is_ready(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"

    with TestClient(app) as client:
        response = client.post("/server/start")

    assert response.status_code == 200
    assert response.json() == {
        "start_requested": True,
        "running": True,
        "desired_running": True,
        "lifecycle_state": "starting",
        "pid": 1234,
    }
    assert runtime.desired_running is True


def test_start_is_queued_when_runtime_is_busy(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.can_execute = False
    runtime.lifecycle_state = "stopped"

    with TestClient(app) as client:
        response = client.post("/server/start")

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "queued"
    assert body["command"] == "start"
    assert runtime.jobs[body["job_id"]]["params"] == {}


def test_stop_executes_immediately_when_ready_with_grace_timeout(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        response = client.post("/server/stop", json={"grace_timeout": 9, "kill_timeout": 2})

    assert response.status_code == 200
    assert response.json()["lifecycle_state"] == "stopped"
    assert runtime.stop_calls == [{"grace_timeout": 9, "kill_timeout": 2, "save": True}]


def test_stop_timeout_field_is_not_grace_timeout_alias(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        response = client.post("/server/stop", json={"timeout": 9, "kill_timeout": 2})

    assert response.status_code == 200
    assert runtime.stop_calls == [{"grace_timeout": 300.0, "kill_timeout": 2, "save": True}]


def test_stop_schema_exposes_grace_timeout_without_timeout_alias(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)

    stop_schema = app.openapi()["components"]["schemas"]["StopRequest"]["properties"]

    assert "grace_timeout" in stop_schema
    assert "timeout" not in stop_schema


def test_stop_is_queued_when_runtime_is_not_ready(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.can_execute = False
    runtime.lifecycle_state = "starting"

    with TestClient(app) as client:
        response = client.post("/server/stop", json={"grace_timeout": 7, "kill_timeout": 3})

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "queued"
    assert body["command"] == "stop"
    assert runtime.jobs[body["job_id"]]["params"] == {"grace_timeout": 7, "kill_timeout": 3, "save": True}


def test_regenerate_world_returns_accepted_until_completion_evidence_is_ready(
    tmp_path: Path, fake_runtime
) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.regenerate_result = {"completed": False, "accepted": True, "returned": True}

    with TestClient(app) as client:
        response = client.post("/server/regenerate-world", json={"timeout": 123})

    assert response.status_code == 202
    assert response.json()["completed"] is False
    assert runtime.regenerate_calls == [123]


def test_jobs_and_queue_clear_endpoints(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)

    with TestClient(app) as client:
        found = client.get("/server/jobs/job_1")
        missing = client.get("/server/jobs/missing")
        cleared = client.post("/server/jobs/clear")

    assert found.status_code == 200
    assert found.json()["job_id"] == "job_1"
    assert missing.status_code == 404
    assert cleared.status_code == 200
    assert cleared.json()["status"] == "cleared"
    assert cleared.json()["canceled"] == 1


def test_raw_log_http_routes_read_correct_server_and_chat_paths(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.shard_log.parent.mkdir(parents=True, exist_ok=True)
    runtime.manager.shard_log.write_text("server line\n", encoding="utf-8")
    runtime.manager.shard_chat_log.write_text("[Join Announcement] 東風谷夜喵\n", encoding="utf-8")

    with TestClient(app) as client:
        server_response = client.get("/server/logs/server")
        chat_response = client.get("/server/logs/chat")

    assert server_response.status_code == 200
    server_body = server_response.json()
    assert server_body["source"] == "server_log"
    assert server_body["path"] == str(runtime.manager.shard_log.resolve(strict=False))
    assert server_body["lines"][0]["line"] == "server line"

    assert chat_response.status_code == 200
    chat_body = chat_response.json()
    assert chat_body["source"] == "server_chat_log"
    assert chat_body["path"] == str(runtime.manager.shard_chat_log.resolve(strict=False))
    assert chat_body["lines"][0]["line"] == "[Join Announcement] 東風谷夜喵"
    assert {
        "message",
        "player",
        "category",
        "tag",
        "event_id",
        "event_type",
        "payload",
    }.isdisjoint(chat_body["lines"][0])


def test_raw_log_http_route_supports_offset_resume(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.shard_log.parent.mkdir(parents=True, exist_ok=True)
    runtime.manager.shard_log.write_text("first\nsecond\n", encoding="utf-8")

    with TestClient(app) as client:
        first = client.get("/server/logs/server", params={"limit": 1})
        resumed = client.get("/server/logs/server", params={"offset": first.json()["next_offset"]})

    assert first.status_code == 200
    assert first.json()["lines"][0]["line"] == "first"
    assert resumed.status_code == 200
    assert [line["line"] for line in resumed.json()["lines"]] == ["second"]


def test_console_command_endpoints_execute_or_queue(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        announce = client.post("/server/announce", json={"message": "hello", "interval": 60, "category": "system"})
        save = client.post("/server/save", json={"timeout": 22})
        rollback = client.post("/server/rollback", json={"days": 2, "timeout": 44})
        reset = client.post("/server/reset")
        skip = client.post("/server/skip", json={"days": 1.5, "timeout": 33})
        gather = client.post("/server/players/gather")
        tags = client.post("/server/tags/count", json={"tag": "structure"})

    assert [response.status_code for response in (announce, save, rollback, reset, skip, gather, tags)] == [
        200,
        200,
        200,
        200,
        200,
        200,
        200,
    ]
    assert runtime.console_calls == [
        {
            "command": "announce",
            "params": {"message": "hello", "interval": 60.0, "category": "system", "timeout": 10.0},
        },
        {"command": "save", "params": {"timeout": 22.0}},
        {"command": "rollback", "params": {"days": 2, "timeout": 44.0}},
        {"command": "reset", "params": {"timeout": 180.0}},
        {"command": "skip", "params": {"days": 1.5, "timeout": 33.0}},
        {"command": "gather-players", "params": {"timeout": 15.0}},
        {"command": "count-tagged", "params": {"tag": "structure", "timeout": 15.0}},
    ]

    runtime.can_execute = False
    with TestClient(app) as client:
        queued = client.post("/server/prefabs/count", json={"prefab": "chester"})

    assert queued.status_code == 202
    body = queued.json()
    assert body["command"] == "count-prefabs"
    assert runtime.jobs[body["job_id"]]["params"] == {"prefab": "chester", "timeout": 15.0}


def test_server_command_returns_conflict_when_server_is_unavailable(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"

    with TestClient(app) as client:
        response = client.post("/server/announce", json={"message": "server notice"})

    assert response.status_code == 409
    detail = response.json()["detail"]
    assert detail["error"] == "server_unavailable"
    assert detail["status"]["lifecycle_state"] == "stopped"
    assert detail["status"]["desired_running"] is False
    assert runtime.console_calls == []


def test_server_command_does_not_enqueue_when_desired_running_is_false(
    tmp_path: Path,
    fake_runtime,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.can_execute = False
    runtime.lifecycle_state = "stopping"

    with TestClient(app) as client:
        response = client.post("/server/save", json={"timeout": 22})

    assert response.status_code == 409
    assert response.json()["detail"]["error"] == "server_unavailable"
    assert all(job["command"] != "save" for job in runtime.jobs.values())


def test_admin_server_version_reports_default_library_manifest(tmp_path: Path, fake_runtime) -> None:
    install_dir = tmp_path / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    config = replace(make_api_config(tmp_path), install_dir=install_dir)
    app = api_module.create_app(config)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)
    manifest_path = install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    write_server_manifest(manifest_path, "default-build")

    with TestClient(app) as client:
        response = client.get("/admin/server-version")

    assert response.status_code == 200
    assert response.json() == {
        "app_id": "343050",
        "build_id": "default-build",
        "install_dir": str(install_dir),
        "manifest_path": str(manifest_path),
        "installationLayout": "steam_default_library",
    }
    assert "steam_dir" not in response.json()


def test_admin_server_version_reports_forced_manifest(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)
    manifest_path = runtime.manager.install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    write_server_manifest(manifest_path, "forced-build")

    with TestClient(app) as client:
        response = client.get("/admin/server-version")

    assert response.status_code == 200
    assert response.json() == {
        "app_id": "343050",
        "build_id": "forced-build",
        "install_dir": str(runtime.manager.install_dir),
        "manifest_path": str(manifest_path),
        "installationLayout": "forced_install",
    }


def test_admin_server_version_prefers_forced_manifest_when_both_exist(tmp_path: Path, fake_runtime) -> None:
    install_dir = tmp_path / "Steam" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    config = replace(make_api_config(tmp_path), install_dir=install_dir)
    app = api_module.create_app(config)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)
    parent_manifest = install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    forced_manifest = install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    write_server_manifest(parent_manifest, "parent-build")
    write_server_manifest(forced_manifest, "forced-build")

    with TestClient(app) as client:
        response = client.get("/admin/server-version")

    assert response.status_code == 200
    body = response.json()
    assert body["build_id"] == "forced-build"
    assert body["manifest_path"] == str(forced_manifest)
    assert body["installationLayout"] == "forced_install"


def test_admin_server_version_returns_404_when_manifest_is_missing(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)

    with TestClient(app) as client:
        response = client.get("/admin/server-version")

    assert response.status_code == 404
    assert response.json()["detail"] == {
        "error": "server_manifest_not_found",
        "message": "DST Server app manifest was not found for the configured install directory.",
        "app_id": "343050",
        "install_dir": str(runtime.manager.install_dir),
        "installationLayout": "unknown",
    }


def test_admin_server_version_returns_500_when_manifest_is_invalid(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)
    manifest_path = runtime.manager.install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    manifest_path.parent.mkdir(parents=True)
    manifest_path.write_text('"AppState"\n{\n    "appid" "343050"\n}\n', encoding="utf-8")

    with TestClient(app) as client:
        response = client.get("/admin/server-version")

    assert response.status_code == 500
    detail = response.json()["detail"]
    assert detail["error"] == "server_manifest_invalid"
    assert detail["app_id"] == "343050"
    assert detail["install_dir"] == str(runtime.manager.install_dir)
    assert detail["manifest_path"] == str(manifest_path)
    assert detail["installationLayout"] == "forced_install"
    assert "valid buildid" in detail["message"]


def test_admin_server_version_does_not_fallback_to_steamcmd_dir_or_unrelated_library_root(
    tmp_path: Path,
    fake_runtime,
) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)
    write_server_manifest(
        runtime.manager.steamcmd_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME,
        "steamcmd-build",
    )
    write_server_manifest(
        tmp_path / "Steam" / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME,
        "library-build",
    )

    with TestClient(app) as client:
        response = client.get("/admin/server-version")

    assert response.status_code == 404
    assert response.json()["detail"]["error"] == "server_manifest_not_found"
    assert response.json()["detail"]["installationLayout"] == "unknown"


def test_admin_server_version_returns_423_when_maintenance_lock_is_held(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.manager.install_dir.mkdir(parents=True)
    runtime.manager.steamcmd_dir.mkdir(parents=True)
    manifest_path = runtime.manager.install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME
    write_server_manifest(manifest_path)

    def fail_run(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("SteamCMD should not be started")

    monkeypatch.setattr(api_module.subprocess, "run", fail_run)

    with acquire_maintenance_lock("steamcmd_dir", runtime.manager.steamcmd_dir):
        with TestClient(app) as client:
            response = client.get("/admin/server-version")

    assert response.status_code == 423
    assert response.headers["Retry-After"] == "1"
    assert response.json()["detail"] == {
        "error": "resource_locked",
        "locked_resource": "steamcmd_dir",
        "retryable": True,
        "retry_after_seconds": 1,
        "lock_path": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "message": "another maintenance operation already holds the steamcmd_dir lock",
    }


def test_admin_update_server_forced_target_includes_force_install_dir(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    steamcmd_path = make_executable_steamcmd(tmp_path / "steamcmd")
    calls: list[dict[str, Any]] = []

    def fake_run(*args: Any, **kwargs: Any) -> object:
        calls.append({"args": args, "kwargs": kwargs})
        return type("Completed", (), {"returncode": 0, "stdout": "update complete\n"})()

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 200
    assert calls == [
        {
            "args": (
                [
                    str(steamcmd_path),
                    "+force_install_dir",
                    str(runtime.manager.install_dir),
                    "+login",
                    "anonymous",
                    "+app_update",
                    "343050",
                    "+quit",
                ],
            ),
            "kwargs": {
                "cwd": steamcmd_path.parent,
                "stdout": api_module.subprocess.PIPE,
                "stderr": api_module.subprocess.STDOUT,
                "text": True,
                "timeout": api_module.UPDATE_SERVER_TIMEOUT_SECONDS,
                "shell": False,
            },
        }
    ]
    body = response.json()
    assert body["command_started"] is True
    assert body["completed"] is True
    assert body["exit_code"] == 0
    assert body["app_id"] == "343050"
    assert body["output_tail"] == "update complete"
    assert body["lock_path"] == str(runtime.manager.install_dir / ".dst-say-pal-update.lock")
    assert body["lock_paths"] == {
        "steamcmd_dir": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "install_dir": str(runtime.manager.install_dir / UPDATE_LOCK_FILENAME),
    }
    assert body["installationLayout"] == "forced_install_target"
    assert body["forceInstallDirIncluded"] is True
    assert body["steamcmd_dir"] == str(runtime.manager.steamcmd_dir)
    assert "DEBUG:    update complete\n" in capsys.readouterr().out


def test_admin_update_server_forced_layout_includes_force_install_dir(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    write_server_manifest(runtime.manager.install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME)
    steamcmd_path = make_executable_steamcmd(tmp_path / "steamcmd")
    calls: list[list[str]] = []

    def fake_run(argv: list[str], **_kwargs: Any) -> object:
        calls.append(argv)
        return type("Completed", (), {"returncode": 0, "stdout": "ok\n"})()

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 200
    assert calls == [
        [
            str(steamcmd_path),
            "+force_install_dir",
            str(runtime.manager.install_dir),
            "+login",
            "anonymous",
            "+app_update",
            "343050",
            "+quit",
        ]
    ]
    body = response.json()
    assert body["installationLayout"] == "forced_install"
    assert body["forceInstallDirIncluded"] is True
    assert body["steamcmd_dir"] == str(runtime.manager.steamcmd_dir)
    assert body["lock_paths"] == {
        "steamcmd_dir": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "install_dir": str(runtime.manager.install_dir / UPDATE_LOCK_FILENAME),
    }


def test_admin_update_server_default_layout_omits_force_install_dir_for_explicit_default_path(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    install_dir = tmp_path / "library" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    config = make_api_config(tmp_path, auto_start_server=False)
    config = replace(config, install_dir=install_dir)
    app = api_module.create_app(config)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    steamcmd_path = make_executable_steamcmd(tmp_path / "steamcmd")
    calls: list[list[str]] = []

    def fake_run(argv: list[str], **_kwargs: Any) -> object:
        calls.append(argv)
        return type("Completed", (), {"returncode": 0, "stdout": "ok\n"})()

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 200
    assert calls == [[str(steamcmd_path), "+login", "anonymous", "+app_update", "343050", "+quit"]]
    body = response.json()
    assert body["installationLayout"] == "steam_default_library"
    assert body["forceInstallDirIncluded"] is False
    assert body["steamcmd_dir"] == str(runtime.manager.steamcmd_dir)
    assert body["lock_paths"] == {
        "steamcmd_dir": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "install_dir": str(runtime.manager.install_dir / UPDATE_LOCK_FILENAME),
    }


def test_admin_update_server_forced_manifest_wins_when_default_manifest_also_exists(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    install_dir = tmp_path / "library" / "steamapps" / "common" / "Don't Starve Together Dedicated Server"
    config = replace(make_api_config(tmp_path, auto_start_server=False), install_dir=install_dir)
    app = api_module.create_app(config)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    write_server_manifest(runtime.manager.install_dir / "steamapps" / DST_DEDICATED_SERVER_MANIFEST_FILENAME)
    write_server_manifest(runtime.manager.install_dir.parent.parent / DST_DEDICATED_SERVER_MANIFEST_FILENAME)
    steamcmd_path = make_executable_steamcmd(tmp_path / "steamcmd")
    calls: list[list[str]] = []

    def fake_run(argv: list[str], **_kwargs: Any) -> object:
        calls.append(argv)
        return type("Completed", (), {"returncode": 0, "stdout": "ok\n"})()

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 200
    assert calls[0][:5] == [str(steamcmd_path), "+force_install_dir", str(runtime.manager.install_dir), "+login", "anonymous"]
    assert response.json()["installationLayout"] == "forced_install"


@pytest.mark.parametrize("state", ["ready", "starting", "stopping", "restarting"])
def test_admin_update_server_rejects_non_stopped_states_without_lock_or_subprocess(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
    state: str,
) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = state

    def fail_lock(_steamcmd_dir: Path, _install_dir: Path) -> object:
        raise AssertionError("lock should not be acquired")

    def fail_run(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("subprocess should not be started")

    monkeypatch.setattr(api_module, "acquire_installation_maintenance_locks", fail_lock)
    monkeypatch.setattr(api_module.subprocess, "run", fail_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 409
    detail = response.json()["detail"]
    assert detail["error"] == "server_not_stopped"
    assert detail["status"]["lifecycle_state"] == state


@pytest.mark.parametrize(
    ("make_file", "chmod", "message"),
    [
        (False, 0, "SteamCMD executable was not found."),
        (True, 0o644, "SteamCMD executable is not executable."),
    ],
)
def test_admin_update_server_rejects_missing_or_non_executable_steamcmd(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
    make_file: bool,
    chmod: int,
    message: str,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    steamcmd_path = tmp_path / "steamcmd" / "steamcmd.sh"
    if make_file:
        steamcmd_path.parent.mkdir(parents=True)
        steamcmd_path.write_text("#!/bin/sh\n", encoding="utf-8")
        steamcmd_path.chmod(chmod)

    def fail_lock(_steamcmd_dir: Path, _install_dir: Path) -> object:
        raise AssertionError("lock should not be acquired")

    def fail_run(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("subprocess should not be started")

    monkeypatch.setattr(api_module, "acquire_installation_maintenance_locks", fail_lock)
    monkeypatch.setattr(api_module.subprocess, "run", fail_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 500
    detail = response.json()["detail"]
    assert detail["error"] == "steamcmd_unavailable"
    assert detail["message"] == message
    assert detail["path"] == str(steamcmd_path)


def test_admin_update_server_rejects_request_body_without_lock_or_subprocess(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"

    def fail_lock(_steamcmd_dir: Path, _install_dir: Path) -> object:
        raise AssertionError("lock should not be acquired")

    def fail_run(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("subprocess should not be started")

    monkeypatch.setattr(api_module, "acquire_installation_maintenance_locks", fail_lock)
    monkeypatch.setattr(api_module.subprocess, "run", fail_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server", json={"app_id": "343050", "command": "+quit"})

    assert response.status_code == 422
    assert response.json()["detail"]["error"] == "request_body_not_allowed"


def test_admin_update_server_reports_nonzero_exit_with_output_tail(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    make_executable_steamcmd(tmp_path / "steamcmd")

    def fake_run(*_args: Any, **_kwargs: Any) -> object:
        return type("Completed", (), {"returncode": 7, "stdout": "line 1\nline 2\n"})()

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 500
    detail = response.json()["detail"]
    assert detail["error"] == "steamcmd_failed"
    assert detail["command_started"] is True
    assert detail["completed"] is True
    assert detail["exit_code"] == 7
    assert detail["app_id"] == "343050"
    assert detail["output_tail"] == "line 1\nline 2"
    assert detail["installationLayout"] == "forced_install_target"
    assert detail["forceInstallDirIncluded"] is True
    assert detail["steamcmd_dir"] == str(runtime.manager.steamcmd_dir)
    assert detail["lock_paths"] == {
        "steamcmd_dir": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "install_dir": str(runtime.manager.install_dir / UPDATE_LOCK_FILENAME),
    }
    assert "DEBUG:    line 1\nDEBUG:    line 2\n" in capsys.readouterr().out


def test_admin_update_server_reports_timeout_with_update_context(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    make_executable_steamcmd(tmp_path / "steamcmd")

    def fake_run(argv: list[str], **_kwargs: Any) -> object:
        raise api_module.subprocess.TimeoutExpired(argv, 12, output="still running\n")

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 504
    detail = response.json()["detail"]
    assert detail["error"] == "steamcmd_timeout"
    assert detail["app_id"] == "343050"
    assert detail["output_tail"] == "still running"
    assert detail["installationLayout"] == "forced_install_target"
    assert detail["forceInstallDirIncluded"] is True
    assert detail["steamcmd_dir"] == str(runtime.manager.steamcmd_dir)
    assert detail["lock_paths"] == {
        "steamcmd_dir": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "install_dir": str(runtime.manager.install_dir / UPDATE_LOCK_FILENAME),
    }


def test_admin_update_server_filters_progress_and_crops_output_tail(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    make_executable_steamcmd(tmp_path / "steamcmd")
    monkeypatch.setattr(api_module, "UPDATE_SERVER_OUTPUT_TAIL_LINES", 3)

    def fake_run(*_args: Any, **_kwargs: Any) -> object:
        return type(
            "Completed",
            (),
            {
                "returncode": 0,
                "stdout": (
                    "[  0%] Downloading update (0 of 36,457 KB)...\n"
                    "one\n"
                    " Update state (0x61) downloading, progress: 54.64 (378797691 / 693299872)\n"
                    "two\n"
                    "[100%] Download complete.\n"
                    "Success! App '343050' fully installed.\n"
                ),
            },
        )()

    monkeypatch.setattr(api_module.subprocess, "run", fake_run)

    with TestClient(app) as client:
        response = client.post("/admin/update-server")

    assert response.status_code == 200
    assert response.json()["output_tail"] == "two\n[100%] Download complete.\nSuccess! App '343050' fully installed."


def test_admin_update_server_steamcmd_dir_lock_conflict_does_not_acquire_install_dir_lock(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    make_executable_steamcmd(tmp_path / "steamcmd")

    def fail_run(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("subprocess should not be started")

    monkeypatch.setattr(api_module.subprocess, "run", fail_run)

    with acquire_maintenance_lock("steamcmd_dir", runtime.manager.steamcmd_dir):
        with TestClient(app) as client:
            response = client.post("/admin/update-server")

    assert response.status_code == 423
    assert response.headers["Retry-After"] == "1"
    assert not (runtime.manager.install_dir / UPDATE_LOCK_FILENAME).exists()
    assert response.json()["detail"] == {
        "error": "resource_locked",
        "locked_resource": "steamcmd_dir",
        "retryable": True,
        "retry_after_seconds": 1,
        "lock_path": str(runtime.manager.steamcmd_dir / STEAMCMD_LOCK_FILENAME),
        "message": "another maintenance operation already holds the steamcmd_dir lock",
    }


def test_admin_update_server_install_dir_lock_conflict_releases_steamcmd_dir_lock(
    tmp_path: Path,
    fake_runtime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = make_app(tmp_path, auto_start_server=False)
    runtime = FakeRuntime.instances[-1]
    runtime.lifecycle_state = "stopped"
    runtime.manager.install_dir.mkdir(parents=True)
    make_executable_steamcmd(tmp_path / "steamcmd")

    def fail_run(*_args: Any, **_kwargs: Any) -> object:
        raise AssertionError("subprocess should not be started")

    monkeypatch.setattr(api_module.subprocess, "run", fail_run)

    with acquire_maintenance_lock("install_dir", runtime.manager.install_dir):
        with TestClient(app) as client:
            response = client.post("/admin/update-server")

    assert response.status_code == 423
    assert response.headers["Retry-After"] == "1"
    assert response.json()["detail"] == {
        "error": "resource_locked",
        "locked_resource": "install_dir",
        "retryable": True,
        "retry_after_seconds": 1,
        "lock_path": str(runtime.manager.install_dir / UPDATE_LOCK_FILENAME),
        "message": "another maintenance operation already holds the install_dir lock",
    }
    with acquire_maintenance_lock("steamcmd_dir", runtime.manager.steamcmd_dir):
        pass


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("get", "/health"),
        ("get", "/status"),
        ("get", "/jobs/job_1"),
        ("get", "/ws/chat"),
        ("post", "/queue/clear"),
        ("post", "/stop"),
        ("post", "/regenerate-world"),
        ("post", "/announce"),
        ("post", "/save"),
        ("post", "/rollback"),
        ("post", "/reset"),
        ("post", "/skip"),
        ("post", "/players/gather"),
        ("post", "/prefabs/count"),
        ("post", "/tags/count"),
    ],
)
def test_old_root_level_routes_return_404(
    method: str,
    path: str,
    tmp_path: Path,
    fake_runtime,
) -> None:
    app = make_app(tmp_path)

    with TestClient(app) as client:
        response = getattr(client, method)(path)

    assert response.status_code == 404


def test_cli_help_uses_dst_say_pal_api_prog(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        api_cli.main(["--help"])

    assert exc_info.value.code == 0
    assert "dst-say-pal-api" in capsys.readouterr().out


def test_cli_serve_loads_config_and_runs_uvicorn(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}
    config = DSTApiConfig(
        install_dir=tmp_path / "server",
        klei_dir=tmp_path / "klei",
        cluster="Cluster_1",
        shard="Master",
        host="0.0.0.0",
        port=9988,
        auto_start_server=True,
    )

    def fake_load_config(config_path: Path | None, overrides: dict[str, Any]) -> DSTApiConfig:
        calls["config_path"] = config_path
        calls["overrides"] = overrides
        return config

    def fake_create_app(
        loaded_config: DSTApiConfig,
        *,
        config_path: Path | None = None,
        overrides: dict[str, Any] | None = None,
    ) -> object:
        calls["loaded_config"] = loaded_config
        calls["create_app_config_path"] = config_path
        calls["create_app_overrides"] = overrides
        return "app"

    def fake_uvicorn_run(app: object, host: str, port: int, log_level: str) -> None:
        calls["uvicorn"] = {"app": app, "host": host, "port": port, "log_level": log_level}

    monkeypatch.setattr(api_cli, "load_config", fake_load_config)
    monkeypatch.setattr(api_cli, "create_app", fake_create_app)
    monkeypatch.setattr(api_cli.uvicorn, "run", fake_uvicorn_run)

    result = api_cli.main(["serve", "-c", str(tmp_path / "config.json"), "--host", "127.0.0.1", "--port", "7777"])

    assert result == 0
    assert calls["config_path"] == tmp_path / "config.json"
    assert calls["overrides"]["host"] == "127.0.0.1"
    assert calls["overrides"]["port"] == 7777
    assert calls["overrides"]["steamcmd_dir"] is None
    assert calls["overrides"]["auto_start_server"] is None
    assert calls["overrides"]["fix_server_workshop"] is None
    assert calls["overrides"]["setup_mods"] is None
    assert calls["loaded_config"] is config
    assert calls["create_app_config_path"] == tmp_path / "config.json"
    assert calls["create_app_overrides"] == calls["overrides"]
    assert calls["uvicorn"] == {"app": "app", "host": "0.0.0.0", "port": 9988, "log_level": "info"}


@pytest.mark.parametrize(
    ("flag", "expected"),
    [
        ("--auto-start-server", True),
        ("--no-auto-start-server", False),
    ],
)
def test_cli_serve_auto_start_server_override(
    flag: str,
    expected: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: dict[str, Any] = {}
    config = DSTApiConfig(
        install_dir=tmp_path / "server",
        klei_dir=tmp_path / "klei",
        cluster="Cluster_1",
        shard="Master",
        host="127.0.0.1",
        port=8765,
        auto_start_server=expected,
    )

    def fake_load_config(config_path: Path | None, overrides: dict[str, Any]) -> DSTApiConfig:
        calls["config_path"] = config_path
        calls["overrides"] = overrides
        return config

    monkeypatch.setattr(api_cli, "load_config", fake_load_config)
    monkeypatch.setattr(api_cli, "create_app", lambda loaded_config, **_kwargs: "app")
    monkeypatch.setattr(api_cli.uvicorn, "run", lambda *args, **kwargs: None)

    result = api_cli.main(["serve", "-c", str(tmp_path / "config.json"), flag])

    assert result == 0
    assert calls["overrides"]["auto_start_server"] is expected


@pytest.mark.parametrize(
    ("flag", "field", "expected"),
    [
        ("--fix-server-workshop", "fix_server_workshop", True),
        ("--no-fix-server-workshop", "fix_server_workshop", False),
        ("--setup-mods", "setup_mods", True),
        ("--no-setup-mods", "setup_mods", False),
    ],
)
def test_cli_serve_maintenance_boolean_overrides(
    flag: str,
    field: str,
    expected: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: dict[str, Any] = {}
    config = make_api_config(tmp_path)

    def fake_load_config(config_path: Path | None, overrides: dict[str, Any]) -> DSTApiConfig:
        calls["config_path"] = config_path
        calls["overrides"] = overrides
        return config

    monkeypatch.setattr(api_cli, "load_config", fake_load_config)
    monkeypatch.setattr(api_cli, "create_app", lambda loaded_config, **_kwargs: "app")
    monkeypatch.setattr(api_cli.uvicorn, "run", lambda *args, **kwargs: None)

    result = api_cli.main(["serve", "-c", str(tmp_path / "config.json"), flag])

    assert result == 0
    assert calls["overrides"][field] is expected


def test_cli_serve_steamcmd_dir_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}
    config = make_api_config(tmp_path)

    def fake_load_config(config_path: Path | None, overrides: dict[str, Any]) -> DSTApiConfig:
        calls["overrides"] = overrides
        return config

    monkeypatch.setattr(api_cli, "load_config", fake_load_config)
    monkeypatch.setattr(api_cli, "create_app", lambda loaded_config, **_kwargs: "app")
    monkeypatch.setattr(api_cli.uvicorn, "run", lambda *args, **kwargs: None)

    result = api_cli.main(["serve", "--steamcmd-dir", str(tmp_path / "steamcmd-cli")])

    assert result == 0
    assert calls["overrides"]["steamcmd_dir"] == tmp_path / "steamcmd-cli"


def test_cli_serve_steam_dir_override_is_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        api_cli.main(["serve", "--steam-dir", "/tmp/steam"])

    assert exc_info.value.code == 2
    assert "unrecognized arguments: --steam-dir" in capsys.readouterr().err
