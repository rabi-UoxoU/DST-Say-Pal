from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import dst_say_pal.api.app as api_module
import dst_say_pal.api.cli as api_cli
from dst_say_pal.chat_stream import ChatEvent, ChatEventHub, ChatEventSource
from dst_say_pal.config import DSTApiConfig


class FakeManager:
    def __init__(self, install_dir: Path, klei_dir: Path, cluster: str, shard: str, use_console_flag: bool) -> None:
        self.install_dir = install_dir
        self.klei_dir = klei_dir
        self.cluster = cluster
        self.shard = shard
        self.use_console_flag = use_console_flag

    @property
    def shard_log(self) -> Path:
        return self.klei_dir / self.cluster / self.shard / "server_log.txt"

    @property
    def shard_chat_log(self) -> Path:
        return self.klei_dir / self.cluster / self.shard / "server_chat_log.txt"


class FakeRuntime:
    instances: list["FakeRuntime"] = []
    lifecycle_events: list[str] = []

    def __init__(self, manager: FakeManager) -> None:
        self.manager = manager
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

    def stop_dst(self, grace_timeout: float, kill_timeout: float, save: bool = True) -> dict[str, Any]:
        self.stop_calls.append({"grace_timeout": grace_timeout, "kill_timeout": kill_timeout, "save": save})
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
        self.console_calls.append({"command": command, "params": params})
        return {"completed": True, "command": command, "params": params}


@pytest.fixture
def fake_runtime(monkeypatch: pytest.MonkeyPatch):
    FakeRuntime.instances.clear()
    FakeRuntime.lifecycle_events.clear()
    monkeypatch.setattr(api_module, "DSTManager", FakeManager)
    monkeypatch.setattr(api_module, "DSTRuntime", FakeRuntime)
    return FakeRuntime


def make_app(tmp_path: Path):
    return api_module.create_app(
        DSTApiConfig(
            install_dir=tmp_path / "server",
            klei_dir=tmp_path / "klei",
            cluster="Cluster_1",
            shard="Master",
            host="127.0.0.1",
            port=8765,
            use_console_flag=True,
        )
    )


def make_chat_event(tmp_path: Path, message: str = "hello", offset: int = 10) -> ChatEvent:
    return ChatEvent(
        event_id=f"chat_test_{offset}",
        message=message,
        detected_at=1234.5,
        source=ChatEventSource(
            path=str(tmp_path / "server_chat_log.txt"),
            offset=offset,
            line_hash=f"hash_{offset}",
        ),
    )


def test_lifespan_starts_and_stops_runtime(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        assert runtime.started is True
        assert app.state.chat_tailer.is_running is True
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert response.json()["status"]["lifecycle_state"] == "ready"
    assert app.state.chat_tailer.is_running is False
    assert runtime.stopped is True


def test_create_app_attaches_chat_hub_and_tailer(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    assert app.state.chat_hub is not None
    assert app.state.chat_tailer.log_path == runtime.manager.shard_chat_log
    assert app.state.chat_tailer.hub is app.state.chat_hub
    assert app.state.chat_tailer.cursor != runtime.log_cursor


def test_lifespan_starts_and_stops_chat_tailer_around_runtime(
    tmp_path: Path, fake_runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    lifecycle_events: list[str] = []
    tailers: list[FakeChatTailer] = []

    class FakeChatTailer:
        def __init__(self, log_path: Path, parser: Any, hub: Any) -> None:
            self.log_path = log_path
            self.parser = parser
            self.hub = hub
            self.cursor = 0
            self.started = False
            self.stopped = False
            tailers.append(self)

        async def start(self) -> None:
            lifecycle_events.append("chat_tailer.start")
            self.started = True

        async def stop(self) -> None:
            lifecycle_events.append("chat_tailer.stop")
            self.stopped = True

    monkeypatch.setattr(api_module, "ChatLogTailer", FakeChatTailer)
    fake_runtime.lifecycle_events = lifecycle_events
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    subscriber = app.state.chat_hub.register()

    with TestClient(app) as client:
        assert tailers[-1].started is True
        assert app.state.chat_hub.subscriber_count == 1
        response = client.get("/health")

    assert response.status_code == 200
    assert tailers[-1].stopped is True
    assert runtime.stopped is True
    assert subscriber.active is False
    assert app.state.chat_hub.subscriber_count == 0
    assert lifecycle_events == [
        "runtime.start",
        "chat_tailer.start",
        "chat_tailer.stop",
        "runtime.stop",
    ]


def test_websocket_chat_connects_and_cleans_up_on_disconnect(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)

    with TestClient(app) as client:
        with client.websocket_connect("/ws/chat") as websocket:
            assert websocket is not None
            assert app.state.chat_hub.subscriber_count == 1
            websocket.send_text("ignored client command")
            assert FakeRuntime.instances[-1].console_calls == []

        assert app.state.chat_hub.subscriber_count == 0


def test_websocket_chat_receives_single_broadcast(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    event = make_chat_event(tmp_path, message="hello caves", offset=11)

    with TestClient(app) as client:
        with client.websocket_connect("/ws/chat") as websocket:
            app.state.chat_hub.broadcast(event)
            received = websocket.receive_json()

    assert received == event.model_dump(mode="json")
    assert app.state.chat_hub.subscriber_count == 0


def test_http_management_endpoint_does_not_prevent_websocket_chat_events(
    tmp_path: Path, fake_runtime
) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    event = make_chat_event(tmp_path, message="chat during management call", offset=13)

    with TestClient(app) as client:
        with client.websocket_connect("/ws/chat") as websocket:
            response = client.post("/announce", json={"message": "server notice"})
            assert response.status_code == 200

            app.state.chat_hub.broadcast(event)
            received = websocket.receive_json()

    assert received == event.model_dump(mode="json")
    assert runtime.console_calls == [
        {
            "command": "announce",
            "params": {"message": "server notice", "interval": None, "category": None, "timeout": 10.0},
        }
    ]
    assert app.state.chat_hub.subscriber_count == 0


def test_websocket_chat_broadcasts_to_multiple_clients(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    event = make_chat_event(tmp_path, message="hello everyone", offset=12)

    with TestClient(app) as client:
        with client.websocket_connect("/ws/chat") as first:
            with client.websocket_connect("/ws/chat") as second:
                assert app.state.chat_hub.subscriber_count == 2
                app.state.chat_hub.broadcast(event)
                first_received = first.receive_json()
                second_received = second.receive_json()

    expected = event.model_dump(mode="json")
    assert first_received == expected
    assert second_received == expected
    assert app.state.chat_hub.subscriber_count == 0


def test_slow_websocket_sender_does_not_block_fast_websocket_sender(tmp_path: Path) -> None:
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
        hub = ChatEventHub()
        slow = BlockingSendWebSocket(block_send=True)
        fast = BlockingSendWebSocket(block_send=False)
        slow_task = asyncio.create_task(api_module._stream_chat_websocket(slow, hub))
        fast_task = asyncio.create_task(api_module._stream_chat_websocket(fast, hub))
        try:
            for _ in range(20):
                if slow.accepted and fast.accepted and hub.subscriber_count == 2:
                    break
                await asyncio.sleep(0.01)
            assert slow.accepted is True
            assert fast.accepted is True
            assert hub.subscriber_count == 2

            event = make_chat_event(tmp_path, message="fast still receives", offset=33)
            hub.broadcast(event)

            await asyncio.wait_for(slow.entered_send.wait(), timeout=0.5)
            assert await asyncio.wait_for(fast.sent_payloads.get(), timeout=0.5) == event.model_dump(mode="json")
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


def test_websocket_chat_send_failure_cleans_up_only_failed_subscriber(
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
        hub = ChatEventHub()
        healthy = hub.register()
        websocket = FailingSendWebSocket()
        caplog.set_level(logging.WARNING, logger="dst_say_pal.api.app")
        task = asyncio.create_task(api_module._stream_chat_websocket(websocket, hub))

        for _ in range(20):
            if websocket.accepted and hub.subscriber_count == 2:
                break
            await asyncio.sleep(0.01)
        assert websocket.accepted is True
        assert hub.subscriber_count == 2

        failed_event = make_chat_event(tmp_path, message="send failure", offset=31)
        hub.broadcast(failed_event)
        await asyncio.wait_for(task, timeout=0.5)

        assert websocket.closed is True
        assert hub.subscriber_count == 1
        assert healthy.active is True
        assert await asyncio.wait_for(healthy.queue.get(), timeout=0.1) == failed_event

        next_event = make_chat_event(tmp_path, message="hub still works", offset=32)
        hub.broadcast(next_event)
        assert await asyncio.wait_for(healthy.queue.get(), timeout=0.1) == next_event

    asyncio.run(run())
    assert "WebSocket chat stream failed" in caplog.text
    assert "send failed" in caplog.text


def test_stop_executes_immediately_when_ready_and_accepts_timeout_alias(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        response = client.post("/stop", json={"timeout": 9, "kill_timeout": 2})

    assert response.status_code == 200
    assert response.json()["lifecycle_state"] == "stopped"
    assert runtime.stop_calls == [{"grace_timeout": 9, "kill_timeout": 2, "save": True}]


def test_stop_is_queued_when_runtime_is_not_ready(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]
    runtime.can_execute = False
    runtime.lifecycle_state = "starting"

    with TestClient(app) as client:
        response = client.post("/stop", json={"grace_timeout": 7, "kill_timeout": 3})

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
        response = client.post("/regenerate-world", json={"timeout": 123})

    assert response.status_code == 202
    assert response.json()["completed"] is False
    assert runtime.regenerate_calls == [123]


def test_jobs_and_queue_clear_endpoints(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)

    with TestClient(app) as client:
        found = client.get("/jobs/job_1")
        missing = client.get("/jobs/missing")
        cleared = client.post("/queue/clear")

    assert found.status_code == 200
    assert found.json()["job_id"] == "job_1"
    assert missing.status_code == 404
    assert cleared.status_code == 200
    assert cleared.json()["status"] == "cleared"
    assert cleared.json()["canceled"] == 1


def test_console_command_endpoints_execute_or_queue(tmp_path: Path, fake_runtime) -> None:
    app = make_app(tmp_path)
    runtime = FakeRuntime.instances[-1]

    with TestClient(app) as client:
        announce = client.post("/announce", json={"message": "hello", "interval": 60, "category": "system"})
        save = client.post("/save", json={"timeout": 22})
        rollback = client.post("/rollback", json={"days": 2, "timeout": 44})
        reset = client.post("/reset")
        skip = client.post("/skip", json={"days": 1.5, "timeout": 33})
        gather = client.post("/players/gather")
        tags = client.post("/tags/count", json={"tag": "structure"})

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
        queued = client.post("/prefabs/count", json={"prefab": "chester"})

    assert queued.status_code == 202
    body = queued.json()
    assert body["command"] == "count-prefabs"
    assert runtime.jobs[body["job_id"]]["params"] == {"prefab": "chester", "timeout": 15.0}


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
        use_console_flag=True,
    )

    def fake_load_config(config_path: Path | None, overrides: dict[str, Any]) -> DSTApiConfig:
        calls["config_path"] = config_path
        calls["overrides"] = overrides
        return config

    def fake_create_app(loaded_config: DSTApiConfig) -> object:
        calls["loaded_config"] = loaded_config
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
    assert calls["loaded_config"] is config
    assert calls["uvicorn"] == {"app": "app", "host": "0.0.0.0", "port": 9988, "log_level": "info"}
