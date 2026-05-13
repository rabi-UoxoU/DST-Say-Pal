from __future__ import annotations

import re
import signal
import threading
import time
from pathlib import Path

import pytest

import dst_say_pal.runtime as runtime_module
from dst_say_pal.maintenance import WorkshopRepairError
from dst_say_pal.runtime import (
    API_BEGIN_MARKER,
    API_COMMAND_ID_PREFIX,
    API_RESULT_MARKER,
    API_RETURN_MARKER,
    DSTManager,
    DSTRuntime,
    ServerUnavailableError,
)


class FakeManager:
    proc = None
    cluster = "Cluster_1"
    shard = "Master"
    shard_log = "/tmp/server_log.txt"

    def is_running(self):
        return False

    def _latest_session_id(self):
        return None


def test_clear_queue_cancels_only_queued_jobs() -> None:
    runtime = DSTRuntime(FakeManager())  # type: ignore[arg-type]
    first = runtime.enqueue("stop", {"grace_timeout": 1})
    second = runtime.enqueue("regenerate-world", {"timeout": 1})
    runtime.jobs[first["job_id"]].status = "running"

    result = runtime.clear_queue()

    assert result["canceled"] == 1
    assert result["running_jobs"] == 1
    assert runtime.jobs[first["job_id"]].status == "running"
    assert runtime.jobs[second["job_id"]].status == "canceled"


def test_worker_skips_canceled_jobs() -> None:
    runtime = DSTRuntime(FakeManager())  # type: ignore[arg-type]
    queued = runtime.enqueue("stop", {"grace_timeout": 1})
    job = runtime.jobs[queued["job_id"]]
    job.status = "canceled"

    worker = threading.Thread(target=runtime._work_jobs)
    worker.start()
    runtime.job_queue.join()
    runtime.stop_event.set()
    worker.join(timeout=1)

    assert job.status == "canceled"
    assert job.started_at is None
    assert job.finished_at is not None


def test_worker_waits_between_executed_jobs() -> None:
    runtime = DSTRuntime(FakeManager(), queued_job_interval=0.05)  # type: ignore[arg-type]
    starts: list[float] = []

    def run_console_command(command: str, params: dict[str, object]) -> dict[str, object]:
        starts.append(time.monotonic())
        return {"completed": True, "command": command, "params": params}

    runtime.lifecycle_state = "ready"
    runtime.run_console_command = run_console_command  # type: ignore[method-assign]
    runtime.enqueue("announce", {"message": "1"})
    runtime.enqueue("announce", {"message": "2"})

    worker = threading.Thread(target=runtime._work_jobs)
    worker.start()
    runtime.job_queue.join()
    runtime.stop_event.set()
    worker.join(timeout=1)

    assert len(starts) == 2
    assert starts[1] - starts[0] >= 0.045


def test_lifecycle_log_state_machine_reaches_ready_and_stopping(tmp_path) -> None:
    klei_dir = tmp_path / "klei"
    shard_dir = klei_dir / "Cluster_1" / "Master"
    shard_dir.mkdir(parents=True)
    log_path = shard_dir / "server_log.txt"
    log_path.write_text("", encoding="utf-8")
    manager = DSTManager(
        install_dir=tmp_path / "server",
        klei_dir=klei_dir,
        cluster="Cluster_1",
        shard="Master",
    )
    runtime = DSTRuntime(manager)
    runtime.lifecycle_state = "starting"
    runtime.desired_running = True

    log_path.write_text("Telling Client our new session identifier: ABCDEF0123456789\n", encoding="utf-8")
    runtime._update_lifecycle_from_log()

    assert runtime.lifecycle_state == "ready"
    assert runtime.ready_session == "ABCDEF0123456789"

    with log_path.open("a", encoding="utf-8") as fp:
        fp.write("Shutting down\n")
    runtime._update_lifecycle_from_log()

    assert runtime.lifecycle_state == "stopping"


def test_dst_manager_exposes_separate_shard_chat_log_path(tmp_path) -> None:
    manager = DSTManager(
        install_dir=tmp_path / "server",
        klei_dir=tmp_path / "klei",
        cluster="Cluster_1",
        shard="Master",
    )

    assert manager.shard_log == tmp_path / "klei" / "Cluster_1" / "Master" / "server_log.txt"
    assert manager.shard_chat_log == tmp_path / "klei" / "Cluster_1" / "Master" / "server_chat_log.txt"
    assert manager.steamcmd_dir == (Path.home() / ".local" / "share" / "Steam" / "steamcmd").resolve()


def _install_layout(tmp_path: Path) -> tuple[Path, Path]:
    install_dir = tmp_path / "server"
    klei_dir = tmp_path / "klei"
    (install_dir / "mods").mkdir(parents=True)
    (install_dir / "bin64").mkdir(parents=True)
    (klei_dir / "Cluster_1" / "Master").mkdir(parents=True)
    return install_dir, klei_dir


def _manager_for_start(tmp_path: Path, **kwargs: object) -> DSTManager:
    install_dir, klei_dir = _install_layout(tmp_path)
    return DSTManager(
        install_dir=install_dir,
        klei_dir=klei_dir,
        cluster="Cluster_1",
        shard="Master",
        steamcmd_dir=tmp_path / "steam" / "steamcmd",
        **kwargs,
    )


class StartedProcess:
    pid = 12345

    def poll(self) -> int | None:
        return None


def _patch_spawn(monkeypatch: pytest.MonkeyPatch, events: list[str], commands: list[list[str]] | None = None) -> None:
    def fake_popen(args: list[str], *_args: object, **_kwargs: object) -> StartedProcess:
        events.append("spawn")
        if commands is not None:
            commands.append(args)
        return StartedProcess()

    monkeypatch.setattr(runtime_module.subprocess, "Popen", fake_popen)


def test_start_does_not_pass_console_flag(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _manager_for_start(tmp_path, fix_server_workshop=False, setup_mods=False)
    events: list[str] = []
    commands: list[list[str]] = []
    _patch_spawn(monkeypatch, events, commands)

    manager.start()

    assert events == ["spawn"]
    assert commands == [
        [
            str(tmp_path / "server" / "bin64" / "dontstarve_dedicated_server_nullrenderer_x64"),
            "-cluster",
            "Cluster_1",
            "-shard",
            "Master",
        ]
    ]
    manager._close_pty()


def test_start_repairs_workshop_before_setup_mods_and_spawn(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _manager_for_start(tmp_path)
    (manager.shard_dir / "modoverrides.lua").write_text('return { ["workshop-123"] = {} }', encoding="utf-8")
    events: list[str] = []

    def fake_repair(steamcmd_dir: Path, install_dir: Path) -> tuple[object, ...]:
        assert steamcmd_dir == tmp_path / "steam" / "steamcmd"
        assert install_dir == tmp_path / "server"
        events.append("repair")
        return ()

    original_setup_mods = manager.setup_mods

    def recording_setup_mods() -> list[str]:
        events.append("setup_mods")
        return original_setup_mods()

    monkeypatch.setattr(runtime_module, "repair_workshop_steamclient", fake_repair)
    manager.setup_mods = recording_setup_mods  # type: ignore[method-assign]
    _patch_spawn(monkeypatch, events)

    manager.start()

    assert events == ["repair", "setup_mods", "spawn"]
    assert (tmp_path / "server" / "mods" / "dedicated_server_mods_setup.lua").read_text(encoding="utf-8") == (
        'ServerModSetup("123")\n'
    )
    manager._close_pty()


def test_start_passes_package_manager_default_steamcmd_dir_to_workshop_repair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    install_dir, klei_dir = _install_layout(tmp_path)
    manager = DSTManager(
        install_dir=install_dir,
        klei_dir=klei_dir,
        cluster="Cluster_1",
        shard="Master",
        setup_mods=False,
    )
    events: list[str] = []

    def fake_repair(steamcmd_dir: Path, install_dir_arg: Path) -> tuple[object, ...]:
        assert steamcmd_dir == (Path.home() / ".local" / "share" / "Steam" / "steamcmd").resolve()
        assert install_dir_arg == install_dir
        events.append("repair")
        return ()

    monkeypatch.setattr(runtime_module, "repair_workshop_steamclient", fake_repair)
    _patch_spawn(monkeypatch, events)

    manager.start()

    assert events == ["repair", "spawn"]
    manager._close_pty()


def test_start_passes_standalone_steamcmd_dir_to_workshop_repair(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    install_dir, klei_dir = _install_layout(tmp_path)
    manager = DSTManager(
        install_dir=install_dir,
        klei_dir=klei_dir,
        cluster="Cluster_1",
        shard="Master",
        steamcmd_dir=Path("/home/steam/steamcmd-standalone"),
        setup_mods=False,
    )
    events: list[str] = []

    def fake_repair(steamcmd_dir: Path, install_dir_arg: Path) -> tuple[object, ...]:
        assert steamcmd_dir == Path("/home/steam/steamcmd-standalone").resolve()
        assert install_dir_arg == install_dir
        events.append("repair")
        return ()

    monkeypatch.setattr(runtime_module, "repair_workshop_steamclient", fake_repair)
    _patch_spawn(monkeypatch, events)

    manager.start()

    assert events == ["repair", "spawn"]
    manager._close_pty()


def test_start_repair_failure_does_not_spawn(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _manager_for_start(tmp_path)
    events: list[str] = []
    error = WorkshopRepairError(
        arch="64",
        source=tmp_path / "steam" / "steamcmd" / "linux64" / "steamclient.so",
        target=tmp_path / "server" / "bin64" / "lib64" / "steamclient.so",
        message="source steamclient.so is missing",
    )

    def fake_repair(_steamcmd_dir: Path, _install_dir: Path) -> tuple[object, ...]:
        events.append("repair")
        raise error

    monkeypatch.setattr(runtime_module, "repair_workshop_steamclient", fake_repair)
    _patch_spawn(monkeypatch, events)

    with pytest.raises(WorkshopRepairError):
        manager.start()

    assert events == ["repair"]
    assert manager.last_workshop_repair_error == error.to_dict()
    assert manager.proc is None


def test_start_with_fix_server_workshop_false_does_not_access_steamclient(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _manager_for_start(tmp_path, fix_server_workshop=False)
    events: list[str] = []

    def fail_repair(_steamcmd_dir: Path, _install_dir: Path) -> tuple[object, ...]:
        raise AssertionError("repair should not be called")

    monkeypatch.setattr(runtime_module, "repair_workshop_steamclient", fail_repair)
    _patch_spawn(monkeypatch, events)

    manager.start()

    assert events == ["spawn"]
    assert manager.last_workshop_repair == []
    manager._close_pty()


def test_start_with_setup_mods_false_does_not_write_mod_setup_file(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    manager = _manager_for_start(tmp_path, fix_server_workshop=False, setup_mods=False)
    (manager.shard_dir / "modoverrides.lua").write_text('return { ["workshop-456"] = {} }', encoding="utf-8")
    events: list[str] = []
    _patch_spawn(monkeypatch, events)

    manager.start()

    assert events == ["spawn"]
    assert not (tmp_path / "server" / "mods" / "dedicated_server_mods_setup.lua").exists()
    manager._close_pty()


def test_dst_manager_prefixes_server_console_output_with_debug(tmp_path, capfd: pytest.CaptureFixture[str]) -> None:
    manager = _manager_for_start(tmp_path, fix_server_workshop=False, setup_mods=False)

    manager._write_debug_prefixed_console_bytes(b"first line\npartial")
    manager._write_debug_prefixed_console_bytes(b" line\n")

    assert capfd.readouterr().out == "DEBUG:    first line\nDEBUG:    partial line\n"


class MarkerManager(DSTManager):
    def __init__(self, tmp_path):
        super().__init__(
            install_dir=tmp_path / "server",
            klei_dir=tmp_path / "klei",
            cluster="Cluster_1",
            shard="Master",
        )
        self.sent_lua = ""
        self.log_lines: list[str] = []

    def send_lua(self, lua: str) -> None:
        self.sent_lua = lua
        match = re.search(r"local id='([^']+)'", lua)
        assert match is not None
        command_id = match.group(1)
        self.log_lines = [
            f"{API_BEGIN_MARKER}|{command_id}",
            f"{API_RETURN_MARKER}|{command_id}|true|nil",
        ]

    def pump_pty(self, duration: float = 0.0) -> None:
        return None

    def _log_size(self) -> int:
        return 0

    def _read_log_since(self, offset: int) -> tuple[list[str], int]:
        if offset == 0:
            return self.log_lines, 1
        return [], offset


def test_run_lua_with_marker_wraps_command_and_tracks_return(tmp_path) -> None:
    manager = MarkerManager(tmp_path)

    result = manager.run_lua_with_marker('print("probe")', timeout=1)

    assert result["accepted"] is True
    assert result["returned"] is True
    assert f"{API_RETURN_MARKER}|" in result["return_line"]
    assert result["command_id"].startswith(API_COMMAND_ID_PREFIX)
    assert f"print('{API_BEGIN_MARKER}|'..id)" in manager.sent_lua
    assert 'local ok,err=pcall(function() print("probe") end)' in manager.sent_lua
    assert "__MCP_" not in manager.sent_lua
    assert "mcp_" not in str(result["command_id"])


def test_run_tracked_command_captures_result_marker(tmp_path) -> None:
    manager = MarkerManager(tmp_path)

    def send_lua(lua: str) -> None:
        manager.sent_lua = lua
        match = re.search(r"local id='([^']+)'", lua)
        assert match is not None
        command_id = match.group(1)
        manager.log_lines = [
            f"{API_BEGIN_MARKER}|{command_id}|count-prefabs",
            f"{API_RESULT_MARKER}|{command_id}|42",
            f"{API_RETURN_MARKER}|{command_id}|true|nil",
        ]

    manager.send_lua = send_lua  # type: ignore[method-assign]

    result = manager.run_tracked_command("count-prefabs", '__api_result = c_countprefabs("chester", false)', timeout=1)

    assert result["accepted"] is True
    assert result["returned"] is True
    assert result["return_success"] is True
    assert result["result"] == "42"
    assert result["completed"] is True
    assert str(result["command_id"]).startswith(f"{API_COMMAND_ID_PREFIX}count_prefabs_")
    assert API_RESULT_MARKER in manager.sent_lua
    assert "__api_result" in manager.sent_lua
    assert "__MCP_" not in manager.sent_lua
    assert "__mcp_result" not in manager.sent_lua


class FakeProcess:
    pid = 12345

    def __init__(self) -> None:
        self.returncode: int | None = None

    def poll(self) -> int | None:
        return self.returncode


class RuntimeFakeManager:
    cluster = "Cluster_1"
    shard = "Master"
    shard_log = "/tmp/server_log.txt"

    def __init__(self) -> None:
        self.proc: FakeProcess | None = None
        self.running = False
        self.start_calls = 0
        self.stop_calls = 0
        self.tracked_commands: list[tuple[str, dict[str, object]]] = []

    def start(self) -> None:
        self.start_calls += 1
        self.running = True
        self.proc = FakeProcess()

    def stop(self, grace_timeout: float = 300.0, kill_timeout: float = 30.0, save: bool = True) -> dict[str, object]:
        self.stop_calls += 1
        pid = self.proc.pid if self.proc else None
        if self.proc:
            self.proc.returncode = 0
        self.running = False
        return {
            "was_running": pid is not None,
            "pid": pid,
            "save": save,
            "grace_timeout": grace_timeout,
            "kill_timeout": kill_timeout,
            "graceful": True,
            "terminated": False,
            "killed": False,
            "exit_code": 0,
        }

    def is_running(self) -> bool:
        return self.running and self.proc is not None and self.proc.poll() is None

    def cleanup_exited(self) -> None:
        if self.proc is not None and self.proc.poll() is not None:
            self.running = False

    def terminate(self) -> None:
        self.running = False
        if self.proc:
            self.proc.returncode = -signal.SIGTERM

    def pump_pty(self, duration: float = 0.0) -> None:
        return None

    def _log_size(self) -> int:
        return 0

    def _read_log_since(self, offset: int) -> tuple[list[str], int]:
        return [], offset

    def _latest_session_id(self) -> None:
        return None

    def run_lua_with_marker(self, lua_body: str, timeout: float = 10.0) -> dict[str, object]:
        return {"accepted": True, "returned": True, "return_line": "__API_RETURN__|id|true|nil"}

    def run_tracked_command(self, command_name: str, lua_body: str, timeout: float = 10.0) -> dict[str, object]:
        self.tracked_commands.append((command_name, {"lua_body": lua_body, "timeout": timeout}))
        return {"completed": True, "command": command_name}


def test_runtime_initial_desired_running_false_does_not_start_manager() -> None:
    manager = RuntimeFakeManager()
    runtime = DSTRuntime(manager, initial_desired_running=False)

    runtime.start()
    time.sleep(0.05)
    runtime.stop()

    assert manager.start_calls == 0
    assert runtime.desired_running is False


def test_start_dst_starts_once_and_is_idempotent() -> None:
    manager = RuntimeFakeManager()
    runtime = DSTRuntime(manager, initial_desired_running=False)

    first = runtime.start_dst()
    second = runtime.start_dst()

    assert first["start_requested"] is True
    assert first["running"] is True
    assert first["desired_running"] is True
    assert first["lifecycle_state"] == "starting"
    assert first["pid"] == 12345
    assert second["start_requested"] is False
    assert second["running"] is True
    assert manager.start_calls == 1


def test_stop_dst_then_start_dst_allows_restart() -> None:
    manager = RuntimeFakeManager()
    runtime = DSTRuntime(manager, initial_desired_running=False)
    runtime.start_dst()
    runtime.lifecycle_state = "ready"

    stop_result = runtime.stop_dst(grace_timeout=0.01, kill_timeout=0.01)
    start_result = runtime.start_dst()

    assert stop_result["running"] is False
    assert stop_result["desired_running"] is False
    assert stop_result["lifecycle_state"] == "stopped"
    assert start_result["start_requested"] is True
    assert start_result["running"] is True
    assert start_result["desired_running"] is True
    assert manager.start_calls == 2


def test_stopped_online_commands_raise_server_unavailable_without_starting() -> None:
    manager = RuntimeFakeManager()
    runtime = DSTRuntime(manager, initial_desired_running=False)

    for command, params in [("announce", {"message": "hello"}), ("save", {})]:
        try:
            runtime.run_console_command(command, params)
        except ServerUnavailableError as exc:
            assert exc.error_type == "server_unavailable"
            assert exc.command == command
            assert exc.lifecycle_state == "stopped"
            assert exc.desired_running is False
        else:
            raise AssertionError(f"{command} should have raised ServerUnavailableError")

    assert manager.start_calls == 0
    assert manager.tracked_commands == []


def test_start_job_executes_through_worker() -> None:
    manager = RuntimeFakeManager()
    runtime = DSTRuntime(manager, initial_desired_running=False, queued_job_interval=0)
    queued = runtime.enqueue("start", {})
    job = runtime.jobs[queued["job_id"]]

    worker = threading.Thread(target=runtime._work_jobs)
    worker.start()
    runtime.job_queue.join()
    runtime.stop_event.set()
    worker.join(timeout=1)

    assert job.status == "completed"
    assert job.result is not None
    assert job.result["start_requested"] is True
    assert job.result["running"] is True
    assert manager.start_calls == 1


class HangingShutdownManager(DSTManager):
    def __init__(self, tmp_path):
        super().__init__(
            install_dir=tmp_path / "server",
            klei_dir=tmp_path / "klei",
            cluster="Cluster_1",
            shard="Master",
            shutdown_hup_delay=0.02,
        )
        self.proc = FakeProcess()  # type: ignore[assignment]
        self.sent_lua = ""

    def send_lua(self, lua: str) -> None:
        self.sent_lua = lua

    def pump_pty(self, duration: float = 0.0) -> None:
        return None

    def _log_size(self) -> int:
        return 0

    def _read_log_since(self, offset: int) -> tuple[list[str], int]:
        if offset == 0:
            return ["[00:00:01]: Shutting down"], 1
        return [], offset


def test_stop_sends_hup_after_shutdown_log_then_kills_on_grace_timeout(tmp_path, monkeypatch) -> None:
    manager = HangingShutdownManager(tmp_path)
    signals: list[int] = []

    def fake_killpg(pid: int, sig: int) -> None:
        assert pid == manager.proc.pid  # type: ignore[union-attr]
        signals.append(sig)
        if sig == signal.SIGKILL:
            manager.proc.returncode = -sig  # type: ignore[union-attr]

    monkeypatch.setattr("dst_say_pal.runtime.os.killpg", fake_killpg)

    result = manager.stop(grace_timeout=0.08, kill_timeout=0.05)

    assert manager.sent_lua == "c_shutdown(true)"
    assert result["shutdown_seen"] is True
    assert "Shutting down" in result["shutdown_line"]
    assert result["hup_sent"] is True
    assert result["graceful"] is False
    assert result["killed"] is True
    assert signals == [signal.SIGHUP, signal.SIGKILL]


def test_runtime_source_has_no_legacy_project_imports_or_reference_paths() -> None:
    source = Path("src/dst_say_pal/runtime.py").read_text(encoding="utf-8")

    assert "/home/agent/dstds-control" not in source
    assert "dstds_control" not in source
    assert "references" not in source


def test_runtime_source_does_not_generate_mcp_markers_or_command_ids() -> None:
    source = Path("src/dst_say_pal/runtime.py").read_text(encoding="utf-8")

    assert "__MCP_" not in source
    assert "mcp_" not in source
