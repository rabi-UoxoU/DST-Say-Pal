from __future__ import annotations

import re
import signal
import threading
import time
from pathlib import Path

from dst_say_pal.runtime import DSTManager, DSTRuntime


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
        use_console_flag=True,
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
        use_console_flag=True,
    )

    assert manager.shard_log == tmp_path / "klei" / "Cluster_1" / "Master" / "server_log.txt"
    assert manager.shard_chat_log == tmp_path / "klei" / "Cluster_1" / "Master" / "server_chat_log.txt"


class MarkerManager(DSTManager):
    def __init__(self, tmp_path):
        super().__init__(
            install_dir=tmp_path / "server",
            klei_dir=tmp_path / "klei",
            cluster="Cluster_1",
            shard="Master",
            use_console_flag=True,
        )
        self.sent_lua = ""
        self.log_lines: list[str] = []

    def send_lua(self, lua: str) -> None:
        self.sent_lua = lua
        match = re.search(r"local id='([^']+)'", lua)
        assert match is not None
        command_id = match.group(1)
        self.log_lines = [
            f"__MCP_BEGIN__|{command_id}",
            f"__MCP_RETURN__|{command_id}|true|nil",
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
    assert "__MCP_RETURN__|" in result["return_line"]
    assert "print('__MCP_BEGIN__|'..id)" in manager.sent_lua
    assert 'local ok,err=pcall(function() print("probe") end)' in manager.sent_lua


def test_run_tracked_command_captures_result_marker(tmp_path) -> None:
    manager = MarkerManager(tmp_path)

    def send_lua(lua: str) -> None:
        manager.sent_lua = lua
        match = re.search(r"local id='([^']+)'", lua)
        assert match is not None
        command_id = match.group(1)
        manager.log_lines = [
            f"__MCP_BEGIN__|{command_id}|count-prefabs",
            f"__MCP_RESULT__|{command_id}|42",
            f"__MCP_RETURN__|{command_id}|true|nil",
        ]

    manager.send_lua = send_lua  # type: ignore[method-assign]

    result = manager.run_tracked_command("count-prefabs", '__mcp_result = c_countprefabs("chester", false)', timeout=1)

    assert result["accepted"] is True
    assert result["returned"] is True
    assert result["return_success"] is True
    assert result["result"] == "42"
    assert result["completed"] is True
    assert "__MCP_RESULT__" in manager.sent_lua


class FakeProcess:
    pid = 12345

    def __init__(self) -> None:
        self.returncode: int | None = None

    def poll(self) -> int | None:
        return self.returncode


class HangingShutdownManager(DSTManager):
    def __init__(self, tmp_path):
        super().__init__(
            install_dir=tmp_path / "server",
            klei_dir=tmp_path / "klei",
            cluster="Cluster_1",
            shard="Master",
            use_console_flag=True,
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
