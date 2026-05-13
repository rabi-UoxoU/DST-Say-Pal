from __future__ import annotations

import errno
import os
import pty
import queue
import re
import selectors
import signal
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .commands import COMMANDS, build_command
from .maintenance import WorkshopRepairError, repair_workshop_steamclient


API_COMMAND_ID_PREFIX = "api_"
API_BEGIN_MARKER = "__API_BEGIN__"
API_RESULT_MARKER = "__API_RESULT__"
API_RETURN_MARKER = "__API_RETURN__"
API_HEALTH_MARKER = "__API_HEALTH__"
API_READY_MARKER = "__API_READY__"


class DSTManager:
    def __init__(
        self,
        install_dir: Path,
        klei_dir: Path,
        cluster: str,
        shard: str,
        shutdown_hup_delay: float = 5.0,
        steamcmd_dir: Path | None = None,
        fix_server_workshop: bool = True,
        setup_mods: bool = True,
    ) -> None:
        self.install_dir = install_dir.resolve()
        self.klei_dir = klei_dir.expanduser().resolve()
        self.steamcmd_dir = (steamcmd_dir or Path("~/.local/share/Steam/steamcmd")).expanduser().resolve()
        self.cluster = cluster
        self.shard = shard
        self.shutdown_hup_delay = shutdown_hup_delay
        self.fix_server_workshop = fix_server_workshop
        self.setup_mods_enabled = setup_mods
        self.last_workshop_repair: list[dict[str, object]] = []
        self.last_workshop_repair_error: dict[str, object] | None = None
        self.proc: subprocess.Popen[bytes] | None = None
        self.master_fd: int | None = None
        self.selector = selectors.DefaultSelector()
        self.pty_lock = threading.Lock()
        self._console_line_start = True

    @property
    def shard_dir(self) -> Path:
        return self.klei_dir / self.cluster / self.shard

    @property
    def shard_log(self) -> Path:
        return self.shard_dir / "server_log.txt"

    @property
    def shard_chat_log(self) -> Path:
        return self.shard_dir / "server_chat_log.txt"

    def setup_mods(self) -> list[str]:
        modoverrides = self.shard_dir / "modoverrides.lua"
        setup_path = self.install_dir / "mods" / "dedicated_server_mods_setup.lua"
        if not modoverrides.exists():
            setup_path.write_text("", encoding="utf-8")
            return []

        text = modoverrides.read_text(encoding="utf-8", errors="replace")
        mods = sorted(set(re.findall(r"workshop-?(\d+)", text)))
        setup_path.write_text("".join(f'ServerModSetup("{mod}")\n' for mod in mods), encoding="utf-8")
        return mods

    def apply_runtime_config(self, *, fix_server_workshop: bool | None = None, setup_mods: bool | None = None) -> None:
        if fix_server_workshop is not None:
            self.fix_server_workshop = fix_server_workshop
        if setup_mods is not None:
            self.setup_mods_enabled = setup_mods

    def start(self) -> None:
        if self.is_running():
            return
        self.cleanup_exited()
        if self.fix_server_workshop:
            try:
                results = repair_workshop_steamclient(self.steamcmd_dir, self.install_dir)
            except WorkshopRepairError as exc:
                self.last_workshop_repair_error = exc.to_dict()
                print(
                    f"workshop steamclient repair failed arch={exc.arch} "
                    f"source={exc.source} target={exc.target}: {exc.message}",
                    flush=True,
                )
                raise
            self.last_workshop_repair = [result.to_dict() for result in results]
            self.last_workshop_repair_error = None
            for result in results:
                print(
                    f"workshop steamclient repair {result.action} arch={result.arch} "
                    f"source={result.source} target={result.target}",
                    flush=True,
                )
        else:
            self.last_workshop_repair = []
            self.last_workshop_repair_error = None
            print("workshop steamclient repair skipped", flush=True)

        if self.setup_mods_enabled:
            mods = self.setup_mods()
            print(f"prepared {len(mods)} mod setup entries", flush=True)
        else:
            print("mod setup generation skipped", flush=True)

        bin_dir = self.install_dir / "bin64"
        binary = bin_dir / "dontstarve_dedicated_server_nullrenderer_x64"
        args = [str(binary), "-cluster", self.cluster, "-shard", self.shard]

        master_fd, slave_fd = pty.openpty()
        env = os.environ.copy()
        env["SteamAppId"] = "322330"
        env["SteamGameId"] = "322330"
        self.proc = subprocess.Popen(
            args,
            cwd=bin_dir,
            env=env,
            stdin=slave_fd,
            stdout=slave_fd,
            stderr=slave_fd,
            close_fds=True,
            start_new_session=True,
        )
        os.close(slave_fd)
        self.master_fd = master_fd
        os.set_blocking(master_fd, False)
        self.selector.register(master_fd, selectors.EVENT_READ)
        print(f"started dst pid={self.proc.pid} shard_log={self.shard_log}", flush=True)

    def pump_pty(self, duration: float = 0.0) -> None:
        with self.pty_lock:
            deadline = time.time() + duration
            while True:
                timeout = 0 if duration == 0 else max(0, deadline - time.time())
                events = self.selector.select(timeout)
                if not events:
                    return
                for key, _ in events:
                    try:
                        data = os.read(key.fd, 8192)
                    except OSError as exc:
                        if exc.errno in (errno.EIO, errno.EBADF):
                            return
                        raise
                    if not data:
                        return
                    self._write_debug_prefixed_console_bytes(data)
                if duration and time.time() >= deadline:
                    return

    def _write_debug_prefixed_console_bytes(self, data: bytes) -> None:
        for line in data.splitlines(keepends=True):
            if self._console_line_start:
                sys.stdout.buffer.write(b"DEBUG:    ")
            sys.stdout.buffer.write(line)
            self._console_line_start = line.endswith((b"\n", b"\r"))
        sys.stdout.buffer.flush()

    def send_lua(self, lua: str) -> None:
        if self.master_fd is None:
            raise RuntimeError("process is not started")
        os.write(self.master_fd, lua.encode("utf-8") + b"\n")

    def is_running(self) -> bool:
        return self.proc is not None and self.proc.poll() is None and self.master_fd is not None

    def cleanup_exited(self) -> None:
        if self.master_fd is not None and (self.proc is None or self.proc.poll() is not None):
            self._close_pty()

    def run_lua_with_marker(self, lua_body: str, timeout: float = 10.0) -> dict[str, object]:
        command_id = f"{API_COMMAND_ID_PREFIX}{uuid.uuid4().hex}"
        offset = self._log_size()
        wrapped = (
            f"local id='{command_id}'; "
            f"print('{API_BEGIN_MARKER}|'..id); "
            f"local ok,err=pcall(function() {lua_body} end); "
            f"print('{API_RETURN_MARKER}|'..id..'|'..tostring(ok)..'|'..tostring(err))"
        )
        self.send_lua(wrapped)

        accepted = False
        returned = False
        return_line = ""
        cursor = offset
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.pump_pty(0)
            lines, cursor = self._read_log_since(cursor)
            for line in lines:
                if f"{API_BEGIN_MARKER}|{command_id}" in line:
                    accepted = True
                if f"{API_RETURN_MARKER}|{command_id}" in line:
                    returned = True
                    return_line = line
            if returned:
                break
            time.sleep(0.2)

        return {"command_id": command_id, "accepted": accepted, "returned": returned, "return_line": return_line}

    def run_tracked_command(self, command_name: str, lua_body: str, timeout: float = 10.0) -> dict[str, object]:
        started_at = time.time()
        command_id = f"{API_COMMAND_ID_PREFIX}{command_name.replace('-', '_')}_{uuid.uuid4().hex}"
        offset = self._log_size()
        wrapped = (
            f"local id='{command_id}'; "
            f"print('{API_BEGIN_MARKER}|'..id..'|{command_name}'); "
            "local __api_result=nil; "
            f"local ok,err=pcall(function() {lua_body} end); "
            f"if __api_result ~= nil then print('{API_RESULT_MARKER}|'..id..'|'..tostring(__api_result)) end; "
            f"print('{API_RETURN_MARKER}|'..id..'|'..tostring(ok)..'|'..tostring(err))"
        )
        self.send_lua(wrapped)

        state: dict[str, object] = {
            "command_id": command_id,
            "command": command_name,
            "accepted": False,
            "returned": False,
            "return_success": False,
            "return_line": "",
            "result": None,
            "evidence": [],
            "completed": False,
        }
        cursor = offset
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.pump_pty(0)
            lines, cursor = self._read_log_since(cursor)
            for line in lines:
                if f"{API_BEGIN_MARKER}|{command_id}" in line:
                    state["accepted"] = True
                    self._add_evidence(state, line)
                elif f"{API_RESULT_MARKER}|{command_id}|" in line:
                    state["result"] = line.rsplit(f"{API_RESULT_MARKER}|{command_id}|", 1)[-1]
                    self._add_evidence(state, line)
                elif f"{API_RETURN_MARKER}|{command_id}|" in line:
                    state["returned"] = True
                    state["return_line"] = line
                    state["return_success"] = f"{API_RETURN_MARKER}|{command_id}|true|" in line
                    self._add_evidence(state, line)
            if state["returned"]:
                break
            time.sleep(0.2)

        state["duration"] = time.time() - started_at
        state["completed"] = bool(state["accepted"] and state["returned"] and state["return_success"])
        return state

    def regenerate_world(self, timeout: float = 300.0) -> dict[str, object]:
        old_session = self._latest_session_id()
        command_id = f"{API_COMMAND_ID_PREFIX}regen_{uuid.uuid4().hex}"
        offset = self._log_size()
        pid_before = self.proc.pid if self.proc else None
        lua = (
            f"local id='{command_id}'; "
            f"print('{API_BEGIN_MARKER}|'..id..'|c_regenerateworld'); "
            "local ok,err=pcall(function() c_regenerateworld() end); "
            f"print('{API_RETURN_MARKER}|'..id..'|'..tostring(ok)..'|'..tostring(err))"
        )
        self.send_lua(lua)

        state: dict[str, object] = {
            "command_id": command_id,
            "accepted": False,
            "returned": False,
            "old_session": old_session,
            "new_session": None,
            "world_generated": False,
            "begin_session": False,
            "evidence": [],
        }

        deadline = time.time() + timeout
        cursor = offset
        while time.time() < deadline:
            self.pump_pty(0)
            lines, cursor = self._read_log_since(cursor)
            for line in lines:
                if f"{API_BEGIN_MARKER}|{command_id}" in line:
                    state["accepted"] = True
                    self._add_evidence(state, line)
                elif f"{API_RETURN_MARKER}|{command_id}|true" in line:
                    state["returned"] = True
                    self._add_evidence(state, line)
                elif "World generated" in line:
                    state["world_generated"] = True
                    self._add_evidence(state, line)
                elif "Begin Session:" in line:
                    state["begin_session"] = True
                    self._add_evidence(state, line)
                else:
                    match = re.search(r"Telling Client our new session identifier: ([A-F0-9]+)", line)
                    if match:
                        session = match.group(1)
                        if session != old_session:
                            state["new_session"] = session
                        self._add_evidence(state, line)

            if (
                state["accepted"]
                and state["returned"]
                and state["world_generated"]
                and state["begin_session"]
                and state["new_session"]
            ):
                break
            time.sleep(0.5)

        health = self.run_lua_with_marker(
            f"return print('{API_HEALTH_MARKER}|'..id..'|'..tostring(TheWorld ~= nil)..'|'..tostring(TheNet ~= nil))",
            timeout=5,
        )
        state["pid_before"] = pid_before
        state["pid_after"] = self.proc.pid if self.proc else None
        state["health_probe"] = health
        state["completed"] = bool(
            state["accepted"]
            and state["returned"]
            and state["world_generated"]
            and state["begin_session"]
            and state["new_session"]
            and health["returned"]
        )
        return state

    def stop(self, grace_timeout: float = 300.0, kill_timeout: float = 30.0, save: bool = True) -> dict[str, object]:
        result: dict[str, object] = {
            "was_running": False,
            "pid": self.proc.pid if self.proc else None,
            "save": save,
            "grace_timeout": grace_timeout,
            "kill_timeout": kill_timeout,
            "shutdown_hup_delay": self.shutdown_hup_delay,
            "shutdown_seen": False,
            "shutdown_line": "",
            "hup_sent": False,
            "graceful": False,
            "terminated": False,
            "killed": False,
            "exit_code": self.proc.poll() if self.proc else None,
        }
        if self.proc is None:
            self._close_pty()
            return result
        if self.proc.poll() is None:
            result["was_running"] = True
            offset = self._log_size()
            try:
                self.send_lua(build_command("stop", {"save": save}))
            except Exception as exc:
                result["shutdown_command_error"] = str(exc)
            shutdown_wait = self._wait_for_shutdown_exit(grace_timeout, offset)
            result.update(shutdown_wait)
            if self.proc.poll() is not None:
                result["graceful"] = True
            else:
                os.killpg(self.proc.pid, signal.SIGKILL)
                result["killed"] = True
                self._wait_for_exit(kill_timeout)
        result["exit_code"] = self.proc.poll()
        self._close_pty()
        return result

    def terminate(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
        self.cleanup_exited()

    def _wait_for_exit(self, timeout: float) -> bool:
        if self.proc is None:
            return True
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.pump_pty(0)
            if self.proc.poll() is not None:
                return True
            time.sleep(min(0.5, max(0.0, deadline - time.time())))
        self.pump_pty(0)
        return self.proc.poll() is not None

    def _wait_for_shutdown_exit(self, timeout: float, log_offset: int) -> dict[str, object]:
        state: dict[str, object] = {
            "shutdown_seen": False,
            "shutdown_line": "",
            "hup_sent": False,
        }
        if self.proc is None:
            return state

        cursor = log_offset
        shutdown_seen_at: float | None = None
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.pump_pty(0)
            lines, cursor = self._read_log_since(cursor)
            for line in lines:
                if "Shutting down" in line and not state["shutdown_seen"]:
                    state["shutdown_seen"] = True
                    state["shutdown_line"] = line
                    shutdown_seen_at = time.time()

            if self.proc.poll() is not None:
                return state

            if (
                shutdown_seen_at is not None
                and not state["hup_sent"]
                and time.time() - shutdown_seen_at >= self.shutdown_hup_delay
            ):
                os.killpg(self.proc.pid, signal.SIGHUP)
                state["hup_sent"] = True

            next_wakeup = deadline
            if shutdown_seen_at is not None and not state["hup_sent"]:
                next_wakeup = min(next_wakeup, shutdown_seen_at + self.shutdown_hup_delay)
            time.sleep(min(0.5, max(0.0, next_wakeup - time.time())))

        self.pump_pty(0)
        return state

    def _close_pty(self) -> None:
        if self.master_fd is None:
            return
        try:
            self.selector.unregister(self.master_fd)
        except Exception:
            pass
        try:
            os.close(self.master_fd)
        except OSError:
            pass
        self.master_fd = None

    def _log_size(self) -> int:
        try:
            return self.shard_log.stat().st_size
        except FileNotFoundError:
            return 0

    def _read_log_since(self, offset: int) -> tuple[list[str], int]:
        if not self.shard_log.exists():
            return [], offset
        size = self.shard_log.stat().st_size
        if size < offset:
            offset = 0
        with self.shard_log.open("r", encoding="utf-8", errors="replace") as fp:
            fp.seek(offset)
            data = fp.read()
            return data.splitlines(), fp.tell()

    def _latest_session_id(self) -> str | None:
        if not self.shard_log.exists():
            return None
        latest = None
        pattern = re.compile(r"Telling Client our new session identifier: ([A-F0-9]+)")
        for line in self.shard_log.read_text(encoding="utf-8", errors="replace").splitlines():
            match = pattern.search(line)
            if match:
                latest = match.group(1)
        return latest

    @staticmethod
    def _add_evidence(state: dict[str, object], line: str) -> None:
        evidence = state["evidence"]
        assert isinstance(evidence, list)
        if len(evidence) < 80:
            evidence.append(line)


@dataclass
class CommandJob:
    job_id: str
    command: str
    params: dict[str, Any]
    status: str = "queued"
    created_at: float = field(default_factory=time.time)
    started_at: float | None = None
    finished_at: float | None = None
    result: dict[str, Any] | None = None
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "command": self.command,
            "params": self.params,
            "status": self.status,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "result": self.result,
            "error": self.error,
        }


class ServerUnavailableError(RuntimeError):
    error_type = "server_unavailable"

    def __init__(self, command: str, lifecycle_state: str, desired_running: bool) -> None:
        self.command = command
        self.lifecycle_state = lifecycle_state
        self.desired_running = desired_running
        super().__init__(
            f"DST server is not available for command {command!r}; "
            f"lifecycle_state={lifecycle_state!r}, desired_running={desired_running!r}"
        )


class DSTRuntime:
    def __init__(
        self,
        manager: DSTManager,
        restart_delay: float = 5.0,
        queued_job_interval: float = 1.0,
        initial_desired_running: bool = True,
    ) -> None:
        self.manager = manager
        self.restart_delay = restart_delay
        self.queued_job_interval = queued_job_interval
        self.command_lock = threading.Lock()
        self.lifecycle_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._supervise, name="dst-supervisor", daemon=True)
        self.worker_thread = threading.Thread(target=self._work_jobs, name="dst-command-worker", daemon=True)
        self.last_error: str | None = None
        self.started_at: float | None = None
        self.desired_running = initial_desired_running
        self.lifecycle_state = "stopped"
        self.ready_session: str | None = None
        self.log_cursor = 0
        self.jobs: dict[str, CommandJob] = {}
        self.job_queue: queue.Queue[str] = queue.Queue()
        self.jobs_lock = threading.Lock()
        self.last_command: str | None = None
        self.last_command_status: str | None = None
        self.last_command_finished_at: float | None = None

    def start(self) -> None:
        self.thread.start()
        self.worker_thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self.desired_running = False
        with self.lifecycle_lock:
            self.lifecycle_state = "stopping"
            self.manager.stop(grace_timeout=300, kill_timeout=30)
            self.lifecycle_state = "stopped"
        self.thread.join(timeout=10)
        self.worker_thread.join(timeout=10)

    def status(self) -> dict[str, Any]:
        proc = self.manager.proc
        with self.jobs_lock:
            queued_jobs = sum(1 for job in self.jobs.values() if job.status == "queued")
            running_jobs = sum(1 for job in self.jobs.values() if job.status == "running")
        return {
            "running": self.manager.is_running(),
            "pid": proc.pid if proc and proc.poll() is None else None,
            "exit_code": proc.poll() if proc else None,
            "cluster": self.manager.cluster,
            "shard": self.manager.shard,
            "shard_log": str(self.manager.shard_log),
            "latest_session": self.manager._latest_session_id(),
            "last_error": self.last_error,
            "last_workshop_repair": getattr(self.manager, "last_workshop_repair", []),
            "last_workshop_repair_error": getattr(self.manager, "last_workshop_repair_error", None),
            "started_at": self.started_at,
            "desired_running": self.desired_running,
            "lifecycle_state": self.lifecycle_state,
            "ready_session": self.ready_session,
            "queued_jobs": queued_jobs,
            "running_jobs": running_jobs,
            "queued_job_interval": self.queued_job_interval,
            "last_command": self.last_command,
            "last_command_status": self.last_command_status,
            "last_command_finished_at": self.last_command_finished_at,
        }

    def ensure_online(self) -> None:
        self.desired_running = True
        if self.manager.is_running():
            return
        with self.lifecycle_lock:
            if self.manager.is_running():
                return
            self.manager.cleanup_exited()
            self.log_cursor = self.manager._log_size()
            self.lifecycle_state = "starting"
            self.ready_session = None
            try:
                self.manager.start()
            except Exception as exc:
                self._record_start_exception(exc)
                raise
            self.started_at = time.time()

    def start_dst(self) -> dict[str, Any]:
        start_requested = False
        with self.command_lock:
            self.desired_running = True
            if self.manager.is_running():
                if self.lifecycle_state == "stopped":
                    self.lifecycle_state = "starting"
                return self._start_response(start_requested=False)

            if self.lifecycle_state in {"starting", "restarting"}:
                return self._start_response(start_requested=False)

            with self.lifecycle_lock:
                if self.manager.is_running():
                    return self._start_response(start_requested=False)
                self.manager.cleanup_exited()
                self.log_cursor = self.manager._log_size()
                self.lifecycle_state = "starting"
                self.ready_session = None
                try:
                    self.manager.start()
                except Exception as exc:
                    self._record_start_exception(exc)
                    raise
                self.started_at = time.time()
                self.last_error = None
                start_requested = True
            result = self._start_response(start_requested=start_requested)
            self._record_command("start", result)
            return result

    def _start_response(self, start_requested: bool) -> dict[str, Any]:
        proc = self.manager.proc
        return {
            "start_requested": start_requested,
            "running": self.manager.is_running(),
            "desired_running": self.desired_running,
            "lifecycle_state": self.lifecycle_state,
            "pid": proc.pid if proc and proc.poll() is None else None,
        }

    def _require_server_available(self, command: str) -> None:
        if command == "start":
            return
        if not self.desired_running or self.lifecycle_state not in {"starting", "restarting", "ready"}:
            raise ServerUnavailableError(command, self.lifecycle_state, self.desired_running)
        if self.lifecycle_state == "ready" and not self.manager.is_running():
            raise ServerUnavailableError(command, self.lifecycle_state, self.desired_running)

    def wait_console_ready(self, timeout: float = 180.0) -> dict[str, Any]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            self._require_server_available("console-ready")
            if self.lifecycle_state == "ready":
                break
            time.sleep(0.5)
        else:
            raise TimeoutError(f"DST did not reach ready state before timeout; status={self.status()}")

        last_probe: dict[str, Any] | None = None
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                last_probe = self.manager.run_lua_with_marker(
                    f"print('{API_READY_MARKER}|'..id..'|'..tostring(TheWorld ~= nil)..'|'..tostring(TheNet ~= nil))",
                    timeout=5,
                )
                if last_probe.get("returned"):
                    return last_probe
            except Exception as exc:
                last_probe = {"error": str(exc)}
            time.sleep(2)
        raise TimeoutError(f"DST console was not ready before timeout; last_probe={last_probe}")

    def regenerate_world(self, timeout: float = 360.0) -> dict[str, Any]:
        with self.command_lock:
            self._require_server_available("regenerate-world")
            ready_probe = self.wait_console_ready()
            self.lifecycle_state = "restarting"
            result = self.manager.regenerate_world(timeout=timeout)
            self.lifecycle_state = "ready" if result.get("completed") else "starting"
            self.ready_session = result.get("new_session") or self.ready_session
            result["ready_probe"] = ready_probe
            self._record_command("regenerate-world", result)
            return result

    def stop_dst(self, grace_timeout: float = 300.0, kill_timeout: float = 30.0, save: bool = True) -> dict[str, Any]:
        with self.command_lock:
            if not self.manager.is_running():
                self.desired_running = False
                self.lifecycle_state = "stopped"
                result = {
                    "was_running": False,
                    "pid": None,
                    "save": save,
                    "grace_timeout": grace_timeout,
                    "kill_timeout": kill_timeout,
                    "graceful": False,
                    "terminated": False,
                    "killed": False,
                    "exit_code": self.manager.proc.poll() if self.manager.proc else None,
                    "running": False,
                    "desired_running": self.desired_running,
                    "lifecycle_state": self.lifecycle_state,
                }
                self._record_command("stop", result)
                return result
            self.wait_console_ready()
            self.lifecycle_state = "stopping"
            with self.lifecycle_lock:
                self.desired_running = False
                result = self.manager.stop(grace_timeout=grace_timeout, kill_timeout=kill_timeout, save=save)
                self.lifecycle_state = "stopped"
                result["running"] = self.manager.is_running()
                result["desired_running"] = self.desired_running
                result["lifecycle_state"] = self.lifecycle_state
                self._record_command("stop", result)
                return result

    def run_console_command(self, command: str, params: dict[str, Any]) -> dict[str, Any]:
        if command == "start":
            return self.start_dst()
        if command not in COMMANDS:
            raise ValueError(f"unknown command: {command}")
        if command == "regenerate-world":
            return self.regenerate_world(timeout=float(params.get("timeout", COMMANDS[command].default_timeout)))
        if command == "stop":
            return self.stop_dst(
                grace_timeout=float(params.get("grace_timeout", 300)),
                kill_timeout=float(params.get("kill_timeout", 30)),
                save=bool(params.get("save", True)),
            )

        metadata = COMMANDS[command]
        timeout = float(params.get("timeout", metadata.default_timeout))
        with self.command_lock:
            self._require_server_available(command)
            ready_probe = self.wait_console_ready()
            previous_state = self.lifecycle_state
            if metadata.completion_strategy == "world_reload":
                self.lifecycle_state = "restarting"
            lua_body = build_command(command, params)
            result = self.manager.run_tracked_command(command, lua_body, timeout=timeout)
            result["ready_probe"] = ready_probe
            result["completion_strategy"] = metadata.completion_strategy

            if metadata.completion_strategy in {"marker_with_health", "world_reload"}:
                result["health_probe"] = self.manager.run_lua_with_marker(
                    f"print('{API_HEALTH_MARKER}|'..id..'|'..tostring(TheWorld ~= nil)..'|'..tostring(TheNet ~= nil))",
                    timeout=5,
                )
                result["completed"] = bool(result.get("completed") and result["health_probe"].get("returned"))

            if metadata.completion_strategy == "value_result":
                result["completed"] = bool(result.get("completed") and result.get("result") is not None)

            if metadata.completion_strategy == "world_reload":
                self.lifecycle_state = "ready" if result.get("completed") else "starting"
            else:
                self.lifecycle_state = previous_state

            self._record_command(command, result)
            return result

    def can_execute_now(self, command: str) -> bool:
        if command == "start":
            return not self.command_lock.locked()
        if command == "stop" and self.lifecycle_state == "stopped":
            return not self.command_lock.locked()
        if self.lifecycle_state == "stopped":
            return not self.command_lock.locked()
        return self.lifecycle_state == "ready" and not self.command_lock.locked()

    def enqueue(self, command: str, params: dict[str, Any]) -> dict[str, Any]:
        job = CommandJob(job_id=f"job_{uuid.uuid4().hex}", command=command, params=params)
        with self.jobs_lock:
            self.jobs[job.job_id] = job
        self.job_queue.put(job.job_id)
        return {"status": "queued", "job_id": job.job_id, "command": command, "lifecycle_state": self.lifecycle_state}

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self.jobs_lock:
            job = self.jobs.get(job_id)
            return job.as_dict() if job else None

    def clear_queue(self) -> dict[str, Any]:
        canceled: list[str] = []
        now = time.time()
        with self.jobs_lock:
            for job in self.jobs.values():
                if job.status == "queued":
                    job.status = "canceled"
                    job.finished_at = now
                    canceled.append(job.job_id)

        drained = 0
        while True:
            try:
                self.job_queue.get_nowait()
            except queue.Empty:
                break
            drained += 1
            self.job_queue.task_done()

        with self.jobs_lock:
            queued_jobs = sum(1 for job in self.jobs.values() if job.status == "queued")
            running_jobs = sum(1 for job in self.jobs.values() if job.status == "running")
        return {
            "status": "cleared",
            "canceled": len(canceled),
            "canceled_job_ids": canceled,
            "drained_queue_items": drained,
            "queued_jobs": queued_jobs,
            "running_jobs": running_jobs,
        }

    def _supervise(self) -> None:
        while not self.stop_event.is_set():
            try:
                if not self.desired_running:
                    self.manager.cleanup_exited()
                    self.stop_event.wait(0.5)
                elif not self.manager.is_running():
                    with self.lifecycle_lock:
                        if self.desired_running and not self.manager.is_running():
                            self.manager.cleanup_exited()
                            self.log_cursor = self.manager._log_size()
                            self.lifecycle_state = "starting"
                            self.ready_session = None
                            self.manager.start()
                            self.started_at = time.time()
                            self.last_error = None
                else:
                    self.manager.pump_pty(0.5)
                    self._update_lifecycle_from_log()
                    if self.manager.proc and self.manager.proc.poll() is not None:
                        self.manager.cleanup_exited()
                        self.lifecycle_state = "starting" if self.desired_running else "stopped"
            except Exception as exc:
                self._record_start_exception(exc)
                try:
                    self.manager.terminate()
                except Exception as stop_exc:
                    self.last_error = f"{exc}; terminate failed: {stop_exc}"
                self.lifecycle_state = "starting" if self.desired_running else "stopped"
                self.stop_event.wait(self.restart_delay)

    def _update_lifecycle_from_log(self) -> None:
        lines, self.log_cursor = self.manager._read_log_since(self.log_cursor)
        for line in lines:
            if "Shutting down" in line:
                self.lifecycle_state = "stopping"
            if "Telling Client our new session identifier:" in line:
                self.ready_session = line.rsplit(":", 1)[-1].strip()
                if self.desired_running and self.lifecycle_state in {"starting", "restarting"}:
                    self.lifecycle_state = "ready"

    def _work_jobs(self) -> None:
        while not self.stop_event.is_set():
            try:
                job_id = self.job_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            job = self.jobs.get(job_id)
            if job is None:
                self.job_queue.task_done()
                continue
            executed = False
            try:
                if job.status == "canceled":
                    continue
                self._wait_until_job_can_run(job)
                if job.status == "canceled":
                    continue
                job.status = "running"
                job.started_at = time.time()
                executed = True
                if job.command == "start":
                    job.result = self.start_dst()
                elif job.command == "stop":
                    job.result = self.stop_dst(
                        grace_timeout=float(job.params.get("grace_timeout", 300)),
                        kill_timeout=float(job.params.get("kill_timeout", 30)),
                        save=bool(job.params.get("save", True)),
                    )
                elif job.command == "regenerate-world":
                    job.result = self.regenerate_world(timeout=float(job.params.get("timeout", 360)))
                elif job.command in COMMANDS:
                    job.result = self.run_console_command(job.command, job.params)
                else:
                    raise ValueError(f"unknown command: {job.command}")
                job.status = "completed"
            except Exception as exc:
                job.status = "failed"
                job.error = str(exc)
            finally:
                job.finished_at = time.time()
                self.job_queue.task_done()
                if executed and self.queued_job_interval > 0:
                    self.stop_event.wait(self.queued_job_interval)

    def _wait_until_job_can_run(self, job: CommandJob) -> None:
        while not self.stop_event.is_set():
            if job.command == "start" and not self.command_lock.locked():
                return
            if job.command == "stop" and self.lifecycle_state == "stopped":
                return
            if self.lifecycle_state == "stopped" and not self.command_lock.locked():
                return
            if not self.desired_running and not self.command_lock.locked():
                return
            if self.lifecycle_state == "ready" and not self.command_lock.locked():
                return
            time.sleep(0.5)
        raise RuntimeError("API server is shutting down")

    def _record_command(self, command: str, result: dict[str, Any]) -> None:
        self.last_command = command
        self.last_command_status = "completed" if result.get("completed", True) else "incomplete"
        self.last_command_finished_at = time.time()

    def _record_start_exception(self, exc: Exception) -> None:
        error_type = getattr(exc, "error_type", None)
        if error_type:
            text = str(exc)
            self.last_error = text if text.startswith(f"{error_type}:") else f"{error_type}: {text}"
        else:
            self.last_error = str(exc)
