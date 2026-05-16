from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, fields, replace
from http import HTTPStatus
import logging
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from dst_say_pal.config import DSTApiConfig, load_config
from dst_say_pal.log_stream import RawLogEventHub, RawLogReadResponse, RawLogSource, RawLogTailer, read_raw_log
from dst_say_pal.maintenance import (
    DST_DEDICATED_SERVER_APP_ID,
    InstallationLayout,
    MaintenanceLockError,
    ServerManifestError,
    WorkshopRepairError,
    acquire_installation_maintenance_locks,
    maintenance_lock_path,
    parse_server_manifest_build_id,
    resolve_server_version_installation_layout,
    resolve_update_server_installation_layout,
)
from dst_say_pal.runtime import DSTManager, DSTRuntime, ServerUnavailableError

from .schemas import (
    AnnounceRequest,
    CommandTimeoutRequest,
    CountPrefabRequest,
    CountTagRequest,
    RegenerateWorldRequest,
    RollbackRequest,
    ServerVersionResponse,
    SkipRequest,
    StopRequest,
)


logger = logging.getLogger(__name__)

UPDATE_SERVER_APP_ID = "343050"
UPDATE_SERVER_OUTPUT_TAIL_LINES = 80
UPDATE_SERVER_TIMEOUT_SECONDS = 1800.0
STEAMCMD_PROGRESS_PATTERNS = (
    re.compile(r"^\[\s*(?:\d+%|-+)\]\s+Downloading update\b"),
    re.compile(r"^\s*Update state \(0x[0-9a-fA-F]+\)\s+[^,]+,\s+progress:"),
)


@dataclass
class APIConfigRuntime:
    config_path: Path | None
    overrides: dict[str, Any]
    effective: DSTApiConfig


API_RESTART_FIELDS = {"host", "port"}
SERVER_RESTART_FIELDS = {"install_dir", "klei_dir", "cluster", "shard", "steamcmd_dir"}
RUNTIME_APPLIED_FIELDS = {"auto_start_server", "fix_server_workshop", "setup_mods"}


def create_app(
    config: DSTApiConfig,
    *,
    config_path: Path | None = None,
    overrides: dict[str, Any] | None = None,
) -> FastAPI:
    manager = DSTManager(
        install_dir=config.install_dir,
        klei_dir=config.klei_dir,
        cluster=config.cluster,
        shard=config.shard,
        steamcmd_dir=config.steamcmd_dir,
        fix_server_workshop=config.fix_server_workshop,
        setup_mods=config.setup_mods,
    )
    runtime = DSTRuntime(manager, initial_desired_running=config.auto_start_server)
    raw_log_hub = RawLogEventHub()
    raw_log_tailers = (
        RawLogTailer(manager.shard_log, "server_log", raw_log_hub),
        RawLogTailer(manager.shard_chat_log, "server_chat_log", raw_log_hub),
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        runtime.start()
        for tailer in raw_log_tailers:
            await tailer.start()
        try:
            yield
        finally:
            for tailer in raw_log_tailers:
                await tailer.stop()
            for subscriber in raw_log_hub.subscribers:
                raw_log_hub.unregister(subscriber)
            runtime.stop()

    app = FastAPI(title="dst-say-pal API", lifespan=lifespan)
    app.state.runtime = runtime
    app.state.raw_log_hub = raw_log_hub
    app.state.raw_log_tailers = raw_log_tailers
    app.state.config_runtime = APIConfigRuntime(
        config_path=config_path,
        overrides=dict(overrides or {}),
        effective=config,
    )

    @app.exception_handler(ServerUnavailableError)
    async def server_unavailable_handler(_request: Request, exc: ServerUnavailableError) -> JSONResponse:
        return JSONResponse(
            status_code=HTTPStatus.CONFLICT,
            content={
                "detail": {
                    "error": exc.error_type,
                    "message": str(exc),
                    "status": runtime.status(),
                }
            },
        )

    @app.exception_handler(WorkshopRepairError)
    async def workshop_repair_error_handler(_request: Request, exc: WorkshopRepairError) -> JSONResponse:
        return JSONResponse(
            status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
            content={
                "detail": {
                    "error": exc.error_type,
                    "message": str(exc),
                    "repair": exc.to_dict(),
                    "status": runtime.status(),
                }
            },
        )

    @app.get("/admin/health")
    def health() -> dict[str, Any]:
        return {"ok": True, "status": runtime.status()}

    @app.post("/admin/reload")
    def reload_config() -> dict[str, Any]:
        config_runtime: APIConfigRuntime = app.state.config_runtime
        previous = config_runtime.effective
        try:
            loaded = load_config(config_runtime.config_path, config_runtime.overrides)
        except Exception as exc:
            raise HTTPException(
                status_code=HTTPStatus.UNPROCESSABLE_ENTITY,
                detail={"error": "invalid_config", "message": str(exc)},
            ) from exc

        applied: dict[str, dict[str, Any]] = {}
        requires_restart: dict[str, dict[str, Any]] = {}
        requires_server_restart: dict[str, dict[str, Any]] = {}
        updates: dict[str, Any] = {}
        requires_start = False

        for field in fields(DSTApiConfig):
            field_name = field.name
            previous_value = getattr(previous, field_name)
            loaded_value = getattr(loaded, field_name)
            if previous_value == loaded_value:
                continue

            change = {
                "previous": _serialize_config_value(previous_value),
                "requested": _serialize_config_value(loaded_value),
            }
            if field_name in RUNTIME_APPLIED_FIELDS:
                updates[field_name] = loaded_value
                applied[field_name] = {
                    **change,
                    "current": _serialize_config_value(loaded_value),
                }
                if field_name == "auto_start_server":
                    requires_start = _apply_auto_start_reload(runtime, previous_value, loaded_value)
                elif field_name in {"fix_server_workshop", "setup_mods"}:
                    runtime.manager.apply_runtime_config(**{field_name: loaded_value})
            elif field_name in API_RESTART_FIELDS:
                requires_restart[field_name] = {
                    **change,
                    "current": _serialize_config_value(previous_value),
                }
            elif field_name in SERVER_RESTART_FIELDS:
                requires_server_restart[field_name] = {
                    **change,
                    "current": _serialize_config_value(previous_value),
                }

        if updates:
            config_runtime.effective = replace(previous, **updates)

        return {
            "status": "ok",
            "result": "reloaded",
            "applied": applied,
            "requires_restart": requires_restart,
            "requires_server_restart": requires_server_restart,
            "requires_start": requires_start,
            "effective": _serialize_config(config_runtime.effective),
            "server_status": runtime.status(),
        }

    @app.post("/admin/update-server")
    async def update_server(request: Request) -> dict[str, Any]:
        status_snapshot = runtime.status()
        lifecycle_state = str(status_snapshot.get("lifecycle_state", "unknown"))
        if lifecycle_state != "stopped":
            raise HTTPException(
                status_code=HTTPStatus.CONFLICT,
                detail={
                    "error": "server_not_stopped",
                    "message": "The DST server must be stopped before running SteamCMD update-server.",
                    "status": status_snapshot,
                },
            )

        body = await request.body()
        if body.strip():
            raise HTTPException(
                status_code=HTTPStatus.UNPROCESSABLE_ENTITY,
                detail={
                    "error": "request_body_not_allowed",
                    "message": "POST /admin/update-server accepts an empty request body only.",
                },
            )

        config_runtime: APIConfigRuntime = app.state.config_runtime
        steamcmd_dir = config_runtime.effective.steamcmd_dir
        steamcmd_path = steamcmd_dir / "steamcmd.sh"
        if not steamcmd_path.exists():
            raise HTTPException(
                status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
                detail={
                    "error": "steamcmd_unavailable",
                    "message": "SteamCMD executable was not found.",
                    "path": str(steamcmd_path),
                },
            )
        if not steamcmd_path.is_file() or not os.access(steamcmd_path, os.X_OK):
            raise HTTPException(
                status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
                detail={
                    "error": "steamcmd_unavailable",
                    "message": "SteamCMD executable is not executable.",
                    "path": str(steamcmd_path),
                },
            )

        install_dir = runtime.manager.install_dir
        layout_info = resolve_update_server_installation_layout(install_dir)
        lock_paths = {
            "steamcmd_dir": str(maintenance_lock_path("steamcmd_dir", steamcmd_dir)),
            "install_dir": str(maintenance_lock_path("install_dir", install_dir)),
        }
        update_context = {
            "installationLayout": layout_info.layout.value,
            "forceInstallDirIncluded": layout_info.force_install_dir,
            "steamcmd_dir": str(steamcmd_dir),
            "lock_paths": lock_paths,
        }
        argv = [str(steamcmd_path)]
        if layout_info.force_install_dir:
            argv.extend(["+force_install_dir", str(install_dir)])
        argv.extend(["+login", "anonymous", "+app_update", UPDATE_SERVER_APP_ID, "+quit"])

        try:
            with acquire_installation_maintenance_locks(steamcmd_dir, install_dir) as locks:
                try:
                    completed = subprocess.run(
                        argv,
                        cwd=steamcmd_dir,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT,
                        text=True,
                        timeout=UPDATE_SERVER_TIMEOUT_SECONDS,
                        shell=False,
                    )
                except subprocess.TimeoutExpired as exc:
                    _write_steamcmd_output_to_console(exc.stdout or "")
                    output = _filtered_steamcmd_output_tail(exc.stdout or "", UPDATE_SERVER_OUTPUT_TAIL_LINES)
                    raise HTTPException(
                        status_code=HTTPStatus.GATEWAY_TIMEOUT,
                        detail={
                            "error": "steamcmd_timeout",
                            "message": "SteamCMD update-server timed out.",
                            "app_id": UPDATE_SERVER_APP_ID,
                            "output_tail": output,
                            "lock_paths": {resource: str(path) for resource, path in locks.lock_paths.items()},
                            **update_context,
                        },
                    ) from exc
                _write_steamcmd_output_to_console(completed.stdout or "")
                output_tail = _filtered_steamcmd_output_tail(completed.stdout or "", UPDATE_SERVER_OUTPUT_TAIL_LINES)
                result = {
                    "command_started": True,
                    "completed": True,
                    "exit_code": completed.returncode,
                    "app_id": UPDATE_SERVER_APP_ID,
                    "output_tail": output_tail,
                    "lock_path": str(locks.install_lock.lock_path),
                    "lock_paths": {resource: str(path) for resource, path in locks.lock_paths.items()},
                    **update_context,
                }
        except MaintenanceLockError as exc:
            raise _locked_http_exception(exc) from exc

        if result["exit_code"] != 0:
            raise HTTPException(
                status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
                detail={
                    "error": "steamcmd_failed",
                    "message": "SteamCMD update-server exited with a non-zero status.",
                    **result,
                },
            )
        return result

    @app.get("/admin/server-version", response_model=ServerVersionResponse)
    def server_version() -> dict[str, Any]:
        config_runtime: APIConfigRuntime = app.state.config_runtime
        steamcmd_dir = config_runtime.effective.steamcmd_dir or runtime.manager.steamcmd_dir
        install_dir = runtime.manager.install_dir

        try:
            with acquire_installation_maintenance_locks(steamcmd_dir, install_dir):
                layout_info = resolve_server_version_installation_layout(install_dir)
                if layout_info.manifest_path is None:
                    raise HTTPException(
                        status_code=HTTPStatus.NOT_FOUND,
                        detail={
                            "error": "server_manifest_not_found",
                            "message": "DST Server app manifest was not found for the configured install directory.",
                            "app_id": DST_DEDICATED_SERVER_APP_ID,
                            "install_dir": str(layout_info.install_dir),
                            "installationLayout": InstallationLayout.UNKNOWN.value,
                        },
                    )

                try:
                    build_id = parse_server_manifest_build_id(layout_info.manifest_path)
                except ServerManifestError as exc:
                    raise HTTPException(
                        status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
                        detail={
                            "error": exc.error_type,
                            "message": exc.message,
                            "app_id": DST_DEDICATED_SERVER_APP_ID,
                            "install_dir": str(layout_info.install_dir),
                            "manifest_path": str(layout_info.manifest_path),
                            "installationLayout": layout_info.layout.value,
                        },
                    ) from exc
        except MaintenanceLockError as exc:
            raise _locked_http_exception(exc) from exc

        return {
            "app_id": DST_DEDICATED_SERVER_APP_ID,
            "build_id": build_id,
            "install_dir": str(layout_info.install_dir),
            "manifest_path": str(layout_info.manifest_path),
            "installationLayout": layout_info.layout.value,
        }

    @app.get("/server/status")
    def status() -> dict[str, Any]:
        return runtime.status()

    @app.get("/server/jobs/{job_id}")
    def get_job(job_id: str) -> dict[str, Any]:
        job = runtime.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=HTTPStatus.NOT_FOUND, detail={"error": "not found"})
        return job

    @app.post("/server/jobs/clear")
    def clear_queue() -> dict[str, Any]:
        return runtime.clear_queue()

    @app.get("/server/logs/server")
    def read_server_log(
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=200, ge=0),
    ) -> RawLogReadResponse:
        return read_raw_log(manager.shard_log, "server_log", offset=offset, limit=limit)

    @app.get("/server/logs/chat")
    def read_chat_log(
        offset: int = Query(default=0, ge=0),
        limit: int = Query(default=200, ge=0),
    ) -> RawLogReadResponse:
        return read_raw_log(manager.shard_chat_log, "server_chat_log", offset=offset, limit=limit)

    @app.websocket("/server/stream/logs/server")
    async def stream_server_log(websocket: WebSocket, offset: int | None = Query(default=None, ge=0)) -> None:
        await _stream_raw_log_websocket(
            websocket,
            raw_log_hub,
            manager.shard_log,
            "server_log",
            offset=offset,
        )

    @app.websocket("/server/stream/logs/chat")
    async def stream_chat_log(websocket: WebSocket, offset: int | None = Query(default=None, ge=0)) -> None:
        await _stream_raw_log_websocket(
            websocket,
            raw_log_hub,
            manager.shard_chat_log,
            "server_chat_log",
            offset=offset,
        )

    def require_server_available_for_command(command: str) -> None:
        status_snapshot = runtime.status()
        desired_running = bool(status_snapshot.get("desired_running", True))
        lifecycle_state = str(status_snapshot.get("lifecycle_state", "unknown"))
        if not desired_running or lifecycle_state not in {"starting", "restarting", "ready"}:
            raise ServerUnavailableError(command, lifecycle_state, desired_running)

    def execute_or_queue(response: Response, command: str, params: dict[str, Any]) -> dict[str, Any]:
        require_server_available_for_command(command)
        if not runtime.can_execute_now(command):
            response.status_code = HTTPStatus.ACCEPTED
            return runtime.enqueue(command, params)
        try:
            result = runtime.run_console_command(command, params)
        except TimeoutError as exc:
            raise HTTPException(
                status_code=HTTPStatus.GATEWAY_TIMEOUT,
                detail={"error": "timeout", "message": str(exc)},
            ) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=HTTPStatus.UNPROCESSABLE_ENTITY,
                detail={"error": "invalid command", "message": str(exc)},
            ) from exc
        if not result.get("completed", True):
            response.status_code = HTTPStatus.ACCEPTED
        return result

    @app.post("/server/start")
    def start_dst(response: Response) -> dict[str, Any]:
        if not runtime.can_execute_now("start"):
            response.status_code = HTTPStatus.ACCEPTED
            return runtime.enqueue("start", {})
        return runtime.start_dst()

    @app.post("/server/stop")
    def stop_dst(response: Response, request: StopRequest | None = None) -> dict[str, Any]:
        body = request or StopRequest()
        params = {
            "grace_timeout": body.grace_timeout if body.grace_timeout is not None else 300.0,
            "kill_timeout": body.kill_timeout,
            "save": body.save,
        }
        if not runtime.can_execute_now("stop"):
            response.status_code = HTTPStatus.ACCEPTED
            return runtime.enqueue("stop", params)
        return runtime.stop_dst(**params)

    @app.post("/server/regenerate-world")
    def regenerate_world(response: Response, request: RegenerateWorldRequest | None = None) -> dict[str, Any]:
        body = request or RegenerateWorldRequest()
        params = {"timeout": body.timeout}
        require_server_available_for_command("regenerate-world")
        if not runtime.can_execute_now("regenerate-world"):
            response.status_code = HTTPStatus.ACCEPTED
            return runtime.enqueue("regenerate-world", params)
        try:
            result = runtime.regenerate_world(timeout=body.timeout)
        except TimeoutError as exc:
            raise HTTPException(
                status_code=HTTPStatus.GATEWAY_TIMEOUT,
                detail={"error": "timeout", "message": str(exc)},
            ) from exc
        if not result.get("completed"):
            response.status_code = HTTPStatus.ACCEPTED
        return result

    @app.post("/server/announce")
    def announce(response: Response, request: AnnounceRequest) -> dict[str, Any]:
        return execute_or_queue(response, "announce", request.model_dump())

    @app.post("/server/save")
    def save(response: Response, request: CommandTimeoutRequest | None = None) -> dict[str, Any]:
        body = request or CommandTimeoutRequest()
        return execute_or_queue(response, "save", {"timeout": body.timeout})

    @app.post("/server/rollback")
    def rollback(response: Response, request: RollbackRequest | None = None) -> dict[str, Any]:
        body = request or RollbackRequest()
        return execute_or_queue(response, "rollback", {"days": body.days, "timeout": body.timeout})

    @app.post("/server/reset")
    def reset(response: Response, request: CommandTimeoutRequest | None = None) -> dict[str, Any]:
        body = request or CommandTimeoutRequest(timeout=180.0)
        return execute_or_queue(response, "reset", {"timeout": body.timeout})

    @app.post("/server/skip")
    def skip(response: Response, request: SkipRequest | None = None) -> dict[str, Any]:
        body = request or SkipRequest()
        return execute_or_queue(response, "skip", {"days": body.days, "timeout": body.timeout})

    @app.post("/server/players/gather")
    def gather_players(response: Response, request: CommandTimeoutRequest | None = None) -> dict[str, Any]:
        body = request or CommandTimeoutRequest(timeout=15.0)
        return execute_or_queue(response, "gather-players", {"timeout": body.timeout})

    @app.post("/server/prefabs/count")
    def count_prefabs(response: Response, request: CountPrefabRequest) -> dict[str, Any]:
        return execute_or_queue(response, "count-prefabs", request.model_dump())

    @app.post("/server/tags/count")
    def count_tagged(response: Response, request: CountTagRequest) -> dict[str, Any]:
        return execute_or_queue(response, "count-tagged", request.model_dump())

    return app


def _serialize_config(config: DSTApiConfig) -> dict[str, Any]:
    return {field.name: _serialize_config_value(getattr(config, field.name)) for field in fields(DSTApiConfig)}


def _serialize_config_value(value: Any) -> Any:
    if isinstance(value, Path):
        return str(value)
    return value


def _locked_http_exception(exc: MaintenanceLockError) -> HTTPException:
    return HTTPException(
        status_code=HTTPStatus.LOCKED,
        detail={
            "error": exc.error_type,
            "locked_resource": exc.resource,
            "retryable": exc.retryable,
            "retry_after_seconds": exc.retry_after_seconds,
            "lock_path": str(exc.lock_path),
            "message": exc.message,
        },
        headers={"Retry-After": str(exc.retry_after_seconds)},
    )


def _apply_auto_start_reload(runtime: DSTRuntime, previous: bool, loaded: bool) -> bool:
    if previous == loaded:
        return False

    status_snapshot = runtime.status()
    running = bool(status_snapshot.get("running", False))

    if loaded is False:
        runtime.desired_running = False
        return False

    if running:
        runtime.desired_running = True
        return False

    return True


def _filtered_steamcmd_output_tail(output: str | bytes, max_lines: int) -> str:
    text = _process_output_text(output)
    lines = [line for line in text.splitlines() if not _is_steamcmd_progress_line(line)]
    return "\n".join(lines[-max_lines:])


def _is_steamcmd_progress_line(line: str) -> bool:
    return any(pattern.match(line) for pattern in STEAMCMD_PROGRESS_PATTERNS)


def _process_output_text(output: str | bytes) -> str:
    if isinstance(output, bytes):
        return output.decode("utf-8", errors="replace")
    return output


def _write_steamcmd_output_to_console(output: str | bytes) -> None:
    text = _process_output_text(output)
    if not text:
        return
    for line in text.splitlines():
        sys.stdout.write(f"DEBUG:    {line}\n")
    sys.stdout.flush()


async def _stream_raw_log_websocket(
    websocket: WebSocket,
    raw_log_hub: RawLogEventHub,
    log_path: Path,
    source: RawLogSource,
    *,
    offset: int | None = None,
) -> None:
    await websocket.accept()
    start_offset = _current_file_size(log_path) if offset is None else offset
    subscriber = raw_log_hub.register(sources=(source,))
    last_sent_next_offset = -1

    async def send_backlog() -> None:
        nonlocal last_sent_next_offset
        next_offset = start_offset
        while True:
            response = read_raw_log(log_path, source, offset=next_offset, limit=1000)
            for line in response.lines:
                await websocket.send_json(line.model_dump(mode="json"))
                last_sent_next_offset = line.next_offset
            if not response.lines or response.next_offset == next_offset:
                last_sent_next_offset = max(last_sent_next_offset, response.next_offset)
                return
            next_offset = response.next_offset

    async def send_events() -> None:
        nonlocal last_sent_next_offset
        await send_backlog()
        while subscriber.active:
            line = await subscriber.queue.get()
            if line.next_offset <= last_sent_next_offset:
                continue
            await websocket.send_json(line.model_dump(mode="json"))
            last_sent_next_offset = line.next_offset

    async def ignore_client_messages() -> None:
        while True:
            await websocket.receive_text()

    sender = asyncio.create_task(send_events(), name=f"{subscriber.subscriber_id}-sender")
    receiver = asyncio.create_task(ignore_client_messages(), name=f"{subscriber.subscriber_id}-receiver")
    try:
        done, pending = await asyncio.wait(
            {sender, receiver},
            return_when=asyncio.FIRST_EXCEPTION,
        )
        for task in done:
            try:
                task.result()
            except WebSocketDisconnect:
                logger.debug("Raw log WebSocket client disconnected for subscriber %s", subscriber.subscriber_id)
            except Exception as exc:
                logger.warning(
                    "Raw log WebSocket stream failed for subscriber %s: %s",
                    subscriber.subscriber_id,
                    exc,
                )
        for task in pending:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
    finally:
        raw_log_hub.unregister(subscriber)
        for task in (sender, receiver):
            if not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        with suppress(Exception):
            await websocket.close()


def _current_file_size(path: str | Path) -> int:
    try:
        return Path(path).stat().st_size
    except FileNotFoundError:
        return 0
