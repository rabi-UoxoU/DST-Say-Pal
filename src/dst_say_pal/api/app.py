from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
from http import HTTPStatus
import logging
from typing import Any

from fastapi import FastAPI, HTTPException, Response, WebSocket, WebSocketDisconnect

from dst_say_pal.chat_stream import ChatEventHub, ChatLogTailer, ChatMessageParser
from dst_say_pal.config import DSTApiConfig
from dst_say_pal.runtime import DSTManager, DSTRuntime

from .schemas import (
    AnnounceRequest,
    CommandTimeoutRequest,
    CountPrefabRequest,
    CountTagRequest,
    RegenerateWorldRequest,
    RollbackRequest,
    SkipRequest,
    StopRequest,
)


logger = logging.getLogger(__name__)


def create_app(config: DSTApiConfig) -> FastAPI:
    manager = DSTManager(
        install_dir=config.install_dir,
        klei_dir=config.klei_dir,
        cluster=config.cluster,
        shard=config.shard,
        use_console_flag=config.use_console_flag,
    )
    runtime = DSTRuntime(manager)
    chat_hub = ChatEventHub()
    chat_tailer = ChatLogTailer(manager.shard_chat_log, ChatMessageParser(), chat_hub)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        runtime.start()
        await chat_tailer.start()
        try:
            yield
        finally:
            await chat_tailer.stop()
            for subscriber in chat_hub.subscribers:
                chat_hub.unregister(subscriber)
            runtime.stop()

    app = FastAPI(title="dst-say-pal API", lifespan=lifespan)
    app.state.runtime = runtime
    app.state.chat_hub = chat_hub
    app.state.chat_tailer = chat_tailer

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"ok": True, "status": runtime.status()}

    @app.get("/status")
    def status() -> dict[str, Any]:
        return runtime.status()

    @app.websocket("/ws/chat")
    async def websocket_chat(websocket: WebSocket) -> None:
        await _stream_chat_websocket(websocket, chat_hub)

    @app.get("/jobs/{job_id}")
    def get_job(job_id: str) -> dict[str, Any]:
        job = runtime.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=HTTPStatus.NOT_FOUND, detail={"error": "not found"})
        return job

    @app.post("/queue/clear")
    def clear_queue() -> dict[str, Any]:
        return runtime.clear_queue()

    def execute_or_queue(response: Response, command: str, params: dict[str, Any]) -> dict[str, Any]:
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

    @app.post("/stop")
    def stop_dst(response: Response, request: StopRequest | None = None) -> dict[str, Any]:
        body = request or StopRequest()
        params = {
            "grace_timeout": body.effective_grace_timeout,
            "kill_timeout": body.kill_timeout,
            "save": body.save,
        }
        if not runtime.can_execute_now("stop"):
            response.status_code = HTTPStatus.ACCEPTED
            return runtime.enqueue("stop", params)
        return runtime.stop_dst(**params)

    @app.post("/regenerate-world")
    def regenerate_world(response: Response, request: RegenerateWorldRequest | None = None) -> dict[str, Any]:
        body = request or RegenerateWorldRequest()
        params = {"timeout": body.timeout}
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

    @app.post("/announce")
    def announce(response: Response, request: AnnounceRequest) -> dict[str, Any]:
        return execute_or_queue(response, "announce", request.model_dump())

    @app.post("/save")
    def save(response: Response, request: CommandTimeoutRequest | None = None) -> dict[str, Any]:
        body = request or CommandTimeoutRequest()
        return execute_or_queue(response, "save", {"timeout": body.timeout})

    @app.post("/rollback")
    def rollback(response: Response, request: RollbackRequest | None = None) -> dict[str, Any]:
        body = request or RollbackRequest()
        return execute_or_queue(response, "rollback", {"days": body.days, "timeout": body.timeout})

    @app.post("/reset")
    def reset(response: Response, request: CommandTimeoutRequest | None = None) -> dict[str, Any]:
        body = request or CommandTimeoutRequest(timeout=180.0)
        return execute_or_queue(response, "reset", {"timeout": body.timeout})

    @app.post("/skip")
    def skip(response: Response, request: SkipRequest | None = None) -> dict[str, Any]:
        body = request or SkipRequest()
        return execute_or_queue(response, "skip", {"days": body.days, "timeout": body.timeout})

    @app.post("/players/gather")
    def gather_players(response: Response, request: CommandTimeoutRequest | None = None) -> dict[str, Any]:
        body = request or CommandTimeoutRequest(timeout=15.0)
        return execute_or_queue(response, "gather-players", {"timeout": body.timeout})

    @app.post("/prefabs/count")
    def count_prefabs(response: Response, request: CountPrefabRequest) -> dict[str, Any]:
        return execute_or_queue(response, "count-prefabs", request.model_dump())

    @app.post("/tags/count")
    def count_tagged(response: Response, request: CountTagRequest) -> dict[str, Any]:
        return execute_or_queue(response, "count-tagged", request.model_dump())

    return app


async def _stream_chat_websocket(websocket: WebSocket, chat_hub: ChatEventHub) -> None:
    await websocket.accept()
    subscriber = chat_hub.register()

    async def send_events() -> None:
        while subscriber.active:
            event = await subscriber.queue.get()
            await websocket.send_json(event.model_dump(mode="json"))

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
                logger.debug("WebSocket chat client disconnected for subscriber %s", subscriber.subscriber_id)
            except Exception as exc:
                logger.warning(
                    "WebSocket chat stream failed for subscriber %s: %s",
                    subscriber.subscriber_id,
                    exc,
                )
        for task in pending:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
    finally:
        chat_hub.unregister(subscriber)
        for task in (sender, receiver):
            if not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        with suppress(Exception):
            await websocket.close()
